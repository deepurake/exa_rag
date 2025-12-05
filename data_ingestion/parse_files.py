import os
import asyncio
import json
import logging
import signal
from typing import Dict, Any
from pathlib import Path

import aiofiles
import aiohttp
import redis.asyncio as redis
from aiokafka import AIOKafkaProducer
import sys

# Add parent directory to path to import from workers
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from workers.job_definitions import Job, PipelineContext, JobType
from workers.worker_utils import (
    RUNNING, MAX_RETRIES, KAFKA_BOOTSTRAP_SERVERS,
    handle_shutdown, serialize_job,
    run_worker_loop, wait_for_kafka, wait_for_redis
)
from workers.rate_limiter import RateLimiter
from data_ingestion.shared_queue import put_reformat_job

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

BATCH_SIZE = 1000  # Number of records per batch

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))

# Input directory for local mode continuous parsing
INPUT_DATA_DIR = os.getenv("INPUT_DATA_DIR", "data")
INPUT_FILE_PATTERN = os.getenv("INPUT_FILE_PATTERN", "*.json")  # Default: newline-delimited JSON files

# Rate limiting configuration
BATCH_RATE_LIMIT = int(os.getenv("PARSE_BATCH_RATE_LIMIT", "60"))  # Max batches per minute
BATCH_RATE_WINDOW = float(os.getenv("PARSE_BATCH_RATE_WINDOW", "60.0"))  # Time window in seconds
FILE_PROCESSING_RATE_LIMIT = int(os.getenv("PARSE_FILE_RATE_LIMIT", "10"))  # Max files per minute
FILE_PROCESSING_RATE_WINDOW = float(os.getenv("PARSE_FILE_RATE_WINDOW", "60.0"))  # Time window in seconds

# Global instances for use in execute_job
_producer: AIOKafkaProducer = None
_json_reader = None
_redis_client = None
_batch_rate_limiter: RateLimiter = None
_file_rate_limiter: RateLimiter = None


class JSONReader:
    """Reads newline-delimited JSON files in batches."""
    
    def __init__(self, batch_size: int = BATCH_SIZE):
        self.batch_size = batch_size
    
    async def read_file_batched(self, filepath: str):
        """Read a JSON file and yield batches of records."""
        file_path = Path(filepath)
        if not file_path.exists():
            raise FileNotFoundError(f"File not found: {filepath}")
        
        batch = []
        # Track line number for restartability (store in Redis)
        # To access Redis, we use the global _redis_client
        redis_key = f"jsonreader:last_line:{filepath}"
        last_line_read = 0
        # if _redis_client is not None:
        #     val = await _redis_client.get(redis_key)
        #     if val is not None:
        #         try:
        #             last_line_read = int(val)
        #             log.info(f"Resuming reading {filepath} from line {last_line_read + 1}")
        #         except Exception:
        #             log.warning(f"Invalid line number in redis for {filepath}: {val!r}; starting from 0")
        line_no = 0

        async with aiofiles.open(filepath, mode='r', encoding='utf-8') as f:
            async for line in f:
                if line_no < last_line_read:
                    line_no += 1
                    continue  # Skip until reaching the recovery point

                line = line.strip()
                if not line:
                    line_no += 1
                    continue
                try:
                    record = json.loads(line)
                    batch.append(record)

                    if _redis_client is not None:
                        # Store next line to read if restarted
                        await _redis_client.set(redis_key, line_no + 1)

                    if len(batch) >= self.batch_size:
                        yield batch
                        batch = []
                except json.JSONDecodeError as e:
                    log.warning(f"Failed to parse JSON line in {filepath}: {e}")
                    # Still increment line_no and update redis so restart skips this line
                    if _redis_client is not None:
                        await _redis_client.set(redis_key, line_no + 1)
                    continue
                finally:
                    line_no += 1
            
            # Yield remaining records
            if batch:
                print(batch)
                print("--------------------------------")
                yield batch


async def read_json_file_job(job: Job, ctx: PipelineContext):
    """Read JSON file and create batch processing jobs."""
    filepath = job.payload.get("filepath")
    
    if not filepath:
        raise ValueError("Missing 'filepath' in job payload")
    
    log.info(f"Reading JSON file: {filepath}")
    
    batch_count = 0
    total_records = 0
    
    async for batch in _json_reader.read_file_batched(filepath):
        # Apply rate limiting for batch creation
        if _batch_rate_limiter:
            async with _batch_rate_limiter:
                pass
        
        # Store batch in Redis temporarily
        batch_id = f"batch:{filepath}:{batch_count}"
        await ctx.redis_client.set(
            batch_id,
            json.dumps(batch),
            ex=3600  # 1 hour TTL
        )
        
        # Queue batch processing job
        next_job = Job(
            job_type=JobType.PROCESS_JSON_BATCH,
            payload={
                "batch_id": batch_id,
                "batch_index": batch_count,
                "batch_size": len(batch)
            },
            attempt=0
        )
        
        # Use local queue if in local mode, otherwise use Kafka
        if _producer is None:
            # Local mode - use shared queue
            await put_reformat_job(next_job)
        else:
            # Kafka mode
            await _producer.send_and_wait("crawl-jobs", serialize_job(next_job))
        
        batch_count += 1
        total_records += len(batch)
        log.info(f"Queued batch {batch_count} with {len(batch)} records")
        # if batch_count > 1:
        #     break
    
    log.info(f"Completed reading {filepath}: {total_records} records in {batch_count} batches")
    
    return {
        "status": "success",
        "filepath": filepath,
        "total_records": total_records,
        "total_batches": batch_count
    }


async def execute_job(job: Job, ctx: PipelineContext):
    """Execute a job based on its type."""
    if job.job_type == JobType.READ_JSON_FILE:
        return await read_json_file_job(job, ctx)
    else:
        raise ValueError(f"Unknown job type: {job.job_type}")


async def setup_context(session: aiohttp.ClientSession, use_local_storage: bool = False) -> PipelineContext:
    """Setup PipelineContext with Redis client or local storage."""
    global _json_reader, _redis_client, _batch_rate_limiter, _file_rate_limiter
    
    _json_reader = JSONReader(batch_size=BATCH_SIZE)
    
    # Initialize rate limiters
    _batch_rate_limiter = RateLimiter(max_calls=BATCH_RATE_LIMIT, time_window=BATCH_RATE_WINDOW)
    _file_rate_limiter = RateLimiter(max_calls=FILE_PROCESSING_RATE_LIMIT, time_window=FILE_PROCESSING_RATE_WINDOW)
    log.info(f"Rate limiting: {BATCH_RATE_LIMIT} batches per {BATCH_RATE_WINDOW}s, {FILE_PROCESSING_RATE_LIMIT} files per {FILE_PROCESSING_RATE_WINDOW}s")
    
    if use_local_storage:
        # Use local storage instead of Redis
        from data_ingestion.shared_queue import _local_storage_instance
        _redis_client = _local_storage_instance
        log.info("Using local storage instead of Redis")
    else:
        # Use Redis
        _redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=False)
        log.info(f"Using Redis at {REDIS_HOST}:{REDIS_PORT}")
    
    return PipelineContext(http_session=session, redis_client=_redis_client)


async def cleanup_redis():
    """Cleanup Redis client."""
    global _redis_client
    if _redis_client:
        await _redis_client.close()


async def worker_loop_local():
    """Local mode worker loop that continuously parses input files from a directory."""
    global _producer
    
    log.info("Running in LOCAL mode (continuously parsing input files)")
    log.info(f"Input directory: {INPUT_DATA_DIR}, Pattern: {INPUT_FILE_PATTERN}")
    
    _producer = None  # No Kafka producer in local mode
    
    input_dir = Path(INPUT_DATA_DIR)
    if not input_dir.exists():
        log.error(f"Input directory does not exist: {INPUT_DATA_DIR}")
        log.info(f"Creating input directory: {INPUT_DATA_DIR}")
        input_dir.mkdir(parents=True, exist_ok=True)
    
    # Track processed files to avoid reprocessing
    processed_files = set()
    
    async with aiohttp.ClientSession() as session:
        ctx = await setup_context(session, use_local_storage=True)
        
        try:
            while RUNNING:
                # Find all matching files in the input directory
                matching_files = list(input_dir.glob(INPUT_FILE_PATTERN))
                
                if not matching_files:
                    log.debug(f"No files matching pattern {INPUT_FILE_PATTERN} in {INPUT_DATA_DIR}, waiting...")
                    await asyncio.sleep(5)  # Wait 5 seconds before checking again
                    continue
                
                # Process each file that hasn't been processed yet
                for filepath in matching_files:
                    filepath_str = str(filepath.absolute())
                    
                    # Skip if already processed
                    if filepath_str in processed_files:
                        continue
                    
                    # Apply rate limiting for file processing
                    if _file_rate_limiter:
                        async with _file_rate_limiter:
                            pass
                    
                    log.info(f"Processing file: {filepath_str}")
                    
                    # Create a job for this file
                    job = Job(
                        job_type=JobType.READ_JSON_FILE,
                        payload={"filepath": filepath_str},
                        attempt=0
                    )
                    
                    try:
                        result = await execute_job(job, ctx)
                        log.info(f"File processed successfully: {result}")
                        processed_files.add(filepath_str)
                    except Exception as e:
                        log.exception(f"Failed to process file {filepath_str}: {e}")
                        # In local mode, mark as processed to avoid infinite retries
                        # You can modify this to retry a few times if needed
                        processed_files.add(filepath_str)
                
                # Small delay before checking for new files again
                await asyncio.sleep(1)
        finally:
            await cleanup_redis()


async def worker_loop():
    """Main worker loop that continuously processes jobs from Kafka."""
    global _producer
    
    log.info(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
    log.info(f"Connecting to Redis at {REDIS_HOST}:{REDIS_PORT}")
    
    _producer = None
    try:
        # Create producer for use in execute_job
        _producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            client_id="parse-files-worker",
            api_version="auto"
        )
        await _producer.start()
        log.info("Kafka producer started successfully")
        
        await run_worker_loop(
            topic="crawl-jobs",
            group_id="parse-files-workers",
            execute_job_fn=execute_job,
            context_setup_fn=setup_context,
            job_filter_fn=lambda job: job.job_type == JobType.READ_JSON_FILE,
            cleanup_resources=[cleanup_redis],
        )
    except Exception as e:
        if _producer is None:
            log.error(f"Failed to start Kafka producer: {e}")
            log.error(f"KAFKA_BOOTSTRAP_SERVERS={KAFKA_BOOTSTRAP_SERVERS}")
            log.error("Make sure Kafka is running and accessible at the specified address")
            log.error("If running Kafka in Docker, ensure KAFKA_ADVERTISED_LISTENERS matches your connection address")
        raise
    finally:
        if _producer is not None:
            try:
                await _producer.stop()
                log.info("Kafka producer stopped")
            except Exception as e:
                log.warning(f"Error stopping Kafka producer: {e}")


def main(use_local_mode: bool = False):
    """Entry point for the worker.
    
    Args:
        use_local_mode: If True, use shared queue and local storage instead of Kafka/Redis
    """
    if use_local_mode:
        log.info("Starting in LOCAL mode (no Redis/Kafka required)")
        # Get or create event loop (works in threads)
        try:
            loop = asyncio.get_event_loop()
        except RuntimeError:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
        
        # Note: Signal handlers can only be set in main thread, skip in worker threads
        try:
            loop.run_until_complete(worker_loop_local())
        except KeyboardInterrupt:
            log.info("Worker interrupted by user")
        finally:
            loop.close()
    else:
        # Parse Kafka bootstrap servers
        kafka_servers = KAFKA_BOOTSTRAP_SERVERS.split(",")[0].strip()
        if ":" in kafka_servers:
            kafka_host, kafka_port_str = kafka_servers.rsplit(":", 1)
            try:
                kafka_port = int(kafka_port_str)
            except ValueError:
                log.error(f"Invalid Kafka port: {kafka_port_str}")
                raise
        else:
            # Default port if not specified
            kafka_host = kafka_servers
            kafka_port = 9092
        
        log.info(f"Waiting for services: Kafka at {kafka_host}:{kafka_port}, Redis at {REDIS_HOST}:{REDIS_PORT}")
        wait_for_kafka(kafka_host, kafka_port, timeout=30)
        wait_for_redis(REDIS_HOST, REDIS_PORT, timeout=30)

        loop = asyncio.get_event_loop()
        loop.add_signal_handler(signal.SIGTERM, handle_shutdown)
        loop.add_signal_handler(signal.SIGINT, handle_shutdown)
        try:
            loop.run_until_complete(worker_loop())
        except KeyboardInterrupt:
            log.info("Worker interrupted by user")
        finally:
            loop.close()


if __name__ == "__main__":
    main(True)
