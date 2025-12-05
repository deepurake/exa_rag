"""Shared utilities for Kafka workers."""
import os
import asyncio
import json
import logging
import time
import socket
from typing import Callable, Optional, Dict, Any, Awaitable, List
import aiohttp
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
from workers.job_definitions import Job, PipelineContext
import urllib


log = logging.getLogger(__name__)

RUNNING = True
MAX_RETRIES = 5
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def wait_for_kafka(host: str, port: int, timeout: int = 30):
    """
    Wait for Kafka to be available at the given host and port.
    
    Args:
        host: Kafka hostname
        port: Kafka port
        timeout: Maximum time to wait in seconds (default: 30)
    
    Raises:
        TimeoutError: If Kafka is not available after the timeout period
    """
    log.info(f"Waiting for Kafka to be available at {host}:{port} (timeout={timeout}s)...")
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=2):
                log.info("Kafka is available.")
                return
        except OSError:
            time.sleep(1)
    raise TimeoutError(f"Kafka not available after {timeout} seconds at {host}:{port}")


def wait_for_redis(host: str, port: int, timeout: int = 30):
    """
    Wait for Redis to be available at the given host and port.
    
    Args:
        host: Redis hostname
        port: Redis port
        timeout: Maximum time to wait in seconds (default: 30)
    
    Raises:
        TimeoutError: If Redis is not available after the timeout period
    """
    log.info(f"Waiting for Redis to be available at {host}:{port} (timeout={timeout}s)...")
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=2):
                log.info("Redis is available.")
                return
        except OSError:
            time.sleep(1)
    raise TimeoutError(f"Redis not available after {timeout} seconds at {host}:{port}")


def wait_for_qdrant(host: str, port: int, timeout: int = 30):
    """
    Wait for Qdrant to be available at the given host and port.
    
    Args:
        host: Qdrant hostname
        port: Qdrant port (REST API port, typically 6333)
        timeout: Maximum time to wait in seconds (default: 30)
    
    Raises:
        TimeoutError: If Qdrant is not available after the timeout period
    """
    log.info(f"Waiting for Qdrant to be available at {host}:{port} (timeout={timeout}s)...")
    deadline = time.time() + timeout
    health_url = f"http://{host}:{port}/health"
    
    while time.time() < deadline:
        try:
            # First check if port is open
            with socket.create_connection((host, port), timeout=2):
                # Then check health endpoint
                try:
                    with urllib.request.urlopen(health_url, timeout=2) as response:
                        if response.status == 200:
                            log.info("Qdrant is available.")
                            return
                except (urllib.error.URLError, urllib.error.HTTPError):
                    # Port is open but health check failed, wait a bit more
                    time.sleep(1)
                    continue
        except OSError:
            time.sleep(1)
    raise TimeoutError(f"Qdrant not available after {timeout} seconds at {host}:{port}")


def handle_shutdown():
    """Handle shutdown signal."""
    global RUNNING
    log.info("Shutdown signal received")
    RUNNING = False


def deserialize_job(msg_value: bytes) -> Job:
    """Deserialize a job from Kafka message bytes."""
    data = json.loads(msg_value)
    return Job(
        job_type=data["job_type"],
        payload=data["payload"],
        attempt=data.get("attempt", 0),
    )


def serialize_job(job: Job) -> bytes:
    """Serialize a job to bytes for Kafka."""
    return json.dumps({
        "job_type": job.job_type,
        "payload": job.payload,
        "attempt": job.attempt,
    }).encode("utf-8")


async def send_to_retry(producer: AIOKafkaProducer, job: Job, topic: str = "crawl-jobs"):
    """Send job to retry topic with incremented attempt count."""
    retry_job = Job(
        job_type=job.job_type,
        payload=job.payload,
        attempt=job.attempt + 1,
    )
    await producer.send_and_wait(topic, serialize_job(retry_job))
    log.info(f"Sent job {job.job_type} to retry (attempt {retry_job.attempt})")


async def send_to_dlq(producer: AIOKafkaProducer, job: Job, error_msg: str, dlq_topic: str = "dlq"):
    """Send job to dead letter queue."""
    dlq_job = {
        "job_type": job.job_type,
        "payload": job.payload,
        "attempt": job.attempt,
        "error": error_msg,
    }
    await producer.send_and_wait(dlq_topic, json.dumps(dlq_job).encode("utf-8"))
    log.error(f"Sent job {job.job_type} to DLQ after {job.attempt} attempts")


async def run_worker_loop(
    topic: str,
    group_id: str,
    execute_job_fn: Callable[[Job, PipelineContext], Awaitable[Any]],
    context_setup_fn: Optional[Callable[[aiohttp.ClientSession], Awaitable[PipelineContext]]] = None,
    job_filter_fn: Optional[Callable[[Job], bool]] = None,
    cleanup_resources: Optional[List[Callable[[], Awaitable[None]]]] = None,
):
    """
    Generic worker loop that processes jobs from Kafka.
    
    Args:
        topic: Kafka topic to consume from
        group_id: Consumer group ID
        execute_job_fn: Async function that executes a job: (job, ctx) -> result
        context_setup_fn: Optional async function that sets up PipelineContext, receives session as parameter
        job_filter_fn: Optional function to filter which jobs to process (returns True to process)
        cleanup_resources: Optional list of async cleanup functions to call on shutdown
    """
    log.info(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=group_id,
        enable_auto_commit=False,
    )
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)

    try:
        await consumer.start()
        await producer.start()

        # Setup context with session
        session = aiohttp.ClientSession()
        try:
            if context_setup_fn:
                ctx = await context_setup_fn(session)
            else:
                ctx = PipelineContext(http_session=session)

            while RUNNING:
                msgs = await consumer.getmany(timeout_ms=500, max_records=50)
                if not msgs:
                    await asyncio.sleep(0.1)
                    continue

                coros = []
                msg_to_job: Dict[Any, Job] = {}
                skipped_offsets = {}  # Track offsets for skipped jobs

                for tp, batch in msgs.items():
                    for msg in batch:
                        job = deserialize_job(msg.value)
                        
                        # Apply job filter if provided
                        if job_filter_fn and not job_filter_fn(job):
                            log.debug(f"Skipping job type {job.job_type} - filtered out")
                            # Track offset for skipped jobs to commit later
                            if tp not in skipped_offsets:
                                skipped_offsets[tp] = []
                            skipped_offsets[tp].append(msg.offset + 1)
                            continue
                        
                        msg_to_job[msg] = job
                        coros.append(execute_job_fn(job, ctx))

                # Commit skipped jobs immediately so they don't get reprocessed
                if skipped_offsets:
                    for tp, offsets in skipped_offsets.items():
                        if offsets:
                            # Commit the highest offset for each partition
                            max_offset = max(offsets)
                            await consumer.commit({tp: max_offset})

                if not coros:
                    continue

                results = await asyncio.gather(*coros, return_exceptions=True)

                any_failed = False
                for (msg, job), result in zip(msg_to_job.items(), results):
                    if isinstance(result, Exception):
                        any_failed = True
                        log.exception("Job failed: %s", job)

                        if job.attempt + 1 >= MAX_RETRIES:
                            await send_to_dlq(producer, job, str(result))
                        else:
                            await send_to_retry(producer, job)

                if any_failed:
                    log.warning("Some jobs failed; NOT committing offsets → will retry")
                    continue

                await consumer.commit()
        finally:
            await session.close()

    finally:
        await consumer.stop()
        await producer.stop()
        # Run cleanup functions if provided
        if cleanup_resources:
            for cleanup_fn in cleanup_resources:
                try:
                    await cleanup_fn()
                except Exception as e:
                    log.error(f"Error during cleanup: {e}")

