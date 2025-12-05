"""Shared data structures for local mode (non-Kafka) operation."""
import asyncio
import json
import logging
import signal
import sys
import threading
import time
from pathlib import Path
from typing import Optional
import shelve

# Add parent directory to path to import from workers
sys.path.insert(0, str(Path(__file__).parent.parent))
from workers.job_definitions import Job, JobType
from workers.worker_utils import RUNNING, handle_shutdown

log = logging.getLogger(__name__)

# Global shared queues for local mode
parse_queue = asyncio.Queue()
reformat_queue = asyncio.Queue()

# Disk-based KV store path
_STORAGE_DIR = Path(__file__).parent.parent / ".local_storage"
_STORAGE_DIR.mkdir(exist_ok=True)
_STORAGE_PATH = _STORAGE_DIR / "kv_store.db"
_storage_lock = threading.Lock()


class LocalStorage:
    """Disk-based KV store that mimics Redis async interface for local mode."""
    
    def __init__(self, decode_responses: bool = False):
        """Initialize local storage.
        
        Args:
            decode_responses: For compatibility with Redis interface (ignored)
        """
        self.decode_responses = decode_responses
    
    async def set(self, key: str, value: str, ex: Optional[int] = None):
        """Set a value in disk storage with optional expiration (in seconds)."""
        # Run synchronous shelve operations in executor to avoid blocking
        expiry = time.time() + ex if ex else None
        loop = asyncio.get_event_loop()
        
        def _set():
            with _storage_lock:
                db = shelve.open(str(_STORAGE_PATH))
                try:
                    db[key] = json.dumps({"value": value, "expiry": expiry})
                finally:
                    db.close()
        
        await loop.run_in_executor(None, _set)
        log.debug(f"Stored key {key} in disk storage (expires in {ex}s)" if ex else f"Stored key {key} in disk storage")
    
    async def get(self, key: str) -> Optional[str]:
        """Get a value from disk storage."""
        loop = asyncio.get_event_loop()
        
        def _get():
            with _storage_lock:
                try:
                    db = shelve.open(str(_STORAGE_PATH))
                    try:
                        if key not in db:
                            return None
                        
                        data = json.loads(db[key])
                        expiry = data.get("expiry")
                        
                        # Check if expired
                        if expiry and expiry < time.time():
                            del db[key]
                            return None
                        
                        return data["value"]
                    finally:
                        db.close()
                except Exception as e:
                    log.error(f"Error reading from disk storage: {e}")
                    return None
        
        return await loop.run_in_executor(None, _get)
    
    async def close(self):
        """Close storage (no-op for disk storage)."""
        pass


# Global instance for local mode (decode_responses=False to match Redis behavior)
_local_storage_instance = LocalStorage(decode_responses=False)


async def put_parse_job(job: Job):
    """Put a job in the parse queue."""
    await parse_queue.put(job)
    log.debug(f"Added job {job.job_type} to parse queue")


async def get_parse_job(timeout: Optional[float] = None) -> Optional[Job]:
    """Get a job from the parse queue."""
    try:
        if timeout:
            return await asyncio.wait_for(parse_queue.get(), timeout=timeout)
        return await parse_queue.get()
    except asyncio.TimeoutError:
        return None


async def put_reformat_job(job: Job):
    """Put a job in the reformat queue."""
    await reformat_queue.put(job)
    log.debug(f"Added job {job.job_type} to reformat queue")


async def get_reformat_job(timeout: Optional[float] = None) -> Optional[Job]:
    """Get a job from the reformat queue."""
    try:
        if timeout:
            return await asyncio.wait_for(reformat_queue.get(), timeout=timeout)
        return await reformat_queue.get()
    except asyncio.TimeoutError:
        return None


def _run_parse_worker():
    """Run parse_files worker in local mode."""
    import data_ingestion.parse_files as parse_files
    log.info("Starting parse_files worker thread")
    # Create new event loop for this thread
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        parse_files.main(use_local_mode=True)
    except Exception as e:
        log.error(f"Parse worker thread error: {e}", exc_info=True)
    finally:
        loop.close()


def _run_reformat_worker():
    """Run reformat_data worker in local mode."""
    import data_ingestion.reformat_data as reformat_data
    log.info("Starting reformat_data worker thread")
    # Create new event loop for this thread
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        reformat_data.main(use_local_mode=True)
    except Exception as e:
        log.error(f"Reformat worker thread error: {e}", exc_info=True)
    finally:
        loop.close()


async def submit_job_async(filepath: str):
    """Submit a job to the parse queue asynchronously."""
    job = Job(job_type=JobType.READ_JSON_FILE, payload={"filepath": filepath}, attempt=0)
    await put_parse_job(job)
    log.info(f"Submitted job to parse queue: {filepath}")


def submit_job(filepath: str):
    """Submit a job to the parse queue synchronously."""
    asyncio.run(submit_job_async(filepath))


def main():
    """Main function that creates and manages parse_files and reformat_data workers."""
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    log.info("Starting local mode orchestrator (using shared queues instead of Kafka)")
    
    # Create and start worker threads
    threads = [
        threading.Thread(target=_run_parse_worker, daemon=True, name="parse-worker"),
        threading.Thread(target=_run_reformat_worker, daemon=True, name="reformat-worker"),
    ]
    
    for thread in threads:
        thread.start()
        log.info(f"{thread.name} started")
    
    # Wait for threads to complete
    try:
        for thread in threads:
            thread.join()
    except KeyboardInterrupt:
        log.info("Orchestrator interrupted by user")
        RUNNING = False
    
    log.info("Orchestrator shutting down")


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Run local mode workers using shared queues")
    parser.add_argument("--file", type=str, help="JSON file to process (submits job and exits)")
    
    args = parser.parse_args()
    
    if args.file:
        log.info(f"Submitting job for file: {args.file}")
        submit_job(args.file)
        log.info("Job submitted, exiting")
    else:
        main()
