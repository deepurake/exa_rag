import os
import asyncio
import logging
import signal
from typing import Dict, Any

import aiohttp
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from job_definitions import Job, PipelineContext
from worker_utils import (
    RUNNING, MAX_RETRIES, KAFKA_BOOTSTRAP_SERVERS,
    handle_shutdown, deserialize_job, serialize_job,
    send_to_retry, send_to_dlq
)
# from your_pipeline_module import execute_job

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


async def worker_loop():
    """Main worker loop that continuously processes jobs from Kafka."""
    log.info(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
    consumer = AIOKafkaConsumer(
        "crawl-jobs",
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id="crawler-workers",
        enable_auto_commit=False,
    )
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)

    try:
        await consumer.start()
        await producer.start()

        async with aiohttp.ClientSession() as session:
            ctx = PipelineContext(http_session=session)

            while RUNNING:
                msgs = await consumer.getmany(timeout_ms=500, max_records=50)
                if not msgs:
                    await asyncio.sleep(0.1)
                    continue

                coros = []
                msg_to_job: Dict[Any, Job] = {}

                for tp, batch in msgs.items():
                    for msg in batch:
                        job = deserialize_job(msg.value)
                        msg_to_job[msg] = job
                        coros.append(execute_job(job, ctx))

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
        await consumer.stop()
        await producer.stop()


# def main():
#     """Entry point for the worker."""
#     loop = asyncio.get_event_loop()
#     loop.add_signal_handler(signal.SIGTERM, handle_shutdown)
#     loop.add_signal_handler(signal.SIGINT, handle_shutdown)
#     try:
#         loop.run_until_complete(worker_loop())
#     except KeyboardInterrupt:
#         log.info("Worker interrupted by user")
#     finally:
#         loop.close()


# if __name__ == "__main__":
#     main()
