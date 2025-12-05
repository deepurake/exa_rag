from dataclasses import dataclass
from typing import Any, Dict, Protocol, List, Optional
from enum import Enum
import aiohttp


class JobType(str, Enum):
    READ_JSON_FILE = "read_json_file"
    PROCESS_JSON_BATCH = "process_json_batch"
    EXTRACT_TEXT = "extract_text"
    CHUNK_TEXT = "chunk_text"
    INDEX_EMBEDDINGS = "index_embeddings"
    QUERY_RAG = "query_rag"

@dataclass
class Job:
    """Generic job structure coming from Kafka or elsewhere."""
    job_type: str          # e.g. "web_crawl", "pdf_ingest"
    payload: Dict[str, Any]
    attempt: int = 0       # for retry logic, if needed


@dataclass
class PipelineContext:
    """Shared resources / clients for steps."""
    http_session: aiohttp.ClientSession
    redis_client: Optional[Any] = None  # Redis async client
    # add: vector_db_client, embedder_client, logger, etc.


class Step(Protocol):
    async def run(self, job: Job, ctx: PipelineContext) -> Job:
        ...


class Pipeline:
    def __init__(self, steps: List[Step]):
        self.steps = steps

    async def execute(self, job: Job, ctx: PipelineContext) -> Job:
        """Runs all steps in order. Raises on failure."""
        for step in self.steps:
            job = await step.run(job, ctx)
        return job