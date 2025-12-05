import os
import asyncio
import json
import logging
import signal
from typing import Dict, Any, List

import aiohttp
import redis.asyncio as redis
from aiokafka import AIOKafkaProducer
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, VectorParams, PointStruct
from openai import OpenAI
import sys

# Add parent directory to path to import from workers
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from workers.job_definitions import Job, PipelineContext, JobType
from workers.worker_utils import (
    RUNNING, MAX_RETRIES, KAFKA_BOOTSTRAP_SERVERS,
    handle_shutdown, serialize_job,
    run_worker_loop, wait_for_kafka, wait_for_redis, wait_for_qdrant
)
from workers.rate_limiter import RateLimiter
from data_ingestion.shared_queue import get_reformat_job
from lmbm_utils import lmdbm_batch_store

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))

QDRANT_HOST = os.getenv("QDRANT_HOST", "localhost")
QDRANT_PORT = int(os.getenv("QDRANT_PORT", "6333"))
QDRANT_COLLECTION = os.getenv("QDRANT_COLLECTION", "embeddings")

OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")
OPENAI_EMBEDDING_MODEL = os.getenv("OPENAI_EMBEDDING_MODEL", "text-embedding-3-small")

# Rate limiting configuration
# OpenAI API rate limits: typically 500 RPM (requests per minute) for text-embedding-3-small
# Using conservative defaults to avoid hitting limits
EMBEDDING_RATE_LIMIT = int(os.getenv("REFORMAT_EMBEDDING_RATE_LIMIT", "300"))  # Max embedding requests per minute
EMBEDDING_RATE_WINDOW = float(os.getenv("REFORMAT_EMBEDDING_RATE_WINDOW", "60.0"))  # Time window in seconds
BATCH_PROCESSING_RATE_LIMIT = int(os.getenv("REFORMAT_BATCH_RATE_LIMIT", "30"))  # Max batches per minute
BATCH_PROCESSING_RATE_WINDOW = float(os.getenv("REFORMAT_BATCH_RATE_WINDOW", "60.0"))  # Time window in seconds
QDRANT_UPSERT_RATE_LIMIT = int(os.getenv("REFORMAT_QDRANT_RATE_LIMIT", "60"))  # Max Qdrant upserts per minute
QDRANT_UPSERT_RATE_WINDOW = float(os.getenv("REFORMAT_QDRANT_RATE_WINDOW", "60.0"))  # Time window in seconds

# Global instances for use in execute_job
_producer: AIOKafkaProducer = None
_redis_client = None
_qdrant_client = None
_openai_client = None
_embedding_rate_limiter: RateLimiter = None
_batch_rate_limiter: RateLimiter = None
_qdrant_rate_limiter: RateLimiter = None


def format_json_data(record: Dict[str, Any]) -> Dict[str, Any]:
    """
    Format JSON data and extract best context for BERT embeddings.
    
    Extracts comprehensive text context from LinkedIn profile including:
    - Name and headline
    - Summary/description
    - Experience details (current and past)
    - Skills
    - Education
    - Location
    
    Args:
        record: Raw JSON record from the batch
    
    Returns:
        Formatted JSON record with text field optimized for embeddings
    """
    # Build comprehensive text context for embeddings
    text_parts = []
    
    # Name and headline
    full_name = record.get("full_name", "")
    if full_name:
        text_parts.append(f"Name: {full_name}")
    
    headline = record.get("headline", "")
    if headline:
        text_parts.append(f"Headline: {headline}")
    
    # Summary
    summary = record.get("summary")
    if summary:
        text_parts.append(f"Summary: {summary}")
    
    # Active/Current experience
    active_experience_title = record.get("active_experience_title")
    active_experience_company_id = record.get("active_experience_company_id")
    active_experience_description = record.get("active_experience_description")
    active_experience_department = record.get("active_experience_department")
    active_experience_management_level = record.get("active_experience_management_level")
    
    if active_experience_title:
        exp_text = f"Current Role: {active_experience_title}"
        if active_experience_department:
            exp_text += f" in {active_experience_department}"
        if active_experience_management_level:
            exp_text += f" ({active_experience_management_level})"
        text_parts.append(exp_text)
    
    if active_experience_description:
        text_parts.append(f"Role Description: {active_experience_description}")
    
    # All experience entries
    experience = record.get("experience", [])
    if experience:
        for exp in experience:
            exp_parts = []
            
            position_title = exp.get("position_title")
            company_name = exp.get("company_name")
            department = exp.get("department")
            management_level = exp.get("management_level")
            description = exp.get("description")
            company_industry = exp.get("company_industry")
            company_type = exp.get("company_type")
            
            if position_title:
                exp_parts.append(position_title)
            if company_name:
                exp_parts.append(f"at {company_name}")
            if company_type:
                exp_parts.append(f"({company_type})")
            if company_industry:
                exp_parts.append(f"in {company_industry}")
            if department:
                exp_parts.append(f"Department: {department}")
            if management_level:
                exp_parts.append(f"Level: {management_level}")
            
            if exp_parts:
                text_parts.append("Experience: " + " ".join(exp_parts))
            
            if description:
                text_parts.append(f"Description: {description}")
            
            # Date range if available
            date_from = exp.get("date_from") or exp.get("date_from_year")
            date_to = exp.get("date_to") or exp.get("date_to_year")
            if date_from or date_to:
                date_range = f"Period: {date_from or 'N/A'} to {date_to or 'Present'}"
                text_parts.append(date_range)
    
    # Skills
    inferred_skills = record.get("inferred_skills", [])
    historical_skills = record.get("historical_skills", [])
    all_skills = list(set(inferred_skills + historical_skills))
    if all_skills:
        text_parts.append(f"Skills: {', '.join(all_skills)}")
    
    # Education
    education = record.get("education", [])
    if education:
        edu_parts = []
        for edu in education:
            degree = edu.get("degree")
            school = edu.get("school")
            field = edu.get("field_of_study")
            if degree or school or field:
                edu_text = " ".join(filter(None, [degree, field, f"at {school}" if school else ""]))
                edu_parts.append(edu_text)
        if edu_parts:
            text_parts.append(f"Education: {'; '.join(edu_parts)}")
    
    # Education degrees (if separate)
    education_degrees = record.get("education_degrees", [])
    if education_degrees:
        text_parts.append(f"Degrees: {', '.join(education_degrees)}")
    
    # Location
    location_full = record.get("location_full")
    if location_full:
        text_parts.append(f"Location: {location_full}")
    
    # Certifications
    certifications = record.get("certifications", [])
    if certifications:
        cert_names = [c.get("name") for c in certifications if isinstance(c, dict) and c.get("name")]
        if cert_names:
            text_parts.append(f"Certifications: {', '.join(cert_names)}")
        else:
            text_parts.append(f"Certifications: {', '.join([str(c) for c in certifications if isinstance(c, str)])}")
    
    # Languages
    languages = record.get("languages", [])
    if languages:
        lang_names = [l.get("name") for l in languages if isinstance(l, dict) and l.get("name")]
        if lang_names:
            text_parts.append(f"Languages: {', '.join(lang_names)}")
        else:
            text_parts.append(f"Languages: {', '.join([str(l) for l in languages if isinstance(l, str)])}")
    
    # Combine all text parts
    text_content = " | ".join(text_parts)
    
    # Build metadata for vector DB payload
    metadata = {
        "id": record.get("id"),
        "full_name": full_name,
        "headline": headline,
        "location": location_full,
        "linkedin_url": record.get("linkedin_url"),
        "active_experience_title": active_experience_title,
        "active_experience_company_id": active_experience_company_id,
        "location_city": record.get("location_city"),
        "location_state": record.get("location_state"),
        "location_country": record.get("location_country"),
        "is_working": record.get("is_working"),
        "connections_count": record.get("connections_count"),
        "followers_count": record.get("followers_count"),
        # Store the entire original metadata record for traceability/auditing
        # "full_metadata": record.copy() if hasattr(record, 'copy') else dict(record),
    }


    
    # Add skills to metadata
    if all_skills:
        metadata["skills"] = all_skills
    
    # Add company info from active experience
    if experience:
        active_exp = next((e for e in experience if e.get("active_experience") == 1), None)
        if active_exp:
            metadata["company_name"] = active_exp.get("company_name")
            metadata["company_industry"] = active_exp.get("company_industry")
            metadata["company_type"] = active_exp.get("company_type")
    
    formatted = {
        "id": record.get("id"),
        "text": text_content,
        "metadata": metadata
    }
    
    return formatted


async def generate_embeddings(texts: List[str]) -> List[List[float]]:
    """
    Generate embeddings using OpenAI embedding model (text-embedding-3-small), with batching support.
    
    Args:
        texts: List of texts to generate embeddings for
    
    Returns:
        List of embedding vectors corresponding to each input text
    """
    # OpenAI text-embedding-3-small produces vectors of size 1536
    EMBED_DIM = 1536
    BATCH_SIZE = 32  # You can adjust this as needed

    if not texts:
        return [[0.0] * EMBED_DIM for _ in texts]

    results = []
    loop = asyncio.get_event_loop()
    try:
        for i in range(0, len(texts), BATCH_SIZE):
            batch = texts[i:i + BATCH_SIZE]
            
            # Apply rate limiting for embedding API calls
            if _embedding_rate_limiter:
                async with _embedding_rate_limiter:
                    pass
            
            # Run synchronous OpenAI call in executor to avoid blocking
            # Use a closure to capture the batch value correctly
            def create_embedding_request(batch_texts=batch):
                return _openai_client.embeddings.create(
                    model=OPENAI_EMBEDDING_MODEL,
                    input=batch_texts
                )
            
            response = await loop.run_in_executor(None, create_embedding_request)
            # Defensive: sort resulting embeddings as OpenAI guarantees correct order
            batch_embeddings = [embedding.embedding for embedding in response.data]
            results.extend(batch_embeddings)
        return results
    except Exception as e:
        log.error(f"Error generating embeddings in batch: {e}")
        raise


async def store_in_vector_db(records: List[Dict[str, Any]], embeddings: List[List[float]]):
    """
    Store formatted records and embeddings in Qdrant vector database.
    
    Args:
        records: List of formatted records
        embeddings: List of embedding vectors corresponding to records
    """
    if not records or not embeddings:
        log.warning("No records or embeddings to store")
        return
    
    loop = asyncio.get_event_loop()
    
    # Validate embedding dimensions first
    if not embeddings or len(embeddings) == 0:
        log.warning("No embeddings provided")
        return
    
    expected_dim = len(embeddings[0])
    if expected_dim == 0:
        log.error("Invalid embedding dimension: 0")
        return
    
    # Validate all embeddings have the same dimension
    for i, emb in enumerate(embeddings):
        if len(emb) != expected_dim:
            log.error(f"Embedding dimension mismatch at index {i}: expected {expected_dim}, got {len(emb)}")
            return
    
    # Ensure collection exists
    try:
        collections = await loop.run_in_executor(
            None,
            lambda: _qdrant_client.get_collections()
        )
        collection_names = [col.name for col in collections.collections]
        
        if QDRANT_COLLECTION not in collection_names:
            log.info(f"Creating collection {QDRANT_COLLECTION} with vector size {expected_dim}")
            await loop.run_in_executor(
                None,
                lambda: _qdrant_client.create_collection(
                    collection_name=QDRANT_COLLECTION,
                    vectors_config=VectorParams(
                        size=expected_dim,  # Dimension of embeddings
                        distance=Distance.COSINE
                    )
                )
            )
    except Exception as e:
        log.error(f"Error checking/creating collection: {e}")
        raise
    
    # Prepare points for insertion
    points = []
    for i, (record, embedding) in enumerate(zip(records, embeddings)):
        # Ensure point ID is valid (Qdrant accepts int or str UUID)
        raw_id = record.get("id")
        if raw_id is None:
            point_id = i
        elif isinstance(raw_id, int):
            point_id = raw_id
        elif isinstance(raw_id, str):
            # Try to convert string ID to int if it's numeric, otherwise use as-is
            try:
                point_id = int(raw_id)
            except (ValueError, TypeError):
                # If not numeric, use string as-is (should be UUID format)
                point_id = str(raw_id)
        else:
            # Fallback to index if ID type is not supported
            log.warning(f"Invalid ID type {type(raw_id)} for record {i}, using index")
            point_id = i
        
        # Clean payload: Qdrant doesn't accept None values, complex objects, etc.
        metadata = record.get("metadata", {})
        cleaned_payload = {}
        for key, value in metadata.items():
            # Skip None values
            if value is None:
                continue
            
            # Skip the full_metadata field as it contains the entire record which may have
            # complex nested structures that Qdrant doesn't handle well
            if key == "full_metadata":
                continue
            
            # Convert complex objects to JSON strings if needed
            if isinstance(value, (dict, list)):
                # Qdrant accepts dict and list, but ensure they're JSON-serializable and not too nested
                try:
                    # Test serialization
                    json_str = json.dumps(value)
                    # Limit depth - Qdrant works best with flat or shallow structures
                    if isinstance(value, dict) and len(json_str) > 10000:  # Large nested dicts
                        log.debug(f"Skipping large nested field '{key}' (size: {len(json_str)})")
                        continue
                    cleaned_payload[key] = value
                except (TypeError, ValueError) as e:
                    # If not serializable, skip or convert to string representation
                    log.debug(f"Field '{key}' not JSON-serializable, skipping: {e}")
                    continue
            elif isinstance(value, (str, int, float, bool)):
                cleaned_payload[key] = value
            else:
                # Convert other types to string, but skip if too long
                str_value = str(value)
                if len(str_value) > 1000:  # Skip very long string representations
                    log.debug(f"Skipping long field '{key}' (length: {len(str_value)})")
                    continue
                cleaned_payload[key] = str_value
        
        # Validate embedding dimensions
        if not isinstance(embedding, list) or len(embedding) == 0:
            log.error(f"Invalid embedding for point {point_id}: expected list, got {type(embedding)}")
            continue
        
        points.append(
            PointStruct(
                id=point_id,
                vector=embedding,
                payload=cleaned_payload
            )
        )
    
    if not points:
        log.warning("No valid points to insert after validation")
        return
    
    log.debug(f"Prepared {len(points)} points for insertion (first point ID: {points[0].id if points else 'N/A'})")
    
    # Upsert points to Qdrant
    try:
        # Apply rate limiting for Qdrant upserts
        if _qdrant_rate_limiter:
            async with _qdrant_rate_limiter:
                pass
        
        # Use a closure to capture points correctly
        def upsert_points(points_to_insert=points):
            return _qdrant_client.upsert(
                collection_name=QDRANT_COLLECTION,
                points=points_to_insert
            )
        
        result = await loop.run_in_executor(None, upsert_points)
        log.info(f"Stored {len(points)} records in vector DB (operation ID: {result.operation_id if hasattr(result, 'operation_id') else 'N/A'})")
    except Exception as e:
        log.error(f"Error storing in vector DB: {e}")
        log.error(f"First point sample: ID={points[0].id if points else 'N/A'}, vector_len={len(points[0].vector) if points else 'N/A'}, payload_keys={list(points[0].payload.keys()) if points and points[0].payload else 'N/A'}")
        raise


async def process_json_batch_job(job: Job, ctx: PipelineContext):
    """
    Process a JSON batch job: retrieve batch, format, generate embeddings, store in vector DB.
    
    Args:
        job: Job with batch_id in payload
        ctx: Pipeline context with Redis client
    """
    batch_id = job.payload.get("batch_id")
    if not batch_id:
        raise ValueError("Missing 'batch_id' in job payload")
    
    # Apply rate limiting for batch processing
    if _batch_rate_limiter:
        async with _batch_rate_limiter:
            pass
    
    log.info(f"Processing batch: {batch_id}")
    
    # Retrieve batch from storage (Redis or local)
    batch_data = await ctx.redis_client.get(batch_id)
    if not batch_data:
        raise ValueError(f"Batch {batch_id} not found in storage")
    
    # Handle both string (from Redis) and already-parsed (from local storage) data
    if isinstance(batch_data, str):
        batch = json.loads(batch_data)
    else:
        batch = batch_data
    log.info(f"Retrieved batch {batch_id} with {len(batch)} records")
    
    # Format JSON records
    formatted_records = []
    texts_for_embedding = []
    
    for record in batch:
        formatted = format_json_data(record)
        formatted_records.append(formatted)
        texts_for_embedding.append(formatted.get("text", ""))

    # Store records in LMDBM database (serialize dicts to JSON bytes)
    record_pairs = {
        str(record.get("id", i)): json.dumps(record).encode('utf-8')
        for i, record in enumerate(batch)
    }
    lmdbm_batch_store(items=record_pairs)
    log.info(f"Formatted {len(formatted_records)} records")
    
    # Generate embeddings for all texts
    embeddings = []
    embeddings = await generate_embeddings(texts_for_embedding)
    
    # Store in vector DB
    await store_in_vector_db(formatted_records, embeddings)
    
    log.info(f"Completed processing batch {batch_id}")
    
    return {
        "status": "success",
        "batch_id": batch_id,
        "records_processed": len(formatted_records),
        "embeddings_generated": len(embeddings)
    }


async def execute_job(job: Job, ctx: PipelineContext):
    """Execute a job based on its type."""
    if job.job_type == JobType.PROCESS_JSON_BATCH:
        return await process_json_batch_job(job, ctx)
    else:
        raise ValueError(f"Unknown job type: {job.job_type}")


async def setup_context(session: aiohttp.ClientSession, use_local_storage: bool = False) -> PipelineContext:
    """Setup PipelineContext with Redis client or local storage."""
    global _redis_client, _qdrant_client, _openai_client
    global _embedding_rate_limiter, _batch_rate_limiter, _qdrant_rate_limiter
    
    # Initialize rate limiters
    _embedding_rate_limiter = RateLimiter(max_calls=EMBEDDING_RATE_LIMIT, time_window=EMBEDDING_RATE_WINDOW)
    _batch_rate_limiter = RateLimiter(max_calls=BATCH_PROCESSING_RATE_LIMIT, time_window=BATCH_PROCESSING_RATE_WINDOW)
    _qdrant_rate_limiter = RateLimiter(max_calls=QDRANT_UPSERT_RATE_LIMIT, time_window=QDRANT_UPSERT_RATE_WINDOW)
    log.info(f"Rate limiting: {EMBEDDING_RATE_LIMIT} embedding requests per {EMBEDDING_RATE_WINDOW}s, "
             f"{BATCH_PROCESSING_RATE_LIMIT} batches per {BATCH_PROCESSING_RATE_WINDOW}s, "
             f"{QDRANT_UPSERT_RATE_LIMIT} Qdrant upserts per {QDRANT_UPSERT_RATE_WINDOW}s")
    
    if use_local_storage:
        # Use local storage instead of Redis
        from data_ingestion.shared_queue import _local_storage_instance
        _redis_client = _local_storage_instance
        log.info("Using local storage instead of Redis")
    else:
        # Use Redis
        _redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=False)
        log.info(f"Using Redis at {REDIS_HOST}:{REDIS_PORT}")
    
    # Initialize Qdrant client
    _qdrant_client = QdrantClient(host=QDRANT_HOST, port=QDRANT_PORT)
    
    # Initialize OpenAI client
    if not OPENAI_API_KEY:
        raise ValueError("OPENAI_API_KEY environment variable is required")
    _openai_client = OpenAI(api_key=OPENAI_API_KEY)
    
    return PipelineContext(http_session=session, redis_client=_redis_client)


async def cleanup_resources():
    """Cleanup resources."""
    global _redis_client
    if _redis_client:
        await _redis_client.close()


async def worker_loop_local():
    """Local mode worker loop using shared queue instead of Kafka."""
    global _producer
    
    log.info("Running in LOCAL mode (using shared queue and local storage)")
    log.info(f"Connecting to Qdrant at {QDRANT_HOST}:{QDRANT_PORT}")
    
    _producer = None  # No Kafka producer in local mode
    
    async with aiohttp.ClientSession() as session:
        ctx = await setup_context(session, use_local_storage=True)
        
        try:
            while RUNNING:
                # Get job from shared queue
                job = await get_reformat_job(timeout=0.5)
                if job is None:
                    await asyncio.sleep(0.1)
                    continue
                
                # Only process PROCESS_JSON_BATCH jobs
                if job.job_type != JobType.PROCESS_JSON_BATCH:
                    log.debug(f"Skipping job type {job.job_type} - not handled by this worker")
                    continue
                
                # Execute job
                try:
                    result = await execute_job(job, ctx)
                    log.info(f"Job completed: {result}")
                except Exception as e:
                    log.exception(f"Job failed: {job}")
                    # In local mode, we can retry or skip
                    if job.attempt + 1 < MAX_RETRIES:
                        job.attempt += 1
                        from data_ingestion.shared_queue import put_reformat_job
                        await put_reformat_job(job)  # Retry
                    else:
                        log.error(f"Job {job.job_type} failed after {MAX_RETRIES} attempts")
        finally:
            await cleanup_resources()


async def worker_loop():
    """Main worker loop that continuously processes jobs from Kafka."""
    global _producer
    
    log.info(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
    log.info(f"Connecting to Redis at {REDIS_HOST}:{REDIS_PORT}")
    log.info(f"Connecting to Qdrant at {QDRANT_HOST}:{QDRANT_PORT}")
    
    _producer = None
    try:
        # Create producer for use in execute_job
        _producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            client_id="reformat-data-worker",
            api_version="auto"
        )
        await _producer.start()
        log.info("Kafka producer started successfully")
        
        await run_worker_loop(
            topic="crawl-jobs",
            group_id="reformat-data-workers",
            execute_job_fn=execute_job,
            context_setup_fn=setup_context,
            job_filter_fn=lambda job: job.job_type == JobType.PROCESS_JSON_BATCH,
            cleanup_resources=[cleanup_resources],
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
        use_local_mode: If True, use shared queue instead of Kafka
    """
    if use_local_mode:
        log.info("Starting in LOCAL mode (no Redis/Kafka required)")
        # wait_for_qdrant(QDRANT_HOST, QDRANT_PORT, timeout=30)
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
        
        log.info(f"Waiting for services: Kafka at {kafka_host}:{kafka_port}, Redis at {REDIS_HOST}:{REDIS_PORT}, Qdrant at {QDRANT_HOST}:{QDRANT_PORT}")
        wait_for_kafka(kafka_host, kafka_port, timeout=30)
        wait_for_redis(REDIS_HOST, REDIS_PORT, timeout=30)
        wait_for_qdrant(QDRANT_HOST, QDRANT_PORT, timeout=30)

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

