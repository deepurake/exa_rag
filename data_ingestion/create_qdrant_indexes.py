"""Create payload indexes on Qdrant collection metadata fields.

This script creates indexes on metadata fields to improve query performance
when filtering by these fields.
"""

import os
import logging
import sys
from qdrant_client import QdrantClient
try:
    from qdrant_client.models import PayloadSchemaType
except ImportError:
    try:
        from qdrant_client.http.models import PayloadSchemaType
    except ImportError:
        # Fallback: use string values directly
        class PayloadSchemaType:
            KEYWORD = "keyword"
            TEXT = "text"
            INTEGER = "integer"
            FLOAT = "float"
            BOOL = "bool"

# Add parent directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

# Configuration from environment variables
QDRANT_HOST = os.getenv("QDRANT_HOST", "localhost")
QDRANT_PORT = int(os.getenv("QDRANT_PORT", "6333"))
QDRANT_COLLECTION = os.getenv("QDRANT_COLLECTION", "embeddings")


def create_indexes():
    """Create payload indexes on specified metadata fields."""
    # Initialize Qdrant client
    client = QdrantClient(host=QDRANT_HOST, port=QDRANT_PORT)
    
    log.info(f"Connecting to Qdrant at {QDRANT_HOST}:{QDRANT_PORT}")
    log.info(f"Collection: {QDRANT_COLLECTION}")
    
    # Check if collection exists
    try:
        collections = client.get_collections()
        collection_names = [col.name for col in collections.collections]
        
        if QDRANT_COLLECTION not in collection_names:
            log.error(f"Collection '{QDRANT_COLLECTION}' does not exist!")
            log.info("Available collections:")
            for name in collection_names:
                log.info(f"  - {name}")
            return False
    except Exception as e:
        log.error(f"Error checking collections: {e}")
        return False
    
    # Define fields to index with their schema types
    # Using KEYWORD for string fields (good for exact matches and filtering)
    fields_to_index = [
        ("full_name", PayloadSchemaType.KEYWORD),
        ("headline", PayloadSchemaType.KEYWORD),
        ("active_experience_title", PayloadSchemaType.KEYWORD),
        ("location_city", PayloadSchemaType.KEYWORD),
        ("location_state", PayloadSchemaType.KEYWORD),
        ("location_country", PayloadSchemaType.KEYWORD),
    ]
    
    log.info(f"Creating indexes on {len(fields_to_index)} fields...")
    
    success_count = 0
    error_count = 0
    
    for field_name, field_schema in fields_to_index:
        try:
            # Check if index already exists (skip check if version mismatch)
            index_exists = False
            try:
                collection_info = client.get_collection(QDRANT_COLLECTION)
                if hasattr(collection_info, 'payload_schema') and collection_info.payload_schema:
                    existing_indexes = list(collection_info.payload_schema.keys())
                    index_exists = field_name in existing_indexes
            except Exception as e:
                # Version mismatch - try REST API as fallback
                try:
                    import httpx
                    response = httpx.get(f"http://{QDRANT_HOST}:{QDRANT_PORT}/collections/{QDRANT_COLLECTION}")
                    if response.status_code == 200:
                        data = response.json()
                        if 'result' in data and 'payload_schema' in data['result']:
                            payload_schema = data['result']['payload_schema']
                            if payload_schema:
                                existing_indexes = list(payload_schema.keys())
                                index_exists = field_name in existing_indexes
                except Exception:
                    # If we can't check, proceed anyway (index creation will fail if it exists)
                    log.debug(f"Could not check if index exists for '{field_name}', proceeding...")
            
            if index_exists:
                log.info(f"Index already exists for field '{field_name}', skipping...")
                success_count += 1
                continue
            
            # Create the index
            client.create_payload_index(
                collection_name=QDRANT_COLLECTION,
                field_name=field_name,
                field_schema=field_schema,
            )
            schema_str = field_schema.value if hasattr(field_schema, 'value') else str(field_schema)
            log.info(f"✓ Created index for field: {field_name} (type: {schema_str})")
            success_count += 1
            
        except Exception as e:
            log.error(f"✗ Failed to create index for field '{field_name}': {e}")
            error_count += 1
    
    log.info("=" * 60)
    log.info(f"Index creation completed:")
    log.info(f"  Success: {success_count}")
    log.info(f"  Errors: {error_count}")
    log.info(f"  Total: {len(fields_to_index)}")
    
    return error_count == 0


def list_existing_indexes():
    """List existing payload indexes in the collection."""
    client = QdrantClient(host=QDRANT_HOST, port=QDRANT_PORT)
    
    try:
        # Try to get collection info - may fail due to version mismatch
        collection_info = client.get_collection(QDRANT_COLLECTION)
        
        if hasattr(collection_info, 'payload_schema') and collection_info.payload_schema:
            log.info(f"Existing indexes in collection '{QDRANT_COLLECTION}':")
            for field_name, schema_info in collection_info.payload_schema.items():
                schema_type = schema_info.data_type if hasattr(schema_info, 'data_type') else 'unknown'
                log.info(f"  - {field_name}: {schema_type}")
        else:
            log.info(f"No existing indexes found in collection '{QDRANT_COLLECTION}'")
    except Exception as e:
        # Version mismatch - try alternative approach using REST API directly
        log.warning(f"Could not get collection info via client (version mismatch): {e}")
        log.info("Attempting to list indexes via REST API...")
        
        try:
            import httpx
            response = httpx.get(f"http://{QDRANT_HOST}:{QDRANT_PORT}/collections/{QDRANT_COLLECTION}")
            if response.status_code == 200:
                data = response.json()
                # Try to extract payload schema from response
                if 'result' in data and 'payload_schema' in data['result']:
                    payload_schema = data['result']['payload_schema']
                    if payload_schema:
                        log.info(f"Existing indexes in collection '{QDRANT_COLLECTION}':")
                        for field_name, schema_info in payload_schema.items():
                            if isinstance(schema_info, dict):
                                schema_type = schema_info.get('data_type', 'unknown')
                            else:
                                schema_type = str(schema_info)
                            log.info(f"  - {field_name}: {schema_type}")
                    else:
                        log.info(f"No existing indexes found in collection '{QDRANT_COLLECTION}'")
                else:
                    log.info("Could not extract payload schema from API response")
                    log.info("Note: Indexes may exist but cannot be listed due to version mismatch")
            else:
                log.error(f"Failed to get collection info: HTTP {response.status_code}")
        except Exception as e2:
            log.error(f"Could not list indexes via REST API: {e2}")
            log.info("Note: Indexes may exist but cannot be listed due to version mismatch")


def main():
    """Main entry point."""
    import argparse
    
    # Declare global variables first before using them
    global QDRANT_HOST, QDRANT_PORT, QDRANT_COLLECTION
    
    parser = argparse.ArgumentParser(description="Create payload indexes on Qdrant collection metadata fields")
    parser.add_argument(
        "--list",
        action="store_true",
        help="List existing indexes instead of creating new ones"
    )
    parser.add_argument(
        "--host",
        type=str,
        default=None,
        help=f"Qdrant host (default: {QDRANT_HOST})"
    )
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help=f"Qdrant port (default: {QDRANT_PORT})"
    )
    parser.add_argument(
        "--collection",
        type=str,
        default=None,
        help=f"Collection name (default: {QDRANT_COLLECTION})"
    )
    
    args = parser.parse_args()
    
    # Override with command line arguments if provided
    if args.host:
        QDRANT_HOST = args.host
    if args.port:
        QDRANT_PORT = args.port
    if args.collection:
        QDRANT_COLLECTION = args.collection
    
    if args.list:
        list_existing_indexes()
    else:
        success = create_indexes()
        sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()

