# Retrieval Service

A FastAPI-based retrieval service for querying data from Qdrant vector database.

## Features

- **Semantic Search**: Search for similar documents using natural language queries
- **Vector Similarity**: Uses OpenAI embeddings for query understanding
- **Metadata Filtering**: Filter results by metadata fields
- **Health Monitoring**: Health check endpoint for service status
- **RESTful API**: Simple HTTP API for easy integration

## Setup

### Environment Variables

The service requires the following environment variables:

- `QDRANT_HOST`: Qdrant host (default: `localhost`)
- `QDRANT_PORT`: Qdrant port (default: `6333`)
- `QDRANT_COLLECTION`: Collection name (default: `embeddings`)
- `OPENAI_API_KEY`: OpenAI API key (required)
- `OPENAI_EMBEDDING_MODEL`: Embedding model (default: `text-embedding-3-small`)
- `PORT`: Service port (default: `8000`)
- `HOST`: Service host (default: `0.0.0.0`)

### Running Locally

```bash
# Install dependencies (if not already installed)
pip install -r requirements.txt

# Set environment variables
export OPENAI_API_KEY=your_api_key_here
export QDRANT_HOST=localhost
export QDRANT_PORT=6333

# Run the service
python retrieval/run_service.py
```

The service will be available at `http://localhost:8000`

### Running with Docker Compose

The service is included in `docker-compose_whole.yml`. To start it:

```bash
docker-compose -f docker-compose_whole.yml up retrieval-service
```

## API Endpoints

### Health Check

```bash
GET /health
```

Returns the health status of the service and Qdrant connection.

**Response:**
```json
{
  "status": "healthy",
  "qdrant_connected": true,
  "collection_exists": true
}
```

### Search

```bash
POST /search
```

Search for similar documents in the vector database.

**Request Body:**
```json
{
  "query": "software engineer with Python experience",
  "limit": 10,
  "score_threshold": 0.5,
  "filter": {
    "location_country": "United States"
  }
}
```

**Parameters:**
- `query` (required): Search query text
- `limit` (optional): Maximum number of results (default: 10, max: 100)
- `score_threshold` (optional): Minimum similarity score (0.0-1.0)
- `filter` (optional): Metadata filters (e.g., `{"location_country": "United States"}`)

**Response:**
```json
{
  "results": [
    {
      "id": "12345",
      "score": 0.85,
      "metadata": {
        "full_name": "John Doe",
        "headline": "Software Engineer",
        "location": "San Francisco, CA",
        ...
      }
    }
  ],
  "query": "software engineer with Python experience",
  "total": 1
}
```

### API Documentation

Interactive API documentation is available at:
- Swagger UI: `http://localhost:8000/docs`
- ReDoc: `http://localhost:8000/redoc`

## Example Usage

See `example_usage.py` for Python examples of using the API.

```python
import requests

# Health check
response = requests.get("http://localhost:8000/health")
print(response.json())

# Search
response = requests.post(
    "http://localhost:8000/search",
    json={
        "query": "data scientist",
        "limit": 5
    }
)
print(response.json())
```

## Architecture

- **FastAPI**: Web framework for the REST API
- **Qdrant**: Vector database for storing embeddings
- **OpenAI**: Embedding generation for queries
- **Pydantic**: Data validation and serialization

## Notes

- The service uses cosine similarity for vector search
- Embeddings are generated using OpenAI's `text-embedding-3-small` model (1536 dimensions)
- The service is stateless and can be horizontally scaled

