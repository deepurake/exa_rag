# Vector Database Retrieval System - Architecture Presentation

## Overview

A scalable, production-ready system for ingesting, processing, and retrieving structured data using vector embeddings and semantic search.

---

## 🏗️ System Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         DATA INGESTION LAYER                      │
├─────────────────────────────────────────────────────────────────┤
│                                                                   │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐  │
│  │  JSON Files  │─────▶│ Parse Files  │─────▶│ Reformat     │  │
│  │  (Input)     │      │   Worker     │      │   Worker     │  │
│  └──────────────┘      └──────────────┘      └──────────────┘  │
│         │                      │                      │          │
│         │                      ▼                      ▼          │
│         │              ┌──────────────┐      ┌──────────────┐  │
│         │              │   Kafka      │      │   Redis      │  │
│         │              │   Queue      │      │   Storage    │  │
│         │              └──────────────┘      └──────────────┘  │
│         │                                              │          │
│         └──────────────────────────────────────────────┘          │
│                            │                                      │
│                            ▼                                      │
│                    ┌──────────────┐                               │
│                    │   OpenAI     │                               │
│                    │  Embeddings  │                               │
│                    └──────────────┘                               │
│                            │                                      │
│                            ▼                                      │
└────────────────────────────┼──────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│                      VECTOR DATABASE LAYER                       │
├─────────────────────────────────────────────────────────────────┤
│                                                                   │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐  │
│  │   Qdrant     │◀─────│  Embeddings  │      │   Indexes    │  │
│  │  Vector DB   │      │  (1536 dim)  │      │  (Metadata)  │  │
│  └──────────────┘      └──────────────┘      └──────────────┘  │
│         │                                                         │
│         │                                                         │
└─────────┼─────────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────────────────────────┐
│                      RETRIEVAL SERVICE LAYER                     │
├─────────────────────────────────────────────────────────────────┤
│                                                                   │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐  │
│  │   FastAPI    │─────▶│  Retriever   │─────▶│   Reranking  │  │
│  │   Service    │      │   Engine     │      │   Algorithm  │  │
│  └──────────────┘      └──────────────┘      └──────────────┘  │
│         │                      │                      │          │
│         │                      ▼                      │          │
│         │              ┌──────────────┐              │          │
│         │              │   Vector     │              │          │
│         │              │   Search     │              │          │
│         │              └──────────────┘              │          │
│         │                      │                      │          │
│         │                      ▼                      │          │
│         │              ┌──────────────┐              │          │
│         │              │  Metadata    │              │          │
│         │              │   Search     │              │          │
│         │              └──────────────┘              │          │
│         │                      │                      │          │
│         └──────────────────────┼──────────────────────┘          │
│                                ▼                                  │
│                        ┌──────────────┐                          │
│                        │  Combined    │                          │
│                        │   Results    │                          │
│                        └──────────────┘                          │
│                                │                                  │
│                                ▼                                  │
│                        ┌──────────────┐                          │
│                        │  Web UI /    │                          │
│                        │  REST API    │                          │
│                        └──────────────┘                          │
│                                                                   │
└─────────────────────────────────────────────────────────────────┘
```

---

## 📦 Core Components

### 1. **Data Ingestion Pipeline**

#### Parse Files Worker (`parse_files.py`)
- **Purpose**: Reads and processes JSON files in batches
- **Features**:
  - Batch processing (1000 records per batch)
  - Rate limiting (configurable batches/files per minute)
  - Local and Kafka modes
  - Resume capability (tracks processed lines)

#### Reformat Data Worker (`reformat_data.py`)
- **Purpose**: Transforms raw data into vector-ready format
- **Features**:
  - Data formatting and normalization
  - OpenAI embedding generation (batched)
  - Qdrant vector storage
  - Rate limiting for API calls
  - LMDBM local storage backup

### 2. **Vector Database (Qdrant)**

- **Collection**: `embeddings`
- **Vector Size**: 1536 dimensions (OpenAI text-embedding-3-small)
- **Distance Metric**: Cosine similarity
- **Indexes**: Payload indexes on metadata fields:
  - `full_name`
  - `headline`
  - `active_experience_title`
  - `location_city`
  - `location_state`
  - `location_country`

### 3. **Retrieval Service**

#### FastAPI Application (`retrieval/app.py`)
- **Endpoints**:
  - `GET /` - Web UI for search
  - `POST /search` - Search API
  - `GET /health` - Health check
  - `GET /docs` - API documentation

#### Retriever Engine (`retrieval/retriever.py`)
- **Dual Search Strategy**:
  1. **Vector Similarity Search**: Semantic understanding via embeddings
  2. **Metadata Text Search**: Keyword/exact matching in metadata fields

- **Reranking Algorithm**:
  - Weighted combination: 60% vector + 40% metadata
  - 20% boost for documents matching both methods
  - Score normalization and deduplication

---

## 🔄 Data Flow

### Ingestion Flow

```
1. JSON Files (Input)
   ↓
2. Parse Files Worker
   ├─ Reads files in batches (1000 records)
   ├─ Applies rate limiting
   └─ Creates batch jobs
   ↓
3. Batch Storage (Redis/Local)
   ↓
4. Reformat Worker
   ├─ Retrieves batches
   ├─ Formats data (extracts text, metadata)
   ├─ Generates embeddings (OpenAI API)
   └─ Stores in Qdrant
   ↓
5. Vector Database (Qdrant)
   ├─ Stores embeddings
   ├─ Stores metadata payload
   └─ Indexes metadata fields
```

### Retrieval Flow

```
1. User Query (Text)
   ↓
2. Query Processing
   ├─ Generate query embedding (OpenAI)
   └─ Extract query keywords
   ↓
3. Parallel Searches
   ├─ Vector Search (semantic similarity)
   └─ Metadata Search (text matching)
   ↓
4. Result Combination
   ├─ Merge by document ID
   ├─ Calculate combined scores
   └─ Apply boost for dual matches
   ↓
5. Reranking
   ├─ Weighted score: (vector × 0.6) + (metadata × 0.4)
   ├─ Boost factor: 1.2x for dual matches
   └─ Sort by final score
   ↓
6. Return Results
```

---

## 🎯 Key Features

### 1. **Hybrid Search**
- Combines semantic (vector) and keyword (metadata) search
- Best of both worlds: understanding + precision

### 2. **Intelligent Reranking**
- Weighted scoring system
- Boosts documents found by multiple methods
- Configurable weights

### 3. **Rate Limiting**
- Protects external APIs (OpenAI)
- Prevents system overload
- Configurable per component

### 4. **Scalability**
- Batch processing
- Async/await throughout
- Horizontal scaling support (Kafka)

### 5. **Resilience**
- Error handling and retries
- Health checks
- Graceful degradation

### 6. **Developer Experience**
- Web UI for quick testing
- RESTful API
- Comprehensive documentation
- Docker Compose setup

---

## 🛠️ Technology Stack

### Backend
- **Python 3.10+**
- **FastAPI** - Web framework
- **Qdrant** - Vector database
- **OpenAI API** - Embedding generation
- **Redis** - Batch storage
- **Kafka** - Message queue (optional)
- **LMDBM** - Local key-value store

### Infrastructure
- **Docker** - Containerization
- **Docker Compose** - Orchestration
- **Uvicorn** - ASGI server

### Libraries
- `qdrant-client` - Qdrant integration
- `openai` - Embedding API
- `aiokafka` - Async Kafka client
- `redis` - Redis client
- `pydantic` - Data validation
- `aiohttp` - Async HTTP client

---

## 📊 Performance Characteristics

### Rate Limits (Configurable)
- **Parse Worker**: 60 batches/min, 10 files/min
- **Reformat Worker**: 
  - 300 embedding requests/min
  - 30 batches/min
  - 60 Qdrant upserts/min

### Batch Sizes
- **Parse**: 1000 records per batch
- **Embedding**: 32 texts per API call
- **Storage**: Variable (based on batch size)

### Search Performance
- **Vector Search**: Sub-100ms (indexed)
- **Metadata Search**: Depends on collection size
- **Reranking**: In-memory, <10ms

---

## 🔐 Configuration

### Environment Variables

```bash
# Qdrant
QDRANT_HOST=localhost
QDRANT_PORT=6333
QDRANT_COLLECTION=embeddings

# OpenAI
OPENAI_API_KEY=your_key
OPENAI_EMBEDDING_MODEL=text-embedding-3-small

# Redis
REDIS_HOST=localhost
REDIS_PORT=6379

# Kafka (optional)
KAFKA_BOOTSTRAP_SERVERS=localhost:9092

# Rate Limits
PARSE_BATCH_RATE_LIMIT=60
REFORMAT_EMBEDDING_RATE_LIMIT=300
```

---

## 🚀 Deployment

### Local Development
```bash
# Start services
docker-compose -f docker-compose.yaml up -d

# Run workers
python data_ingestion/parse_files.py
python data_ingestion/reformat_data.py

# Start retrieval service
python retrieval/run_service.py
```

### Production
```bash
# Full stack with Docker Compose
docker-compose -f docker-compose_whole.yml up -d
```

---

## 📈 Future Enhancements

1. **Full-Text Search**: Integrate Elasticsearch for advanced text search
2. **Caching**: Add Redis caching for frequent queries
3. **Monitoring**: Add Prometheus metrics and Grafana dashboards
4. **A/B Testing**: Compare different reranking strategies
5. **Multi-Model Support**: Support multiple embedding models
6. **Query Expansion**: Improve query understanding with LLMs

---

## 🎓 Key Design Decisions

### Why Hybrid Search?
- **Vector search** excels at semantic understanding
- **Metadata search** catches exact matches and keywords
- **Combined** provides best recall and precision

### Why Rate Limiting?
- Protects against API quota exhaustion
- Prevents system overload
- Ensures fair resource usage

### Why Batch Processing?
- Efficient API usage (OpenAI batching)
- Better throughput
- Easier error recovery

### Why Qdrant?
- High performance vector search
- Built-in payload filtering
- Production-ready and scalable

---

## 📝 Summary

This architecture provides:
- ✅ **Scalable** data ingestion pipeline
- ✅ **Efficient** vector storage and retrieval
- ✅ **Intelligent** hybrid search with reranking
- ✅ **Production-ready** with rate limiting and error handling
- ✅ **Developer-friendly** with web UI and comprehensive API

**Perfect for**: Professional profile search, document retrieval, semantic search applications

---

## Questions?

For more details, see:
- `retrieval/README.md` - API documentation
- `data_ingestion/` - Worker implementations
- `docker-compose_whole.yml` - Infrastructure setup

