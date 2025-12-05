"""FastAPI application for retrieval service."""

import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse

from retrieval.models import SearchRequest, SearchResponse, SearchResult, HealthResponse
from retrieval.retriever import Retriever

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

# Global retriever instance
retriever: Retriever = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage application lifespan - startup and shutdown."""
    global retriever
    # Startup
    log.info("Initializing retrieval service...")
    try:
        retriever = Retriever()
        log.info("Retrieval service initialized successfully")
    except Exception as e:
        log.error(f"Failed to initialize retrieval service: {e}")
        raise
    
    yield
    
    # Shutdown
    log.info("Shutting down retrieval service...")


# Create FastAPI app
app = FastAPI(
    title="Retrieval Service",
    description="FastAPI service for retrieving data from Qdrant vector database",
    version="1.0.0",
    lifespan=lifespan
)

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Configure as needed for production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health", response_model=HealthResponse)
async def health_check():
    """
    Health check endpoint.
    
    Returns:
        Health status of the service and Qdrant connection
    """
    if retriever is None:
        raise HTTPException(status_code=503, detail="Service not initialized")
    
    health_status = retriever.check_health()
    
    return HealthResponse(
        status="healthy" if health_status["qdrant_connected"] else "unhealthy",
        qdrant_connected=health_status["qdrant_connected"],
        collection_exists=health_status["collection_exists"]
    )


@app.post("/search", response_model=SearchResponse)
async def search(request: SearchRequest):
    """
    Search for similar documents in the vector database.
    
    Args:
        request: Search request with query, limit, and optional filters
        
    Returns:
        Search results with similarity scores and metadata
    """
    if retriever is None:
        raise HTTPException(status_code=503, detail="Service not initialized")
    
    try:
        results = await retriever.search(
            query=request.query,
            limit=request.limit,
            score_threshold=request.score_threshold,
            filter_dict=request.filter,
            use_metadata_search=request.use_metadata_search,
            rerank=request.rerank
        )
        
        # Convert dictionaries to SearchResult objects
        search_results = [
            SearchResult(
                id=result["id"],
                score=result["score"],
                metadata=result["metadata"]
            )
            for result in results
        ]
        
        return SearchResponse(
            results=search_results,
            query=request.query,
            total=len(search_results)
        )
    except Exception as e:
        log.error(f"Search error: {e}")
        raise HTTPException(status_code=500, detail=f"Search failed: {str(e)}")


@app.get("/", response_class=HTMLResponse)
async def root():
    """Root endpoint serving the search UI."""
    # Get the directory where this file is located
    current_dir = Path(__file__).parent
    html_file = current_dir / "templates" / "index.html"
    
    if html_file.exists():
        with open(html_file, "r", encoding="utf-8") as f:
            return HTMLResponse(content=f.read())
    else:
        # Fallback HTML if file not found
        fallback_html = """
        <!DOCTYPE html>
        <html>
        <head><title>Retrieval Service</title></head>
        <body>
            <h1>Retrieval Service</h1>
            <p>HTML template not found. Please check the templates directory.</p>
            <p>API endpoints:</p>
            <ul>
                <li><a href="/health">/health</a></li>
                <li><a href="/search">/search</a></li>
                <li><a href="/docs">/docs</a></li>
            </ul>
        </body>
        </html>
        """
        return HTMLResponse(content=fallback_html)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)

