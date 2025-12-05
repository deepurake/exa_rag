"""Pydantic models for the retrieval API."""

from typing import List, Optional, Dict, Any
from pydantic import BaseModel, Field


class SearchRequest(BaseModel):
    """Request model for search queries."""
    query: str = Field(..., description="Search query text")
    limit: int = Field(default=10, ge=1, le=100, description="Maximum number of results to return")
    score_threshold: Optional[float] = Field(default=None, ge=0.0, le=1.0, description="Minimum similarity score threshold")
    filter: Optional[Dict[str, Any]] = Field(default=None, description="Optional metadata filters for Qdrant")
    use_metadata_search: bool = Field(default=True, description="Whether to also search metadata fields and combine results")
    rerank: bool = Field(default=True, description="Whether to combine and rerank results from vector and metadata searches")


class SearchResult(BaseModel):
    """Individual search result."""
    id: str = Field(..., description="Document ID")
    score: float = Field(..., description="Similarity score")
    metadata: Dict[str, Any] = Field(..., description="Document metadata")


class SearchResponse(BaseModel):
    """Response model for search queries."""
    results: List[SearchResult] = Field(..., description="List of search results")
    query: str = Field(..., description="The original query")
    total: int = Field(..., description="Total number of results returned")


class HealthResponse(BaseModel):
    """Health check response."""
    status: str = Field(..., description="Service status")
    qdrant_connected: bool = Field(..., description="Whether Qdrant is connected")
    collection_exists: bool = Field(..., description="Whether the collection exists")

