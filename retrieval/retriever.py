"""Retrieval logic for vector database queries."""

import os
import logging
import asyncio
import re
from typing import List, Dict, Any, Optional, Set
from collections import defaultdict

from qdrant_client import QdrantClient
from qdrant_client.models import Filter, FieldCondition, MatchValue, MatchText
from openai import OpenAI

log = logging.getLogger(__name__)

# Configuration from environment variables
QDRANT_HOST = os.getenv("QDRANT_HOST", "localhost")
QDRANT_PORT = int(os.getenv("QDRANT_PORT", "6333"))
QDRANT_COLLECTION = os.getenv("QDRANT_COLLECTION", "embeddings")
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")
OPENAI_EMBEDDING_MODEL = os.getenv("OPENAI_EMBEDDING_MODEL", "text-embedding-3-small")


class Retriever:
    """Handles retrieval from Qdrant vector database."""
    
    def __init__(self):
        """Initialize Qdrant and OpenAI clients."""
        self.qdrant_client = QdrantClient(host=QDRANT_HOST, port=QDRANT_PORT)
        if not OPENAI_API_KEY:
            raise ValueError("OPENAI_API_KEY environment variable is required")
        self.openai_client = OpenAI(api_key=OPENAI_API_KEY)
        self.collection_name = QDRANT_COLLECTION
        
    async def generate_embedding(self, text: str) -> List[float]:
        """
        Generate embedding for the given text using OpenAI.
        
        Args:
            text: Text to generate embedding for
            
        Returns:
            List of embedding values (1536 dimensions for text-embedding-3-small)
        """
        if not text:
            return [0.0] * 1536
        
        try:
            # Run synchronous OpenAI call in executor to avoid blocking
            loop = asyncio.get_event_loop()
            response = await loop.run_in_executor(
                None,
                lambda: self.openai_client.embeddings.create(
                    model=OPENAI_EMBEDDING_MODEL,
                    input=text
                )
            )
            return response.data[0].embedding
        except Exception as e:
            log.error(f"Error generating embedding: {e}")
            raise
    
    def _build_filter(self, filter_dict: Optional[Dict[str, Any]]) -> Optional[Filter]:
        """
        Build Qdrant Filter from dictionary.
        
        Args:
            filter_dict: Dictionary with filter conditions
            
        Returns:
            Qdrant Filter object or None
        """
        if not filter_dict:
            return None
        
        # Simple filter builder - supports exact match conditions
        # For more complex filters, extend this method
        conditions = []
        for key, value in filter_dict.items():
            conditions.append(
                FieldCondition(
                    key=key,
                    match=MatchValue(value=value)
                )
            )
        
        if conditions:
            return Filter(must=conditions)
        return None
    
    def _calculate_metadata_score(
        self,
        query: str,
        metadata: Dict[str, Any],
        field_weights: Optional[Dict[str, float]] = None
    ) -> float:
        """
        Calculate a relevance score based on metadata field matches.
        
        Args:
            query: Search query text
            metadata: Document metadata
            field_weights: Optional custom weights for metadata fields.
                          Default weights prioritize name/title fields over location.
                          Default: {
                              'full_name': 0.3,
                              'headline': 0.25,
                              'active_experience_title': 0.2,
                              'location_city': 0.1,
                              'location_state': 0.1,
                              'location_country': 0.05
                          }
        
        Returns:
            Score between 0.0 and 1.0
        """
        query_lower = query.lower()
        query_words = set(re.findall(r'\w+', query_lower))
        
        if not query_words:
            return 0.0
        
        # Default field weights (prioritize name/title fields over location)
        # Rationale:
        # - full_name (30%): Most important for person identification
        # - headline (25%): Professional summary, highly relevant
        # - active_experience_title (20%): Current role, important for job matching
        # - location fields (25% total): Less important but useful for filtering
        if field_weights is None:
            field_weights = {
                'full_name': 0.3,
                'headline': 0.25,
                'active_experience_title': 0.2,
                'location_city': 0.1,
                'location_state': 0.1,
                'location_country': 0.05,
            }
        
        search_fields = field_weights
        
        total_score = 0.0
        total_weight = 0.0
        
        for field, weight in search_fields.items():
            field_value = metadata.get(field, '')
            if not field_value:
                continue
            
            field_text = str(field_value).lower()
            field_words = set(re.findall(r'\w+', field_text))
            
            # Calculate word overlap
            if field_words:
                overlap = len(query_words & field_words) / len(query_words)
                # Bonus for exact phrase match
                if query_lower in field_text:
                    overlap = min(1.0, overlap + 0.3)
                
                total_score += overlap * weight
                total_weight += weight
        
        # Normalize score
        if total_weight > 0:
            return min(1.0, total_score / total_weight)
        return 0.0
    
    async def _search_metadata(
        self,
        query: str,
        limit: int,
        filter_dict: Optional[Dict[str, Any]] = None
    ) -> List[Dict[str, Any]]:
        """
        Search documents by matching query text in metadata fields.
        
        Args:
            query: Search query text
            limit: Maximum number of results
            filter_dict: Optional metadata filters
            
        Returns:
            List of search results with id, score, and metadata
        """
        try:
            loop = asyncio.get_event_loop()
            
            # Build filter for exact matches if provided
            qdrant_filter = self._build_filter(filter_dict)
            
            # Scroll through collection to search metadata
            # Note: This is less efficient but necessary for text matching
            # In production, consider using Qdrant's full-text search if available
            scroll_limit = min(limit * 10, 1000)  # Get more candidates for reranking
            
            scroll_result = await loop.run_in_executor(
                None,
                lambda: self.qdrant_client.scroll(
                    collection_name=self.collection_name,
                    scroll_filter=qdrant_filter,
                    limit=scroll_limit,
                    with_payload=True,
                    with_vectors=False
                )
            )
            
            # Score each document based on metadata match
            scored_results = []
            for point in scroll_result[0]:  # scroll_result is (points, next_page_offset)
                metadata = point.payload or {}
                metadata_score = self._calculate_metadata_score(query, metadata)
                
                if metadata_score > 0:
                    scored_results.append({
                        "id": str(point.id),
                        "score": metadata_score,
                        "metadata": metadata,
                        "source": "metadata"
                    })
            
            # Sort by metadata score and return top results
            scored_results.sort(key=lambda x: x["score"], reverse=True)
            return scored_results[:limit]
            
        except Exception as e:
            log.error(f"Error in metadata search: {e}")
            return []
    
    def _rerank_results(
        self,
        vector_results: List[Dict[str, Any]],
        metadata_results: List[Dict[str, Any]],
        limit: int,
        vector_weight: float = 0.6,
        metadata_weight: float = 0.4,
        boost_factor: float = 1.2
    ) -> List[Dict[str, Any]]:
        """
        Combine and rerank results from vector and metadata searches.
        
        Args:
            vector_results: Results from vector similarity search
            metadata_results: Results from metadata text search
            limit: Maximum number of results to return
            vector_weight: Weight for vector similarity score (default: 0.6 = 60%)
                          Rationale: Vector search captures semantic meaning better
            metadata_weight: Weight for metadata match score (default: 0.4 = 40%)
                           Rationale: Metadata search catches exact matches and keywords
            boost_factor: Multiplier for documents matching both methods (default: 1.2 = 20% boost)
                         Rationale: Documents found by both methods are more likely to be relevant
            
        Returns:
            Reranked and deduplicated results
            
        Note:
            Weights should sum to 1.0 for proper normalization. Default 60/40 split
            prioritizes semantic understanding (vector) while still valuing exact matches (metadata).
        """
        # Create a dictionary to combine scores by document ID
        combined_scores: Dict[str, Dict[str, Any]] = {}
        
        # Add vector search results
        for result in vector_results:
            doc_id = result["id"]
            combined_scores[doc_id] = {
                "id": doc_id,
                "vector_score": result["score"],
                "metadata_score": 0.0,
                "metadata": result["metadata"],
                "sources": ["vector"]
            }
        
        # Add metadata search results and combine scores
        for result in metadata_results:
            doc_id = result["id"]
            if doc_id in combined_scores:
                # Document found in both searches - combine scores
                combined_scores[doc_id]["metadata_score"] = result["score"]
                combined_scores[doc_id]["sources"].append("metadata")
            else:
                # Document only in metadata search
                combined_scores[doc_id] = {
                    "id": doc_id,
                    "vector_score": 0.0,
                    "metadata_score": result["score"],
                    "metadata": result["metadata"],
                    "sources": ["metadata"]
                }
        
        # Calculate combined score
        reranked_results = []
        for doc_id, doc_data in combined_scores.items():
            # Normalize scores to [0, 1] range
            vector_score = max(0.0, min(1.0, doc_data["vector_score"]))
            metadata_score = max(0.0, min(1.0, doc_data["metadata_score"]))
            
            # Weighted combination
            combined_score = (vector_score * vector_weight) + (metadata_score * metadata_weight)
            
            # Boost score if found in both searches
            if len(doc_data["sources"]) > 1:
                combined_score *= boost_factor
                combined_score = min(1.0, combined_score)
            
            reranked_results.append({
                "id": doc_id,
                "score": combined_score,
                "metadata": doc_data["metadata"],
                "vector_score": vector_score,
                "metadata_score": metadata_score,
                "sources": doc_data["sources"]
            })
        
        # Sort by combined score
        reranked_results.sort(key=lambda x: x["score"], reverse=True)
        
        return reranked_results[:limit]
    
    async def search(
        self,
        query: str,
        limit: int = 10,
        score_threshold: Optional[float] = None,
        filter_dict: Optional[Dict[str, Any]] = None,
        use_metadata_search: bool = True,
        rerank: bool = True
    ) -> List[Dict[str, Any]]:
        """
        Search for similar documents using vector similarity and metadata matching.
        
        Args:
            query: Search query text
            limit: Maximum number of results
            score_threshold: Minimum similarity score threshold (applied to vector search)
            filter_dict: Optional metadata filters
            use_metadata_search: Whether to also search metadata fields (default: True)
            rerank: Whether to combine and rerank results (default: True)
            
        Returns:
            List of search results with id, score, and metadata
        """
        # Perform vector similarity search
        query_embedding = await self.generate_embedding(query)
        qdrant_filter = self._build_filter(filter_dict)
        
        try:
            loop = asyncio.get_event_loop()
            vector_results_raw = await loop.run_in_executor(
                None,
                lambda: self.qdrant_client.search(
                    collection_name=self.collection_name,
                    query_vector=query_embedding,
                    limit=limit * 2 if use_metadata_search and rerank else limit,  # Get more for reranking
                    score_threshold=score_threshold,
                    query_filter=qdrant_filter
                )
            )
            
            # Format vector search results
            vector_results = []
            for result in vector_results_raw:
                vector_results.append({
                    "id": str(result.id),
                    "score": result.score,
                    "metadata": result.payload or {},
                    "source": "vector"
                })
        except Exception as e:
            log.error(f"Error in vector search: {e}")
            vector_results = []
        
        # If not using metadata search or reranking, return vector results
        if not use_metadata_search or not rerank:
            return vector_results[:limit]
        
        # Perform metadata-based search
        metadata_results = await self._search_metadata(query, limit * 2, filter_dict)
        
        # Combine and rerank results
        if vector_results or metadata_results:
            reranked_results = self._rerank_results(
                vector_results,
                metadata_results,
                limit
            )
            
            # Apply score threshold to final results if specified
            if score_threshold is not None:
                reranked_results = [
                    r for r in reranked_results
                    if r["score"] >= score_threshold
                ]
            
            return reranked_results
        
        return []
    
    def check_health(self) -> Dict[str, bool]:
        """
        Check health of Qdrant connection and collection.
        
        Returns:
            Dictionary with health status information
        """
        try:
            # Check if Qdrant is accessible
            collections = self.qdrant_client.get_collections()
            collection_names = [col.name for col in collections.collections]
            
            return {
                "qdrant_connected": True,
                "collection_exists": self.collection_name in collection_names
            }
        except Exception as e:
            log.error(f"Health check failed: {e}")
            return {
                "qdrant_connected": False,
                "collection_exists": False
            }

