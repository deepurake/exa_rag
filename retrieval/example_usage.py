"""Example usage of the retrieval service API."""

import requests
import json

# Base URL for the retrieval service
BASE_URL = "http://localhost:8000"


def health_check():
    """Check if the service is healthy."""
    response = requests.get(f"{BASE_URL}/health")
    print("Health Check:")
    print(json.dumps(response.json(), indent=2))
    print()


def search_example():
    """Example search query."""
    search_request = {
        "query": "software engineer with Python experience",
        "limit": 5,
        "score_threshold": 0.5  # Optional: minimum similarity score
    }
    
    response = requests.post(
        f"{BASE_URL}/search",
        json=search_request
    )
    
    print("Search Results:")
    print(json.dumps(response.json(), indent=2))
    print()


def search_with_filter():
    """Example search with metadata filter."""
    search_request = {
        "query": "data scientist",
        "limit": 10,
        "filter": {
            "location_country": "United States"  # Filter by country
        }
    }
    
    response = requests.post(
        f"{BASE_URL}/search",
        json=search_request
    )
    
    print("Filtered Search Results:")
    print(json.dumps(response.json(), indent=2))
    print()


if __name__ == "__main__":
    print("Retrieval Service API Examples\n")
    print("=" * 50)
    
    # Check health
    try:
        health_check()
    except requests.exceptions.ConnectionError:
        print("Error: Could not connect to the retrieval service.")
        print("Make sure the service is running on http://localhost:8000")
        exit(1)
    
    # Example searches
    search_example()
    search_with_filter()

