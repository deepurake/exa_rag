"""Async rate limiter utility for controlling request rates."""

import asyncio
import time
import logging
from typing import Optional
from collections import deque

log = logging.getLogger(__name__)


class RateLimiter:
    """
    Async rate limiter using token bucket algorithm.
    
    Allows a certain number of operations per time window.
    """
    
    def __init__(self, max_calls: int, time_window: float = 60.0):
        """
        Initialize rate limiter.
        
        Args:
            max_calls: Maximum number of calls allowed in the time window
            time_window: Time window in seconds (default: 60 seconds = 1 minute)
        """
        self.max_calls = max_calls
        self.time_window = time_window
        self.calls = deque()
        self.lock = asyncio.Lock()
    
    async def acquire(self):
        """
        Acquire permission to make a call.
        
        This will wait if necessary to respect the rate limit.
        """
        async with self.lock:
            now = time.time()
            
            # Remove calls outside the time window
            while self.calls and self.calls[0] < now - self.time_window:
                self.calls.popleft()
            
            # If we're at the limit, wait until the oldest call expires
            if len(self.calls) >= self.max_calls:
                wait_time = self.calls[0] + self.time_window - now
                if wait_time > 0:
                    log.debug(f"Rate limit reached, waiting {wait_time:.2f}s")
                    await asyncio.sleep(wait_time)
                    # Re-check after waiting
                    now = time.time()
                    while self.calls and self.calls[0] < now - self.time_window:
                        self.calls.popleft()
            
            # Record this call
            self.calls.append(now)
    
    async def __aenter__(self):
        """Context manager entry."""
        await self.acquire()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        pass


class SimpleRateLimiter:
    """
    Simple rate limiter that enforces minimum delay between calls.
    
    Useful for simple cases where you just want to ensure minimum time
    between operations.
    """
    
    def __init__(self, min_delay: float):
        """
        Initialize simple rate limiter.
        
        Args:
            min_delay: Minimum delay in seconds between calls
        """
        self.min_delay = min_delay
        self.last_call_time: Optional[float] = None
        self.lock = asyncio.Lock()
    
    async def acquire(self):
        """Acquire permission to make a call."""
        async with self.lock:
            now = time.time()
            if self.last_call_time is not None:
                elapsed = now - self.last_call_time
                if elapsed < self.min_delay:
                    wait_time = self.min_delay - elapsed
                    log.debug(f"Rate limiting: waiting {wait_time:.2f}s")
                    await asyncio.sleep(wait_time)
                    now = time.time()
            
            self.last_call_time = now
    
    async def __aenter__(self):
        """Context manager entry."""
        await self.acquire()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        pass

