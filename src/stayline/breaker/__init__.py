"""Circuit breaker with closed, open and half-open states over a sliding window."""

from stayline.breaker.breaker import CircuitBreaker
from stayline.telemetry.events import BreakerState

__all__ = ["BreakerState", "CircuitBreaker"]
