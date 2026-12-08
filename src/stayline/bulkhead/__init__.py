"""Concurrency limiter that bounds in-flight calls to a dependency."""

from stayline.bulkhead.bulkhead import Bulkhead

__all__ = ["Bulkhead"]
