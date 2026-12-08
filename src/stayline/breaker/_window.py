"""A time-based sliding window of call outcomes, used by the circuit breaker.

The window is split into equal time buckets. Each bucket counts the calls and failures recorded
during its slice of time, and is reused once it falls out of the window. An outcome therefore
stops counting between ``seconds - seconds / buckets`` and ``seconds`` after it was recorded,
which keeps memory constant however many calls go through.

Time is passed in by the caller (the breaker reads it from its clock), so the window itself has
no clock and is deterministic.
"""

import math
from dataclasses import dataclass

__all__ = ["SlidingWindow", "WindowCounts"]


@dataclass(frozen=True, slots=True)
class WindowCounts:
    """Calls and failures recorded in the window.

    Attributes:
        calls: Every counted outcome, successes and failures.
        failures: The outcomes that were failures.
    """

    calls: int
    failures: int

    @property
    def failure_rate(self) -> float:
        """Failures divided by calls, or 0.0 when there were no calls."""
        return self.failures / self.calls if self.calls else 0.0


class SlidingWindow:
    """Count call outcomes over the last ``seconds``, in ``buckets`` time buckets.

    Args:
        seconds: Length of the window. Must be positive and finite.
        buckets: Number of buckets the window is split into. More buckets expire outcomes
            closer to the exact window length.

    Raises:
        ValueError: If a parameter is out of range.
    """

    def __init__(self, seconds: float, *, buckets: int = 10) -> None:
        if not (math.isfinite(seconds) and seconds > 0):
            raise ValueError(f"seconds must be a positive finite number, got {seconds!r}")
        if buckets < 1:
            raise ValueError(f"buckets must be at least 1, got {buckets!r}")
        self.seconds = seconds
        self._bucket_length = seconds / buckets
        self._ids = [-1] * buckets
        self._calls = [0] * buckets
        self._failures = [0] * buckets

    def record_success(self, now: float) -> None:
        """Count a successful call at time ``now``."""
        self._record(now, failed=False)

    def record_failure(self, now: float) -> None:
        """Count a failed call at time ``now``."""
        self._record(now, failed=True)

    def counts(self, now: float) -> WindowCounts:
        """Return the calls and failures that are still inside the window at ``now``."""
        current = self._bucket_id(now)
        calls = failures = 0
        for position, bucket_id in enumerate(self._ids):
            if 0 <= current - bucket_id < len(self._ids):
                calls += self._calls[position]
                failures += self._failures[position]
        return WindowCounts(calls=calls, failures=failures)

    def clear(self) -> None:
        """Forget every recorded outcome."""
        self._ids = [-1] * len(self._ids)
        self._calls = [0] * len(self._ids)
        self._failures = [0] * len(self._ids)

    def _bucket_id(self, now: float) -> int:
        return math.floor(now / self._bucket_length)

    def _record(self, now: float, *, failed: bool) -> None:
        bucket_id = self._bucket_id(now)
        position = bucket_id % len(self._ids)
        if self._ids[position] != bucket_id:
            # The slot holds an expired bucket; start it over for this one.
            self._ids[position] = bucket_id
            self._calls[position] = 0
            self._failures[position] = 0
        self._calls[position] += 1
        if failed:
            self._failures[position] += 1
