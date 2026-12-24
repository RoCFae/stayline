"""Collect a scenario arm's numbers, bucketed by virtual second for time-series charts."""

import math
from dataclasses import dataclass

from stayline.core.clock import Clock
from stayline.telemetry.events import Event

__all__ = ["Recorder", "Summary", "percentile"]


def percentile(values: list[float], q: float) -> float:
    """Return the nearest-rank ``q`` quantile (0 < q <= 1) of ``values``, or 0 if empty.

    Example:
        >>> percentile([1.0, 2.0, 3.0, 4.0], 0.5)
        2.0
        >>> percentile([1.0, 2.0, 3.0, 4.0], 0.99)
        4.0
    """
    if not values:
        return 0.0
    ordered = sorted(values)
    return ordered[max(0, math.ceil(q * len(ordered)) - 1)]


@dataclass(frozen=True)
class Summary:
    """The distribution of one observed quantity.

    Attributes:
        count: How many values were observed.
        mean: Their mean, or 0 if none.
        p50: Their median (nearest rank).
        p90: Their 90th percentile.
        p99: Their 99th percentile.
        max: The largest, or 0 if none.
    """

    count: int
    mean: float
    p50: float
    p90: float
    p99: float
    max: float

    @classmethod
    def of(cls, values: list[float]) -> "Summary":
        """Summarize ``values``."""
        return cls(
            count=len(values),
            mean=math.fsum(values) / len(values) if values else 0.0,
            p50=percentile(values, 0.5),
            p90=percentile(values, 0.9),
            p99=percentile(values, 0.99),
            max=max(values, default=0.0),
        )


class Recorder:
    """Count events, observe values and track levels over an arm's run, per virtual second.

    Second ``n`` of a series covers ``[n, n + 1)`` seconds after the recorder was created.

    Example:
        >>> from stayline.core import FakeClock
        >>> clock = FakeClock()
        >>> recorder = Recorder(clock)
        >>> recorder.count("requests")
        >>> recorder.observe("latency", 0.2)
        >>> recorder.counters()
        {'requests': 1}

    Args:
        clock: The arm's clock; it decides which second each number falls in.
    """

    def __init__(self, clock: Clock) -> None:
        self.clock = clock
        self.start = clock.monotonic()
        self._counts: dict[str, dict[int, int]] = {}
        self._values: dict[str, list[tuple[int, float]]] = {}
        self._levels: dict[str, dict[int, float]] = {}
        self._last_second = 0

    def count(self, name: str, n: int = 1) -> None:
        """Add ``n`` to the counter ``name``."""
        buckets = self._counts.setdefault(name, {})
        second = self._second()
        buckets[second] = buckets.get(second, 0) + n

    def observe(self, name: str, value: float) -> None:
        """Record one value of ``name``, such as a request's latency."""
        self._values.setdefault(name, []).append((self._second(), value))

    def level(self, name: str, value: float) -> None:
        """Set the current level of ``name``, such as slots in use. It holds until set again."""
        self._levels.setdefault(name, {})[self._second()] = value

    def listener(self, event: Event) -> None:
        """Count each telemetry event as ``event.<EventType>``; pass it as a policy's listener."""
        self.count(f"event.{type(event).__name__}")

    def counters(self) -> dict[str, int]:
        """Return each counter's total, by name."""
        return {name: sum(buckets.values()) for name, buckets in sorted(self._counts.items())}

    def summaries(self) -> dict[str, Summary]:
        """Return the distribution of each observed quantity, by name."""
        return {
            name: Summary.of([value for _, value in values])
            for name, values in sorted(self._values.items())
        }

    def values(self, name: str) -> list[float]:
        """Return every value observed for ``name``, in order."""
        return [value for _, value in self._values.get(name, [])]

    def total(self, name: str) -> int:
        """Return the total of counter ``name`` (0 if never counted)."""
        return sum(self._counts.get(name, {}).values())

    def series(self) -> dict[str, object]:
        """Return the per-second time series, as plain data.

        Counters give one count per second, observations their p50 and p99 per second (0 for
        a second without values), and levels the level at the end of each second.
        """
        seconds = max(self._last_second, self._second()) + 1
        counts = {
            name: [buckets.get(s, 0) for s in range(seconds)]
            for name, buckets in sorted(self._counts.items())
        }
        observed: dict[str, dict[str, list[float]]] = {}
        for name, values in sorted(self._values.items()):
            per_second: list[list[float]] = [[] for _ in range(seconds)]
            for second, value in values:
                per_second[second].append(value)
            observed[name] = {
                "p50": [percentile(v, 0.5) for v in per_second],
                "p99": [percentile(v, 0.99) for v in per_second],
            }
        levels: dict[str, list[float]] = {}
        for name, changes in sorted(self._levels.items()):
            current, line = 0.0, []
            for s in range(seconds):
                current = changes.get(s, current)
                line.append(current)
            levels[name] = line
        return {"seconds": seconds, "counters": counts, "observations": observed, "levels": levels}

    def _second(self) -> int:
        second = max(0, math.floor(self.clock.monotonic() - self.start))
        self._last_second = max(self._last_second, second)
        return second
