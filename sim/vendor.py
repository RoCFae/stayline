"""A fake vendor: an async call with realistic latency that fails on schedule, in virtual time."""

import asyncio
import math
import random
from collections.abc import Sequence
from dataclasses import dataclass

from sim.faults import Brownout, Fault, Outage
from sim.scenario import Context

__all__ = ["FakeVendor", "Latency", "VendorError", "VendorOverloaded"]

_Z99 = 2.3263478740408408
"""How many standard deviations the 99th percentile of a normal distribution is above its median."""


class VendorError(ConnectionError):
    """The vendor answered with an error, such as an HTTP 503.

    A ``ConnectionError``, so stayline's default ``retry_on`` treats it as transient.
    """


class VendorOverloaded(VendorError):
    """The vendor turned the call away at once: it was already handling all it can."""


@dataclass(frozen=True)
class Latency:
    """A log-normal latency distribution: most calls near the median, with a long slow tail.

    Attributes:
        median: Seconds half the calls stay under.
        p99: Seconds 99% of the calls stay under. Equal to ``median`` for a constant latency.
    """

    median: float
    p99: float

    def __post_init__(self) -> None:
        if not (math.isfinite(self.p99) and 0 < self.median <= self.p99):
            raise ValueError(
                f"latency needs 0 < median <= p99, got median={self.median!r}, p99={self.p99!r}"
            )

    def sample(self, rng: random.Random) -> float:
        """Draw one latency, in seconds."""
        return rng.lognormvariate(math.log(self.median), math.log(self.p99 / self.median) / _Z99)


class FakeVendor:
    """A vendor to call, with a latency distribution, an error rate, a capacity and faults.

    Every call is counted as ``vendor.<name>.calls`` and ends as exactly one of:

    - ``ok``: it returned after its latency.
    - ``error``: it raised :class:`VendorError` after its latency.
    - ``refused``: a refusing outage; ``ConnectionRefusedError`` at once.
    - ``overloaded``: past ``max_concurrent`` calls in flight; :class:`VendorOverloaded` at once.
    - ``abandoned``: the caller cancelled it, for example because its timeout fired.

    Latencies, errors and brownout victims come from separate random streams, each drawn once per
    call whatever happens to it, so changing the faults leaves the other numbers as they were.

    Args:
        context: The arm it runs in: its clock, recorder and random streams.
        name: Names the vendor in counters and random streams.
        latency: How long a healthy call takes.
        error_rate: The share of calls that fail even when nothing is wrong.
        faults: The fault schedule. Overlapping brownouts multiply; an outage wins over them.
        max_concurrent: Calls it can handle at once, or ``None`` for no limit. A hanging call
            occupies the vendor until its caller gives up.

    Raises:
        ValueError: If ``error_rate`` is not between 0 and 1 or ``max_concurrent`` is below 1.
    """

    def __init__(
        self,
        context: Context,
        name: str,
        *,
        latency: Latency,
        error_rate: float = 0.0,
        faults: Sequence[Fault] = (),
        max_concurrent: int | None = None,
    ) -> None:
        if not 0 <= error_rate <= 1:
            raise ValueError(f"error_rate must be between 0 and 1, got {error_rate!r}")
        if max_concurrent is not None and max_concurrent < 1:
            raise ValueError(f"max_concurrent must be at least 1, got {max_concurrent!r}")
        self.name = name
        self.latency = latency
        self.error_rate = error_rate
        self.faults = tuple(faults)
        self.max_concurrent = max_concurrent
        self.in_flight = 0
        self._context = context
        self._latencies = context.rng(f"vendor.{name}.latency")
        self._errors = context.rng(f"vendor.{name}.errors")
        self._victims = context.rng(f"vendor.{name}.brownout")

    async def call(self) -> str:
        """Call the vendor once.

        Returns:
            The vendor's name, so a caller with several vendors can tell who answered.

        Raises:
            VendorError: If the vendor answered with an error, or is overloaded.
            ConnectionRefusedError: During an outage that refuses connections.
        """
        latency = self.latency.sample(self._latencies)
        fails = self._errors.random() < self.error_rate
        victim = self._victims.random()
        now = self._context.clock.monotonic()
        self._count("calls")

        outages = [f for f in self.faults if isinstance(f, Outage) and f.covers(now)]
        if any(outage.mode == "refuse" for outage in outages):
            self._count("refused")
            raise ConnectionRefusedError(f"{self.name} refused the connection")
        if self.max_concurrent is not None and self.in_flight >= self.max_concurrent:
            self._count("overloaded")
            raise VendorOverloaded(f"{self.name} is handling {self.in_flight} calls already")

        for fault in self.faults:
            if isinstance(fault, Brownout) and fault.covers(now):
                latency *= fault.factor if victim < fault.affected_fraction else 1.0
        self.in_flight += 1
        try:
            if outages:
                await asyncio.Event().wait()  # no answer, ever
            await self._context.clock.sleep(latency)
        except asyncio.CancelledError:
            self._count("abandoned")
            raise
        finally:
            self.in_flight -= 1
        if fails:
            self._count("error")
            raise VendorError(f"{self.name} answered with an error")
        self._count("ok")
        return self.name

    def _count(self, outcome: str) -> None:
        self._context.recorder.count(f"vendor.{self.name}.{outcome}")
