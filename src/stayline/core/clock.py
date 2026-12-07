"""The injectable clock.

Everything time-dependent in stayline (timeouts, backoff, breaker windows, leases, watchdogs)
reads time and sleeps through a :class:`Clock`. Production code uses :class:`RealClock`. Tests
and the simulator use :class:`FakeClock`, which only moves when told to, so timing logic is
deterministic and a simulated minute runs in milliseconds.
"""

import asyncio
import heapq
import itertools
import time
from typing import Protocol

from stayline.core.errors import FakeClockNotIdle

__all__ = ["Clock", "FakeClock", "RealClock"]


class Clock(Protocol):
    """Source of time and sleeping for everything time-dependent in stayline.

    ``monotonic()`` is the scale for durations, deadlines and windows. ``now()`` is wall time
    in epoch seconds and is informational only: never compare wall clocks across machines to
    decide expiry.
    """

    def monotonic(self) -> float:
        """Return a monotonic time in seconds. Only differences between readings matter."""
        ...

    def now(self) -> float:
        """Return the wall-clock time in seconds since the Unix epoch."""
        ...

    async def sleep(self, seconds: float) -> None:
        """Suspend the calling task for ``seconds`` on this clock's time scale."""
        ...


class RealClock:
    """The system clock. This is the default clock everywhere in stayline.

    Example:
        >>> clock = RealClock()
        >>> clock.monotonic() <= clock.monotonic()
        True

    All ``RealClock`` instances read the same system clock, so they compare equal.
    """

    def __eq__(self, other: object) -> bool:
        return isinstance(other, RealClock)

    def __hash__(self) -> int:
        return hash(RealClock)

    def monotonic(self) -> float:
        """Return :func:`time.monotonic`."""
        return time.monotonic()

    def now(self) -> float:
        """Return :func:`time.time`."""
        return time.time()

    async def sleep(self, seconds: float) -> None:
        """Sleep with :func:`asyncio.sleep`."""
        await asyncio.sleep(seconds)


class FakeClock:
    """A manually driven clock for deterministic tests and simulations.

    Time only moves when :meth:`advance` or :meth:`run_until_idle` is awaited. ``sleep()``
    registers a waiter and suspends without moving time. ``monotonic()`` and ``now()`` move
    together.

    When time advances past several sleepers, they wake one at a time in deadline order (ties
    in the order they started sleeping). Before each wake-up, time is set to exactly that
    sleeper's deadline, so a woken task reads its own deadline from ``monotonic()``. After each
    wake-up the clock yields to the event loop a few times so woken tasks can run and register
    their next sleep, which is honoured if it falls inside the span being advanced.

    The fake clock only controls time-based waiting. Work that waits on real I/O or threads is
    not driven by it. Drive the clock from a single task.

    Example:
        >>> async def demo() -> float:
        ...     clock = FakeClock()
        ...     task = asyncio.create_task(clock.sleep(30))
        ...     await clock.advance(30)  # returns at once; the sleeper is now done
        ...     await task
        ...     return clock.monotonic()
        >>> asyncio.run(demo())
        30.0

    Args:
        start: Initial value of ``monotonic()``.
        wall_start: Initial value of ``now()``, in epoch seconds. Defaults to
            2026-01-01T00:00:00Z so wall times in tests look realistic.
        settle_steps: How many times to yield to the event loop after each wake-up.
    """

    def __init__(
        self,
        start: float = 0.0,
        *,
        wall_start: float = 1_767_225_600.0,
        settle_steps: int = 20,
    ) -> None:
        if settle_steps < 1:
            raise ValueError("settle_steps must be at least 1")
        self._now = start
        self._wall_offset = wall_start - start
        self._settle_steps = settle_steps
        self._sleepers: list[tuple[float, int, asyncio.Future[None]]] = []
        self._seq = itertools.count()

    def monotonic(self) -> float:
        """Return the current fake monotonic time."""
        return self._now

    def now(self) -> float:
        """Return the current fake wall time, which moves together with ``monotonic()``."""
        return self._now + self._wall_offset

    @property
    def pending_sleepers(self) -> int:
        """Number of tasks currently suspended in :meth:`sleep`."""
        return sum(1 for _, _, fut in self._sleepers if not fut.done())

    async def sleep(self, seconds: float) -> None:
        """Suspend until the clock is advanced to ``monotonic() + seconds``.

        A zero or negative duration does not register a waiter. It only yields to the event
        loop once, like ``asyncio.sleep(0)``.
        """
        if seconds <= 0:
            await asyncio.sleep(0)
            return
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        heapq.heappush(self._sleepers, (self._now + seconds, next(self._seq), future))
        # If the task is cancelled the future is cancelled too; it is dropped lazily.
        await future

    async def advance(self, seconds: float) -> None:
        """Move time forward by ``seconds``, waking every sleeper that comes due on the way.

        Raises:
            ValueError: If ``seconds`` is negative.
        """
        if seconds < 0:
            raise ValueError(f"cannot advance by a negative duration: {seconds}")
        target = self._now + seconds
        await self._settle()
        while (deadline := self._next_deadline()) is not None and deadline <= target:
            _, _, future = heapq.heappop(self._sleepers)
            self._now = max(self._now, deadline)
            future.set_result(None)
            await self._settle()
        self._now = max(self._now, target)

    async def run_until_idle(self, *, max_steps: int = 10_000) -> None:
        """Advance from one pending wake-up to the next until no sleepers remain.

        Args:
            max_steps: Upper bound on wake-ups, so code that sleeps in a loop forever fails
                the test instead of hanging it.

        Raises:
            FakeClockNotIdle: If sleepers remain after ``max_steps`` wake-ups.
        """
        await self._settle()
        for _ in range(max_steps):
            deadline = self._next_deadline()
            if deadline is None:
                return
            await self.advance(max(0.0, deadline - self._now))
        if self._next_deadline() is not None:
            raise FakeClockNotIdle(
                f"still {self.pending_sleepers} sleeper(s) pending after {max_steps} steps"
            )

    def _next_deadline(self) -> float | None:
        """Return the earliest live sleeper's deadline, dropping cancelled waiters."""
        while self._sleepers and self._sleepers[0][2].done():
            heapq.heappop(self._sleepers)
        return self._sleepers[0][0] if self._sleepers else None

    async def _settle(self) -> None:
        for _ in range(self._settle_steps):
            await asyncio.sleep(0)
