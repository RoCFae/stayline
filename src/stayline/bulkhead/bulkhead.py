"""Bulkhead: cap how many calls to one dependency run at the same time."""

import asyncio
import contextlib
import math
from collections import deque
from collections.abc import Awaitable, Callable
from typing import ParamSpec, TypeVar

from stayline.core._limit import run_with_limit
from stayline.core.clock import Clock, RealClock
from stayline.core.errors import BulkheadFull, ClockMismatch, OperationTimeout
from stayline.core.pipeline import RunContext

__all__ = ["Bulkhead"]

P = ParamSpec("P")
T = TypeVar("T")


class Bulkhead:
    """Limit the number of calls in flight to one dependency.

    A slow dependency can tie up every connection, task or worker a service has, until calls
    to healthy dependencies fail too. A bulkhead caps the calls in flight to one dependency so
    the damage stays contained.

    When all ``max_concurrent`` slots are taken, a new call is rejected at once with
    :class:`BulkheadFull` by default. With ``max_wait`` it queues instead, first come first
    served, for up to ``max_wait`` seconds on the clock (and never past the current deadline,
    which raises ``DeadlineExceeded``). ``max_queue`` caps how many calls may wait.

    A bulkhead is meant to be used from one event loop, not from several threads.

    Example:
        >>> import asyncio
        >>> from stayline.core import BulkheadFull, FakeClock
        >>> async def demo() -> str:
        ...     bulkhead = Bulkhead(1, clock=FakeClock())
        ...     release = asyncio.Event()
        ...     holder = asyncio.create_task(bulkhead.run(release.wait))
        ...     await asyncio.sleep(0)
        ...     try:
        ...         await bulkhead.run(asyncio.sleep, 0)
        ...     except BulkheadFull:
        ...         outcome = "rejected while full"
        ...     release.set()
        ...     await holder
        ...     return outcome
        >>> asyncio.run(demo())
        'rejected while full'

    Args:
        max_concurrent: Calls allowed in flight at once. Must be at least 1.
        max_wait: Seconds a call may wait for a slot. 0 (the default) rejects at once;
            ``math.inf`` waits as long as the deadline allows.
        max_queue: Most calls allowed to wait at once, or ``None`` for no cap.
        clock: The clock for waiting. When omitted, a policy uses its own clock and a
            standalone ``run`` uses ``RealClock``.

    Raises:
        ValueError: If a parameter is out of range.
    """

    drives_attempts: bool = False

    def __init__(
        self,
        max_concurrent: int,
        *,
        max_wait: float = 0.0,
        max_queue: int | None = None,
        clock: Clock | None = None,
    ) -> None:
        if max_concurrent < 1:
            raise ValueError(f"max_concurrent must be at least 1, got {max_concurrent!r}")
        if math.isnan(max_wait) or max_wait < 0:
            raise ValueError(f"max_wait must be a non-negative number, got {max_wait!r}")
        if max_queue is not None and max_queue < 0:
            raise ValueError(f"max_queue must be non-negative or None, got {max_queue!r}")
        self.max_concurrent = max_concurrent
        self.max_wait = max_wait
        self.max_queue = max_queue
        self.clock: Clock | None = clock
        self._active = 0
        self._waiters: deque[asyncio.Future[None]] = deque()

    def __repr__(self) -> str:
        return (
            f"Bulkhead(max_concurrent={self.max_concurrent!r}, max_wait={self.max_wait!r}, "
            f"max_queue={self.max_queue!r})"
        )

    @property
    def active(self) -> int:
        """Calls currently holding a slot."""
        return self._active

    @property
    def waiting(self) -> int:
        """Calls currently waiting for a slot."""
        return sum(1 for waiter in self._waiters if not waiter.done())

    async def run(self, fn: Callable[P, Awaitable[T]], *args: P.args, **kwargs: P.kwargs) -> T:
        """Call ``await fn(*args, **kwargs)`` once a slot is free.

        Raises:
            BulkheadFull: If no slot became free in time, or the queue is full. ``fn`` is not
                called.
            DeadlineExceeded: If the current deadline ran out while waiting for a slot.
        """
        ctx = RunContext(clock=self.clock if self.clock is not None else RealClock())
        return await self.apply(lambda _: fn(*args, **kwargs), ctx)

    async def apply(self, call: Callable[[RunContext], Awaitable[T]], ctx: RunContext) -> T:
        """Run ``call`` while holding a slot, as a pipeline layer."""
        if self.clock is not None and self.clock != ctx.clock:
            raise ClockMismatch("the bulkhead and its pipeline must use the same clock")
        await self._acquire(ctx.clock)
        try:
            return await call(ctx)
        finally:
            self._release()

    async def _acquire(self, clock: Clock) -> None:
        if self._active < self.max_concurrent and not self.waiting:
            self._active += 1
            return
        if self.max_wait <= 0:
            raise BulkheadFull(f"bulkhead is full ({self.max_concurrent} calls in flight)")
        if self.max_queue is not None and self.waiting >= self.max_queue:
            raise BulkheadFull(f"bulkhead queue is full ({self.max_queue} calls waiting)")

        slot: asyncio.Future[None] = asyncio.get_running_loop().create_future()

        def enqueue() -> Awaitable[None]:
            # Called only once the deadline has been checked, so an exhausted deadline never
            # joins the queue.
            self._waiters.append(slot)
            return slot

        try:
            await run_with_limit(enqueue, attempt_limit=self.max_wait, clock=clock)
        except BaseException as error:
            if slot.done() and not slot.cancelled():
                # A slot was handed over just as the wait ended; pass it on.
                self._release()
            else:
                slot.cancel()
                self._discard(slot)
            if isinstance(error, OperationTimeout):
                raise BulkheadFull(
                    f"no bulkhead slot became free within {self.max_wait:g}s"
                ) from None
            raise

    def _release(self) -> None:
        """Hand the slot to the longest-waiting call, or free it."""
        while self._waiters:
            waiter = self._waiters.popleft()
            if not waiter.done():
                waiter.set_result(None)  # the slot moves over; ``_active`` is unchanged
                return
        self._active -= 1

    def _discard(self, slot: "asyncio.Future[None]") -> None:
        with contextlib.suppress(ValueError):
            self._waiters.remove(slot)
