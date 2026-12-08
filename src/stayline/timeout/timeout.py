"""Per-attempt timeouts driven by the injectable clock."""

import math
from collections.abc import Awaitable, Callable
from typing import ParamSpec, TypeVar

from stayline.core._limit import run_with_limit
from stayline.core.clock import Clock, RealClock
from stayline.core.errors import ClockMismatch
from stayline.core.pipeline import RunContext, timeout_reporter

__all__ = ["Timeout"]

P = ParamSpec("P")
T = TypeVar("T")


class Timeout:
    """Limit how long a single call may take.

    The limit is measured on the injectable clock and is clamped to the current deadline, if
    one is in effect. When the per-attempt limit fires first, :class:`OperationTimeout` is
    raised. When the deadline is what cut the call short (a tie counts as the deadline),
    :class:`DeadlineExceeded` is raised. Both subclass the built-in ``TimeoutError``. A
    cancellation that comes from outside always propagates as ``CancelledError``.

    The guarded call runs in the calling task, so context variables and the current deadline
    behave as they would without the timeout.

    Example:
        >>> import asyncio
        >>> from stayline.core import FakeClock, OperationTimeout
        >>> async def demo() -> str:
        ...     clock = FakeClock()
        ...     call = asyncio.create_task(Timeout(5, clock=clock).run(clock.sleep, 60))
        ...     await clock.advance(5)
        ...     try:
        ...         await call
        ...     except OperationTimeout:
        ...         return "timed out at t=5"
        ...     return "finished"
        >>> asyncio.run(demo())
        'timed out at t=5'

    Args:
        seconds: The limit per call. Must be positive. ``math.inf`` means no limit of its own,
            so only the deadline applies.
        clock: The clock to measure on. When omitted, a policy uses its own clock and a
            standalone ``run`` uses ``RealClock``. It must be the same clock as the current
            deadline's, if any.

    Raises:
        ValueError: If ``seconds`` is not a positive number.
    """

    drives_attempts: bool = False

    def __init__(self, seconds: float, *, clock: Clock | None = None) -> None:
        if math.isnan(seconds) or seconds <= 0:
            raise ValueError(f"timeout seconds must be positive, got {seconds!r}")
        self.seconds = seconds
        self.clock: Clock | None = clock

    def __repr__(self) -> str:
        return f"Timeout(seconds={self.seconds!r})"

    async def run(self, fn: Callable[P, Awaitable[T]], *args: P.args, **kwargs: P.kwargs) -> T:
        """Call ``await fn(*args, **kwargs)`` within the time limit.

        Raises:
            OperationTimeout: If the call took longer than ``seconds``.
            DeadlineExceeded: If the current deadline ran out first, or had already run out
                (then ``fn`` is not called).
            ClockMismatch: If the current deadline uses a different clock.
            NotAwaitable: If ``fn`` is not an async callable.
        """
        ctx = RunContext(clock=self.clock if self.clock is not None else RealClock())
        return await self.apply(lambda _: fn(*args, **kwargs), ctx)

    async def apply(self, call: Callable[[RunContext], Awaitable[T]], ctx: RunContext) -> T:
        """Run ``call`` within the time limit, as a pipeline layer.

        A fired limit is reported as a ``TimeoutFired`` event through ``ctx``.
        """
        if self.clock is not None and self.clock != ctx.clock:
            raise ClockMismatch("the timeout and its pipeline must use the same clock")
        return await run_with_limit(
            lambda: call(ctx),
            attempt_limit=self.seconds,
            clock=ctx.clock,
            on_fired=timeout_reporter(ctx),
        )
