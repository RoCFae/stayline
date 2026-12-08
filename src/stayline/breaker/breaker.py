"""Circuit breaker: stop calling a dependency that keeps failing, then probe it carefully."""

import math
from collections.abc import Awaitable, Callable
from typing import Any, Literal, ParamSpec, TypeAlias, TypeVar

from stayline.breaker._window import SlidingWindow
from stayline.core._match import ErrorMatcher, matches
from stayline.core.clock import Clock, RealClock
from stayline.core.errors import BreakerOpen, BulkheadFull, ClockMismatch, DeadlineExceeded
from stayline.core.pipeline import RunContext
from stayline.telemetry.events import BreakerState, BreakerStateChanged

__all__ = ["CircuitBreaker"]

P = ParamSpec("P")
T = TypeVar("T")

_Outcome: TypeAlias = Literal["success", "failure", "ignored"]

# stayline's own rejections say nothing about the dependency's health, so they are not counted.
_NOT_COUNTED: tuple[type[BaseException], ...] = (BreakerOpen, BulkheadFull, DeadlineExceeded)


class CircuitBreaker:
    """Stop calling a failing dependency for a while, then let a few trial calls through.

    - **Closed:** calls go through and their outcomes are counted in a sliding time window.
      Once the window holds at least ``min_calls`` calls and the share of failures reaches
      ``failure_rate``, the breaker opens.
    - **Open:** calls are rejected at once with :class:`BreakerOpen`, without running. After
      ``open_for`` seconds the next call moves the breaker to half-open.
    - **Half-open:** up to ``half_open_max_calls`` trial calls go through; further calls are
      rejected. If every trial succeeds the breaker closes with a clean window. If any trial
      fails it opens again for another ``open_for``.

    What counts: an error matching ``failure_on`` (or a result matching ``failure_if_result``)
    is a failure. Any other error, or a result, is a success: the dependency answered.
    Rejections by stayline itself (``BreakerOpen``, ``BulkheadFull``, ``DeadlineExceeded``) and
    cancellations are not counted at all. An outcome that arrives after the breaker has changed
    state (a slow call let through earlier) is ignored, so it cannot affect the new state.

    One breaker protects one dependency. Share an instance between policies that call the same
    dependency. A breaker is meant to be used from one event loop, not from several threads.

    Example:
        >>> import asyncio
        >>> from stayline.core import BreakerOpen, FakeClock
        >>> async def demo() -> list[str]:
        ...     clock = FakeClock()
        ...     breaker = CircuitBreaker(min_calls=2, open_for=10, clock=clock)
        ...     async def down() -> None:
        ...         raise ConnectionError("connection refused")
        ...     seen = []
        ...     for _ in range(3):
        ...         try:
        ...             await breaker.run(down)
        ...         except ConnectionError:
        ...             seen.append("failed")
        ...         except BreakerOpen:
        ...             seen.append("rejected")
        ...     await clock.advance(10)
        ...     seen.append(breaker.state())
        ...     return seen
        >>> asyncio.run(demo())
        ['failed', 'failed', 'rejected', 'half_open']

    Args:
        failure_rate: Share of failed calls, above 0 and at most 1, that opens the breaker.
        window: Length of the sliding window, in seconds.
        min_calls: Calls the window must hold before the failure rate is evaluated.
        open_for: Seconds the breaker stays open before allowing trial calls.
        half_open_max_calls: Trial calls allowed while half-open; all must succeed to close.
        failure_on: Which errors count as failures. Defaults to ``TimeoutError`` and
            ``ConnectionError`` (``OperationTimeout`` included, ``DeadlineExceeded`` never).
        failure_if_result: Optional predicate; a result for which it returns ``True`` counts
            as a failure. The result is still returned to the caller.
        clock: The clock for the window and ``open_for``. When omitted, a policy uses its own
            clock and a standalone ``run`` uses ``RealClock``.

    Raises:
        ValueError: If a parameter is out of range.
    """

    drives_attempts: bool = False

    def __init__(
        self,
        *,
        failure_rate: float = 0.5,
        window: float = 30.0,
        min_calls: int = 20,
        open_for: float = 10.0,
        half_open_max_calls: int = 3,
        failure_on: ErrorMatcher = (TimeoutError, ConnectionError),
        failure_if_result: Callable[[Any], bool] | None = None,
        clock: Clock | None = None,
    ) -> None:
        if not (0 < failure_rate <= 1):
            raise ValueError(f"failure_rate must be above 0 and at most 1, got {failure_rate!r}")
        if not (math.isfinite(window) and window > 0):
            raise ValueError(f"window must be a positive finite number, got {window!r}")
        if min_calls < 1:
            raise ValueError(f"min_calls must be at least 1, got {min_calls!r}")
        if not (math.isfinite(open_for) and open_for > 0):
            raise ValueError(f"open_for must be a positive finite number, got {open_for!r}")
        if half_open_max_calls < 1:
            raise ValueError(f"half_open_max_calls must be at least 1, got {half_open_max_calls!r}")
        self.failure_rate = failure_rate
        self.window = window
        self.min_calls = min_calls
        self.open_for = open_for
        self.half_open_max_calls = half_open_max_calls
        self.failure_on = failure_on
        self.failure_if_result = failure_if_result
        self.clock: Clock | None = clock

        self._window = SlidingWindow(window)
        self._state: BreakerState = "closed"
        self._opened_at = 0.0
        self._generation = 0  # bumped on every state change, to ignore late outcomes
        self._trials_started = 0
        self._trial_successes = 0

    def __repr__(self) -> str:
        return (
            f"CircuitBreaker(failure_rate={self.failure_rate!r}, window={self.window!r}, "
            f"min_calls={self.min_calls!r}, open_for={self.open_for!r}, "
            f"state={self._state!r})"
        )

    def state(self, now: float | None = None) -> BreakerState:
        """Return the breaker's state at ``now``.

        An open breaker whose ``open_for`` has passed reads as ``"half_open"``; the change
        itself (and its event) happens when the next call arrives.

        Args:
            now: Monotonic time on the breaker's clock. Defaults to reading the breaker's own
                clock, or ``RealClock`` if it was not given one.
        """
        if self._state == "open" and self._now(now) >= self._opened_at + self.open_for:
            return "half_open"
        return self._state

    def is_available(self, now: float | None = None) -> bool:
        """Return whether a call made at ``now`` would be let through.

        Args:
            now: As for :meth:`state`.
        """
        state = self.state(now)
        if state == "closed":
            return True
        if state == "open":
            return False
        if self._state == "open":  # open_for has passed; the next call starts half-open
            return True
        return self._trials_started < self.half_open_max_calls

    def reset(self) -> None:
        """Close the breaker and forget every recorded outcome, without reporting an event."""
        self._enter("closed", now=0.0)

    async def run(self, fn: Callable[P, Awaitable[T]], *args: P.args, **kwargs: P.kwargs) -> T:
        """Call ``await fn(*args, **kwargs)`` if the breaker allows it.

        Raises:
            BreakerOpen: If the breaker is open, or half-open with every trial slot in use.
                ``fn`` is not called.
        """
        ctx = RunContext(clock=self.clock if self.clock is not None else RealClock())
        return await self.apply(lambda _: fn(*args, **kwargs), ctx)

    async def apply(self, call: Callable[[RunContext], Awaitable[T]], ctx: RunContext) -> T:
        """Run ``call`` through the breaker, as a pipeline layer.

        State changes are reported as ``BreakerStateChanged`` events through ``ctx``.
        """
        if self.clock is not None and self.clock != ctx.clock:
            raise ClockMismatch("the circuit breaker and its pipeline must use the same clock")
        generation, trial = self._admit(ctx)
        try:
            result = await call(ctx)
        except BaseException as error:
            self._settle(ctx, generation, trial, self._classify(error))
            raise
        failed = self.failure_if_result is not None and self.failure_if_result(result)
        self._settle(ctx, generation, trial, "failure" if failed else "success")
        return result

    def _now(self, now: float | None) -> float:
        if now is not None:
            return now
        return (self.clock if self.clock is not None else RealClock()).monotonic()

    def _classify(self, error: BaseException) -> _Outcome:
        if not isinstance(error, Exception) or isinstance(error, _NOT_COUNTED):
            return "ignored"
        return "failure" if matches(error, self.failure_on) else "success"

    def _admit(self, ctx: RunContext) -> tuple[int, bool]:
        """Let a call through or raise ``BreakerOpen``; return its generation and trial flag."""
        now = ctx.clock.monotonic()
        if self._state == "open":
            remaining = self._opened_at + self.open_for - now
            if remaining > 0:
                raise BreakerOpen(
                    f"circuit breaker is open; it allows trial calls in {remaining:g}s"
                )
            self._change("half_open", ctx, now)
        if self._state == "half_open":
            if self._trials_started >= self.half_open_max_calls:
                raise BreakerOpen("circuit breaker is half-open and all its trial calls are in use")
            self._trials_started += 1
            return self._generation, True
        return self._generation, False

    def _settle(self, ctx: RunContext, generation: int, trial: bool, outcome: _Outcome) -> None:
        """Record a call's outcome, unless the breaker changed state since it was let in."""
        if generation != self._generation:
            return
        now = ctx.clock.monotonic()
        if trial:
            if outcome == "ignored":
                self._trials_started -= 1  # free the slot for another trial
            elif outcome == "failure":
                self._change("open", ctx, now)
            else:
                self._trial_successes += 1
                if self._trial_successes >= self.half_open_max_calls:
                    self._change("closed", ctx, now)
            return

        if outcome == "success":
            self._window.record_success(now)
        elif outcome == "failure":
            self._window.record_failure(now)
            counts = self._window.counts(now)
            if counts.calls >= self.min_calls and counts.failure_rate >= self.failure_rate:
                self._change("open", ctx, now)

    def _change(self, new: BreakerState, ctx: RunContext, now: float) -> None:
        old = self._state
        self._enter(new, now)
        ctx.emit(
            BreakerStateChanged(
                policy_name=ctx.policy_name, attempt=ctx.attempt, at=now, old=old, new=new
            )
        )

    def _enter(self, new: BreakerState, now: float) -> None:
        self._state = new
        self._generation += 1
        self._trials_started = 0
        self._trial_successes = 0
        if new == "open":
            self._opened_at = now
        elif new == "closed":
            self._window.clear()
