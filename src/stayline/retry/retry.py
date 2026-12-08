"""Retry: call again after transient failures, with backoff, a budget and deadline awareness."""

import math
from collections.abc import Awaitable, Callable, Iterator
from typing import Any, ParamSpec, TypeAlias, TypeVar

from stayline.core.clock import Clock, RealClock
from stayline.core.deadline import current_deadline
from stayline.core.errors import ClockMismatch, DeadlineExceeded, NotAwaitable
from stayline.core.pipeline import RunContext, run_attempt
from stayline.retry.backoff import Backoff, Exponential
from stayline.retry.budget import RetryBudget
from stayline.telemetry.events import RetriesExhausted, RetryDenied, RetryScheduled

__all__ = ["Retry", "RetryOn"]

P = ParamSpec("P")
T = TypeVar("T")

RetryOn: TypeAlias = (
    type[BaseException] | tuple[type[BaseException], ...] | Callable[[BaseException], bool]
)
"""Which errors to retry: an exception type, a tuple of them, or a predicate."""

# Errors that are never retried, whatever ``retry_on`` says: they report the caller's budget, a
# programming error or a protective policy's decision, not a transient failure. (BreakerOpen
# and BulkheadFull join this list when those policies are added.)
_NEVER_RETRY: tuple[type[BaseException], ...] = (DeadlineExceeded, NotAwaitable)


class _Default:
    """Marker for "argument not given", so ``budget=None`` can mean "no budget"."""


_DEFAULT = _Default()


class Retry:
    """Call an async function again when it fails with a transient error.

    ``attempts`` counts every call, including the first. Between attempts, retry waits the
    next delay from ``backoff`` (or the ``delay_hint``, if larger) on the injectable clock.
    When it gives up it re-raises the last attempt's error, or returns the last result if
    that result was rejected by ``retry_if_result``. It never wraps errors.

    It stops early, without waiting, when:

    - the error is not retryable (``retry_on`` does not match it, or it is
      ``DeadlineExceeded`` or ``NotAwaitable``; ``CancelledError`` and other non-``Exception``
      errors always propagate at once);
    - the current deadline would leave no time after the next backoff;
    - the retry budget is exhausted.

    Example:
        >>> import asyncio
        >>> from stayline.core import FakeClock
        >>> from stayline.retry import Constant
        >>> async def demo() -> tuple[str, list[float]]:
        ...     clock = FakeClock()
        ...     calls: list[float] = []
        ...     async def flaky() -> str:
        ...         calls.append(clock.monotonic())
        ...         if len(calls) < 3:
        ...             raise ConnectionError("connection reset")
        ...         return "ok"
        ...     policy = Retry(attempts=3, backoff=Constant(0.5), clock=clock)
        ...     task = asyncio.create_task(policy.run(flaky))
        ...     await clock.run_until_idle()
        ...     return await task, calls
        >>> asyncio.run(demo())
        ('ok', [0.0, 0.5, 1.0])

    Args:
        attempts: Total calls allowed, including the first. Must be at least 1.
        backoff: Delays between attempts. Defaults to ``Exponential()`` (0.2 s doubling to
            30 s, full jitter).
        budget: Shared cap on retries. Defaults to a new ``RetryBudget()`` for this instance;
            pass one instance to several policies to share it, or ``None`` for no budget.
        retry_on: Which errors to retry. Defaults to ``TimeoutError`` and ``ConnectionError``.
            ``OperationTimeout`` is a ``TimeoutError``, so per-attempt timeouts are retried.
        retry_if_result: Optional predicate; a result for which it returns ``True`` is treated
            as a failure and retried.
        delay_hint: Optional function given the error (or the rejected result) that may
            return a minimum delay in seconds, such as a server's retry-after value, or
            ``None``. The larger of the hint and the backoff is used.
        clock: Clock for backoff sleeps and the budget. When omitted, a policy uses its own
            clock and a standalone ``run`` uses ``RealClock``. It must be the same clock as the
            current deadline's, if any.

    Raises:
        ValueError: If ``attempts`` is less than 1.
    """

    drives_attempts: bool = True

    def __init__(
        self,
        attempts: int = 3,
        *,
        backoff: Backoff | None = None,
        budget: RetryBudget | _Default | None = _DEFAULT,
        retry_on: RetryOn = (TimeoutError, ConnectionError),
        retry_if_result: Callable[[Any], bool] | None = None,
        delay_hint: Callable[[Any], float | None] | None = None,
        clock: Clock | None = None,
    ) -> None:
        if attempts < 1:
            raise ValueError(f"attempts must be at least 1, got {attempts!r}")
        self.attempts = attempts
        self.backoff: Backoff = backoff if backoff is not None else Exponential()
        self.budget: RetryBudget | None = RetryBudget() if isinstance(budget, _Default) else budget
        self.retry_on = retry_on
        self.retry_if_result = retry_if_result
        self.delay_hint = delay_hint
        self.clock: Clock | None = clock

    def __repr__(self) -> str:
        return (
            f"Retry(attempts={self.attempts!r}, backoff={self.backoff!r}, budget={self.budget!r})"
        )

    async def run(self, fn: Callable[P, Awaitable[T]], *args: P.args, **kwargs: P.kwargs) -> T:
        """Call ``await fn(*args, **kwargs)``, retrying transient failures.

        Raises:
            ClockMismatch: If the current deadline uses a different clock.
            NotAwaitable: If ``fn`` is not an async callable. This is never retried.
        """
        ctx = RunContext(clock=self.clock if self.clock is not None else RealClock())
        return await self.apply(lambda _: fn(*args, **kwargs), ctx)

    async def apply(self, call: Callable[[RunContext], Awaitable[T]], ctx: RunContext) -> T:
        """Run the retry loop around ``call``, as a pipeline layer.

        Each attempt gets a context with its 1-based attempt number and is reported with
        ``AttemptStarted`` and ``AttemptSucceeded`` or ``AttemptFailed``. Retry decisions are
        reported with ``RetryScheduled``, ``RetryDenied`` and ``RetriesExhausted``.
        """
        if self.clock is not None and self.clock != ctx.clock:
            raise ClockMismatch("the retry policy and its pipeline must use the same clock")
        current = current_deadline()
        if current is not None and current.clock != ctx.clock:
            raise ClockMismatch("the retry policy and the current deadline must use one clock")

        if self.budget is not None:
            self.budget.deposit(ctx.clock.monotonic())
        delays = iter(self.backoff.delays())
        attempt = 1
        while True:
            attempt_ctx = ctx.for_attempt(attempt)
            try:
                result = await run_attempt(call, attempt_ctx)
            except Exception as error:
                if not self._is_retryable(error):
                    raise
                delay = self._next_delay(attempt_ctx, delays, error, error)
                if delay is None:
                    raise
            else:
                if self.retry_if_result is None or not self.retry_if_result(result):
                    return result
                delay = self._next_delay(attempt_ctx, delays, result, None)
                if delay is None:
                    return result

            await ctx.clock.sleep(delay)
            attempt += 1

    def _is_retryable(self, error: Exception) -> bool:
        if isinstance(error, _NEVER_RETRY):
            return False
        retry_on = self.retry_on
        if isinstance(retry_on, type | tuple):
            return isinstance(error, retry_on)
        return retry_on(error)

    def _next_delay(
        self,
        ctx: RunContext,
        delays: Iterator[float],
        outcome: object,
        error: BaseException | None,
    ) -> float | None:
        """Decide whether to retry after a failed attempt; return the delay, or ``None``."""
        now = ctx.clock.monotonic()
        name, attempt = ctx.policy_name, ctx.attempt
        if attempt >= self.attempts:
            ctx.emit(RetriesExhausted(policy_name=name, attempt=attempt, at=now, error=error))
            return None

        delay: float = next(delays)
        if self.delay_hint is not None:
            hint = self.delay_hint(outcome)
            if hint is not None and not math.isnan(hint):
                delay = max(delay, hint)

        current = current_deadline()
        if current is not None and current.remaining() - delay <= 0:
            ctx.emit(
                RetryDenied(
                    policy_name=name, attempt=attempt, at=now, reason="deadline", error=error
                )
            )
            return None

        if self.budget is not None and not self.budget.try_withdraw(now):
            ctx.emit(
                RetryDenied(policy_name=name, attempt=attempt, at=now, reason="budget", error=error)
            )
            return None

        ctx.emit(
            RetryScheduled(policy_name=name, attempt=attempt, at=now, delay=delay, error=error)
        )
        return delay
