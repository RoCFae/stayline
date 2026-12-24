"""The clock-driven time limit shared by ``Timeout`` and the policy pipeline.

The guarded call runs in the current task. A watcher task sleeps on the injectable clock for
the effective limit and then cancels the current task. When that cancellation surfaces, it is
turned into ``OperationTimeout`` or ``DeadlineExceeded``, but only if it was ours: the same
``Task.cancelling()`` / ``Task.uncancel()`` bookkeeping that ``asyncio.timeout`` uses tells our
cancellation apart from one that came from outside, which always propagates unchanged.
"""

import asyncio
import inspect
import math
from collections.abc import Awaitable, Callable
from typing import Literal, TypeAlias, TypeVar

from stayline.core.clock import Clock
from stayline.core.deadline import current_deadline
from stayline.core.errors import ClockMismatch, DeadlineExceeded, NotAwaitable, OperationTimeout

__all__ = ["Cause", "ensure_awaitable", "run_with_limit"]

T = TypeVar("T")

Cause: TypeAlias = Literal["timeout", "deadline"]
"""Which limit cut a call short."""


def ensure_awaitable(value: Awaitable[T]) -> Awaitable[T]:
    """Return ``value`` unchanged, or raise ``NotAwaitable`` if a sync function produced it."""
    if not inspect.isawaitable(value):
        raise NotAwaitable(
            f"expected an async callable, but the call returned {type(value).__name__}, "
            "which is not awaitable; wrap blocking code with asyncio.to_thread"
        )
    return value


async def run_with_limit(
    call: Callable[[], Awaitable[T]],
    *,
    attempt_limit: float | None,
    clock: Clock,
    on_fired: Callable[[float, Cause], None] | None = None,
) -> T:
    """Await ``call()`` limited to ``min(attempt_limit, remaining deadline)`` on ``clock``.

    Args:
        call: Zero-argument callable returning the awaitable to guard.
        attempt_limit: Per-attempt limit in seconds, or ``None`` to apply only the deadline.
        clock: The clock to measure on. Must equal the current deadline's clock, if any.
        on_fired: Called with the effective limit and its cause when the limit cuts the
            call short, just before the timeout error is raised.

    Raises:
        DeadlineExceeded: If the deadline was already exhausted (``call`` is never invoked) or
            the deadline cut the call short. A tie between deadline and timeout counts as the
            deadline.
        OperationTimeout: If the per-attempt timeout cut the call short.
        ClockMismatch: If the current deadline is measured on a different clock.
        NotAwaitable: If ``call()`` does not return an awaitable.
    """
    limit, cause = _effective_limit(attempt_limit, clock)
    awaitable = ensure_awaitable(call())
    if limit is None:
        return await awaitable

    task = asyncio.current_task()
    if task is None:  # pragma: no cover - awaiting always happens inside a task
        raise RuntimeError("run_with_limit must be awaited inside an asyncio task")

    baseline = task.cancelling()
    fired = False

    async def watch() -> None:
        nonlocal fired
        await clock.sleep(limit)
        fired = True
        task.cancel()

    watcher = asyncio.create_task(watch())
    try:
        result = await awaitable
    except BaseException as exc:
        if fired:
            outside_cancel_pending = task.uncancel() > baseline
            if isinstance(exc, asyncio.CancelledError) and not outside_cancel_pending:
                if on_fired is not None:
                    on_fired(limit, cause)
                raise _error(limit, cause) from exc
        raise
    else:
        if fired:
            # The call absorbed our cancellation and returned anyway; keep its result, and take
            # our request back so later timeouts in this task do not see a stale count.
            task.uncancel()
        return result
    finally:
        watcher.cancel()


def _effective_limit(attempt_limit: float | None, clock: Clock) -> tuple[float | None, Cause]:
    current = current_deadline()
    if current is None:
        if attempt_limit is None or math.isinf(attempt_limit):
            return None, "timeout"
        return attempt_limit, "timeout"

    if current.clock != clock:
        raise ClockMismatch("the policy and the current deadline must use the same clock")
    remaining = current.remaining()
    if remaining <= 0:
        raise DeadlineExceeded("the deadline was already exceeded before the call started")
    if attempt_limit is None or remaining <= attempt_limit:
        return remaining, "deadline"
    return attempt_limit, "timeout"


def _error(limit: float, cause: Cause) -> OperationTimeout | DeadlineExceeded:
    if cause == "deadline":
        return DeadlineExceeded(f"the deadline cut the call short after {limit:g}s")
    return OperationTimeout(f"the call did not finish within its {limit:g}s timeout")
