"""The reconnect policy: open a connection again after it dropped, a few times, within a limit."""

import math
from collections.abc import Awaitable, Callable
from typing import ParamSpec, TypeVar

from stayline.core._limit import run_with_limit
from stayline.core._match import is_retryable
from stayline.core.clock import Clock, RealClock
from stayline.core.deadline import current_deadline, deadline
from stayline.core.errors import DeadlineExceeded, ReconnectFailed
from stayline.core.pipeline import RunContext
from stayline.retry.backoff import Backoff, Exponential
from stayline.retry.retry import Retry, RetryOn
from stayline.telemetry.listener import Listener

__all__ = ["ReconnectPolicy"]

P = ParamSpec("P")
T = TypeVar("T")


class ReconnectPolicy:
    """Call a connect function until it succeeds, within a number of attempts and a time limit.

    Use it after a session went stale, or inside a per-leg recovery function, to open a new
    connection. It is a ``Retry`` tuned for reconnecting:

    - ``retry_on`` defaults to ``OSError``, which covers connection refused or reset, DNS and
      TLS errors and ``TimeoutError``. That is broader than ``Retry``'s default, because
      reconnecting is about sockets.
    - There is no retry budget: ``max_attempts`` caps the attempts per reconnect.
    - ``give_up_after`` is a deadline for the whole reconnect, attempts and waits included.
      A shorter deadline already set by the caller still wins.

    It raises :class:`~stayline.core.ReconnectFailed` when it gives up, because attempts or
    ``give_up_after`` ran out. A caller's own deadline that runs out first propagates as
    ``DeadlineExceeded``, and an error ``retry_on`` does not match (such as an authentication
    error) propagates unchanged on the first attempt.

    Example:
        >>> import asyncio
        >>> from stayline.core import FakeClock
        >>> async def demo() -> str:
        ...     clock = FakeClock()
        ...     calls = 0
        ...     async def connect() -> str:
        ...         nonlocal calls
        ...         calls += 1
        ...         if calls < 3:
        ...             raise ConnectionRefusedError("model endpoint not ready")
        ...         return "connected"
        ...     reconnect = ReconnectPolicy(backoff=Exponential(0.3, jitter="none"), clock=clock)
        ...     task = asyncio.create_task(reconnect.run(connect))
        ...     await clock.run_until_idle()
        ...     return f"{await task} after {calls} attempts at t={clock.monotonic():g}"
        >>> asyncio.run(demo())
        'connected after 3 attempts at t=0.9'

    Args:
        max_attempts: Connection attempts per reconnect, including the first. At least 1.
        backoff: Delays between attempts. Defaults to ``Exponential(0.3)`` (full jitter).
        give_up_after: Seconds the whole reconnect may take, or ``None`` for no limit of its
            own.
        retry_on: Which errors to try again after. Defaults to ``OSError``.
        name: Reported as ``policy_name`` in every event.
        listener: Receives the attempt and retry events (``AttemptStarted``, ``AttemptFailed``,
            ``RetryScheduled``, ``RetryDenied``, ``RetriesExhausted`` and so on).
        clock: Measures backoff and ``give_up_after``. Defaults to the current deadline's clock,
            or ``RealClock``.

    Raises:
        ValueError: If ``max_attempts`` is less than 1 or ``give_up_after`` is not a positive
            finite number.
    """

    def __init__(
        self,
        max_attempts: int = 3,
        *,
        backoff: Backoff | None = None,
        give_up_after: float | None = 20.0,
        retry_on: RetryOn = OSError,
        name: str = "reconnect",
        listener: Listener | None = None,
        clock: Clock | None = None,
    ) -> None:
        if max_attempts < 1:
            raise ValueError(f"max_attempts must be at least 1, got {max_attempts!r}")
        if give_up_after is not None and not (math.isfinite(give_up_after) and give_up_after > 0):
            raise ValueError(
                f"give_up_after must be a positive finite number or None, got {give_up_after!r}"
            )
        self.max_attempts = max_attempts
        self.backoff: Backoff = backoff if backoff is not None else Exponential(0.3)
        self.give_up_after = give_up_after
        self.retry_on = retry_on
        self.name = name
        self.listener = listener
        self.clock = clock

    def __repr__(self) -> str:
        return (
            f"ReconnectPolicy(max_attempts={self.max_attempts!r}, "
            f"give_up_after={self.give_up_after!r})"
        )

    async def run(self, connect: Callable[P, Awaitable[T]], *args: P.args, **kwargs: P.kwargs) -> T:
        """Call ``await connect(*args, **kwargs)`` until it succeeds or the policy gives up.

        Raises:
            ReconnectFailed: Every attempt failed, or ``give_up_after`` ran out.
            DeadlineExceeded: The caller's own deadline ran out first.
        """
        outer = current_deadline()
        clock = self.clock or (outer.clock if outer is not None else RealClock())
        if self.give_up_after is None:
            return await self._run(clock, own_limit=False, call=lambda: connect(*args, **kwargs))
        async with deadline(self.give_up_after, clock=clock) as effective:
            own_limit = effective is not outer  # on a tie, the caller's deadline counts
            return await self._run(
                clock, own_limit=own_limit, call=lambda: connect(*args, **kwargs)
            )

    async def _run(self, clock: Clock, *, own_limit: bool, call: Callable[[], Awaitable[T]]) -> T:
        """Run the attempts and turn every way of giving up into the documented error."""
        made = 0

        async def attempt(_: RunContext) -> T:
            nonlocal made
            made += 1
            # Each attempt is limited to what is left of the deadline, so a connect that hangs
            # is cut off instead of outliving it.
            return await run_with_limit(call, attempt_limit=None, clock=clock)

        retry = Retry(self.max_attempts, backoff=self.backoff, budget=None, retry_on=self.retry_on)
        ctx = RunContext(clock=clock, listener=self.listener, policy_name=self.name)
        try:
            return await retry.apply(attempt, ctx)
        except DeadlineExceeded as exceeded:
            # An attempt was cut short, or no time was left to start one.
            if not own_limit:
                raise
            raise ReconnectFailed(
                f"gave up reconnecting after {made} attempt(s): give_up_after "
                f"({self.give_up_after:g}s) ran out",
                attempts=made,
            ) from exceeded
        except Exception as error:
            if not is_retryable(error, self.retry_on):
                raise  # not a connection problem: let the caller see it as it is
            if made >= self.max_attempts:
                raise ReconnectFailed(
                    f"gave up reconnecting after {made} attempt(s): {error!r}",
                    attempts=made,
                    last_error=error,
                ) from error
            # Stopped early: the next wait would have overrun the deadline.
            cut = DeadlineExceeded(_deadline_message(own_limit, self.give_up_after))
            if not own_limit:
                raise cut from error
            raise ReconnectFailed(
                f"gave up reconnecting after {made} attempt(s): give_up_after "
                f"({self.give_up_after:g}s) ran out",
                attempts=made,
                last_error=error,
            ) from cut


def _deadline_message(own_limit: bool, give_up_after: float | None) -> str:
    if own_limit:
        return f"give_up_after ({give_up_after:g}s) ran out while reconnecting"
    return "the deadline ran out while reconnecting"
