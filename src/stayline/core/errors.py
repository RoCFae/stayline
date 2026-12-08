"""Exception types raised by stayline.

Every error stayline raises on purpose derives from :class:`StaylineError`, so callers can
catch the whole family with one ``except`` clause. Errors that mean "too slow" also derive from
the built-in :class:`TimeoutError`, so ``except TimeoutError`` keeps working.

Error classes pickle cleanly, so they can cross process boundaries. Most take only a message;
``FallbackExhausted`` also carries details and defines how to rebuild itself.
"""

from collections.abc import Mapping

__all__ = [
    "BreakerOpen",
    "BulkheadFull",
    "ClockMismatch",
    "DeadlineExceeded",
    "FakeClockNotIdle",
    "FallbackExhausted",
    "NotAwaitable",
    "OperationTimeout",
    "StaylineError",
]


class StaylineError(Exception):
    """Base class for every error raised by stayline."""


class OperationTimeout(StaylineError, TimeoutError):
    """A single attempt ran longer than its per-attempt ``Timeout``.

    Raised only when the attempt's own timeout fired first. If the caller's deadline was what
    cut the attempt short, :class:`DeadlineExceeded` is raised instead.
    """


class DeadlineExceeded(StaylineError, TimeoutError):
    """The caller's overall deadline ran out.

    A deadline reflects the caller's budget, not the dependency's health, so retry never
    retries this error and the circuit breaker does not count it as a failure by default.
    """


class BreakerOpen(StaylineError):
    """A circuit breaker rejected the call without running it.

    Raised while the breaker is open, or while it is half-open and all its trial slots are in
    use. It is a protective decision, not a failure of the dependency, so retry never retries
    it and breakers do not count it.
    """


class BulkheadFull(StaylineError):
    """A bulkhead rejected the call without running it.

    Raised when every slot is taken and the call may not wait, the wait queue is full, or no
    slot became free within ``max_wait``. It is a protective decision, not a failure of the
    dependency, so retry never retries it and breakers do not count it.
    """


class ClockMismatch(StaylineError, ValueError):
    """Two time-dependent pieces in one call tree use different clocks.

    Deadlines and policies in the same call tree must share one clock. Mixing, for example, a
    ``FakeClock`` deadline with a ``RealClock`` policy would compare unrelated time scales.
    """


class NotAwaitable(StaylineError, TypeError):
    """A policy was given a function that did not return an awaitable.

    Policies only run async callables. Wrap blocking code with ``asyncio.to_thread`` first.
    Note that by the time this is raised the function has already run once, because only its
    return value reveals that it is not async. This error is never retried.
    """


class FakeClockNotIdle(StaylineError):
    """``FakeClock.run_until_idle`` hit its step limit while sleepers were still pending.

    This usually means some task sleeps in a loop forever (a heartbeat or a ticker). Drive such
    code with ``FakeClock.advance`` instead, or cancel the looping task first.
    """


class FallbackExhausted(StaylineError):
    """Every target of a fallback chain failed or was skipped.

    Attributes:
        errors: The error from each target that was tried, by target name, in chain order.
        skipped: Names of the targets that were skipped because their breaker was open.
    """

    def __init__(
        self,
        message: str,
        *,
        errors: Mapping[str, BaseException],
        skipped: tuple[str, ...] = (),
    ) -> None:
        super().__init__(message)
        self.errors: dict[str, BaseException] = dict(errors)
        self.skipped = skipped

    def __reduce__(self) -> tuple[object, ...]:
        return (_rebuild_fallback_exhausted, (str(self), self.errors, self.skipped))


def _rebuild_fallback_exhausted(
    message: str, errors: Mapping[str, BaseException], skipped: tuple[str, ...]
) -> FallbackExhausted:
    return FallbackExhausted(message, errors=errors, skipped=skipped)
