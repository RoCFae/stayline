"""Exception types raised by stayline.

Every error stayline raises on purpose derives from :class:`StaylineError`, so callers can
catch the whole family with one ``except`` clause. Errors that mean "too slow" also derive from
the built-in :class:`TimeoutError`, so ``except TimeoutError`` keeps working.

Error classes pickle cleanly, so they can cross process boundaries. Most take only a message;
``FallbackExhausted`` and ``SessionStale`` also carry details and define how to rebuild
themselves.
"""

from collections.abc import Mapping

from stayline.telemetry.reports import DropReport

__all__ = [
    "BreakerOpen",
    "BulkheadFull",
    "ClockMismatch",
    "DeadlineExceeded",
    "FakeClockNotIdle",
    "FallbackExhausted",
    "IdempotencyConflict",
    "IdempotencyInProgress",
    "IdempotencyLockLost",
    "LeaseHeld",
    "NotAwaitable",
    "NotSerializable",
    "OperationTimeout",
    "ReconnectFailed",
    "ReplayedFailure",
    "ResultNotReplayable",
    "SessionLeaseLost",
    "SessionStale",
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


class IdempotencyConflict(StaylineError):
    """An idempotency key was reused with a different payload.

    The same key must always describe the same operation. A different fingerprint for a known
    key usually means a client bug (a reused key), so the call is refused instead of replaying
    an unrelated result.
    """


class IdempotencyInProgress(StaylineError):
    """Another call with the same idempotency key is still running.

    Raised at once by default, or after ``wait`` seconds when ``@idempotent(wait=...)`` is set
    and the first call has not finished by then.
    """


class IdempotencyLockLost(StaylineError):
    """The idempotency lock was lost while the operation ran, and the work was cancelled.

    Raised only with ``@idempotent(on_lock_lost="cancel")``. The lock expired or another call
    took it over, so this call stopped instead of finishing work another call may also be doing.
    Side effects already made are not undone.
    """


class ReplayedFailure(StaylineError):
    """A stored failure replayed for a duplicate call (``@idempotent(replay_failures=True)``).

    The original exception object is not stored, only its type name and message.

    Attributes:
        error_type: The class name of the original exception.
        message: The original exception's message.
    """

    def __init__(self, error_type: str, message: str) -> None:
        super().__init__(f"{error_type}: {message}")
        self.error_type = error_type
        self.message = message

    def __reduce__(self) -> tuple[object, ...]:
        return (type(self), (self.error_type, self.message))


class ResultNotReplayable(StaylineError):
    """The operation for this key already completed, but its result could not be stored.

    The first call's result could not be encoded, so there is nothing to replay. The operation
    is not run again, because its side effects already happened; the key is blocked for
    ``result_ttl``. Fix the codec (or the result type) for new keys.
    """


class NotSerializable(StaylineError, TypeError):
    """A value could not be turned into stored data.

    Raised when an idempotent result cannot be encoded by the codec, or the arguments cannot be
    fingerprinted. The message says which hook to pass (``codec=`` or ``fingerprint=``).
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


class SessionStale(StaylineError):
    """A supervised session went quiet: a leg showed no activity within its ``stale_after``.

    The body of ``async with supervisor.session(...)`` was cancelled. Reconnecting is up to the
    caller. Not a ``TimeoutError``: a dead stream is not a slow call, and retrying the same
    connection blindly is rarely right.

    Attributes:
        report: What the supervisor observed when it declared the session stale.
    """

    def __init__(self, message: str, *, report: DropReport) -> None:
        super().__init__(message)
        self.report = report

    def __reduce__(self) -> tuple[object, ...]:
        return (_rebuild_session_stale, (str(self), self.report))


def _rebuild_session_stale(message: str, report: DropReport) -> SessionStale:
    return SessionStale(message, report=report)


class LeaseHeld(StaylineError):
    """Another live owner holds the lease for this session ID.

    Raised when a session is entered while another worker's lease on the same ID has not
    expired. An expired lease does not block: it is taken over.
    """


class SessionLeaseLost(StaylineError):
    """The session's lease was lost while the session ran, and its body was cancelled.

    The lease expired, was taken over, or could not be renewed for a full ``lease_ttl``. A
    reaper may already be cleaning the session up, so the body stops instead of carrying on.
    Raised only with ``on_lease_lost="cancel"`` (the default).
    """


class ReconnectFailed(StaylineError):
    """A ``ReconnectPolicy`` gave up: every attempt failed, or ``give_up_after`` ran out.

    When ``give_up_after`` ran out, the cause (``__cause__``) is a ``DeadlineExceeded``;
    otherwise it is the last attempt's error. A shorter deadline set by the caller is not
    reported this way: it propagates as ``DeadlineExceeded``.

    Attributes:
        attempts: How many connection attempts were made.
        last_error: The last attempt's error, or ``None`` if no attempt failed with one.
    """

    def __init__(
        self, message: str, *, attempts: int, last_error: BaseException | None = None
    ) -> None:
        super().__init__(message)
        self.attempts = attempts
        self.last_error = last_error

    def __reduce__(self) -> tuple[object, ...]:
        return (_rebuild_reconnect_failed, (str(self), self.attempts, self.last_error))


def _rebuild_reconnect_failed(
    message: str, attempts: int, last_error: BaseException | None
) -> ReconnectFailed:
    return ReconnectFailed(message, attempts=attempts, last_error=last_error)
