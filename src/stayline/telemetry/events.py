"""Telemetry event types.

Policies report what they do as immutable event objects passed to a listener. Every event
carries the name of the policy that emitted it, the attempt number and the clock time.
"""

from dataclasses import dataclass
from typing import Literal, TypeAlias

__all__ = [
    "AttemptFailed",
    "AttemptStarted",
    "AttemptSucceeded",
    "BreakerState",
    "BreakerStateChanged",
    "DuplicateInProgress",
    "Event",
    "FingerprintConflict",
    "HeartbeatFailed",
    "LockLost",
    "LockRenewed",
    "OperationExecuted",
    "ResultNotStored",
    "ResultReplayed",
    "RetriesExhausted",
    "RetryDenied",
    "RetryScheduled",
    "TargetFailed",
    "TargetSkipped",
    "TargetSucceeded",
    "TimeoutFired",
]


BreakerState: TypeAlias = Literal["closed", "open", "half_open"]
"""The state of a circuit breaker."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Event:
    """Base class for every telemetry event.

    Attributes:
        policy_name: Name of the policy that emitted the event.
        attempt: 1-based attempt number, or 0 when the event is not tied to an attempt.
        at: The emitting clock's ``monotonic()`` time.
    """

    policy_name: str
    attempt: int
    at: float


@dataclass(frozen=True, slots=True, kw_only=True)
class AttemptStarted(Event):
    """An attempt is about to call the guarded function."""


@dataclass(frozen=True, slots=True, kw_only=True)
class AttemptSucceeded(Event):
    """An attempt returned a value.

    Attributes:
        duration: Seconds the attempt took on the policy's clock.
    """

    duration: float


@dataclass(frozen=True, slots=True, kw_only=True)
class AttemptFailed(Event):
    """An attempt raised an exception.

    Attributes:
        error: The exception the attempt raised.
        duration: Seconds the attempt took on the policy's clock.
    """

    error: BaseException
    duration: float


@dataclass(frozen=True, slots=True, kw_only=True)
class RetryScheduled(Event):
    """Retry will make another attempt after a delay.

    Attributes:
        delay: Seconds retry will wait before the next attempt.
        error: The error that triggered the retry, or ``None`` if the result was rejected.
    """

    delay: float
    error: BaseException | None


@dataclass(frozen=True, slots=True, kw_only=True)
class RetryDenied(Event):
    """Retry would have tried again, but was not allowed to.

    Attributes:
        reason: ``"budget"`` if the retry budget was empty, ``"deadline"`` if no time would
            remain for another attempt.
        error: The last attempt's error, or ``None`` if its result was rejected.
    """

    reason: Literal["budget", "deadline"]
    error: BaseException | None


@dataclass(frozen=True, slots=True, kw_only=True)
class RetriesExhausted(Event):
    """Every allowed attempt was used and the last one still did not succeed.

    Attributes:
        error: The last attempt's error, or ``None`` if its result was rejected (in which case
            that result is returned to the caller).
    """

    error: BaseException | None


@dataclass(frozen=True, slots=True, kw_only=True)
class TimeoutFired(Event):
    """An attempt was cut short.

    Attributes:
        limit: The effective limit in seconds, ``min(timeout, remaining deadline)``.
        cause: ``"timeout"`` if the per-attempt timeout fired first, ``"deadline"`` if the
            caller's deadline did (a tie counts as the deadline).
    """

    limit: float
    cause: Literal["timeout", "deadline"]


@dataclass(frozen=True, slots=True, kw_only=True)
class BreakerStateChanged(Event):
    """A circuit breaker moved from one state to another.

    Reported by the call that caused the change, so ``policy_name`` and ``attempt`` are that
    call's. A breaker shared by several policies reports through whichever one triggered it.

    Attributes:
        old: The state before the change.
        new: The state after the change.
    """

    old: BreakerState
    new: BreakerState


@dataclass(frozen=True, slots=True, kw_only=True)
class TargetSkipped(Event):
    """A fallback chain skipped a target because its circuit breaker was open.

    ``policy_name`` is the chain's name and ``attempt`` is 0.

    Attributes:
        target: The skipped target's name.
    """

    target: str


@dataclass(frozen=True, slots=True, kw_only=True)
class TargetFailed(Event):
    """A fallback chain's target failed with an error that moves the chain on.

    ``policy_name`` is the chain's name and ``attempt`` is 0.

    Attributes:
        target: The failed target's name.
        error: The error it raised.
    """

    target: str
    error: BaseException


@dataclass(frozen=True, slots=True, kw_only=True)
class TargetSucceeded(Event):
    """A fallback chain's target returned the result the chain returns.

    ``policy_name`` is the chain's name and ``attempt`` is 0.

    Attributes:
        target: The target that answered.
    """

    target: str


@dataclass(frozen=True, slots=True, kw_only=True)
class OperationExecuted(Event):
    """An idempotent call acquired the key's lock and runs the operation.

    ``policy_name`` is the decorator's ``name`` and ``attempt`` is 0, as for every idempotency
    event.

    Attributes:
        key: The idempotency key.
    """

    key: str


@dataclass(frozen=True, slots=True, kw_only=True)
class ResultReplayed(Event):
    """A duplicate call got the stored outcome instead of running the operation again.

    Attributes:
        key: The idempotency key.
        outcome: ``"completed"`` if a result was returned, ``"failed"`` if a stored failure was
            raised again, ``"not_replayable"`` if the operation completed but its result could
            not be stored (the duplicate gets ``ResultNotReplayable``).
    """

    key: str
    outcome: Literal["completed", "failed", "not_replayable"]


@dataclass(frozen=True, slots=True, kw_only=True)
class DuplicateInProgress(Event):
    """A duplicate call found the operation still running under another call's lock.

    Reported once per call, when it first finds the lock taken.

    Attributes:
        key: The idempotency key.
    """

    key: str


@dataclass(frozen=True, slots=True, kw_only=True)
class FingerprintConflict(Event):
    """An idempotency key was reused with a different payload; the call was refused.

    Attributes:
        key: The idempotency key.
    """

    key: str


@dataclass(frozen=True, slots=True, kw_only=True)
class LockRenewed(Event):
    """The heartbeat extended the lock of a running idempotent operation.

    Attributes:
        key: The idempotency key.
    """

    key: str


@dataclass(frozen=True, slots=True, kw_only=True)
class LockLost(Event):
    """A running idempotent operation no longer holds its lock.

    The lock expired or another call took it over. The result of this call is not stored, so
    the other call's record is never overwritten.

    Attributes:
        key: The idempotency key.
        action: ``"continue"`` if the operation was left to finish, ``"cancel"`` if it was
            cancelled.
    """

    key: str
    action: Literal["continue", "cancel"]


@dataclass(frozen=True, slots=True, kw_only=True)
class HeartbeatFailed(Event):
    """The heartbeat could not reach the store to renew the lock; it tries again.

    Whether the lock is still held is unknown. Once the time since the last successful renewal
    reaches ``lock_ttl``, the lock counts as lost and ``LockLost`` follows.

    Attributes:
        key: The idempotency key.
        error: The error the store raised.
    """

    key: str
    error: BaseException


@dataclass(frozen=True, slots=True, kw_only=True)
class ResultNotStored(Event):
    """The operation completed, but its result could not be stored.

    The codec could not encode it, or the store rejected it. The key is stored as completed
    without a result, so the operation does not run again; duplicates get
    ``ResultNotReplayable``.

    Attributes:
        key: The idempotency key.
        error: The codec's or the store's error.
    """

    key: str
    error: BaseException
