"""Telemetry event types.

Policies report what they do as immutable event objects passed to a listener. Every event
carries the name of the policy that emitted it, the attempt number and the clock time.
"""

from dataclasses import dataclass
from typing import Literal

__all__ = [
    "AttemptFailed",
    "AttemptStarted",
    "AttemptSucceeded",
    "Event",
    "RetriesExhausted",
    "RetryDenied",
    "RetryScheduled",
    "TimeoutFired",
]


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
