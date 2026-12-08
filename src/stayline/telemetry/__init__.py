"""Telemetry event types and the listener hook."""

from stayline.telemetry.events import (
    AttemptFailed,
    AttemptStarted,
    AttemptSucceeded,
    BreakerState,
    BreakerStateChanged,
    Event,
    RetriesExhausted,
    RetryDenied,
    RetryScheduled,
    TargetFailed,
    TargetSkipped,
    TargetSucceeded,
    TimeoutFired,
)
from stayline.telemetry.listener import Listener, emit

__all__ = [
    "AttemptFailed",
    "AttemptStarted",
    "AttemptSucceeded",
    "BreakerState",
    "BreakerStateChanged",
    "Event",
    "Listener",
    "RetriesExhausted",
    "RetryDenied",
    "RetryScheduled",
    "TargetFailed",
    "TargetSkipped",
    "TargetSucceeded",
    "TimeoutFired",
    "emit",
]
