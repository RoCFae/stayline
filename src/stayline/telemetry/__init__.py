"""Telemetry event types and the listener hook."""

from stayline.telemetry.events import (
    AttemptFailed,
    AttemptStarted,
    AttemptSucceeded,
    Event,
    RetriesExhausted,
    RetryDenied,
    RetryScheduled,
    TimeoutFired,
)
from stayline.telemetry.listener import Listener, emit

__all__ = [
    "AttemptFailed",
    "AttemptStarted",
    "AttemptSucceeded",
    "Event",
    "Listener",
    "RetriesExhausted",
    "RetryDenied",
    "RetryScheduled",
    "TimeoutFired",
    "emit",
]
