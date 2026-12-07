"""Policy pipeline, deadline context, error types and the injectable clock."""

from stayline.core.clock import Clock, FakeClock, RealClock
from stayline.core.deadline import Deadline, DeadlineScope, current_deadline, deadline
from stayline.core.errors import (
    ClockMismatch,
    DeadlineExceeded,
    FakeClockNotIdle,
    OperationTimeout,
    StaylineError,
)

__all__ = [
    "Clock",
    "ClockMismatch",
    "Deadline",
    "DeadlineExceeded",
    "DeadlineScope",
    "FakeClock",
    "FakeClockNotIdle",
    "OperationTimeout",
    "RealClock",
    "StaylineError",
    "current_deadline",
    "deadline",
]
