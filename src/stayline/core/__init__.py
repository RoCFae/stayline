"""Policy pipeline, deadline context, error types and the injectable clock."""

from stayline.core.clock import Clock, FakeClock, RealClock
from stayline.core.deadline import Deadline, DeadlineScope, current_deadline, deadline
from stayline.core.errors import (
    BreakerOpen,
    BulkheadFull,
    ClockMismatch,
    DeadlineExceeded,
    FakeClockNotIdle,
    FallbackExhausted,
    IdempotencyConflict,
    IdempotencyInProgress,
    IdempotencyLockLost,
    NotAwaitable,
    NotSerializable,
    OperationTimeout,
    ReplayedFailure,
    ResultNotReplayable,
    StaylineError,
)
from stayline.core.pipeline import Layer, Pipeline, RunContext

__all__ = [
    "BreakerOpen",
    "BulkheadFull",
    "Clock",
    "ClockMismatch",
    "Deadline",
    "DeadlineExceeded",
    "DeadlineScope",
    "FakeClock",
    "FakeClockNotIdle",
    "FallbackExhausted",
    "IdempotencyConflict",
    "IdempotencyInProgress",
    "IdempotencyLockLost",
    "Layer",
    "NotAwaitable",
    "NotSerializable",
    "OperationTimeout",
    "Pipeline",
    "RealClock",
    "ReplayedFailure",
    "ResultNotReplayable",
    "RunContext",
    "StaylineError",
    "current_deadline",
    "deadline",
]
