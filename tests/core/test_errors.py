import pickle

import pytest

from stayline.core import (
    BreakerOpen,
    BulkheadFull,
    ClockMismatch,
    DeadlineExceeded,
    FakeClockNotIdle,
    FallbackExhausted,
    IdempotencyConflict,
    IdempotencyInProgress,
    IdempotencyLockLost,
    LeaseHeld,
    NotAwaitable,
    NotSerializable,
    OperationTimeout,
    ReplayedFailure,
    ResultNotReplayable,
    SessionLeaseLost,
    SessionStale,
    StaylineError,
)
from stayline.supervision import DropReport

ALL_ERRORS = [
    BreakerOpen,
    BulkheadFull,
    ClockMismatch,
    DeadlineExceeded,
    FakeClockNotIdle,
    IdempotencyConflict,
    IdempotencyInProgress,
    IdempotencyLockLost,
    LeaseHeld,
    NotAwaitable,
    NotSerializable,
    OperationTimeout,
    ResultNotReplayable,
    SessionLeaseLost,
]


@pytest.mark.parametrize("error_type", ALL_ERRORS)
def test_every_error_is_a_stayline_error(error_type: type[StaylineError]) -> None:
    assert issubclass(error_type, StaylineError)


@pytest.mark.parametrize("error_type", [OperationTimeout, DeadlineExceeded])
def test_timeouts_are_builtin_timeout_errors(error_type: type[StaylineError]) -> None:
    # `except TimeoutError` must catch both, per the plan.
    with pytest.raises(TimeoutError):
        raise error_type("too slow")


def test_deadline_exceeded_is_not_an_operation_timeout() -> None:
    assert not issubclass(DeadlineExceeded, OperationTimeout)
    assert not issubclass(OperationTimeout, DeadlineExceeded)


def test_clock_mismatch_is_a_value_error() -> None:
    assert issubclass(ClockMismatch, ValueError)


def test_fallback_exhausted_is_a_stayline_error() -> None:
    assert issubclass(FallbackExhausted, StaylineError)


def test_not_awaitable_is_a_type_error() -> None:
    assert issubclass(NotAwaitable, TypeError)


@pytest.mark.parametrize("error_type", ALL_ERRORS)
def test_errors_survive_pickling(error_type: type[StaylineError]) -> None:
    # Errors cross process boundaries in the sync adapters (Celery), so they must pickle.
    restored = pickle.loads(pickle.dumps(error_type("message")))
    assert type(restored) is error_type
    assert str(restored) == "message"


def test_replayed_failure_keeps_its_details_and_pickles() -> None:
    error = ReplayedFailure("PaymentDeclined", "card declined")
    assert str(error) == "PaymentDeclined: card declined"
    restored = pickle.loads(pickle.dumps(error))
    assert (restored.error_type, restored.message) == ("PaymentDeclined", "card declined")


def test_session_stale_carries_its_report_and_pickles() -> None:
    report = DropReport(
        session_id="call-1", stale_leg="model", last_seen={"caller": 10.0, "model": None}
    )
    error = SessionStale("session 'call-1' went stale", report=report)
    assert issubclass(SessionStale, StaylineError)
    assert error.report is report

    restored = pickle.loads(pickle.dumps(error))
    assert type(restored) is SessionStale
    assert str(restored) == "session 'call-1' went stale"
    assert restored.report == report


def test_session_stale_is_not_a_timeout_error() -> None:
    # Retry policies retry TimeoutError by default; a dead stream must not be retried blindly.
    assert not issubclass(SessionStale, TimeoutError)
