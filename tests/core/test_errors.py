import pickle

import pytest

from stayline.core import (
    ClockMismatch,
    DeadlineExceeded,
    FakeClockNotIdle,
    OperationTimeout,
    StaylineError,
)


@pytest.mark.parametrize(
    "error_type", [ClockMismatch, DeadlineExceeded, FakeClockNotIdle, OperationTimeout]
)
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


@pytest.mark.parametrize(
    "error_type", [ClockMismatch, DeadlineExceeded, FakeClockNotIdle, OperationTimeout]
)
def test_errors_survive_pickling(error_type: type[StaylineError]) -> None:
    # Errors cross process boundaries in the sync adapters (Celery), so they must pickle.
    restored = pickle.loads(pickle.dumps(error_type("message")))
    assert type(restored) is error_type
    assert str(restored) == "message"
