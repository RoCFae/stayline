import dataclasses
import logging

import pytest

from stayline.telemetry import (
    AttemptFailed,
    AttemptStarted,
    AttemptSucceeded,
    Event,
    Listener,
    RetriesExhausted,
    RetryDenied,
    RetryScheduled,
    TimeoutFired,
    emit,
)

BOOM = ConnectionError("boom")

ALL_EVENTS: list[Event] = [
    AttemptStarted(policy_name="p", attempt=1, at=0.0),
    AttemptFailed(policy_name="p", attempt=1, at=1.0, error=BOOM, duration=1.0),
    AttemptSucceeded(policy_name="p", attempt=2, at=2.0, duration=0.5),
    RetryScheduled(policy_name="p", attempt=1, at=1.0, delay=0.2, error=BOOM),
    RetryDenied(policy_name="p", attempt=2, at=3.0, reason="budget", error=BOOM),
    RetriesExhausted(policy_name="p", attempt=3, at=4.0, error=None),
    TimeoutFired(policy_name="p", attempt=1, at=8.0, limit=8.0, cause="timeout"),
]


@pytest.mark.parametrize("event", ALL_EVENTS, ids=lambda e: type(e).__name__)
def test_events_share_the_common_fields(event: Event) -> None:
    assert isinstance(event, Event)
    assert event.policy_name == "p"
    assert event.attempt >= 1
    assert isinstance(event.at, float)


@pytest.mark.parametrize("event", ALL_EVENTS, ids=lambda e: type(e).__name__)
def test_events_are_frozen_and_slotted(event: Event) -> None:
    with pytest.raises(dataclasses.FrozenInstanceError):
        event.attempt = 99  # type: ignore[misc]
    assert not hasattr(event, "__dict__")


def test_events_are_keyword_only() -> None:
    with pytest.raises(TypeError):
        AttemptStarted("p", 1, 0.0)  # type: ignore[call-arg]


def test_events_compare_by_value() -> None:
    assert AttemptStarted(policy_name="p", attempt=1, at=0.0) == AttemptStarted(
        policy_name="p", attempt=1, at=0.0
    )


def test_emit_calls_the_listener() -> None:
    seen: list[Event] = []
    event = ALL_EVENTS[0]
    emit(seen.append, event)
    assert seen == [event]


def test_emit_without_a_listener_is_a_no_op() -> None:
    emit(None, ALL_EVENTS[0])


def test_listener_errors_are_swallowed_and_logged(caplog: pytest.LogCaptureFixture) -> None:
    def broken(event: Event) -> None:
        raise RuntimeError("listener bug")

    listener: Listener = broken
    with caplog.at_level(logging.ERROR, logger="stayline"):
        emit(listener, ALL_EVENTS[0])

    [record] = caplog.records
    assert record.name.startswith("stayline")
    assert "AttemptStarted" in record.getMessage()
    assert record.exc_info is not None
    assert isinstance(record.exc_info[1], RuntimeError)


def test_base_exceptions_from_listeners_propagate() -> None:
    # Only ordinary errors are swallowed; KeyboardInterrupt and friends must not be.
    class Stop(BaseException):
        pass

    def stopper(event: Event) -> None:
        raise Stop

    with pytest.raises(Stop):
        emit(stopper, ALL_EVENTS[0])


def test_stayline_logger_has_a_null_handler() -> None:
    import stayline  # noqa: F401  (importing the package installs the handler)

    handlers = logging.getLogger("stayline").handlers
    assert any(isinstance(h, logging.NullHandler) for h in handlers)
