import dataclasses
from typing import TypedDict

import pytest

from stayline.telemetry import (
    LeaseLost,
    LeaseRenewed,
    LeaseRenewFailed,
    LeaseTakenOver,
    LegStale,
    SessionEnded,
    SessionEvent,
    SessionStarted,
)


class Common(TypedDict):
    policy_name: str
    attempt: int
    at: float
    session_id: str
    owner: str


COMMON: Common = {
    "policy_name": "supervisor",
    "attempt": 0,
    "at": 1.0,
    "session_id": "call-1",
    "owner": "worker-1:42",
}

SESSION_EVENTS: list[SessionEvent] = [
    SessionStarted(**COMMON),
    LegStale(**COMMON, leg="model", silent_for=5.0),
    LegStale(**COMMON, leg="model", silent_for=None),
    SessionEnded(**COMMON, reason="stale"),
    LeaseRenewed(**COMMON),
    LeaseRenewFailed(**COMMON, error=ConnectionError("down")),
    LeaseLost(**COMMON, cause="gone", action="cancel"),
    LeaseTakenOver(**COMMON, previous_owner="worker-2:7"),
]


@pytest.mark.parametrize("event", SESSION_EVENTS, ids=lambda e: type(e).__name__)
def test_session_events_carry_the_session_and_its_owner(event: SessionEvent) -> None:
    assert (event.session_id, event.owner) == ("call-1", "worker-1:42")
    assert event.attempt == 0


@pytest.mark.parametrize("event", SESSION_EVENTS, ids=lambda e: type(e).__name__)
def test_session_events_are_frozen_and_slotted(event: SessionEvent) -> None:
    with pytest.raises(dataclasses.FrozenInstanceError):
        event.session_id = "other"  # type: ignore[misc]
    assert not hasattr(event, "__dict__")


def test_session_events_need_an_owner() -> None:
    with pytest.raises(TypeError):
        SessionStarted(  # type: ignore[call-arg]
            policy_name="supervisor", attempt=0, at=1.0, session_id="call-1"
        )
