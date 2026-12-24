"""Drop attribution: ordering legs by their latest activity, and saying only what was seen."""

import pytest

from stayline.supervision import CloseInfo
from stayline.supervision.attribution import describe, first_silent_leg


@pytest.mark.parametrize(
    ("last_seen", "expected"),
    [
        ({}, None),
        ({"caller": 10.0}, "caller"),  # a single leg is trivially first
        ({"caller": None}, "caller"),
        ({"caller": 10.0, "model": 4.0}, "model"),
        ({"caller": 10.0, "model": None}, "model"),  # never showed activity: quiet from the start
        ({"caller": None, "model": None}, None),  # neither ever spoke: no order
        ({"caller": 10.0, "model": 9.6}, None),  # within the tie window
        ({"caller": 10.0, "model": 9.5}, None),  # exactly the tie window is still a tie
        ({"caller": 10.0, "model": 9.4}, "model"),
        ({"caller": 10.0, "model": 4.0, "tts": 4.2}, None),  # the two oldest are close together
        ({"caller": 10.0, "model": 4.0, "tts": 8.0}, "model"),
    ],
)
def test_first_silent_leg(last_seen: dict[str, float | None], expected: str | None) -> None:
    assert first_silent_leg(last_seen, tie_window=0.5) == expected


def test_a_zero_tie_window_orders_any_gap() -> None:
    assert first_silent_leg({"caller": 10.0, "model": 9.999}, tie_window=0.0) == "model"
    assert first_silent_leg({"caller": 10.0, "model": 10.0}, tie_window=0.0) is None


def test_describe_lists_activity_closes_and_the_order() -> None:
    lines = describe(
        {"caller": 99.5, "model": None},
        as_of=100.0,
        first="model",
        tie_window=0.5,
        close_codes={"model": CloseInfo(code=1006, reason="abnormal closure", at=97.0)},
        started_at=90.0,
    )
    assert lines == (
        "caller: last activity 0.5 s before detection",
        "model: no activity since the session started 10 s before detection",
        "model: closed with code 1006 ('abnormal closure') 3 s before detection",
        "model never showed activity; caller did",
    )


def test_describe_without_a_start_time_or_close_code() -> None:
    lines = describe(
        {"caller": None, "model": None},
        as_of=100.0,
        first=None,
        tie_window=0.5,
        close_codes={"caller": CloseInfo(at=99.0)},
    )
    assert lines == (
        "caller: no activity recorded",
        "model: no activity recorded",
        "caller: closed with no code 1 s before detection",
        "caller and model never showed activity; which went quiet first is unknown",
    )


def test_describe_a_single_leg() -> None:
    assert describe({"caller": 98.0}, as_of=100.0, first="caller", tie_window=0.5) == (
        "caller: last activity 2 s before detection",
        "caller is the only leg",
    )


def test_no_observation_claims_a_cause() -> None:
    lines = describe(
        {"caller": 99.0, "model": 90.0},
        as_of=100.0,
        first="model",
        tie_window=0.5,
        close_codes={"model": CloseInfo(code=1011, at=91.0)},
    )
    for word in ("because", "caused", "due to", "failed"):
        assert all(word not in line for line in lines)
