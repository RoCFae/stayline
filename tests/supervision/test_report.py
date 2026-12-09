import dataclasses

import pytest

from stayline.supervision import DropReport


def test_a_report_needs_only_the_session_and_the_stale_leg() -> None:
    report = DropReport(session_id="call-1", stale_leg="caller")
    assert report.last_seen == {}
    assert report.detected_at == 0.0


def test_fields_are_keyword_only() -> None:
    with pytest.raises(TypeError):
        DropReport("call-1", "caller")  # type: ignore[call-arg]


def test_a_report_is_frozen() -> None:
    report = DropReport(session_id="call-1", stale_leg="caller")
    with pytest.raises(dataclasses.FrozenInstanceError):
        report.stale_leg = "model"  # type: ignore[misc]


def test_silent_for_measures_up_to_detection() -> None:
    report = DropReport(
        session_id="call-1",
        stale_leg="model",
        last_seen={"caller": 1000.0, "model": 994.0, "tts": None},
        detected_at=1000.5,
    )
    assert report.silent_for("caller") == 0.5
    assert report.silent_for("model") == 6.5
    assert report.silent_for("tts") is None  # never showed any activity
    with pytest.raises(KeyError):
        report.silent_for("unknown")


def test_reports_compare_by_value() -> None:
    first = DropReport(session_id="s", stale_leg="a", last_seen={"a": 1.0}, detected_at=2.0)
    second = DropReport(session_id="s", stale_leg="a", last_seen={"a": 1.0}, detected_at=2.0)
    assert first == second
