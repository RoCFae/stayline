"""The watchdog: per-leg silence limits on the fake clock, detected exactly on time."""

import asyncio
import math

import pytest

from stayline.core import FakeClock
from stayline.supervision import CloseInfo, DropReport, Watchdog

WALL = 1_767_225_600.0  # FakeClock's default wall time at monotonic 0


def watch(
    legs: dict[str, float], *, startup_grace: float = 0.0
) -> tuple[FakeClock, Watchdog, "asyncio.Task[DropReport]"]:
    clock = FakeClock()
    watchdog = Watchdog("call-1", legs, startup_grace=startup_grace, clock=clock)
    return clock, watchdog, asyncio.create_task(watchdog.wait_stale())


async def test_a_leg_that_never_beats_goes_stale_after_its_limit() -> None:
    clock, _, stale = watch({"caller": 2.0})
    await clock.advance(1.999)
    assert not stale.done()
    await clock.advance(0.001)
    assert stale.done()
    assert (await stale).stale_leg == "caller"


async def test_beats_push_the_limit_back() -> None:
    clock, watchdog, stale = watch({"caller": 2.0})
    for _ in range(5):
        await clock.advance(1.5)
        watchdog.beat("caller")
    assert not stale.done()  # t=7.5, alive throughout

    await clock.advance(2.0)  # exactly stale_after since the last beat at 7.5
    report = await stale
    assert report.detected_at == WALL + 9.5
    assert report.last_seen == {"caller": WALL + 7.5}


async def test_each_leg_has_its_own_limit() -> None:
    clock, watchdog, stale = watch({"caller": 2.0, "model": 5.0})
    for _ in range(4):
        await clock.advance(1.5)
        watchdog.beat("caller")  # the caller keeps talking; the model never answers
    await clock.advance(1.0)  # t=7: model's limit ran out at t=5
    report = stale.result()
    assert report.stale_leg == "model"
    assert report.detected_at == WALL + 5.0
    assert report.last_seen == {"caller": WALL + 4.5, "model": None}


async def test_the_stale_leg_is_the_first_limit_to_run_out_not_the_first_to_go_quiet() -> None:
    clock, watchdog, stale = watch({"caller": 10.0, "model": 2.0})
    watchdog.beat("caller")  # caller's last activity: t=0, limit at t=10
    for _ in range(5):
        await clock.advance(1.0)
        watchdog.beat("model")  # model's last activity: t=5, limit at t=7
    await clock.run_until_idle()

    report = await stale
    assert report.stale_leg == "model"  # though the caller went quiet first
    assert report.silent_for("caller") == 7.0
    assert report.silent_for("model") == 2.0


async def test_ties_go_to_the_first_leg_declared() -> None:
    clock, _, stale = watch({"caller": 3.0, "model": 3.0})
    await clock.run_until_idle()
    assert (await stale).stale_leg == "caller"


async def test_startup_grace_delays_only_the_first_countdown() -> None:
    clock, watchdog, stale = watch({"caller": 2.0, "model": 2.0}, startup_grace=3.0)
    await clock.advance(4.0)
    watchdog.beat("caller")  # caller's first frame at t=4; model has until t=5
    await clock.advance(0.999)
    assert not stale.done()
    await clock.advance(0.001)
    assert stale.result().stale_leg == "model"

    # After its first beat, a leg gets only its own limit: no grace.
    clock, watchdog, stale = watch({"caller": 2.0}, startup_grace=3.0)
    watchdog.beat("caller")
    await clock.advance(2.0)
    assert stale.done()


async def test_stale_leg_checks_without_waiting() -> None:
    clock = FakeClock()
    watchdog = Watchdog("call-1", {"caller": 2.0, "model": 5.0}, clock=clock)
    assert watchdog.stale_leg() is None
    await clock.advance(2.0)
    assert watchdog.stale_leg() == "caller"


async def test_last_seen_and_report_use_wall_clock_times() -> None:
    clock = FakeClock()
    watchdog = Watchdog("call-1", {"caller": 2.0, "model": 5.0}, clock=clock)
    await clock.advance(1.25)
    watchdog.beat("model")
    assert watchdog.last_seen() == {"caller": None, "model": WALL + 1.25}
    assert watchdog.report("model") == DropReport(
        session_id="call-1",
        stale_leg="model",
        last_seen={"caller": None, "model": WALL + 1.25},
        detected_at=WALL + 1.25,
        first_silent_leg="caller",
        evidence=(
            "caller: no activity since the session started 1.25 s before detection",
            "model: last activity 0 s before detection",
            "caller never showed activity; model did",
        ),
    )


async def test_waiting_leaves_nothing_behind_once_cancelled() -> None:
    clock, watchdog, stale = watch({"caller": 2.0})
    await clock.advance(1.0)
    watchdog.beat("caller")
    stale.cancel()
    with pytest.raises(asyncio.CancelledError):
        await stale
    assert clock.pending_sleepers == 0


# --- beats from I/O handlers ------------------------------------------------------------------


def test_an_unknown_leg_is_a_programming_error() -> None:
    watchdog = Watchdog("call-1", {"caller": 2.0}, clock=FakeClock())
    with pytest.raises(ValueError, match="'modle'"):
        watchdog.beat("modle")


async def test_beats_after_closing_are_ignored() -> None:
    clock = FakeClock()
    watchdog = Watchdog("call-1", {"caller": 2.0}, clock=clock)
    watchdog.close()
    assert watchdog.closed
    await clock.advance(1.0)
    watchdog.beat("caller")  # a late frame racing with the session's exit
    watchdog.beat("unknown")  # even a wrong leg name: an I/O handler must not crash here
    assert watchdog.last_seen() == {"caller": None}


# --- close frames ---------------------------------------------------------------------------


async def test_close_frames_are_evidence_not_activity() -> None:
    clock, watchdog, stale = watch({"caller": 2.0, "model": 5.0})
    watchdog.beat("caller")
    watchdog.beat("model")
    await clock.advance(0.5)
    watchdog.record_close("caller", code=1000, reason="bye")
    await clock.advance(0.5)
    watchdog.record_close("caller", code=1006)  # only the first close is kept
    await clock.advance(1.0)  # the close did not reset the caller's countdown
    report = await stale
    assert report.stale_leg == "caller"
    assert report.close_codes == {"caller": CloseInfo(code=1000, reason="bye", at=WALL + 0.5)}
    assert "caller: closed with code 1000 ('bye') 1.5 s before detection" in report.evidence


async def test_closes_for_unknown_legs_and_after_closing() -> None:
    watchdog = Watchdog("call-1", {"caller": 2.0}, clock=FakeClock())
    with pytest.raises(ValueError, match="'modle'"):
        watchdog.record_close("modle", code=1000)
    watchdog.close()
    watchdog.record_close("caller", code=1000)  # a late close racing with the exit
    watchdog.record_close("modle", code=1000)
    assert watchdog.report("caller").close_codes == {}


async def test_the_tie_window_decides_whether_legs_can_be_ordered() -> None:
    for tie_window, expected in ((0.5, None), (0.1, "model")):
        clock = FakeClock()
        watchdog = Watchdog(
            "call-1", {"caller": 9.0, "model": 9.0}, tie_window=tie_window, clock=clock
        )
        watchdog.beat("model")
        await clock.advance(0.3)
        watchdog.beat("caller")
        assert watchdog.report("model").first_silent_leg == expected


# --- suspending and resuming a leg ------------------------------------------------------------


async def test_a_suspended_leg_never_goes_stale() -> None:
    clock, watchdog, stale = watch({"caller": 10.0, "model": 2.0})
    watchdog.suspend("model")
    await clock.advance(9.999)
    assert not stale.done()
    assert watchdog.stale_leg() is None
    await clock.advance(0.001)
    assert stale.result().stale_leg == "caller"


async def test_resuming_restarts_the_countdown_and_wakes_the_wait() -> None:
    clock, watchdog, stale = watch({"caller": 60.0, "model": 2.0})
    watchdog.suspend("model")
    await clock.advance(10.0)  # the wait now sleeps towards the caller's limit at 60
    watchdog.resume("model")
    await clock.advance(1.999)
    assert not stale.done()
    await clock.advance(0.001)  # 2 s after the resume, not at 60
    assert stale.result().stale_leg == "model"


async def test_with_every_leg_suspended_the_wait_sleeps_until_one_resumes() -> None:
    clock, watchdog, stale = watch({"model": 2.0})
    watchdog.suspend("model")
    await clock.advance(100.0)
    assert not stale.done()
    assert clock.pending_sleepers == 0  # nothing to sleep towards
    watchdog.resume("model")
    await clock.advance(2.0)
    assert stale.result().stale_leg == "model"


async def test_resuming_forgets_the_old_connection_s_close_frame() -> None:
    clock = FakeClock()
    watchdog = Watchdog("call-1", {"model": 2.0}, clock=clock)
    watchdog.record_close("model", code=1006)
    watchdog.suspend("model")
    watchdog.resume("model")
    assert watchdog.report("model").close_codes == {}


def test_suspend_and_resume_need_a_known_leg() -> None:
    watchdog = Watchdog("call-1", {"model": 2.0}, clock=FakeClock())
    with pytest.raises(ValueError, match="'modle'"):
        watchdog.suspend("modle")
    with pytest.raises(ValueError, match="'modle'"):
        watchdog.resume("modle")


# --- construction ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("legs", "grace", "message"),
    [
        ({}, 0.0, "at least one leg"),
        ({"caller": 0.0}, 0.0, "caller"),
        ({"caller": -1.0}, 0.0, "caller"),
        ({"caller": math.inf}, 0.0, "caller"),
        ({"caller": math.nan}, 0.0, "caller"),
        ({"caller": 2.0}, -1.0, "startup_grace"),
        ({"caller": 2.0}, math.inf, "startup_grace"),
    ],
)
def test_rejects_bad_settings(legs: dict[str, float], grace: float, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        Watchdog("call-1", legs, startup_grace=grace, clock=FakeClock())


@pytest.mark.parametrize("tie_window", [-0.1, math.inf, math.nan])
def test_rejects_a_bad_tie_window(tie_window: float) -> None:
    with pytest.raises(ValueError, match="tie_window"):
        Watchdog("call-1", {"caller": 2.0}, tie_window=tie_window, clock=FakeClock())
