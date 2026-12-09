"""The watchdog: per-leg silence limits on the fake clock, detected exactly on time."""

import asyncio
import math

import pytest

from stayline.core import FakeClock
from stayline.supervision import DropReport, Watchdog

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
