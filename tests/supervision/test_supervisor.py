"""The session supervisor on the fake clock: staleness, the lease, and how a session ends."""

import asyncio
import logging
import os
import socket
from collections.abc import Callable, Mapping
from typing import Any

import pytest

from stayline.core import FakeClock, LeaseHeld, SessionLeaseLost, SessionStale
from stayline.supervision import DropReport, MemoryLeaseStore, SessionSupervisor
from stayline.telemetry import (
    Event,
    LeaseLost,
    LeaseRenewFailed,
    LeaseTakenOver,
    LegStale,
    SessionEnded,
    SessionStarted,
)

WALL = 1_767_225_600.0  # FakeClock's default wall time at monotonic 0


class FlakyLeaseStore(MemoryLeaseStore):
    """A memory lease store whose lease can vanish, and which can become unreachable."""

    down = False

    def lose(self, session_id: str) -> None:
        del self._leases[session_id]

    async def renew(
        self, session_id: str, *, token: str, ttl: float, last_seen: Mapping[str, float | None]
    ) -> bool:
        if self.down:
            raise ConnectionError("lease store unreachable")
        return await super().renew(session_id, token=token, ttl=ttl, last_seen=last_seen)

    async def release(self, session_id: str, *, token: str) -> bool:
        if self.down:
            raise ConnectionError("lease store unreachable")
        return await super().release(session_id, token=token)


def setup(**kwargs: Any) -> tuple[FakeClock, FlakyLeaseStore, SessionSupervisor, list[Event]]:
    clock = FakeClock()
    store = FlakyLeaseStore(clock=clock)
    events: list[Event] = []
    supervisor = SessionSupervisor(store, owner="w1", listener=events.append, **kwargs)
    return clock, store, supervisor, events


def kinds(events: list[Event]) -> list[str]:
    return [type(event).__name__ for event in events]


def ended(events: list[Event]) -> str:
    last = events[-1]
    assert isinstance(last, SessionEnded)
    return last.reason


def schedule(clock: FakeClock, when: float, action: Callable[[], object]) -> "asyncio.Task[None]":
    """Run ``action`` at clock time ``when``, to inject a fault mid-session."""

    async def run() -> None:
        await clock.sleep(when - clock.monotonic())
        action()

    task = asyncio.create_task(run())
    _faults.add(task)  # keep a reference until it is done
    task.add_done_callback(_faults.discard)
    return task


_faults: set["asyncio.Task[None]"] = set()


# --- a session that ends normally ---------------------------------------------------------------


async def test_a_session_holds_a_renewed_lease_and_releases_it_at_the_end() -> None:
    clock, store, supervisor, events = setup()

    async def call() -> str:
        async with supervisor.session(
            "call-1", legs={"caller": 2.0}, metadata={"vendor": "conn-7"}
        ) as session:
            record = await store.get("call-1")
            assert record is not None
            assert (record.owner, record.metadata) == ("w1", {"vendor": "conn-7"})
            for _ in range(12):
                await clock.sleep(1.0)
                session.beat("caller")
            return "done"

    task = asyncio.create_task(call())
    await clock.advance(12)
    assert await task == "done"
    assert await store.get("call-1") is None
    assert kinds(events) == ["SessionStarted", "LeaseRenewed", "LeaseRenewed", "SessionEnded"]
    assert ended(events) == "completed"
    assert clock.pending_sleepers == 0


async def test_each_renewal_saves_the_legs_latest_activity() -> None:
    clock, store, supervisor, _ = setup()

    async def call() -> None:
        async with supervisor.session("call-1", legs={"caller": 100.0, "model": 100.0}) as s:
            s.beat("caller")
            await clock.sleep(6.0)

    task = asyncio.create_task(call())
    await clock.advance(5.5)  # the first renewal ran at lease_ttl / 3 = 5
    record = await store.get("call-1")
    assert record is not None
    assert record.last_seen == {"caller": WALL, "model": None}
    await clock.advance(1.0)
    await task


async def test_events_carry_the_session_its_owner_and_the_supervisor_name() -> None:
    _, _, supervisor, events = setup(name="voice")
    async with supervisor.session("call-1", legs={"caller": 2.0}):
        pass
    started = events[0]
    assert isinstance(started, SessionStarted)
    assert (started.policy_name, started.session_id, started.owner) == ("voice", "call-1", "w1")
    assert started.attempt == 0


# --- staleness ----------------------------------------------------------------------------------


async def test_a_quiet_leg_cancels_the_body_and_raises_session_stale() -> None:
    reports: list[tuple[float, DropReport, bool]] = []
    body_running = True

    async def on_stale(report: DropReport) -> None:
        reports.append((clock.monotonic(), report, body_running))

    clock, store, supervisor, events = setup(on_stale=on_stale)

    async def call() -> None:
        nonlocal body_running
        try:
            async with supervisor.session("call-1", legs={"caller": 2.0, "model": 5.0}) as s:
                s.beat("caller")
                s.beat("model")
                await clock.sleep(60)  # both streams stop without a close frame
        finally:
            body_running = False

    task = asyncio.create_task(call())
    await clock.advance(2.0)
    with pytest.raises(SessionStale, match="'caller'") as caught:
        await task

    report = caught.value.report
    assert report == DropReport(
        session_id="call-1",
        stale_leg="caller",
        last_seen={"caller": WALL, "model": WALL},
        detected_at=WALL + 2.0,
        first_silent_leg=None,  # both went quiet at the same moment
        evidence=(
            "caller: last activity 2 s before detection",
            "model: last activity 2 s before detection",
            "caller and model went quiet within 0.5 s of each other; "
            "which was first cannot be told apart",
        ),
    )
    assert reports == [(2.0, report, True)]  # on_stale ran first, while the body still ran
    assert isinstance(caught.value.__cause__, asyncio.CancelledError)
    stale = [event for event in events if isinstance(event, LegStale)]
    assert [(e.leg, e.silent_for) for e in stale] == [("caller", 2.0)]
    assert ended(events) == "stale"
    assert await store.get("call-1") is None
    assert clock.pending_sleepers == 0


async def test_the_report_names_the_first_silent_leg_and_its_close_frame() -> None:
    clock, _, supervisor, _ = setup()

    async def call() -> None:
        async with supervisor.session("call-1", legs={"caller": 6.0, "model": 3.0}) as s:
            s.beat("model")
            s.beat("caller")
            await clock.sleep(1.0)
            s.beat("caller")  # the model went quiet at t=0, the caller at t=1
            s.record_close("model", code=1006, reason="abnormal closure")
            await clock.sleep(60)

    task = asyncio.create_task(call())
    await clock.advance(3.0)  # the model's limit runs out at t=3
    with pytest.raises(SessionStale) as caught:
        await task
    report = caught.value.report
    assert (report.stale_leg, report.first_silent_leg) == ("model", "model")
    assert report.close_codes["model"].code == 1006
    assert report.evidence[-1] == "model went quiet first, 1 s before caller"


async def test_record_close_after_the_session_ended_is_ignored() -> None:
    _, _, supervisor, _ = setup()
    async with supervisor.session("call-1", legs={"caller": 2.0}) as session:
        pass
    session.record_close("caller", code=1000)  # a close frame racing with the exit
    session.record_close("modle", code=1000)


async def test_startup_grace_gives_slow_connections_time() -> None:
    clock, _, supervisor, _ = setup()

    async def call() -> None:
        async with supervisor.session("call-1", legs={"caller": 2.0}, startup_grace=3.0):
            await clock.sleep(60)

    task = asyncio.create_task(call())
    await clock.advance(4.999)
    assert not task.done()
    await clock.advance(0.001)
    with pytest.raises(SessionStale):
        await task


async def test_a_slow_on_stale_is_cut_off_at_on_stale_timeout(
    caplog: pytest.LogCaptureFixture,
) -> None:
    finished: list[bool] = []

    async def on_stale(report: DropReport) -> None:
        try:
            await clock.sleep(100)
            finished.append(True)
        except asyncio.CancelledError:
            finished.append(False)
            raise

    clock, _, supervisor, _ = setup(on_stale=on_stale, on_stale_timeout=3.0)

    async def call() -> None:
        async with supervisor.session("call-1", legs={"caller": 2.0}):
            await clock.sleep(60)

    task = asyncio.create_task(call())
    await clock.advance(4.999)
    assert not task.done()
    await clock.advance(0.001)  # detected at 2, on_stale cut off at 2 + 3
    with pytest.raises(SessionStale):
        await task
    assert finished == [False]
    assert "did not finish within 3s" in caplog.text
    assert clock.pending_sleepers == 0


async def test_an_on_stale_that_raises_is_logged_and_the_session_still_ends(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def on_stale(report: DropReport) -> None:
        raise RuntimeError("cleanup failed")

    clock, _, supervisor, events = setup(on_stale=on_stale)

    async def call() -> None:
        async with supervisor.session("call-1", legs={"caller": 2.0}):
            await clock.sleep(60)

    task = asyncio.create_task(call())
    await clock.advance(2.0)
    with pytest.raises(SessionStale):
        await task
    assert "on_stale for session 'call-1' raised" in caplog.text
    assert "cleanup failed" in caplog.text
    assert ended(events) == "stale"


async def test_without_a_lease_store_only_the_watchdog_runs() -> None:
    clock = FakeClock()
    events: list[Event] = []
    supervisor = SessionSupervisor(clock=clock, owner="w1", listener=events.append)

    async def call() -> None:
        async with supervisor.session("call-1", legs={"caller": 2.0}):
            await clock.sleep(60)

    task = asyncio.create_task(call())
    await clock.advance(2.0)
    with pytest.raises(SessionStale):
        await task
    assert kinds(events) == ["SessionStarted", "LegStale", "SessionEnded"]


# --- the lease ----------------------------------------------------------------------------------


async def test_a_live_lease_held_elsewhere_refuses_the_session() -> None:
    _, store, supervisor, events = setup()
    await store.acquire("call-1", token="other", owner="w2", ttl=15)
    with pytest.raises(LeaseHeld, match="'w2'"):
        async with supervisor.session("call-1", legs={"caller": 2.0}):
            pytest.fail("the body must not run")
    assert events == []


async def test_an_expired_lease_is_taken_over_and_reported() -> None:
    clock, store, supervisor, events = setup()
    await store.acquire("call-1", token="dead", owner="w-dead", ttl=1)
    await clock.advance(2.0)
    async with supervisor.session("call-1", legs={"caller": 2.0}):
        record = await store.get("call-1")
        assert record is not None
        assert record.owner == "w1"
    taken = events[0]
    assert isinstance(taken, LeaseTakenOver)
    assert taken.previous_owner == "w-dead"


async def test_a_lease_the_store_no_longer_has_is_lost_at_once() -> None:
    clock, store, supervisor, events = setup()

    async def call() -> None:
        async with supervisor.session("call-1", legs={"caller": 100.0}):
            await clock.sleep(60)

    task = asyncio.create_task(call())
    schedule(clock, 6.0, lambda: store.lose("call-1"))
    await clock.advance(9.999)
    assert not task.done()
    await clock.advance(0.001)  # the next renewal, at 10, finds the lease gone
    with pytest.raises(SessionLeaseLost, match="'call-1'"):
        await task

    lost = [event for event in events if isinstance(event, LeaseLost)]
    assert [(e.cause, e.action) for e in lost] == [("gone", "cancel")]
    assert ended(events) == "lease_lost"
    assert clock.pending_sleepers == 0


async def test_an_unreachable_store_loses_the_lease_only_after_lease_ttl(
    caplog: pytest.LogCaptureFixture,
) -> None:
    clock, store, supervisor, events = setup()
    store.down = True

    async def call() -> None:
        async with supervisor.session("call-1", legs={"caller": 100.0}):
            await clock.sleep(60)

    task = asyncio.create_task(call())
    await clock.advance(14.999)
    assert not task.done()  # renewals at 5 and 10 failed; the lease may still be live
    assert kinds(events).count("LeaseRenewFailed") == 2
    await clock.advance(0.001)  # a full lease_ttl without a successful renewal
    with pytest.raises(SessionLeaseLost):
        await task

    failed = [event for event in events if isinstance(event, LeaseRenewFailed)]
    assert all(isinstance(event.error, ConnectionError) for event in failed)
    lost = [event for event in events if isinstance(event, LeaseLost)]
    assert [(e.cause, e.action) for e in lost] == [("unreachable", "cancel")]
    assert "could not renew the lease" in caplog.text
    assert "could not release the lease" in caplog.text  # best-effort; it will expire


async def test_a_brief_store_outage_does_not_lose_the_lease() -> None:
    clock, store, supervisor, events = setup()

    async def call() -> str:
        async with supervisor.session("call-1", legs={"caller": 100.0}):
            await clock.sleep(20)
            return "done"

    task = asyncio.create_task(call())
    schedule(clock, 4.0, lambda: setattr(store, "down", True))
    schedule(clock, 6.0, lambda: setattr(store, "down", False))
    await clock.advance(20)
    assert await task == "done"
    assert kinds(events).count("LeaseRenewFailed") == 1  # at 5; the renewal at 10 succeeded
    assert not any(isinstance(event, LeaseLost) for event in events)


async def test_on_lease_lost_continue_lets_the_body_finish() -> None:
    clock, store, supervisor, events = setup(on_lease_lost="continue")

    async def call() -> str:
        async with supervisor.session("call-1", legs={"caller": 100.0}):
            await clock.sleep(20)
            return "done"

    task = asyncio.create_task(call())
    schedule(clock, 6.0, lambda: store.lose("call-1"))
    await clock.advance(20)
    assert await task == "done"
    lost = [event for event in events if isinstance(event, LeaseLost)]
    assert [(e.cause, e.action) for e in lost] == [("gone", "continue")]
    assert kinds(events).count("LeaseRenewed") == 1  # renewals stop once the lease is lost
    assert ended(events) == "completed"


async def test_the_first_cause_detected_wins() -> None:
    async def on_stale(report: DropReport) -> None:
        await clock.sleep(20)  # slow cleanup; the lease is lost meanwhile

    clock, store, supervisor, events = setup(on_stale=on_stale, on_stale_timeout=30)

    async def call() -> None:
        async with supervisor.session("call-1", legs={"caller": 2.0}):
            await clock.sleep(60)

    task = asyncio.create_task(call())
    schedule(clock, 3.0, lambda: store.lose("call-1"))
    await clock.advance(22)
    with pytest.raises(SessionStale):
        await task
    assert any(isinstance(event, LeaseLost) for event in events)  # still reported
    assert ended(events) == "stale"


# --- other ways a session ends ------------------------------------------------------------------


async def test_a_cancellation_from_outside_propagates() -> None:
    clock, store, supervisor, events = setup()

    async def call() -> None:
        async with supervisor.session("call-1", legs={"caller": 2.0}) as s:
            s.beat("caller")
            await clock.sleep(1.0)
            await asyncio.Event().wait()

    task = asyncio.create_task(call())
    await clock.advance(1.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert ended(events) == "cancelled"
    assert await store.get("call-1") is None
    assert clock.pending_sleepers == 0


async def test_an_outside_cancellation_at_the_moment_of_staleness_still_propagates() -> None:
    clock = FakeClock()
    task: asyncio.Task[None] | None = None

    def cancel_from_outside(event: Event) -> None:
        if isinstance(event, LegStale) and task is not None:
            task.cancel()  # requested just before the supervisor's own cancellation

    supervisor = SessionSupervisor(clock=clock, owner="w1", listener=cancel_from_outside)

    async def call() -> None:
        async with supervisor.session("call-1", legs={"caller": 2.0}):
            await clock.sleep(60)

    task = asyncio.create_task(call())
    await clock.advance(2.0)
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_an_error_in_the_body_propagates_and_releases_the_lease() -> None:
    _, store, supervisor, events = setup()
    with pytest.raises(ValueError, match="bad frame"):
        async with supervisor.session("call-1", legs={"caller": 2.0}):
            raise ValueError("bad frame")
    assert ended(events) == "error"
    assert await store.get("call-1") is None


async def test_a_body_that_absorbs_the_cancellation_finishes_normally() -> None:
    clock, _, supervisor, events = setup()

    async def call() -> str:
        async with supervisor.session("call-1", legs={"caller": 2.0}):
            try:
                await clock.sleep(60)
            except asyncio.CancelledError:
                return "flushed and closed"
        return "unreachable"

    task = asyncio.create_task(call())
    await clock.advance(2.0)
    assert await task == "flushed and closed"
    assert ended(events) == "completed"


# --- beats and misuse ---------------------------------------------------------------------------


async def test_beats_after_the_session_ended_are_ignored() -> None:
    _, _, supervisor, _ = setup()
    async with supervisor.session("call-1", legs={"caller": 2.0}) as session:
        with pytest.raises(ValueError, match="'modle'"):
            session.beat("modle")
    session.beat("caller")  # a late frame racing with the exit
    session.beat("modle")
    assert session.last_seen() == {"caller": None}


async def test_a_session_can_be_entered_only_once() -> None:
    _, _, supervisor, _ = setup()
    session = supervisor.session("call-1", legs={"caller": 2.0})
    async with session:
        pass
    with pytest.raises(RuntimeError, match="once"):
        async with session:
            pass


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"lease_ttl": 0}, "lease_ttl"),
        ({"lease_ttl": float("inf")}, "lease_ttl"),
        ({"on_stale_timeout": -1}, "on_stale_timeout"),
        ({"on_lease_lost": "ignore"}, "on_lease_lost"),
    ],
)
def test_rejects_bad_settings(kwargs: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        SessionSupervisor(**kwargs)


def test_bad_legs_are_rejected_when_the_session_is_created() -> None:
    with pytest.raises(ValueError, match="at least one leg"):
        SessionSupervisor().session("call-1", legs={})


def test_clock_and_owner_defaults() -> None:
    clock = FakeClock()
    store = MemoryLeaseStore(clock=clock)
    assert SessionSupervisor(store).clock is clock  # the store's clock
    explicit = FakeClock()
    assert SessionSupervisor(store, clock=explicit).clock is explicit  # an explicit clock wins
    assert SessionSupervisor().owner == f"{socket.gethostname()}:{os.getpid()}"


def test_listener_errors_do_not_break_a_session(caplog: pytest.LogCaptureFixture) -> None:
    def broken(event: Event) -> None:
        raise RuntimeError("listener bug")

    async def run() -> str:
        supervisor = SessionSupervisor(clock=FakeClock(), listener=broken)
        async with supervisor.session("call-1", legs={"caller": 2.0}):
            return "ok"

    with caplog.at_level(logging.ERROR):
        assert asyncio.run(run()) == "ok"
    assert "listener bug" in caplog.text
