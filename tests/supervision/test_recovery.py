"""Per-leg recovery on the fake clock: a stale leg is reconnected while the session goes on."""

import asyncio
from typing import Any

import pytest

from stayline.core import FakeClock, SessionLeaseLost, SessionStale
from stayline.retry import Constant
from stayline.supervision import (
    DropReport,
    MemoryLeaseStore,
    ReconnectPolicy,
    Recover,
    SessionSupervisor,
)
from stayline.telemetry import (
    Event,
    LegRecovered,
    LegRecovering,
    LegRecoveryFailed,
    LegStale,
    SessionEnded,
)


def setup(**kwargs: Any) -> tuple[FakeClock, SessionSupervisor, list[Event]]:
    clock = FakeClock()
    events: list[Event] = []
    supervisor = SessionSupervisor(clock=clock, owner="w1", listener=events.append, **kwargs)
    return clock, supervisor, events


def of(events: list[Event], kind: type[Event]) -> list[Any]:
    return [event for event in events if isinstance(event, kind)]


class Reconnector:
    """A recovery function that takes ``duration`` seconds, and can fail or be interrupted."""

    def __init__(self, clock: FakeClock, duration: float = 1.0, fail: bool = False) -> None:
        self.clock = clock
        self.duration = duration
        self.fail = fail
        self.calls: list[float] = []
        self.cancelled = False

    async def __call__(self) -> None:
        self.calls.append(self.clock.monotonic())
        try:
            await self.clock.sleep(self.duration)
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        if self.fail:
            raise ConnectionRefusedError("model endpoint down")


async def caller_talks(session: Any, clock: FakeClock, seconds: int) -> None:
    for _ in range(seconds):
        await clock.sleep(1.0)
        session.beat("caller")


# --- recovering -------------------------------------------------------------------------------


async def test_a_stale_leg_is_recovered_while_the_session_goes_on() -> None:
    clock, supervisor, events = setup()
    reconnect = Reconnector(clock, duration=1.0)

    async def call() -> str:
        async with supervisor.session(
            "call-1", legs={"caller": 2.0, "model": 5.0}, recover={"model": reconnect}
        ) as s:
            await caller_talks(s, clock, 12)  # the model never answers
            return "call finished"

    task = asyncio.create_task(call())
    await clock.advance(12)
    assert await task == "call finished"

    # Stale at 5, recovered at 6, stale again at 11 (no beats), recovered at 12.
    assert reconnect.calls == [5.0, 11.0]
    recovering = of(events, LegRecovering)
    assert [(e.attempt, e.leg) for e in recovering] == [(1, "model"), (2, "model")]
    assert recovering[0].report.stale_leg == "model"
    assert recovering[0].report.detected_at == clock.now() - 7.0  # at t=5
    assert [(e.attempt, e.duration) for e in of(events, LegRecovered)] == [(1, 1.0), (2, 1.0)]
    assert of(events, LegStale) == []  # the session never went stale
    assert of(events, SessionEnded)[-1].reason == "completed"
    assert clock.pending_sleepers == 0


async def test_the_countdown_restarts_when_recovery_returns() -> None:
    clock, supervisor, _ = setup()
    reconnect = Reconnector(clock, duration=2.0)

    async def call() -> None:
        async with supervisor.session(
            "call-1", legs={"model": 3.0}, recover={"model": reconnect}, max_recoveries=1
        ):
            await clock.sleep(60)

    task = asyncio.create_task(call())
    await clock.advance(7.999)  # stale at 3, recovered at 5, a fresh 3 s from there
    assert not task.done()
    await clock.advance(0.001)
    assert task.done()  # fail here rather than hang if the fresh countdown is missed
    with pytest.raises(SessionStale):
        await task


async def test_other_legs_stay_watched_during_a_recovery() -> None:
    clock, supervisor, events = setup()
    reconnect = Reconnector(clock, duration=30.0)  # a slow reconnect

    async def call() -> None:
        async with supervisor.session(
            "call-1", legs={"caller": 2.0, "model": 5.0}, recover={"model": reconnect}
        ) as s:
            await caller_talks(s, clock, 6)  # the caller hangs up silently at t=6
            await clock.sleep(60)

    task = asyncio.create_task(call())
    await clock.advance(8.0)
    with pytest.raises(SessionStale) as caught:
        await task
    assert caught.value.report.stale_leg == "caller"
    assert reconnect.cancelled  # the session ended, so the recovery was cancelled
    assert [e.leg for e in of(events, LegStale)] == ["caller"]
    assert clock.pending_sleepers == 0


async def test_a_resumed_leg_s_shorter_limit_is_not_missed() -> None:
    # While the model recovers, the watchdog sleeps until the caller's distant limit; the
    # model's fresh, shorter countdown must still be noticed on time.
    clock, supervisor, _ = setup()
    reconnect = Reconnector(clock, duration=1.0)

    async def call() -> None:
        async with supervisor.session(
            "call-1",
            legs={"caller": 60.0, "model": 2.0},
            recover={"model": reconnect},
            max_recoveries=1,
        ) as s:
            s.beat("caller")
            await clock.sleep(100)

    task = asyncio.create_task(call())
    await clock.advance(4.999)  # stale at 2, recovered at 3, fresh limit at 5
    assert not task.done()
    await clock.advance(0.001)
    assert task.done()  # fail here rather than hang if the fresh countdown is missed
    with pytest.raises(SessionStale) as caught:
        await task
    assert caught.value.report.stale_leg == "model"


# --- when recovery is not possible -----------------------------------------------------------


async def test_a_recovery_that_raises_ends_the_session_with_its_error_as_the_cause() -> None:
    reports: list[DropReport] = []

    async def on_stale(report: DropReport) -> None:
        reports.append(report)

    clock, supervisor, events = setup(on_stale=on_stale)
    reconnect = Reconnector(clock, duration=1.0, fail=True)

    async def call() -> None:
        async with supervisor.session(
            "call-1", legs={"caller": 60.0, "model": 5.0}, recover={"model": reconnect}
        ):
            await clock.sleep(60)

    task = asyncio.create_task(call())
    await clock.advance(6.0)
    with pytest.raises(SessionStale, match="'model' could not be recovered") as caught:
        await task
    assert isinstance(caught.value.__cause__, ConnectionRefusedError)
    assert caught.value.report.stale_leg == "model"
    assert reports == [caught.value.report]  # on_stale still runs
    failed = of(events, LegRecoveryFailed)
    assert [(e.attempt, e.leg, type(e.error)) for e in failed] == [
        (1, "model", ConnectionRefusedError)
    ]
    assert of(events, SessionEnded)[-1].reason == "stale"


async def test_past_max_recoveries_the_leg_counts_as_stale() -> None:
    clock, supervisor, events = setup()
    reconnect = Reconnector(clock, duration=1.0)

    async def call() -> None:
        async with supervisor.session(
            "call-1", legs={"model": 2.0}, recover={"model": reconnect}, max_recoveries=2
        ):
            await clock.sleep(60)  # the leg keeps flapping: it never beats

    task = asyncio.create_task(call())
    await clock.run_until_idle()
    with pytest.raises(SessionStale) as caught:
        await task
    assert reconnect.calls == [2.0, 5.0]  # recovered twice, then stale for good at 8
    assert clock.monotonic() == 8.0
    assert isinstance(caught.value.__cause__, asyncio.CancelledError)
    assert len(of(events, LegRecovering)) == 2


async def test_max_recoveries_zero_never_recovers() -> None:
    clock, supervisor, _ = setup()
    reconnect = Reconnector(clock)

    async def call() -> None:
        async with supervisor.session(
            "call-1", legs={"model": 2.0}, recover={"model": reconnect}, max_recoveries=0
        ):
            await clock.sleep(60)

    task = asyncio.create_task(call())
    await clock.advance(2.0)
    with pytest.raises(SessionStale):
        await task
    assert reconnect.calls == []


# --- a recovery is part of the session -------------------------------------------------------


async def test_cancelling_the_session_from_outside_cancels_the_recovery() -> None:
    clock, supervisor, events = setup()
    reconnect = Reconnector(clock, duration=30.0)

    async def call() -> None:
        async with supervisor.session("call-1", legs={"model": 2.0}, recover={"model": reconnect}):
            await clock.sleep(60)

    task = asyncio.create_task(call())
    await clock.advance(3.0)  # recovering since t=2
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert reconnect.cancelled
    assert of(events, SessionEnded)[-1].reason == "cancelled"
    assert clock.pending_sleepers == 0


async def test_a_body_that_finishes_during_a_recovery_cancels_it() -> None:
    clock, supervisor, events = setup()
    reconnect = Reconnector(clock, duration=30.0)

    async def call() -> str:
        async with supervisor.session("call-1", legs={"model": 2.0}, recover={"model": reconnect}):
            await clock.sleep(5)
            return "hung up"

    task = asyncio.create_task(call())
    await clock.advance(5.0)
    assert await task == "hung up"
    assert reconnect.cancelled
    assert of(events, SessionEnded)[-1].reason == "completed"


async def test_losing_the_lease_during_a_recovery_ends_the_session() -> None:
    clock = FakeClock()
    store = MemoryLeaseStore(clock=clock)
    supervisor = SessionSupervisor(store, owner="w1")
    reconnect = Reconnector(clock, duration=30.0)

    async def call() -> None:
        async with supervisor.session("call-1", legs={"model": 2.0}, recover={"model": reconnect}):
            await clock.sleep(60)

    task = asyncio.create_task(call())
    await clock.advance(3.0)
    del store._leases["call-1"]  # the lease vanished
    await clock.advance(2.0)  # noticed at the renewal at t=5
    with pytest.raises(SessionLeaseLost):
        await task
    assert reconnect.cancelled


async def test_a_reconnect_policy_as_the_recovery() -> None:
    clock, supervisor, events = setup()
    attempts: list[float] = []

    async def connect_model() -> str:
        attempts.append(clock.monotonic())
        if len(attempts) < 3:
            raise ConnectionRefusedError("not ready")
        return "connected"

    reconnect = ReconnectPolicy(backoff=Constant(0.5), clock=clock)
    recover: Recover = lambda: reconnect.run(connect_model)  # noqa: E731

    async def call() -> None:
        async with supervisor.session("call-1", legs={"model": 2.0}, recover={"model": recover}):
            await clock.sleep(3.5)

    task = asyncio.create_task(call())
    await clock.advance(3.5)
    await task
    assert attempts == [2.0, 2.5, 3.0]
    assert [e.duration for e in of(events, LegRecovered)] == [1.0]


# --- settings ---------------------------------------------------------------------------------


def test_recover_must_name_known_legs() -> None:
    supervisor = SessionSupervisor(clock=FakeClock())
    with pytest.raises(ValueError, match="'modle'"):
        supervisor.session(
            "call-1", legs={"model": 2.0}, recover={"modle": Reconnector(FakeClock())}
        )


def test_max_recoveries_must_not_be_negative() -> None:
    supervisor = SessionSupervisor(clock=FakeClock())
    with pytest.raises(ValueError, match="max_recoveries"):
        supervisor.session("call-1", legs={"model": 2.0}, max_recoveries=-1)
