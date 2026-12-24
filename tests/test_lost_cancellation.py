"""Cancellations that a client library swallows, as ``asyncio.wait_for`` can before Python 3.12.

Every wait has a real-time guard, so a loop that fails to stop fails its test instead of
hanging the run.
"""

import asyncio
import contextlib
from collections.abc import AsyncIterator, Mapping

import pytest

from stayline.core import FakeClock
from stayline.core._cancel import cancel_baseline, raise_if_cancel_lost
from stayline.idempotency import MemoryStore, idempotent
from stayline.supervision import (
    DeadSession,
    MemoryLeaseStore,
    Reaper,
    SessionRecord,
    SessionSupervisor,
    Verdict,
)
from stayline.telemetry import Event, LegRecovered, LegRecoveryFailed, LockLost, SessionEnded
from stayline.timeout import Timeout

GUARD = 5
"""Real seconds before a test that should finish at once counts as hung."""


class SwallowsOnce:
    """Blocks on its first call until cancelled, then returns as if nothing had happened."""

    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.calls = 0

    async def __call__(self) -> None:
        self.calls += 1
        if self.calls > 1:
            return
        self.entered.set()
        with contextlib.suppress(asyncio.CancelledError):  # dropped, not re-raised
            await asyncio.Event().wait()


@contextlib.asynccontextmanager
async def promptly() -> AsyncIterator[None]:
    """Fail if the block takes ``GUARD`` real seconds, even if it swallows the guard's cancel."""
    async with asyncio.timeout(GUARD) as guard:
        yield
    assert not guard.expired()


async def settle() -> None:
    for _ in range(20):
        await asyncio.sleep(0)


# --- the helper -----------------------------------------------------------------------------


async def test_a_swallowed_cancellation_is_raised_again() -> None:
    client = SwallowsOnce()

    async def loop() -> None:
        baseline = cancel_baseline()
        raise_if_cancel_lost(baseline)  # nothing pending yet
        await client()
        raise_if_cancel_lost(baseline)
        pytest.fail("the cancellation was lost")

    task = asyncio.create_task(loop())
    await client.entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_a_cancellation_already_pending_at_the_baseline_does_not_count() -> None:
    client = SwallowsOnce()

    async def cleanup() -> str:
        await client()  # swallows the first cancellation; the count stays at 1
        baseline = cancel_baseline()
        assert baseline == 1
        raise_if_cancel_lost(baseline)
        return "cleaned up"

    task = asyncio.create_task(cleanup())
    await client.entered.wait()
    task.cancel()
    assert await task == "cleaned up"


def test_outside_a_task_there_is_nothing_to_check() -> None:
    loop = asyncio.new_event_loop()
    try:
        seen: list[int] = []
        loop.call_soon(lambda: seen.append(cancel_baseline()))
        loop.call_soon(lambda: raise_if_cancel_lost(0))
        loop.call_soon(loop.stop)
        loop.run_forever()
        assert seen == [0]
    finally:
        loop.close()


# --- stayline's background loops --------------------------------------------------------------


async def dead(record: SessionRecord) -> Verdict:
    return "dead"


async def test_the_reaper_stops_when_listing_swallows_the_cancellation() -> None:
    client = SwallowsOnce()

    class Store(MemoryLeaseStore):
        async def list_expired(self, *, limit: int = 100) -> list[SessionRecord]:
            await client()
            return await super().list_expired(limit=limit)

    async def on_dead(session: DeadSession) -> None:
        pytest.fail("nothing to clean up")

    clock = FakeClock()
    async with promptly(), Reaper(Store(clock=clock), reconcile=dead, on_dead=on_dead):
        await client.entered.wait()
    assert client.calls == 1
    assert clock.pending_sleepers == 0


async def test_the_reaper_starts_no_cleanup_after_a_claim_swallows_the_cancellation() -> None:
    client = SwallowsOnce()
    cleaned: list[str] = []

    class Store(MemoryLeaseStore):
        async def claim_expired(
            self, session_id: str, *, token: str, claim_ttl: float
        ) -> SessionRecord | None:
            await client()
            return await super().claim_expired(session_id, token=token, claim_ttl=claim_ttl)

    async def on_dead(session: DeadSession) -> None:
        cleaned.append(session.session_id)

    clock = FakeClock()
    store = Store(clock=clock)
    await store.acquire("call-1", token="t", owner="w1", ttl=1)
    await clock.advance(1)
    async with promptly(), Reaper(store, reconcile=dead, on_dead=on_dead):
        await client.entered.wait()
    assert cleaned == []


async def test_leaving_a_reaper_in_a_task_already_being_cancelled_raises_nothing_new() -> None:
    client = SwallowsOnce()

    async def on_dead(session: DeadSession) -> None:
        pytest.fail("nothing to clean up")

    async def shut_down() -> str:
        await client()  # this task's cancellation was swallowed, so its count stays at 1
        async with Reaper(MemoryLeaseStore(clock=FakeClock()), reconcile=dead, on_dead=on_dead):
            await settle()
        return "done"

    task = asyncio.create_task(shut_down())
    await client.entered.wait()
    task.cancel()
    async with promptly():
        assert await task == "done"


async def test_a_session_ends_when_the_renewal_swallows_the_cancellation() -> None:
    client = SwallowsOnce()

    class Store(MemoryLeaseStore):
        async def renew(
            self, session_id: str, *, token: str, ttl: float, last_seen: Mapping[str, float | None]
        ) -> bool:
            await client()
            return await super().renew(session_id, token=token, ttl=ttl, last_seen=last_seen)

    clock = FakeClock()
    store = Store(clock=clock)
    events: list[Event] = []
    supervisor = SessionSupervisor(store, lease_ttl=15, listener=events.append)
    async with promptly(), supervisor.session("call-1", legs={"caller": 60.0}):
        await clock.advance(5)  # the first renewal starts
        await client.entered.wait()
    assert client.calls == 1
    assert await store.get("call-1") is None  # released
    assert isinstance(events[-1], SessionEnded)
    assert events[-1].reason == "completed"


@pytest.mark.parametrize("fails", [False, True])
async def test_a_recovery_that_swallows_the_cancellation_does_not_disturb_the_exit(
    fails: bool,
) -> None:
    client = SwallowsOnce()

    async def recover() -> None:
        await client()
        if fails:
            raise ConnectionError("could not reconnect")

    clock = FakeClock()
    store = MemoryLeaseStore(clock=clock)
    events: list[Event] = []
    supervisor = SessionSupervisor(store, listener=events.append)
    session = supervisor.session("call-1", legs={"model": 1.0}, recover={"model": recover})
    async with promptly(), session:
        await clock.advance(1)
        await client.entered.wait()
    assert not any(isinstance(event, LegRecovered | LegRecoveryFailed) for event in events)
    assert isinstance(events[-1], SessionEnded)
    assert events[-1].reason == "completed"
    assert await store.get("call-1") is None


async def test_a_renewal_that_swallows_the_cancellation_does_not_cancel_a_finished_call() -> None:
    client = SwallowsOnce()

    class Store(MemoryStore):
        async def renew(self, key: str, *, token: str, lock_ttl: float) -> bool:
            await client()
            return await super().renew(key, token=token, lock_ttl=lock_ttl)

    clock = FakeClock()
    events: list[Event] = []

    @idempotent(
        store=Store(clock=clock),
        key=lambda order: order,
        lock_ttl=30,
        on_lock_lost="cancel",
        listener=events.append,
        clock=clock,
    )
    async def charge(order: str) -> str:
        await client.entered.wait()  # finish while a renewal is in flight
        return "charged"

    async def caller() -> str:
        result = await charge("order-1")
        await settle()  # a heartbeat still running would report the lock lost and cancel this
        return result

    task = asyncio.create_task(caller())
    await clock.advance(10)
    async with promptly():
        assert await task == "charged"
    assert not any(isinstance(event, LockLost) for event in events)
    assert client.calls == 1
    assert clock.pending_sleepers == 0


# --- foreground cancels: the count is given back ------------------------------------------------


async def test_a_timeout_the_call_swallowed_keeps_the_result_and_leaves_no_stale_count() -> None:
    clock = FakeClock()
    client = SwallowsOnce()

    async def call() -> str:
        await client()
        return "finished anyway"

    async def caller() -> str:
        task = asyncio.current_task()
        assert task is not None
        result = await Timeout(5, clock=clock).run(call)
        assert task.cancelling() == 0
        # A stale count would turn this TimeoutError into a CancelledError.
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.01):
                await asyncio.Event().wait()
        return result

    running = asyncio.create_task(caller())
    await clock.advance(5)
    async with promptly():
        assert await running == "finished anyway"


async def test_a_stale_session_whose_body_swallowed_the_cancel_leaves_no_stale_count() -> None:
    clock = FakeClock()
    client = SwallowsOnce()

    async def caller() -> int:
        task = asyncio.current_task()
        assert task is not None
        async with SessionSupervisor(clock=clock).session("call-1", legs={"caller": 2.0}):
            await client()
        return task.cancelling()

    running = asyncio.create_task(caller())
    await clock.advance(2)
    async with promptly():
        assert await running == 0
