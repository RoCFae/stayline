"""A killed worker stops, and nothing it does afterwards reaches its stores."""

import asyncio

import pytest

from sim.worker import KillableLeaseStore, KillableStore, Worker, WorkerKilled
from stayline.core import FakeClock
from stayline.idempotency import FailureInfo, IdempotencyStore, MemoryStore, idempotent
from stayline.supervision import LeaseStore, MemoryLeaseStore
from stayline.telemetry import Event


async def test_a_worker_returns_results_and_passes_errors_on() -> None:
    async def work(fail: bool) -> str:
        if fail:
            raise ValueError("no")
        return "done"

    worker = Worker("w")
    assert await worker.run(work(fail=False)) == "done"
    with pytest.raises(ValueError, match="no"):
        await worker.run(work(fail=True))


async def test_a_kill_stops_the_work_and_refuses_more() -> None:
    clock, worker = FakeClock(), Worker("w")
    task = asyncio.create_task(worker.run(clock.sleep(10)))
    await clock.advance(1)
    worker.kill()
    with pytest.raises(WorkerKilled):
        await task
    assert clock.pending_sleepers == 0
    with pytest.raises(WorkerKilled):
        await worker.run(clock.sleep(1))


async def test_cancelling_the_caller_cancels_the_work() -> None:
    clock, worker = FakeClock(), Worker("w")
    task = asyncio.create_task(worker.run(clock.sleep(10)))
    await clock.advance(1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.sleep(0)
    assert clock.pending_sleepers == 0


@pytest.mark.parametrize("killed", [False, True])
async def test_only_a_killed_worker_leaves_its_lock_behind(killed: bool) -> None:
    clock = FakeClock()
    shared, worker = MemoryStore(clock=clock), Worker("w")
    events: list[Event] = []

    @idempotent(
        store=KillableStore(shared, worker),
        key=lambda: "k",
        lock_ttl=30,
        listener=worker.listener(events.append),
    )
    async def operation() -> None:
        await clock.sleep(100)

    task = asyncio.create_task(worker.run(operation()))
    await clock.advance(15)  # the heartbeat renewed the lock at 10 s
    seen = len(events)
    if killed:
        worker.kill()
    else:
        task.cancel()
    with pytest.raises(WorkerKilled if killed else asyncio.CancelledError):
        await task
    await clock.advance(0)
    if not killed:
        assert await shared.get("k") is None  # a cancelled call releases it
        return
    await clock.advance(24.9)
    assert await shared.get("k") is not None  # still locked at 39.9 s
    await clock.advance(0.1)
    assert await shared.get("k") is None  # 30 s after the last renewal
    assert len(events) == seen  # the dead worker reports nothing


async def test_a_dead_workers_idempotency_calls_change_nothing() -> None:
    clock = FakeClock()
    shared, worker = MemoryStore(clock=clock), Worker("w")
    store: IdempotencyStore = KillableStore(shared, worker)
    assert await store.acquire("k", fingerprint="f", token="t", lock_ttl=30) is None
    held = await store.get("k")
    worker.kill()
    failure = FailureInfo("ValueError", "no")
    assert not await store.renew("k", token="t", lock_ttl=99)
    assert not await store.complete("k", token="t", result=b"r", result_ttl=99)
    assert not await store.fail("k", token="t", failure=failure, failure_ttl=99)
    assert not await store.release("k", token="t")
    with pytest.raises(WorkerKilled):
        await store.acquire("other", fingerprint="f", token="t", lock_ttl=30)
    with pytest.raises(WorkerKilled):
        await store.get("k")
    assert await shared.get("k") == held
    assert await shared.get("other") is None
    await clock.advance(30)
    assert await shared.get("k") is None


async def test_a_dead_workers_lease_calls_change_nothing() -> None:
    clock = FakeClock()
    shared, worker = MemoryLeaseStore(clock=clock), Worker("w")
    store: LeaseStore = KillableLeaseStore(shared, worker)
    for session in ("claimed", "free"):
        assert (await store.acquire(session, token="t", owner="w", ttl=10)).acquired
    assert await store.renew("free", token="t", ttl=10, last_seen={"leg": 1.0})
    await clock.advance(10)
    assert await store.claim_expired("claimed", token="c", claim_ttl=60) is not None
    before = await shared.get("claimed"), await shared.get("free")
    worker.kill()
    assert not await store.renew("free", token="t", ttl=99, last_seen={})
    assert not await store.release("free", token="t")
    assert not await store.extend("claimed", token="c", ttl=99)
    assert not await store.unclaim("claimed", token="c")
    for call in (
        store.now(),
        store.get("free"),
        store.list_expired(),
        store.acquire("new", token="t", owner="w", ttl=10),
        store.claim_expired("free", token="c", claim_ttl=10),
    ):
        with pytest.raises(WorkerKilled):
            await call
    assert (await shared.get("claimed"), await shared.get("free")) == before
    assert [record.session_id for record in await shared.list_expired()] == ["free"]
