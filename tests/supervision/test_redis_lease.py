"""Redis-specific lease behavior: layout, real concurrency, and a killed worker in real time.

The lease contract itself runs against Redis in ``test_lease_contract.py``. These tests run in
real time against a real server, so the timings are short and the margins generous.
"""

import asyncio
import contextlib
import uuid
from collections.abc import AsyncIterator, Mapping

import pytest
from redis.asyncio import Redis

from stayline.core import LeaseHeld
from stayline.supervision import AcquireResult, LeaseStore, SessionRecord, SessionSupervisor
from stayline.supervision.redis_lease import DEFAULT_LEASE_PREFIX, RedisLeaseStore
from stayline.telemetry import Event, LeaseTakenOver
from tests.idempotency.support import REDIS_URL, redis_client
from tests.supervision.support import redis_lease_store

pytestmark = pytest.mark.redis


@pytest.fixture
async def store() -> AsyncIterator[RedisLeaseStore]:
    async with redis_lease_store() as redis:
        yield redis


@contextlib.asynccontextmanager
async def other_workers(store: RedisLeaseStore, count: int) -> AsyncIterator[list[RedisLeaseStore]]:
    """Stores on separate connections and the same prefix, standing in for other processes."""
    clients = [Redis.from_url(REDIS_URL) for _ in range(count)]
    try:
        yield [RedisLeaseStore(client, prefix=store.prefix) for client in clients]
    finally:
        for client in clients:
            await client.aclose()


# --- layout and encoding --------------------------------------------------------------------


async def test_a_lease_is_a_hash_plus_a_sorted_set_entry_without_redis_expiry(
    store: RedisLeaseStore,
) -> None:
    await store.acquire("call-1", token="t1", owner="w1", ttl=0.2)
    session_key = store.prefix + "s:call-1"
    assert await store.client.exists(session_key) == 1
    assert await store.client.zscore(store.prefix + "expiry", "call-1") is not None
    # Redis must not delete expired leases, or reapers could never find them.
    assert await store.client.pttl(session_key) == -1
    await asyncio.sleep(0.4)
    assert await store.client.exists(session_key) == 1
    assert [r.session_id for r in await store.list_expired()] == ["call-1"]


async def test_the_default_prefix() -> None:
    session_id = f"test-{uuid.uuid4().hex}"
    async with redis_client() as client:
        store = RedisLeaseStore(client)
        assert store.prefix == DEFAULT_LEASE_PREFIX == "stayline:lease:"
        try:
            await store.acquire(session_id, token="t1", owner="w1", ttl=30)
            assert await client.exists("stayline:lease:s:" + session_id) == 1
        finally:
            await store.release(session_id, token="t1")


async def test_activity_and_metadata_round_trip(store: RedisLeaseStore) -> None:
    metadata = {"vendor": "conn-7", "região": "sul ✓"}
    last_seen: Mapping[str, float | None] = {"caller": 1_767_225_600.125, "model": None}
    await store.acquire("call-1", token="t1", owner="worker-ü:42", ttl=5, metadata=metadata)
    await store.renew("call-1", token="t1", ttl=5, last_seen=last_seen)
    assert await store.get("call-1") == SessionRecord(
        session_id="call-1", owner="worker-ü:42", last_seen=last_seen, metadata=metadata
    )


async def test_a_client_that_decodes_responses_works_too(store: RedisLeaseStore) -> None:
    decoding = Redis.from_url(REDIS_URL, decode_responses=True)
    try:
        other = RedisLeaseStore(decoding, prefix=store.prefix)
        assert (await other.acquire("call-1", token="t1", owner="w1", ttl=0.2)).acquired
        held = await other.acquire("call-1", token="t2", owner="w2", ttl=0.2)
        assert held.existing == SessionRecord(session_id="call-1", owner="w1")
        await asyncio.sleep(0.4)
        claimed = await other.claim_expired("call-1", token="r1", claim_ttl=5)
        assert claimed is not None
        assert [r.owner for r in await store.list_expired()] == []
    finally:
        await decoding.aclose()


# --- real concurrency -----------------------------------------------------------------------


async def test_twenty_workers_racing_for_one_session_give_it_to_exactly_one(
    store: RedisLeaseStore,
) -> None:
    async with other_workers(store, 5) as stores:
        results = await asyncio.gather(
            *(
                stores[i % 5].acquire("call-1", token=f"t{i}", owner=f"w{i}", ttl=5)
                for i in range(20)
            )
        )
    assert sum(result.acquired for result in results) == 1


async def test_ten_reapers_racing_for_a_dead_session_give_it_to_exactly_one(
    store: RedisLeaseStore,
) -> None:
    await store.acquire("call-1", token="t1", owner="w1", ttl=0.1)
    await asyncio.sleep(0.3)
    async with other_workers(store, 5) as stores:
        claims = await asyncio.gather(
            *(stores[i % 5].claim_expired("call-1", token=f"r{i}", claim_ttl=5) for i in range(10))
        )
    assert sum(claim is not None for claim in claims) == 1


# --- a killed worker ------------------------------------------------------------------------


class KillableLeaseStore:
    """Forwards to a lease store until killed; then drops every call, as a dead process would.

    A killed worker never renews or releases its lease, so only the lease's expiry, measured on
    the Redis server, tells reapers that it died.
    """

    def __init__(self, inner: LeaseStore) -> None:
        self.inner = inner
        self.dead = False

    def kill(self) -> None:
        self.dead = True

    async def acquire(
        self,
        session_id: str,
        *,
        token: str,
        owner: str,
        ttl: float,
        metadata: Mapping[str, str] | None = None,
    ) -> AcquireResult:
        return await self.inner.acquire(
            session_id, token=token, owner=owner, ttl=ttl, metadata=metadata
        )

    async def get(self, session_id: str) -> SessionRecord | None:
        return await self.inner.get(session_id)

    async def renew(
        self, session_id: str, *, token: str, ttl: float, last_seen: Mapping[str, float | None]
    ) -> bool:
        return not self.dead and await self.inner.renew(
            session_id, token=token, ttl=ttl, last_seen=last_seen
        )

    async def release(self, session_id: str, *, token: str) -> bool:
        return not self.dead and await self.inner.release(session_id, token=token)

    async def list_expired(self, *, limit: int = 100) -> list[SessionRecord]:
        return await self.inner.list_expired(limit=limit)

    async def claim_expired(
        self, session_id: str, *, token: str, claim_ttl: float
    ) -> SessionRecord | None:
        return await self.inner.claim_expired(session_id, token=token, claim_ttl=claim_ttl)

    async def extend(self, session_id: str, *, token: str, ttl: float) -> bool:
        return await self.inner.extend(session_id, token=token, ttl=ttl)


async def kill_a_worker_mid_session(store: RedisLeaseStore) -> None:
    """Run a supervised session on worker w1, then kill w1 without releasing its lease."""
    worker_store = KillableLeaseStore(store)
    supervisor = SessionSupervisor(worker_store, owner="w1", lease_ttl=0.6)
    renewed = asyncio.Event()

    async def call() -> None:
        async with supervisor.session(
            "call-1", legs={"caller": 60.0}, metadata={"vendor": "conn-7"}
        ) as session:
            while True:
                session.beat("caller")
                record = await store.get("call-1")
                if record is not None and record.last_seen:
                    renewed.set()  # the lease holds a snapshot of the caller's activity
                await asyncio.sleep(0.05)

    task = asyncio.create_task(call())
    await asyncio.wait_for(renewed.wait(), timeout=5)
    worker_store.kill()
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def test_a_killed_worker_s_session_is_found_and_claimed_by_exactly_one_reaper(
    store: RedisLeaseStore,
) -> None:
    await kill_a_worker_mid_session(store)

    # Until the lease expires, the session still looks owned: nobody can take it.
    other = SessionSupervisor(store, owner="w2", lease_ttl=0.6)
    with pytest.raises(LeaseHeld, match="'w1'"):
        async with other.session("call-1", legs={"caller": 60.0}):
            pytest.fail("the body must not run")
    assert await store.list_expired() == []

    await asyncio.sleep(0.8)  # past lease_ttl: the owner stopped renewing
    [dead] = await store.list_expired()
    assert (dead.owner, dead.metadata) == ("w1", {"vendor": "conn-7"})
    assert dead.last_seen["caller"] is not None  # as fresh as the last renewal

    async with other_workers(store, 2) as (reaper_a, reaper_b):
        assert await reaper_a.claim_expired("call-1", token="ra", claim_ttl=0.4) is not None
        assert await reaper_b.claim_expired("call-1", token="rb", claim_ttl=0.4) is None

        await asyncio.sleep(0.6)  # reaper A crashed mid-cleanup; its claim expires
        assert [r.session_id for r in await store.list_expired()] == ["call-1"]
        assert await reaper_b.claim_expired("call-1", token="rb", claim_ttl=0.4) is not None
        assert await reaper_b.release("call-1", token="rb")  # cleaned up
    assert await store.get("call-1") is None


async def test_a_caller_reconnecting_after_the_lease_expired_takes_the_session_over(
    store: RedisLeaseStore,
) -> None:
    await kill_a_worker_mid_session(store)
    await asyncio.sleep(0.8)

    events: list[Event] = []
    worker_2 = SessionSupervisor(store, owner="w2", lease_ttl=0.6, listener=events.append)
    async with worker_2.session("call-1", legs={"caller": 60.0}):
        record = await store.get("call-1")
        assert record is not None
        assert record.owner == "w2"
    taken = [event for event in events if isinstance(event, LeaseTakenOver)]
    assert [event.previous_owner for event in taken] == ["w1"]
    assert await store.get("call-1") is None  # released at the end
