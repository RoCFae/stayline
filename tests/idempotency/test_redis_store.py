"""Redis-specific behavior: key layout, server-side expiry, and real concurrency and crashes.

The store contract itself runs against Redis in ``test_store_contract.py``. These tests run in
real time against a real server, so the timings are short and the margins generous.
"""

import asyncio
import contextlib
import uuid
from collections.abc import AsyncIterator

import pytest
from redis.asyncio import Redis

from stayline.core import IdempotencyInProgress, NotSerializable, ResultNotReplayable
from stayline.idempotency import (
    Codec,
    FailureInfo,
    IdempotencyRecord,
    IdempotencyStore,
    PassThrough,
    idempotent,
)
from stayline.idempotency.redis_store import DEFAULT_PREFIX, RedisStore, _ms
from tests.idempotency.support import REDIS_URL, redis_client, redis_store

pytestmark = pytest.mark.redis

FP = "fingerprint-1"


@pytest.fixture
async def store() -> AsyncIterator[RedisStore]:
    async with redis_store() as redis:
        yield redis


@contextlib.asynccontextmanager
async def other_processes(store: RedisStore, count: int) -> AsyncIterator[list[RedisStore]]:
    """Stores on separate connections and the same prefix, standing in for other processes."""
    clients = [Redis.from_url(REDIS_URL) for _ in range(count)]
    try:
        yield [RedisStore(client, prefix=store.prefix) for client in clients]
    finally:
        for client in clients:
            await client.aclose()


async def pttl(store: RedisStore, key: str) -> int:
    """Milliseconds until the record for ``key`` expires on the server."""
    return int(await store.client.pttl(store.prefix + key))


# --- layout and encoding -------------------------------------------------------------------


async def test_a_record_lives_under_the_prefix_and_expires_on_the_server(
    store: RedisStore,
) -> None:
    await store.acquire("order-1", fingerprint=FP, token="t1", lock_ttl=30)
    assert await store.client.exists(store.prefix + "order-1") == 1
    assert 29_000 < await pttl(store, "order-1") <= 30_000

    await store.complete("order-1", token="t1", result=b"ok", result_ttl=86_400)
    assert 86_399_000 < await pttl(store, "order-1") <= 86_400_000


async def test_the_default_prefix() -> None:
    key = f"test-{uuid.uuid4().hex}"
    async with redis_client() as client:
        store = RedisStore(client)
        assert store.prefix == DEFAULT_PREFIX == "stayline:idem:"
        try:
            await store.acquire(key, fingerprint=FP, token="t1", lock_ttl=30)
            assert await client.exists("stayline:idem:" + key) == 1
        finally:
            await client.delete("stayline:idem:" + key)


async def test_binary_results_round_trip_exactly(store: RedisStore) -> None:
    result = bytes(range(256))
    await store.acquire("k", fingerprint=FP, token="t1", lock_ttl=5)
    await store.complete("k", token="t1", result=result, result_ttl=5)
    assert await store.get("k") == IdempotencyRecord(
        key="k", state="completed", fingerprint=FP, result=result
    )


async def test_unicode_failures_and_fingerprints_round_trip(store: RedisStore) -> None:
    failure = FailureInfo(error_type="Recusado", message="cartão recusado ✗")
    await store.acquire("k", fingerprint="fp-ü", token="t1", lock_ttl=5)
    await store.fail("k", token="t1", failure=failure, failure_ttl=5)
    assert await store.get("k") == IdempotencyRecord(
        key="k", state="failed", fingerprint="fp-ü", failure=failure
    )


async def test_results_must_be_bytes(store: RedisStore) -> None:
    await store.acquire("k", fingerprint=FP, token="t1", lock_ttl=5)
    with pytest.raises(NotSerializable, match="PassThrough"):
        await store.complete("k", token="t1", result={"raw": "object"}, result_ttl=5)


async def test_pass_through_is_refused_when_the_function_is_decorated(store: RedisStore) -> None:
    with pytest.raises(ValueError, match="RedisStore keeps results outside this process"):
        idempotent(store=store, key=lambda order: order, codec=PassThrough())


async def test_a_result_redis_rejects_late_is_marked_not_left_to_expire(store: RedisStore) -> None:
    # A codec that claims to serialize but returns str gets past the decoration check.
    lying = Codec(encode=lambda value: str(value), decode=lambda value: value)
    runs = 0

    @idempotent(store=store, key=lambda order: order, codec=lying, lock_ttl=0.3, result_ttl=60)
    async def charge(order: str) -> str:
        nonlocal runs
        runs += 1
        return order

    with pytest.raises(NotSerializable, match="bytes"):
        await charge("order-1")
    assert await store.get("order-1") == IdempotencyRecord(
        key="order-1",
        state="completed",
        fingerprint=await fingerprint_of(store, "order-1"),
        replayable=False,
    )
    assert await pttl(store, "order-1") > 59_000  # held for result_ttl, not lock_ttl

    await asyncio.sleep(0.5)  # past lock_ttl
    with pytest.raises(ResultNotReplayable):
        await charge("order-1")
    assert runs == 1


async def fingerprint_of(store: RedisStore, key: str) -> str:
    record = await store.get(key)
    assert record is not None
    return record.fingerprint


def test_a_client_that_decodes_responses_is_rejected() -> None:
    with pytest.raises(ValueError, match="decode_responses=False"):
        RedisStore(Redis(decode_responses=True))


def test_ttls_round_up_to_whole_milliseconds() -> None:
    assert _ms(1.5) == 1500
    assert _ms(0.0015) == 2
    assert _ms(0.0001) == 1


# --- real concurrency ----------------------------------------------------------------------


async def test_fifty_parallel_acquires_give_the_lock_to_exactly_one(store: RedisStore) -> None:
    async with other_processes(store, 5) as stores:
        replies = await asyncio.gather(
            *(
                stores[i % 5].acquire("k", fingerprint=FP, token=f"t{i}", lock_ttl=5)
                for i in range(50)
            )
        )
    assert replies.count(None) == 1


async def test_fifty_parallel_duplicates_run_the_operation_once(store: RedisStore) -> None:
    effects = 0

    async def charge(order: str) -> dict[str, str]:
        nonlocal effects
        effects += 1
        await asyncio.sleep(0.3)
        return {"charged": order}

    async with other_processes(store, 5) as stores:
        workers = [
            idempotent(store=s, key=lambda order: order, lock_ttl=5, wait=10, wait_interval=0.05)(
                charge
            )
            for s in stores
        ]
        results = await asyncio.gather(*(workers[i % 5]("order-1") for i in range(50)))

    assert effects == 1
    assert results == [{"charged": "order-1"}] * 50


async def test_without_wait_duplicates_are_refused_while_the_first_runs(
    store: RedisStore,
) -> None:
    effects = 0

    @idempotent(store=store, key=lambda order: order, lock_ttl=5)
    async def charge(order: str) -> str:
        nonlocal effects
        effects += 1
        await asyncio.sleep(0.3)
        return order

    outcomes = await asyncio.gather(*(charge("order-1") for _ in range(50)), return_exceptions=True)

    assert effects == 1
    assert outcomes.count("order-1") == 1
    assert sum(isinstance(o, IdempotencyInProgress) for o in outcomes) == 49


async def test_the_heartbeat_keeps_a_slow_worker_s_lock_alive(store: RedisStore) -> None:
    @idempotent(store=store, key=lambda order: order, lock_ttl=0.3)
    async def slow(order: str) -> str:
        await asyncio.sleep(1.0)  # more than three lock_ttl
        return order

    first = asyncio.create_task(slow("order-1"))
    await asyncio.sleep(0.7)
    with pytest.raises(IdempotencyInProgress):
        await slow("order-1")
    assert await first == "order-1"
    assert await slow("order-1") == "order-1"  # replayed, not run again


# --- a crashed worker ----------------------------------------------------------------------


class KillableStore:
    """Forwards to a store until killed; then drops every call, as a dead process would.

    A killed worker never renews, completes or releases its lock, so only the lock's TTL on
    the server frees the key.
    """

    def __init__(self, inner: IdempotencyStore) -> None:
        self.inner = inner
        self.dead = False

    def kill(self) -> None:
        self.dead = True

    async def acquire(
        self, key: str, *, fingerprint: str, token: str, lock_ttl: float
    ) -> IdempotencyRecord | None:
        return await self.inner.acquire(
            key, fingerprint=fingerprint, token=token, lock_ttl=lock_ttl
        )

    async def get(self, key: str) -> IdempotencyRecord | None:
        return await self.inner.get(key)

    async def renew(self, key: str, *, token: str, lock_ttl: float) -> bool:
        return not self.dead and await self.inner.renew(key, token=token, lock_ttl=lock_ttl)

    async def complete(
        self, key: str, *, token: str, result: object, result_ttl: float, replayable: bool = True
    ) -> bool:
        return not self.dead and await self.inner.complete(
            key, token=token, result=result, result_ttl=result_ttl, replayable=replayable
        )

    async def fail(self, key: str, *, token: str, failure: FailureInfo, failure_ttl: float) -> bool:
        return not self.dead and await self.inner.fail(
            key, token=token, failure=failure, failure_ttl=failure_ttl
        )

    async def release(self, key: str, *, token: str) -> bool:
        return not self.dead and await self.inner.release(key, token=token)


async def crash_worker(store: RedisStore, *, after_effect: bool) -> list[str]:
    """Run a worker that dies mid-operation, cancelled without releasing its lock."""
    effects: list[str] = []
    reached = asyncio.Event()
    worker_store = KillableStore(store)

    @idempotent(store=worker_store, key=lambda order: order, lock_ttl=0.6)
    async def charge(order: str) -> str:
        if after_effect:
            effects.append("crashed worker")
        reached.set()
        await asyncio.Event().wait()  # stuck until the process dies
        return order

    task = asyncio.create_task(charge("order-1"))
    await reached.wait()
    worker_store.kill()
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
    return effects


async def test_a_crashed_worker_s_lock_blocks_the_key_until_it_expires(
    store: RedisStore,
) -> None:
    effects = await crash_worker(store, after_effect=False)

    @idempotent(store=store, key=lambda order: order, lock_ttl=0.6)
    async def retry(order: str) -> str:
        effects.append("retry")
        return order

    with pytest.raises(IdempotencyInProgress):
        await retry("order-1")
    assert 0 < await pttl(store, "order-1") <= 600  # nobody renews it any more

    await asyncio.sleep(0.8)
    assert await retry("order-1") == "order-1"
    assert effects == ["retry"]


async def test_a_crash_after_the_effect_lets_a_waiting_retry_repeat_it(store: RedisStore) -> None:
    effects = await crash_worker(store, after_effect=True)

    @idempotent(store=store, key=lambda order: order, lock_ttl=0.6, wait=5, wait_interval=0.05)
    async def retry(order: str) -> str:
        effects.append("retry")
        return order

    started = asyncio.get_running_loop().time()
    assert await retry("order-1") == "order-1"
    assert asyncio.get_running_loop().time() - started >= 0.4  # waited for the lock to expire

    # The documented limit: the store never saw the first run finish, so the effect repeats.
    # Exactly one result is still recorded.
    assert effects == ["crashed worker", "retry"]
    record = await store.get("order-1")
    assert record is not None
    assert record.state == "completed"
