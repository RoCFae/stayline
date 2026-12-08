"""Store environments for the idempotency contract tests.

Every store runs the same contract tests. A ``StoreEnv`` gives the tests a store, a way to let
time pass, and a time unit: the memory store runs on a fake clock, so one unit is one virtual
second; Redis expires keys in real time on the server, so it waits for real with a short unit.
"""

import asyncio
from collections.abc import AsyncIterator

import pytest

from stayline.core import FakeClock
from stayline.idempotency import IdempotencyStore, MemoryStore
from stayline.idempotency.redis_store import RedisStore
from tests.idempotency.support import StoreEnv, redis_store

REDIS_UNIT = 0.2
"""Seconds per time unit against Redis: long enough for expiry margins on a slow CI runner."""


@pytest.fixture(params=["memory", pytest.param("redis", marks=pytest.mark.redis)])
async def env(request: pytest.FixtureRequest) -> AsyncIterator[StoreEnv]:
    if request.param == "memory":
        clock = FakeClock()
        yield StoreEnv(store=MemoryStore(clock=clock), advance=clock.advance, unit=1.0, clock=clock)
        return
    async with redis_store() as store:
        yield StoreEnv(store=store, advance=asyncio.sleep, unit=REDIS_UNIT)


# Static check: both stores satisfy the store protocol.
_memory: IdempotencyStore = MemoryStore()
_redis: type[IdempotencyStore] = RedisStore
