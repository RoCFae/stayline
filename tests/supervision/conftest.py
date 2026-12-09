"""Store environments for the lease store contract tests.

Every lease store runs the same contract tests. A ``LeaseEnv`` gives the tests a store, a way to
let time pass, and a time unit: the memory store runs on a fake clock, so one unit is one
virtual second; Redis measures expiry on the server in real time, so it waits for real with a
short unit.
"""

import asyncio
from collections.abc import AsyncIterator

import pytest

from stayline.core import FakeClock
from stayline.supervision import LeaseStore, MemoryLeaseStore
from stayline.supervision.redis_lease import RedisLeaseStore
from tests.supervision.support import LeaseEnv, redis_lease_store

REDIS_UNIT = 0.2
"""Seconds per time unit against Redis: long enough for expiry margins on a slow CI runner."""


@pytest.fixture(params=["memory", pytest.param("redis", marks=pytest.mark.redis)])
async def lease_env(request: pytest.FixtureRequest) -> AsyncIterator[LeaseEnv]:
    if request.param == "memory":
        clock = FakeClock()
        yield LeaseEnv(store=MemoryLeaseStore(clock=clock), advance=clock.advance, unit=1.0)
        return
    async with redis_lease_store() as store:
        yield LeaseEnv(store=store, advance=asyncio.sleep, unit=REDIS_UNIT)


# Static check: both stores satisfy the protocol.
_memory: LeaseStore = MemoryLeaseStore()
_redis: type[LeaseStore] = RedisLeaseStore
