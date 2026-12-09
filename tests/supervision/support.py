"""Helpers shared by the supervision tests."""

import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass

from stayline.supervision import LeaseStore
from stayline.supervision.redis_lease import RedisLeaseStore
from tests.idempotency.support import redis_client


@dataclass
class LeaseEnv:
    store: LeaseStore
    advance: Callable[[float], Awaitable[None]]
    unit: float


@asynccontextmanager
async def redis_lease_store() -> AsyncIterator[RedisLeaseStore]:
    """A Redis lease store under a fresh key prefix, whose keys are deleted afterwards."""
    async with redis_client() as client:
        prefix = f"stayline-test:{uuid.uuid4().hex}:"
        try:
            yield RedisLeaseStore(client, prefix=prefix)
        finally:
            keys = [key async for key in client.scan_iter(match=prefix + "*")]
            if keys:
                await client.delete(*keys)
