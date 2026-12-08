"""Helpers shared by the idempotency tests."""

import os
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from typing import NoReturn

import pytest
import redis
from redis.asyncio import Redis
from redis.exceptions import RedisError

from stayline.core import FakeClock
from stayline.idempotency import IdempotencyStore
from stayline.idempotency.redis_store import RedisStore

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")


@dataclass
class StoreEnv:
    store: IdempotencyStore
    advance: Callable[[float], Awaitable[None]]
    unit: float
    clock: FakeClock | None = None


_unreachable: list[str] = []
"""Why Redis could not be reached, once known, so later tests skip without waiting again."""


def _skip_or_fail(reason: str) -> NoReturn:
    if os.environ.get("REQUIRE_REDIS") == "1":
        pytest.fail(reason)
    pytest.skip(reason)


def _unreachable_at(error: Exception) -> NoReturn:
    _unreachable.append(
        f"Redis is not reachable at {REDIS_URL} ({error}). Start one with: "
        "docker run --rm -p 6379:6379 redis:7"
    )
    _skip_or_fail(_unreachable[0])


@asynccontextmanager
async def redis_client() -> AsyncIterator[Redis]:
    """Connect to the test Redis, or skip (fail when ``REQUIRE_REDIS=1``) if it is not there."""
    if _unreachable:
        _skip_or_fail(_unreachable[0])
    client = Redis.from_url(REDIS_URL, socket_connect_timeout=2)
    try:
        await client.ping()
    except (RedisError, OSError) as error:
        await client.aclose()
        _unreachable_at(error)
    try:
        yield client
    finally:
        await client.aclose()


@asynccontextmanager
async def redis_store() -> AsyncIterator[RedisStore]:
    """A Redis store under a fresh key prefix, whose keys are deleted afterwards."""
    async with redis_client() as client:
        prefix = f"stayline-test:{uuid.uuid4().hex}:"
        try:
            yield RedisStore(client, prefix=prefix)
        finally:
            keys = [key async for key in client.scan_iter(match=prefix + "*")]
            if keys:
                await client.delete(*keys)


@contextmanager
def new_redis_keys_removed() -> Iterator[None]:
    """For code that runs its own event loop: check Redis is there, then delete any keys the
    code created (only on the test server; it is throwaway)."""
    if _unreachable:
        _skip_or_fail(_unreachable[0])
    client = redis.Redis.from_url(REDIS_URL, socket_connect_timeout=2)
    try:
        client.ping()
    except (RedisError, OSError) as error:
        client.close()
        _unreachable_at(error)
    before = set(client.scan_iter())
    try:
        yield
    finally:
        created = set(client.scan_iter()) - before
        if created:
            client.delete(*created)
        client.close()
