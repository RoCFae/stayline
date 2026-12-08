"""An idempotency store in Redis, shared by every process that talks to the same server.

Needs the optional ``redis`` extra (``pip install "stayline[redis]"``) and Redis 7 or later.
Each key is one Redis hash. Expiry uses Redis's own ``PEXPIRE`` (server time), so worker clocks
never decide when a lock or result expires. Every change runs as a Lua script that checks the
caller's token, so it is atomic on the server.
"""

import math
from collections.abc import Mapping, Sequence
from typing import cast

from redis.asyncio import Redis

from stayline.core.errors import NotSerializable
from stayline.idempotency.store import FailureInfo, IdempotencyRecord, RecordState

__all__ = ["DEFAULT_PREFIX", "RedisStore"]

DEFAULT_PREFIX = "stayline:idem:"
"""The default prefix for the Redis keys that hold idempotency records."""

# Take the lock if the key is free; otherwise return the record as it is.
# KEYS[1]: record. ARGV: token, fingerprint, lock ttl (ms).
_ACQUIRE = """
if redis.call('EXISTS', KEYS[1]) == 1 then
  return redis.call('HGETALL', KEYS[1])
end
redis.call('HSET', KEYS[1], 'state', 'in_progress', 'token', ARGV[1], 'fingerprint', ARGV[2])
redis.call('PEXPIRE', KEYS[1], ARGV[3])
return false
"""

# Every update first checks that ARGV[1] (the token) still holds the in-progress lock.
_OWNED = """
local held = redis.call('HMGET', KEYS[1], 'state', 'token')
if held[1] ~= 'in_progress' or held[2] ~= ARGV[1] then
  return 0
end
"""

# ARGV: token, lock ttl (ms).
_RENEW = (
    _OWNED
    + """
redis.call('PEXPIRE', KEYS[1], ARGV[2])
return 1
"""
)

# ARGV: token, result ttl (ms), replayable ('1' or '0'), has result ('1' or '0'), result.
_COMPLETE = (
    _OWNED
    + """
redis.call('HSET', KEYS[1], 'state', 'completed', 'replayable', ARGV[3])
if ARGV[4] == '1' then
  redis.call('HSET', KEYS[1], 'result', ARGV[5])
end
redis.call('PEXPIRE', KEYS[1], ARGV[2])
return 1
"""
)

# ARGV: token, failure ttl (ms), error type, message.
_FAIL = (
    _OWNED
    + """
redis.call('HSET', KEYS[1], 'state', 'failed', 'error_type', ARGV[3], 'message', ARGV[4])
redis.call('PEXPIRE', KEYS[1], ARGV[2])
return 1
"""
)

# ARGV: token.
_RELEASE = (
    _OWNED
    + """
redis.call('DEL', KEYS[1])
return 1
"""
)


class RedisStore:
    """Keep idempotency records in Redis, so duplicates are caught across processes.

    Pass a ``redis.asyncio.Redis`` client created without ``decode_responses`` (results are
    stored as raw bytes). The default :class:`~stayline.idempotency.JsonCodec` produces bytes;
    ``@idempotent`` rejects ``PassThrough`` with this store when the function is decorated.

    Example::

        from redis.asyncio import Redis
        from stayline.idempotency import RedisStore, idempotent

        store = RedisStore(Redis.from_url("redis://localhost:6379/0"))

        @idempotent(store=store, key=lambda event: event["id"])
        async def handle_webhook(event: dict) -> dict:
            ...

    Args:
        client: The Redis client. The store does not close it.
        prefix: Prepended to every idempotency key to form the Redis key. Use different
            prefixes to keep applications sharing one Redis apart.

    Raises:
        ValueError: If the client decodes responses to ``str``.
    """

    needs_serialized_results = True
    """Results leave the process, so ``@idempotent`` requires a serializing codec."""

    def __init__(self, client: Redis, *, prefix: str = DEFAULT_PREFIX) -> None:
        if client.connection_pool.connection_kwargs.get("decode_responses"):
            raise ValueError(
                "RedisStore needs a client created with decode_responses=False, because "
                "results are stored as raw bytes"
            )
        self.client = client
        self.prefix = prefix
        self._acquire = client.register_script(_ACQUIRE)
        self._renew = client.register_script(_RENEW)
        self._complete = client.register_script(_COMPLETE)
        self._fail = client.register_script(_FAIL)
        self._release = client.register_script(_RELEASE)

    def __repr__(self) -> str:
        return f"RedisStore(prefix={self.prefix!r})"

    async def acquire(
        self, key: str, *, fingerprint: str, token: str, lock_ttl: float
    ) -> IdempotencyRecord | None:
        """Lock ``key`` for ``token`` if it is free; otherwise return the existing record."""
        reply = await self._acquire(
            keys=[self._redis_key(key)], args=[token, fingerprint, _ms(lock_ttl)]
        )
        if reply is None:
            return None
        flat = cast(Sequence[bytes], reply)
        return _record(key, dict(zip(flat[::2], flat[1::2], strict=True)))

    async def get(self, key: str) -> IdempotencyRecord | None:
        """Return the live record for ``key``, or ``None``."""
        fields = cast(Mapping[bytes, bytes], await self.client.hgetall(self._redis_key(key)))
        return _record(key, fields) if fields else None

    async def renew(self, key: str, *, token: str, lock_ttl: float) -> bool:
        """Extend the lock held by ``token``."""
        return bool(await self._renew(keys=[self._redis_key(key)], args=[token, _ms(lock_ttl)]))

    async def complete(
        self,
        key: str,
        *,
        token: str,
        result: object,
        result_ttl: float,
        replayable: bool = True,
    ) -> bool:
        """Store the result if ``token`` still holds the lock.

        Raises:
            NotSerializable: If ``result`` is neither ``bytes`` nor ``None`` (a codec that
                claims to serialize but returns something else).
        """
        if result is not None and not isinstance(result, bytes):
            raise NotSerializable(
                f"RedisStore stores results as bytes, got {type(result).__name__}; use a codec "
                "that encodes to bytes, such as the default JsonCodec (not PassThrough)"
            )
        args: list[bytes | str | int] = [
            token,
            _ms(result_ttl),
            "1" if replayable else "0",
            "0" if result is None else "1",
            b"" if result is None else result,
        ]
        return bool(await self._complete(keys=[self._redis_key(key)], args=args))

    async def fail(self, key: str, *, token: str, failure: FailureInfo, failure_ttl: float) -> bool:
        """Store a failure for replay if ``token`` still holds the lock."""
        args: list[str | int] = [token, _ms(failure_ttl), failure.error_type, failure.message]
        return bool(await self._fail(keys=[self._redis_key(key)], args=args))

    async def release(self, key: str, *, token: str) -> bool:
        """Delete the in-progress record if ``token`` still holds the lock."""
        return bool(await self._release(keys=[self._redis_key(key)], args=[token]))

    def _redis_key(self, key: str) -> str:
        return self.prefix + key


def _ms(seconds: float) -> int:
    """Convert seconds to whole milliseconds for ``PEXPIRE``, never rounding down to zero."""
    return max(1, math.ceil(seconds * 1000))


def _record(key: str, fields: Mapping[bytes, bytes]) -> IdempotencyRecord:
    """Build a record from the fields of its Redis hash."""
    state = cast(RecordState, fields[b"state"].decode())
    failure = None
    if state == "failed":
        failure = FailureInfo(
            error_type=fields[b"error_type"].decode(), message=fields[b"message"].decode()
        )
    return IdempotencyRecord(
        key=key,
        state=state,
        fingerprint=fields[b"fingerprint"].decode(),
        result=fields.get(b"result"),
        failure=failure,
        replayable=fields.get(b"replayable", b"1") != b"0",
    )
