"""A lease store in Redis, shared by every worker and reaper that talks to the same server.

Needs the optional ``redis`` extra (``pip install "stayline[redis]"``) and Redis 7 or later.

Layout, under a key prefix (default ``stayline:lease:``):

- ``<prefix>s:<session_id>``: a hash per session with the owner's token, the owner's name, the
  latest activity snapshot and metadata (both JSON), the lease's expiry and TTL, when it was
  acquired and last renewed, and any reaper claim. Times are server milliseconds.
- ``<prefix>expiry``: a sorted set of session IDs, scored by when a reaper may act on each
  one: the lease's expiry while unclaimed, the claim's expiry while claimed. Expired, unclaimed
  leases are therefore one range query away.

Leases do not use Redis key expiry, because Redis deletes expired keys and a reaper could then
never find them. Every script reads the time from the Redis server (``TIME``), so worker clocks
never decide when a lease expires. Each operation runs as one Lua script and touches two keys,
so Redis Cluster is not supported.
"""

import json
from collections.abc import Mapping, Sequence
from typing import Any, cast

from redis.asyncio import Redis

from stayline.supervision.lease import AcquireResult, SessionRecord

__all__ = ["DEFAULT_LEASE_PREFIX", "RedisLeaseStore"]

DEFAULT_LEASE_PREFIX = "stayline:lease:"
"""The default prefix for the Redis keys that hold leases."""

# Shared by every script: the server's time in milliseconds, and whether a reaper's claim is live.
# KEYS[1]: the session hash. KEYS[2]: the expiry sorted set. ARGV[1]: the session ID.
_COMMON = """
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local function claimed()
  local claim = redis.call('HMGET', KEYS[1], 'claim_token', 'claim_expires')
  return claim[1] and now < tonumber(claim[2])
end
local function expires()
  return tonumber(redis.call('HGET', KEYS[1], 'expires'))
end
"""

# ARGV: session ID, token, owner, ttl (ms), metadata JSON.
# Returns {1} or {1, old record} when acquired, {0, record} when held.
_ACQUIRE = (
    _COMMON
    + """
local old = nil
if redis.call('EXISTS', KEYS[1]) == 1 then
  if now < expires() or claimed() then
    return {0, redis.call('HGETALL', KEYS[1])}
  end
  old = redis.call('HGETALL', KEYS[1])
  redis.call('DEL', KEYS[1])
end
local until_ = now + tonumber(ARGV[4])
redis.call('HSET', KEYS[1], 'token', ARGV[2], 'owner', ARGV[3], 'last_seen', '{}',
  'metadata', ARGV[5], 'expires', until_, 'started', now, 'renewed', now, 'ttl', ARGV[4])
redis.call('ZADD', KEYS[2], until_, ARGV[1])
if old then
  return {1, old}
end
return {1}
"""
)

# ARGV: session ID, token, ttl (ms), last seen JSON.
_RENEW = (
    _COMMON
    + """
if redis.call('EXISTS', KEYS[1]) == 0 or now >= expires()
    or redis.call('HGET', KEYS[1], 'token') ~= ARGV[2] then
  return 0
end
local until_ = now + tonumber(ARGV[3])
redis.call('HSET', KEYS[1], 'last_seen', ARGV[4], 'expires', until_, 'renewed', now,
  'ttl', ARGV[3])
redis.call('ZADD', KEYS[2], until_, ARGV[1])
return 1
"""
)

# ARGV: session ID, token. The claim holder may release while the claim is live, else the owner.
_RELEASE = (
    _COMMON
    + """
if redis.call('EXISTS', KEYS[1]) == 0 then
  return 0
end
local holder
if claimed() then
  holder = redis.call('HGET', KEYS[1], 'claim_token')
else
  holder = redis.call('HGET', KEYS[1], 'token')
end
if holder ~= ARGV[2] then
  return 0
end
redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], ARGV[1])
return 1
"""
)

# KEYS[1]: the expiry sorted set. ARGV: limit. Returns the IDs whose time to act has come.
_DUE = """
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
return redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, tonumber(ARGV[1]))
"""

# ARGV: session ID, claim token, claim ttl (ms). Returns the record, or false.
_CLAIM = (
    _COMMON
    + """
if redis.call('EXISTS', KEYS[1]) == 0 or now < expires() or claimed() then
  return false
end
local until_ = now + tonumber(ARGV[3])
redis.call('HSET', KEYS[1], 'claim_token', ARGV[2], 'claim_expires', until_)
redis.call('ZADD', KEYS[2], until_, ARGV[1])
return redis.call('HGETALL', KEYS[1])
"""
)

# ARGV: session ID, claim token, ttl (ms).
_EXTEND = (
    _COMMON
    + """
if redis.call('EXISTS', KEYS[1]) == 0 or not claimed()
    or redis.call('HGET', KEYS[1], 'claim_token') ~= ARGV[2] then
  return 0
end
local until_ = now + tonumber(ARGV[3])
redis.call('HDEL', KEYS[1], 'claim_token', 'claim_expires')
redis.call('HSET', KEYS[1], 'expires', until_)
redis.call('ZADD', KEYS[2], until_, ARGV[1])
return 1
"""
)

# ARGV: session ID, claim token. The lease waits from its own expiry again.
_UNCLAIM = (
    _COMMON
    + """
if redis.call('EXISTS', KEYS[1]) == 0 or not claimed()
    or redis.call('HGET', KEYS[1], 'claim_token') ~= ARGV[2] then
  return 0
end
redis.call('HDEL', KEYS[1], 'claim_token', 'claim_expires')
redis.call('ZADD', KEYS[2], expires(), ARGV[1])
return 1
"""
)


class RedisLeaseStore:
    """Keep session leases in Redis, so reapers on any machine can find dead workers' sessions.

    Expiry is measured by the Redis server's clock. See the module documentation for the key
    layout. Redis Cluster is not supported.

    Example::

        from redis.asyncio import Redis
        from stayline.supervision import RedisLeaseStore, SessionSupervisor

        store = RedisLeaseStore(Redis.from_url("redis://localhost:6379/0"))
        supervisor = SessionSupervisor(store, lease_ttl=15)

    Args:
        client: The Redis client. The store does not close it.
        prefix: Prepended to every Redis key the store uses. Use different prefixes to keep
            applications sharing one Redis apart.
    """

    def __init__(self, client: Redis, *, prefix: str = DEFAULT_LEASE_PREFIX) -> None:
        self.client = client
        self.prefix = prefix
        self._expiry_key = prefix + "expiry"
        self._acquire = client.register_script(_ACQUIRE)
        self._renew = client.register_script(_RENEW)
        self._release = client.register_script(_RELEASE)
        self._due = client.register_script(_DUE)
        self._claim = client.register_script(_CLAIM)
        self._extend = client.register_script(_EXTEND)
        self._unclaim = client.register_script(_UNCLAIM)

    def __repr__(self) -> str:
        return f"RedisLeaseStore(prefix={self.prefix!r})"

    async def now(self) -> float:
        """Return the Redis server's time, the clock that sets a record's times."""
        seconds, microseconds = await self.client.time()
        return seconds + microseconds / 1_000_000

    async def acquire(
        self,
        session_id: str,
        *,
        token: str,
        owner: str,
        ttl: float,
        metadata: Mapping[str, str] | None = None,
    ) -> AcquireResult:
        """Take the lease if it is free, or expired and not claimed."""
        reply = cast(
            Sequence[Any],
            await self._acquire(
                keys=self._keys(session_id),
                args=[session_id, token, owner, _ms(ttl), json.dumps(dict(metadata or {}))],
            ),
        )
        existing = _record(session_id, reply[1]) if len(reply) > 1 else None
        return AcquireResult(acquired=reply[0] == 1, existing=existing)

    async def get(self, session_id: str) -> SessionRecord | None:
        """Return the record for ``session_id``, live or expired, or ``None``."""
        fields = cast(Mapping[Any, Any], await self.client.hgetall(self._session_key(session_id)))
        return _record(session_id, fields) if fields else None

    async def renew(
        self, session_id: str, *, token: str, ttl: float, last_seen: Mapping[str, float | None]
    ) -> bool:
        """Extend a live lease held by ``token`` and save the latest activity."""
        args: list[str | int] = [session_id, token, _ms(ttl), json.dumps(dict(last_seen))]
        return bool(await self._renew(keys=self._keys(session_id), args=args))

    async def release(self, session_id: str, *, token: str) -> bool:
        """Delete the lease if ``token`` may release it now."""
        return bool(await self._release(keys=self._keys(session_id), args=[session_id, token]))

    async def list_expired(self, *, limit: int = 100) -> list[SessionRecord]:
        """Return up to ``limit`` expired, unclaimed leases, the longest waiting first."""
        due = cast(Sequence[Any], await self._due(keys=[self._expiry_key], args=[limit]))
        records = []
        for raw_id in due:
            session_id = _text(raw_id)
            record = await self.get(session_id)
            if record is not None:  # released since it was listed
                records.append(record)
        return records

    async def claim_expired(
        self, session_id: str, *, token: str, claim_ttl: float
    ) -> SessionRecord | None:
        """Claim an expired, unclaimed lease for cleanup."""
        reply = await self._claim(
            keys=self._keys(session_id), args=[session_id, token, _ms(claim_ttl)]
        )
        return _record(session_id, reply) if reply else None

    async def extend(self, session_id: str, *, token: str, ttl: float) -> bool:
        """Make a claimed lease live again and drop the claim."""
        args: list[str | int] = [session_id, token, _ms(ttl)]
        return bool(await self._extend(keys=self._keys(session_id), args=args))

    async def unclaim(self, session_id: str, *, token: str) -> bool:
        """Drop a claim and leave the lease expired."""
        return bool(await self._unclaim(keys=self._keys(session_id), args=[session_id, token]))

    def _session_key(self, session_id: str) -> str:
        return f"{self.prefix}s:{session_id}"

    def _keys(self, session_id: str) -> list[str]:
        return [self._session_key(session_id), self._expiry_key]


def _ms(seconds: float) -> int:
    """Convert seconds to the nearest whole millisecond, and never to zero.

    Rounding, not ``ceil``: float noise such as ``3 * 0.2 == 0.6000000000000001`` must not add a
    millisecond.
    """
    return max(1, round(seconds * 1000))


def _text(value: object) -> str:
    """Redis replies are bytes unless the client decodes them; accept either."""
    return value.decode() if isinstance(value, bytes) else str(value)


def _record(session_id: str, raw: object) -> SessionRecord:
    """Build a record from a hash, given as a mapping or as Lua's flat field/value list."""
    if isinstance(raw, Mapping):
        fields = {_text(key): _text(value) for key, value in raw.items()}
    else:
        flat = [_text(item) for item in cast(Sequence[object], raw)]
        fields = dict(zip(flat[::2], flat[1::2], strict=True))
    return SessionRecord(
        session_id=session_id,
        owner=fields["owner"],
        last_seen=json.loads(fields.get("last_seen", "{}")),
        metadata=json.loads(fields.get("metadata", "{}")),
        started_at=_seconds(fields.get("started")),
        renewed_at=_seconds(fields.get("renewed")),
        lease_ttl=_seconds(fields.get("ttl")),
    )


def _seconds(milliseconds: str | None) -> float:
    """Convert a stored millisecond count to seconds; a field missing from the hash is 0."""
    return int(milliseconds) / 1000 if milliseconds else 0.0
