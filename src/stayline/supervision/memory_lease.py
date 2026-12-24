"""An in-process lease store, for tests, the simulator and single-process services."""

from collections.abc import Mapping
from dataclasses import dataclass, replace

from stayline.core.clock import Clock, RealClock
from stayline.supervision.lease import AcquireResult, SessionRecord

__all__ = ["MemoryLeaseStore"]


@dataclass(slots=True)
class _Lease:
    record: SessionRecord
    token: str
    expires_at: float
    claim_token: str | None = None
    claim_expires_at: float = 0.0


class MemoryLeaseStore:
    """Keep session leases in a dict, with expiry measured on a clock.

    Leases live only as long as the process, so a worker in another process cannot see them.
    Use a shared store, such as Redis, for that. Each operation runs without awaiting anything,
    so it is atomic within one event loop.

    Example:
        >>> import asyncio
        >>> from stayline.core import FakeClock
        >>> async def demo() -> list[str]:
        ...     clock = FakeClock()
        ...     store = MemoryLeaseStore(clock=clock)
        ...     await store.acquire("call-1", token="t", owner="worker-1", ttl=15)
        ...     await clock.advance(15)  # the owner never renews: it died
        ...     return [record.owner for record in await store.list_expired()]
        >>> asyncio.run(demo())
        ['worker-1']

    Expiry is measured on the clock's monotonic time. The times in a record (``started_at``,
    ``renewed_at``) and :meth:`now` use its wall-clock time, so they read as Unix timestamps,
    like a server-backed store's.

    Args:
        clock: Measures lease and claim expiry. Defaults to ``RealClock``; pass a ``FakeClock``
            in tests.
    """

    def __init__(self, *, clock: Clock | None = None) -> None:
        self.clock: Clock = clock if clock is not None else RealClock()
        self._leases: dict[str, _Lease] = {}

    def __repr__(self) -> str:
        return f"MemoryLeaseStore(leases={len(self._leases)})"

    async def now(self) -> float:
        """Return the clock's wall-clock time, the clock that sets a record's times."""
        return self.clock.now()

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
        now = self.clock.monotonic()
        lease = self._leases.get(session_id)
        if lease is not None and (now < lease.expires_at or self._claimed(lease, now)):
            return AcquireResult(acquired=False, existing=lease.record)
        wall = self.clock.now()
        record = SessionRecord(
            session_id=session_id,
            owner=owner,
            metadata=dict(metadata or {}),
            started_at=wall,
            renewed_at=wall,
            lease_ttl=ttl,
        )
        self._leases[session_id] = _Lease(record, token, now + ttl)
        return AcquireResult(acquired=True, existing=lease.record if lease else None)

    async def get(self, session_id: str) -> SessionRecord | None:
        """Return the record for ``session_id``, live or expired, or ``None``."""
        lease = self._leases.get(session_id)
        return lease.record if lease is not None else None

    async def renew(
        self, session_id: str, *, token: str, ttl: float, last_seen: Mapping[str, float | None]
    ) -> bool:
        """Extend a live lease held by ``token`` and save the latest activity."""
        now = self.clock.monotonic()
        lease = self._leases.get(session_id)
        if lease is None or lease.token != token or now >= lease.expires_at:
            return False
        lease.record = replace(
            lease.record, last_seen=dict(last_seen), renewed_at=self.clock.now(), lease_ttl=ttl
        )
        lease.expires_at = now + ttl
        return True

    async def release(self, session_id: str, *, token: str) -> bool:
        """Delete the lease if ``token`` may release it now."""
        lease = self._leases.get(session_id)
        if lease is None or token != self._holder(lease, self.clock.monotonic()):
            return False
        del self._leases[session_id]
        return True

    async def list_expired(self, *, limit: int = 100) -> list[SessionRecord]:
        """Return up to ``limit`` expired, unclaimed leases, the longest waiting first."""
        now = self.clock.monotonic()
        expired = [
            lease
            for lease in self._leases.values()
            if now >= lease.expires_at and not self._claimed(lease, now)
        ]
        expired.sort(key=_waiting_since)
        return [lease.record for lease in expired[:limit]]

    async def claim_expired(
        self, session_id: str, *, token: str, claim_ttl: float
    ) -> SessionRecord | None:
        """Claim an expired, unclaimed lease for cleanup."""
        now = self.clock.monotonic()
        lease = self._leases.get(session_id)
        if lease is None or now < lease.expires_at or self._claimed(lease, now):
            return None
        lease.claim_token = token
        lease.claim_expires_at = now + claim_ttl
        return lease.record

    async def extend(self, session_id: str, *, token: str, ttl: float) -> bool:
        """Make a claimed lease live again and drop the claim."""
        now = self.clock.monotonic()
        lease = self._leases.get(session_id)
        if lease is None or not self._claimed(lease, now) or lease.claim_token != token:
            return False
        lease.claim_token = None
        lease.expires_at = now + ttl
        return True

    async def unclaim(self, session_id: str, *, token: str) -> bool:
        """Drop a claim and leave the lease expired."""
        lease = self._leases.get(session_id)
        if (
            lease is None
            or not self._claimed(lease, self.clock.monotonic())
            or lease.claim_token != token
        ):
            return False
        lease.claim_token = None
        return True

    @staticmethod
    def _claimed(lease: _Lease, now: float) -> bool:
        return lease.claim_token is not None and now < lease.claim_expires_at

    def _holder(self, lease: _Lease, now: float) -> str | None:
        """The token allowed to release the lease now: the claim's if claimed, else the owner's."""
        return lease.claim_token if self._claimed(lease, now) else lease.token


def _waiting_since(lease: _Lease) -> float:
    """When an expired lease became available to reapers: its expiry, or its last claim's."""
    return lease.claim_expires_at if lease.claim_token is not None else lease.expires_at
