"""An in-process idempotency store, for tests, the simulator and single-process services."""

from dataclasses import dataclass, replace

from stayline.core.clock import Clock, RealClock
from stayline.idempotency.store import FailureInfo, IdempotencyRecord

__all__ = ["MemoryStore"]


@dataclass(slots=True)
class _Entry:
    record: IdempotencyRecord
    token: str
    expires_at: float


class MemoryStore:
    """Keep idempotency records in a dict, with expiry measured on a clock.

    Records live only as long as the process, so duplicates arriving at another process (or
    after a restart) are not caught. Use a shared store, such as Redis, for that. Each operation
    runs without awaiting anything, so it is atomic within one event loop.

    Example:
        >>> import asyncio
        >>> async def demo() -> str:
        ...     store = MemoryStore()
        ...     await store.acquire("order-1", fingerprint="fp", token="t", lock_ttl=30)
        ...     await store.complete("order-1", token="t", result=b"ok", result_ttl=60)
        ...     record = await store.get("order-1")
        ...     return record.state if record else "missing"
        >>> asyncio.run(demo())
        'completed'

    Args:
        clock: Measures lock and record expiry. Defaults to ``RealClock``; pass a ``FakeClock``
            in tests.
    """

    def __init__(self, *, clock: Clock | None = None) -> None:
        self.clock: Clock = clock if clock is not None else RealClock()
        self._entries: dict[str, _Entry] = {}

    def __repr__(self) -> str:
        return f"MemoryStore(entries={len(self._entries)})"

    async def acquire(
        self, key: str, *, fingerprint: str, token: str, lock_ttl: float
    ) -> IdempotencyRecord | None:
        """Lock ``key`` for ``token`` if it is free; otherwise return the existing record."""
        entry = self._live(key)
        if entry is not None:
            return entry.record
        record = IdempotencyRecord(key=key, state="in_progress", fingerprint=fingerprint)
        self._entries[key] = _Entry(record, token, self.clock.monotonic() + lock_ttl)
        return None

    async def get(self, key: str) -> IdempotencyRecord | None:
        """Return the live record for ``key``, or ``None``."""
        entry = self._live(key)
        return entry.record if entry is not None else None

    async def renew(self, key: str, *, token: str, lock_ttl: float) -> bool:
        """Extend the lock held by ``token``."""
        entry = self._owned(key, token)
        if entry is None:
            return False
        entry.expires_at = self.clock.monotonic() + lock_ttl
        return True

    async def complete(
        self,
        key: str,
        *,
        token: str,
        result: object,
        result_ttl: float,
        replayable: bool = True,
    ) -> bool:
        """Store the result if ``token`` still holds the lock."""
        entry = self._owned(key, token)
        if entry is None:
            return False
        entry.record = replace(
            entry.record, state="completed", result=result, replayable=replayable
        )
        entry.expires_at = self.clock.monotonic() + result_ttl
        return True

    async def fail(self, key: str, *, token: str, failure: FailureInfo, failure_ttl: float) -> bool:
        """Store a failure for replay if ``token`` still holds the lock."""
        entry = self._owned(key, token)
        if entry is None:
            return False
        entry.record = replace(entry.record, state="failed", failure=failure)
        entry.expires_at = self.clock.monotonic() + failure_ttl
        return True

    async def release(self, key: str, *, token: str) -> bool:
        """Delete the in-progress record if ``token`` still holds the lock."""
        if self._owned(key, token) is None:
            return False
        del self._entries[key]
        return True

    def _live(self, key: str) -> _Entry | None:
        entry = self._entries.get(key)
        if entry is not None and self.clock.monotonic() >= entry.expires_at:
            del self._entries[key]
            return None
        return entry

    def _owned(self, key: str, token: str) -> _Entry | None:
        entry = self._live(key)
        if entry is None or entry.token != token or entry.record.state != "in_progress":
            return None
        return entry
