"""Worker processes that can be killed, and stores that stop obeying a killed worker.

Cancelling a task is not a crash: a cancelled ``@idempotent`` call releases its lock on the way
out, and a cancelled supervisor releases its lease. A killed process does neither. Here a kill
cancels the worker's tasks *and* cuts it off from its stores, so nothing it does while unwinding
reaches them, and its locks and leases stay until they expire.
"""

import asyncio
from collections.abc import Coroutine, Mapping
from typing import Any, TypeVar

from stayline.core.clock import Clock
from stayline.idempotency import FailureInfo, IdempotencyRecord, MemoryStore
from stayline.supervision import AcquireResult, MemoryLeaseStore, SessionRecord
from stayline.telemetry import Event, Listener

__all__ = ["KillableLeaseStore", "KillableStore", "Worker", "WorkerKilled"]

T = TypeVar("T")


class WorkerKilled(Exception):
    """The worker was killed, so what it was asked to do has no outcome."""


class Worker:
    """A process that runs tasks until it is killed.

    Args:
        name: Names the worker in errors.
    """

    def __init__(self, name: str) -> None:
        self.name = name
        self.killed = False
        self._tasks: set[asyncio.Task[Any]] = set()

    async def run(self, work: Coroutine[Any, Any, T]) -> T:
        """Run ``work`` on this worker and return its result.

        Raises:
            WorkerKilled: If the worker is killed first, or was already dead.
        """
        if self.killed:
            work.close()
            raise WorkerKilled(self.name)
        task = asyncio.create_task(work)
        self._tasks.add(task)
        try:
            await asyncio.wait([task])
        finally:
            self._tasks.discard(task)
            task.cancel()  # does nothing unless our own caller was cancelled
        if self.killed:
            raise WorkerKilled(self.name)
        return task.result()

    def kill(self) -> None:
        """Kill the worker: cancel its tasks and cut it off from its stores and listeners."""
        self.killed = True
        for task in self._tasks:
            task.cancel()

    def check_alive(self) -> None:
        """Raise :class:`WorkerKilled` if the worker is dead."""
        if self.killed:
            raise WorkerKilled(self.name)

    def listener(self, inner: Listener) -> Listener:
        """Wrap ``inner`` so that it hears nothing from this worker once it is dead."""

        def listen(event: Event) -> None:
            if not self.killed:
                inner(event)

        return listen


class KillableStore:
    """One worker's connection to a shared idempotency store. It goes dead with the worker.

    After a kill, calls that change a record do nothing and return ``False``. Calls that ask for
    something raise :class:`WorkerKilled`, because a dead process gets no answer.

    Args:
        inner: The store all workers share.
        worker: The worker using this connection.
    """

    def __init__(self, inner: MemoryStore, worker: Worker) -> None:
        self.inner = inner
        self.worker = worker

    @property
    def clock(self) -> Clock:
        """The shared store's clock."""
        return self.inner.clock

    async def acquire(
        self, key: str, *, fingerprint: str, token: str, lock_ttl: float
    ) -> IdempotencyRecord | None:
        """Lock ``key``, as the shared store does."""
        self.worker.check_alive()
        return await self.inner.acquire(
            key, fingerprint=fingerprint, token=token, lock_ttl=lock_ttl
        )

    async def get(self, key: str) -> IdempotencyRecord | None:
        """Return the live record for ``key``, or ``None``."""
        self.worker.check_alive()
        return await self.inner.get(key)

    async def renew(self, key: str, *, token: str, lock_ttl: float) -> bool:
        """Extend the lock, unless the worker is dead."""
        if self.worker.killed:
            return False
        return await self.inner.renew(key, token=token, lock_ttl=lock_ttl)

    async def complete(
        self,
        key: str,
        *,
        token: str,
        result: object,
        result_ttl: float,
        replayable: bool = True,
    ) -> bool:
        """Store the result, unless the worker is dead."""
        if self.worker.killed:
            return False
        return await self.inner.complete(
            key, token=token, result=result, result_ttl=result_ttl, replayable=replayable
        )

    async def fail(self, key: str, *, token: str, failure: FailureInfo, failure_ttl: float) -> bool:
        """Store a failure, unless the worker is dead."""
        if self.worker.killed:
            return False
        return await self.inner.fail(key, token=token, failure=failure, failure_ttl=failure_ttl)

    async def release(self, key: str, *, token: str) -> bool:
        """Free the key, unless the worker is dead."""
        if self.worker.killed:
            return False
        return await self.inner.release(key, token=token)


class KillableLeaseStore:
    """One worker's connection to a shared lease store. It goes dead with the worker.

    It follows the same rules as :class:`KillableStore`.

    Args:
        inner: The store all workers share.
        worker: The worker using this connection.
    """

    def __init__(self, inner: MemoryLeaseStore, worker: Worker) -> None:
        self.inner = inner
        self.worker = worker

    @property
    def clock(self) -> Clock:
        """The shared store's clock."""
        return self.inner.clock

    async def now(self) -> float:
        """Return the shared store's time."""
        self.worker.check_alive()
        return await self.inner.now()

    async def acquire(
        self,
        session_id: str,
        *,
        token: str,
        owner: str,
        ttl: float,
        metadata: Mapping[str, str] | None = None,
    ) -> AcquireResult:
        """Take the lease, as the shared store does."""
        self.worker.check_alive()
        return await self.inner.acquire(
            session_id, token=token, owner=owner, ttl=ttl, metadata=metadata
        )

    async def get(self, session_id: str) -> SessionRecord | None:
        """Return the record for ``session_id``, or ``None``."""
        self.worker.check_alive()
        return await self.inner.get(session_id)

    async def renew(
        self, session_id: str, *, token: str, ttl: float, last_seen: Mapping[str, float | None]
    ) -> bool:
        """Extend the lease, unless the worker is dead."""
        if self.worker.killed:
            return False
        return await self.inner.renew(session_id, token=token, ttl=ttl, last_seen=last_seen)

    async def release(self, session_id: str, *, token: str) -> bool:
        """Delete the lease, unless the worker is dead."""
        if self.worker.killed:
            return False
        return await self.inner.release(session_id, token=token)

    async def list_expired(self, *, limit: int = 100) -> list[SessionRecord]:
        """Return expired, unclaimed leases."""
        self.worker.check_alive()
        return await self.inner.list_expired(limit=limit)

    async def claim_expired(
        self, session_id: str, *, token: str, claim_ttl: float
    ) -> SessionRecord | None:
        """Claim an expired lease, as the shared store does."""
        self.worker.check_alive()
        return await self.inner.claim_expired(session_id, token=token, claim_ttl=claim_ttl)

    async def extend(self, session_id: str, *, token: str, ttl: float) -> bool:
        """Make a claimed lease live again, unless the worker is dead."""
        if self.worker.killed:
            return False
        return await self.inner.extend(session_id, token=token, ttl=ttl)

    async def unclaim(self, session_id: str, *, token: str) -> bool:
        """Drop a claim, unless the worker is dead."""
        if self.worker.killed:
            return False
        return await self.inner.unclaim(session_id, token=token)
