"""The lease store protocol: which worker owns each live session, and which owners died.

A worker holds a **lease** on each session it supervises and renews it while the session runs.
A lease that is not renewed expires, which means its owner died (or stalled for longer than the
lease's TTL). Unlike idempotency locks, expired leases are kept, so a reaper can find them with
:meth:`LeaseStore.list_expired`, **claim** one for cleanup with
:meth:`LeaseStore.claim_expired`, and then either remove it (:meth:`LeaseStore.release`) or bring
it back (:meth:`LeaseStore.extend`) if the session turns out to be alive.

Every change is atomic and checks a token: the owner's random per-session token, or a
reaper's claim token. Which token may act depends on the lease's state:

======================  ================================  ==============================
State                   Owner token may                   Claim token may
======================  ================================  ==============================
live                    ``renew``, ``release``            (no claim exists)
expired, unclaimed      ``release``                       (nobody holds a claim)
expired, claimed        nothing                           ``extend``, ``unclaim``,
                                                          ``release``
======================  ================================  ==============================

A claim expires after its own ``claim_ttl``, so a reaper that crashes mid-cleanup does not
block the session forever: the lease is expired and unclaimed again, and another reaper can
claim it. A reaper that cannot decide yet hands the lease back at once with ``unclaim``.

The times in a :class:`SessionRecord` (``started_at``, ``renewed_at``) are read from the
store's clock, as is :meth:`LeaseStore.now`. Compare them only with each other and with
``now()``, never with a worker's clock: on another machine, that clock may be off.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Protocol

__all__ = ["AcquireResult", "LeaseStore", "SessionRecord"]


@dataclass(frozen=True, kw_only=True)
class SessionRecord:
    """What a lease store knows about one session.

    Attributes:
        session_id: The session.
        owner: The worker that holds (or held) the lease, for people reading the record.
        last_seen: Each leg's latest activity (wall-clock seconds, ``None`` if none), as of the
            owner's latest renewal, read from the owner's clock. For a dead owner it is up to
            one renewal interval old.
        metadata: Free-form strings saved when the lease was acquired, such as the vendor
            connection IDs a reaper needs to close.
        started_at: When the owner acquired the lease, in seconds on the store's clock.
        renewed_at: When the owner last renewed the lease (or acquired it, if it never
            renewed), on the store's clock: the moment ``last_seen`` was saved. A reaper reads
            how old that evidence is as ``await store.now() - renewed_at``.
        lease_ttl: The TTL the owner last acquired or renewed the lease with, in seconds. A
            reaper extending the lease does not change it.
    """

    session_id: str
    owner: str
    last_seen: Mapping[str, float | None] = field(default_factory=dict)
    metadata: Mapping[str, str] = field(default_factory=dict)
    started_at: float = 0.0
    renewed_at: float = 0.0
    lease_ttl: float = 0.0


@dataclass(frozen=True, slots=True)
class AcquireResult:
    """The outcome of :meth:`LeaseStore.acquire`.

    Attributes:
        acquired: Whether the caller now holds the lease.
        existing: The record that was there before. With ``acquired=False`` it is the live
            holder's (or the claimed lease's) record. With ``acquired=True`` it is ``None``
            for a new session, or the expired record that was taken over.
    """

    acquired: bool
    existing: SessionRecord | None = None


class LeaseStore(Protocol):
    """Where session leases live. See the module documentation for the lease lifecycle.

    Times are in seconds. How expiry is measured is up to the store: the memory store uses its
    clock; a server-backed store uses the server's clock, so worker clocks never decide it.
    """

    async def now(self) -> float:
        """Return the store's own time, in seconds since the epoch.

        A server-backed store returns the server's time (the Redis server's ``TIME``); the
        memory store returns its clock's ``now()``, which is the fake clock in tests. This is
        the clock that sets a record's ``started_at`` and ``renewed_at``, so a reaper can tell
        how old a record's evidence is without reading any worker's clock.
        """
        ...

    async def acquire(
        self,
        session_id: str,
        *,
        token: str,
        owner: str,
        ttl: float,
        metadata: Mapping[str, str] | None = None,
    ) -> AcquireResult:
        """Take the lease if it is free, or expired and not claimed (replacing the record).

        A live lease, or an expired lease a reaper has claimed, is left alone.
        """
        ...

    async def get(self, session_id: str) -> SessionRecord | None:
        """Return the record for ``session_id``, live or expired, or ``None``."""
        ...

    async def renew(
        self, session_id: str, *, token: str, ttl: float, last_seen: Mapping[str, float | None]
    ) -> bool:
        """Extend a live lease to ``ttl`` from now and save the owner's latest activity.

        Returns:
            ``False``, changing nothing, if the lease expired or ``token`` is not the owner's.
            The lease is then lost: an expired lease cannot be renewed, even if nobody else
            has touched it yet.
        """
        ...

    async def release(self, session_id: str, *, token: str) -> bool:
        """Delete the lease. The owner may do so unless it is claimed; a claim holder may too.

        Returns:
            ``False``, changing nothing, if ``token`` may not release it now.
        """
        ...

    async def list_expired(self, *, limit: int = 100) -> list[SessionRecord]:
        """Return up to ``limit`` expired, unclaimed leases, the longest waiting first.

        A lease waits from its expiry, or, if a reaper claimed it and the claim expired, from
        the claim's expiry.
        """
        ...

    async def claim_expired(
        self, session_id: str, *, token: str, claim_ttl: float
    ) -> SessionRecord | None:
        """Claim an expired, unclaimed lease for cleanup, for ``claim_ttl`` seconds.

        Of several reapers trying, exactly one gets the record; the others get ``None``. A live
        lease cannot be claimed.
        """
        ...

    async def extend(self, session_id: str, *, token: str, ttl: float) -> bool:
        """Make a claimed lease live again for ``ttl`` and drop the claim.

        For a session the reaper found alive. The owner and its token are unchanged, so an
        owner that was only slow can renew again.

        Returns:
            ``False``, changing nothing, if ``token`` does not hold a live claim.
        """
        ...

    async def unclaim(self, session_id: str, *, token: str) -> bool:
        """Drop a claim and leave the lease expired, for the next reaper pass to pick up.

        For a session the reaper could not decide about yet. Without it the lease would stay
        hidden from :meth:`list_expired` until the claim expired. The lease waits from its
        expiry again, so it keeps its place at the front of :meth:`list_expired`.

        Returns:
            ``False``, changing nothing, if ``token`` does not hold a live claim.
        """
        ...
