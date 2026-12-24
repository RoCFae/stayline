"""The reaper: finds sessions whose worker died, checks them, and cleans them up.

A worker that dies stops renewing its leases, so they expire. A reaper lists expired leases,
claims each one so no other reaper works on it at the same time, and asks ``reconcile`` (the
source of truth, such as the telephony provider's API) whether the session is still going:

- ``"dead"``: ``on_dead`` cleans up (frees the slot, closes vendor legs, finalizes the record)
  and the lease is removed.
- ``"alive"``: the session runs with nobody supervising it. That is an operational alarm: the
  reaper extends the lease, so it does not check again at once, and calls ``on_orphaned``.
- ``"unknown"``: the claim is dropped, so the next pass checks again. A session that stays
  unanswered for too many checks or for too long raises one alarm, ``SessionUnresolved``.

Cleanup is at-least-once: if ``on_dead`` fails or the reaper dies mid-cleanup, the claim
expires and another pass runs ``on_dead`` again. ``on_dead`` must be safe to run twice.
"""

import asyncio
import logging
import math
import random
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from types import TracebackType
from typing import Any, Literal, TypeAlias, TypeVar

from stayline.core._cancel import cancel_baseline, raise_if_cancel_lost
from stayline.core._limit import run_with_limit
from stayline.core.clock import Clock, RealClock
from stayline.supervision.attribution import first_silent_leg
from stayline.supervision.lease import LeaseStore, SessionRecord
from stayline.telemetry.events import (
    ReapFailed,
    SessionEvent,
    SessionOrphaned,
    SessionReaped,
    SessionUnresolved,
)
from stayline.telemetry.listener import Listener, emit

__all__ = ["DeadSession", "OnDead", "OnOrphaned", "ReapSummary", "Reaper", "Reconcile", "Verdict"]

T = TypeVar("T")

Verdict: TypeAlias = Literal["alive", "dead", "unknown"]
"""What the source of truth says about a session whose lease expired."""

Reconcile: TypeAlias = Callable[[SessionRecord], Awaitable[Verdict]]
"""Asks the source of truth whether a session is still going."""

_log = logging.getLogger(__name__)

_VERDICTS = ("alive", "dead", "unknown")


@dataclass(frozen=True, kw_only=True)
class DeadSession:
    """A session whose worker died and that the source of truth says has ended.

    What ``on_dead`` gets to clean up with. The attribution comes from the lease record, so it
    is evidence as of the worker's last renewal, not a cause.

    Attributes:
        session_id: The session.
        owner: The worker that held the lease.
        metadata: The strings saved when the lease was acquired, such as vendor connection IDs.
        last_seen: Each leg's latest activity (wall-clock seconds on the dead worker's clock,
            ``None`` if none) as of the worker's last renewal.
        first_silent_leg: The leg that went quiet first, or ``None`` if the evidence cannot
            tell. Legs are only told apart if they went quiet more than the reaper's
            ``tie_window`` plus a third of the lease's TTL apart, because activity after the
            last renewal was never saved.
        evidence_age: Seconds between the worker's last renewal and the reaper's check, both
            on the lease store's clock, or ``None`` if the record does not say when it was
            renewed.
        started_at: When the worker acquired the lease, on the lease store's clock.
    """

    session_id: str
    owner: str
    metadata: Mapping[str, str] = field(default_factory=dict)
    last_seen: Mapping[str, float | None] = field(default_factory=dict)
    first_silent_leg: str | None = None
    evidence_age: float | None = None
    started_at: float = 0.0


OnDead: TypeAlias = Callable[[DeadSession], Awaitable[None]]
"""Cleans up after a session that has ended. Must be safe to run twice."""

OnOrphaned: TypeAlias = Callable[[SessionRecord], Awaitable[None]]
"""Handles a session that is still going while nobody supervises it."""


@dataclass(frozen=True)
class ReapSummary:
    """What one reaper pass did, by session ID.

    Attributes:
        reaped: Sessions found dead, cleaned up and removed.
        orphaned: Sessions found alive with no supervisor; their leases were extended.
        unknown: Sessions the source of truth could not answer for; checked again next pass.
        failed: Sessions whose cleanup failed; retried once the claim expires.
        skipped: Sessions another reaper (or a returning owner) took first.
    """

    reaped: tuple[str, ...] = ()
    orphaned: tuple[str, ...] = ()
    unknown: tuple[str, ...] = ()
    failed: tuple[str, ...] = ()
    skipped: tuple[str, ...] = ()


_Outcome: TypeAlias = Literal["reaped", "orphaned", "unknown", "failed", "skipped"]


@dataclass
class _Tally:
    """What this reaper remembers about one session between passes."""

    record: SessionRecord
    unknown: int = 0
    unknown_since: float = 0.0  # when the first of the ``unknown`` answers in a row came
    unresolved: bool = False  # whether this streak has raised its alarm
    orphaned: int = 0
    touched: float = 0.0

    def answered(self) -> None:
        """End the streak of unknown answers: the source of truth gave a definite one."""
        self.unknown = 0
        self.unresolved = False


class Reaper:
    """Clean up after sessions whose worker died, once the source of truth confirms they ended.

    Three ways to run it:

    - ``await reaper.run_once()`` makes one pass over the expired leases and returns what it did.
    - ``await reaper.run()`` makes passes forever, ``interval`` seconds apart (give or take
      ``jitter``). A pass that fails, for example because the store is unreachable, is logged
      and the loop goes on.
    - ``async with reaper:`` runs that loop in a background task until the block exits.

    Several reapers may share a lease store: each lease is claimed by exactly one of them at a
    time, and the jitter keeps them from polling the store in lockstep.

    Example:
        >>> import asyncio
        >>> from stayline.core import FakeClock
        >>> from stayline.supervision import MemoryLeaseStore
        >>> async def demo() -> tuple[str, ...]:
        ...     clock = FakeClock()
        ...     store = MemoryLeaseStore(clock=clock)
        ...     await store.acquire("call-1", token="t", owner="worker-1", ttl=15)
        ...     await clock.advance(15)  # worker-1 died and stopped renewing
        ...     async def reconcile(record: SessionRecord) -> Verdict:
        ...         return "dead"  # ask the telephony provider, for example
        ...     async def cleanup(session: DeadSession) -> None:
        ...         pass  # free the slot, close vendor legs, finalize the record
        ...     reaper = Reaper(store, reconcile=reconcile, on_dead=cleanup)
        ...     return (await reaper.run_once()).reaped
        >>> asyncio.run(demo())
        ('call-1',)

    Args:
        store: The lease store the supervisors use.
        reconcile: Asks the source of truth about a session: ``"alive"``, ``"dead"`` or
            ``"unknown"``. An error, a timeout or any other answer counts as ``"unknown"``.
        on_dead: Cleans up after an ended session. If it raises or runs past
            ``on_dead_timeout``, the session is retried once the claim expires, so it must be
            safe to run twice.
        on_orphaned: Optional; called with the record of a session that is alive but whose
            lease expired. Errors are logged. Limited to ``on_dead_timeout``.
        interval: Seconds between the end of one pass and the start of the next, when the
            reaper runs in a loop.
        jitter: Each wait between passes is ``interval`` times a random factor between
            ``1 - jitter`` and ``1 + jitter``. ``0`` waits exactly ``interval``.
        rng: Draws the jitter. Pass a seeded ``random.Random`` for repeatable runs.
        claim_ttl: Seconds a claim lasts. A reaper that dies mid-cleanup holds the session no
            longer than this.
        on_dead_timeout: Seconds ``on_dead`` may run. ``reconcile_timeout`` plus this must be
            less than ``claim_ttl``, so a claim never expires while the reaper still works.
        reconcile_timeout: Seconds ``reconcile`` may run before its answer counts as
            ``"unknown"``.
        extend_ttl: Seconds an orphaned session's lease is extended by.
        max_unknown: After this many ``"unknown"`` answers in a row for one session,
            ``SessionUnresolved`` is emitted, unless ``unresolved_after`` came first. A streak
            raises one alarm.
        unresolved_after: ``SessionUnresolved`` is also emitted once this many seconds have
            passed since the first ``"unknown"`` answer in a row, however few checks that was.
            It is looked at when a pass starts and before each session's turn, so it can be
            late by one session's check and cleanup, or by ``interval``. ``None`` turns it off.
        concurrency: How many sessions one pass handles at the same time.
        limit: The most expired leases one pass takes on.
        tie_window: Base window for telling which leg went quiet first; see
            :attr:`DeadSession.first_silent_leg`.
        name: Reported as ``policy_name`` in every event.
        listener: Receives ``SessionReaped``, ``ReapFailed``, ``SessionOrphaned`` and
            ``SessionUnresolved``.
        clock: Limits ``reconcile`` and ``on_dead``. An explicit clock wins; otherwise the
            lease store's clock if it has one, else ``RealClock``.

    Raises:
        ValueError: If a duration is not a positive finite number, ``tie_window`` is negative,
            ``jitter`` is not in ``[0, 1)``, a count is less than 1, or
            ``reconcile_timeout + on_dead_timeout`` is not less than ``claim_ttl``.
    """

    def __init__(
        self,
        store: LeaseStore,
        *,
        reconcile: Reconcile,
        on_dead: OnDead,
        on_orphaned: OnOrphaned | None = None,
        interval: float = 5.0,
        jitter: float = 0.1,
        rng: random.Random | None = None,
        claim_ttl: float = 60.0,
        on_dead_timeout: float = 30.0,
        reconcile_timeout: float = 10.0,
        extend_ttl: float = 15.0,
        max_unknown: int = 5,
        unresolved_after: float | None = 60.0,
        concurrency: int = 1,
        limit: int = 100,
        tie_window: float = 0.5,
        name: str = "reaper",
        listener: Listener | None = None,
        clock: Clock | None = None,
    ) -> None:
        for label, value in (
            ("interval", interval),
            ("claim_ttl", claim_ttl),
            ("on_dead_timeout", on_dead_timeout),
            ("reconcile_timeout", reconcile_timeout),
            ("extend_ttl", extend_ttl),
            ("unresolved_after", unresolved_after),
        ):
            if value is None:  # only unresolved_after may be
                continue
            if not (math.isfinite(value) and value > 0):
                raise ValueError(f"{label} must be a positive finite number, got {value!r}")
        if not 0 <= jitter < 1:
            raise ValueError(f"jitter must be at least 0 and less than 1, got {jitter!r}")
        if not (math.isfinite(tie_window) and tie_window >= 0):
            raise ValueError(f"tie_window must be a finite number >= 0, got {tie_window!r}")
        for label, count in (
            ("max_unknown", max_unknown),
            ("concurrency", concurrency),
            ("limit", limit),
        ):
            if count < 1:
                raise ValueError(f"{label} must be at least 1, got {count!r}")
        if reconcile_timeout + on_dead_timeout >= claim_ttl:
            raise ValueError(
                f"reconcile_timeout + on_dead_timeout ({reconcile_timeout:g} + "
                f"{on_dead_timeout:g}) must be less than claim_ttl ({claim_ttl:g}), or a claim "
                "could expire while on_dead still runs and another reaper would start it too"
            )
        store_clock = getattr(store, "clock", None)
        self.clock: Clock = clock if clock is not None else store_clock or RealClock()
        self.store = store
        self.reconcile = reconcile
        self.on_dead = on_dead
        self.on_orphaned = on_orphaned
        self.interval = interval
        self.jitter = jitter
        self.rng = rng if rng is not None else random.Random()
        self.claim_ttl = claim_ttl
        self.on_dead_timeout = on_dead_timeout
        self.reconcile_timeout = reconcile_timeout
        self.extend_ttl = extend_ttl
        self.max_unknown = max_unknown
        self.unresolved_after = unresolved_after
        self.concurrency = concurrency
        self.limit = limit
        self.tie_window = tie_window
        self.name = name
        self.listener = listener
        self._tallies: dict[str, _Tally] = {}
        self._loop: asyncio.Task[None] | None = None

    def __repr__(self) -> str:
        return f"Reaper(name={self.name!r}, store={self.store!r}, interval={self.interval:g})"

    async def __aenter__(self) -> "Reaper":
        """Start :meth:`run` in a background task.

        Raises:
            RuntimeError: If the reaper's loop is already running.
        """
        if self._loop is not None:
            raise RuntimeError(f"reaper {self.name!r} is already running")
        self._loop = asyncio.create_task(self.run(), name=f"stayline reaper {self.name}")
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Stop the background loop, cancelling any pass in progress, and wait for it.

        A pass cut short leaves its claims to expire, so another reaper takes those sessions
        over after ``claim_ttl``.
        """
        loop, self._loop = self._loop, None
        if loop is None:
            return
        baseline = cancel_baseline()
        loop.cancel()
        try:
            await loop
        except asyncio.CancelledError:
            # The loop's own cancellation ends here; one that arrived for this task meanwhile
            # is from outside, and propagates.
            raise_if_cancel_lost(baseline)

    async def run(self) -> None:
        """Make passes forever, waiting about ``interval`` seconds between them.

        A pass that raises is logged and the loop goes on. Cancel the task to stop it; a pass in
        progress is cancelled with it, even if a store client swallowed the cancellation.
        """
        baseline = cancel_baseline()
        while True:
            raise_if_cancel_lost(baseline)
            try:
                await self.run_once()
            except Exception as error:
                _log.warning(
                    "reaper %r pass failed; trying again in about %gs",
                    self.name,
                    self.interval,
                    exc_info=error,
                )
            raise_if_cancel_lost(baseline)
            await self.clock.sleep(self._next_wait())

    def _next_wait(self) -> float:
        if not self.jitter:
            return self.interval
        return self.interval * self.rng.uniform(1 - self.jitter, 1 + self.jitter)

    async def run_once(self) -> ReapSummary:
        """Make one pass: claim, check and clean up each expired lease, up to ``limit``.

        Returns:
            What happened to each session the pass looked at.

        Raises:
            Exception: Whatever the store raises while listing expired leases. Errors while
                handling one session are reported (``ReapFailed``) and do not stop the pass.
        """
        baseline = cancel_baseline()
        self._forget_old_tallies()
        records = await self.store.list_expired(limit=self.limit)
        raise_if_cancel_lost(baseline)  # a store client may have swallowed a cancellation
        self._report_overdue(records)
        gate = asyncio.Semaphore(self.concurrency)

        async def handle(record: SessionRecord) -> _Outcome:
            async with gate:
                await self._check_overdue()
                return await self._handle(record)

        async with asyncio.TaskGroup() as group:
            tasks = [(r.session_id, group.create_task(handle(r))) for r in records]
        self._keep_tallies(records)

        def ids(outcome: _Outcome) -> tuple[str, ...]:
            return tuple(session_id for session_id, task in tasks if task.result() == outcome)

        return ReapSummary(
            reaped=ids("reaped"),
            orphaned=ids("orphaned"),
            unknown=ids("unknown"),
            failed=ids("failed"),
            skipped=ids("skipped"),
        )

    # --- one session ----------------------------------------------------------------------------

    async def _handle(self, listed: SessionRecord) -> _Outcome:
        token = uuid.uuid4().hex
        baseline = cancel_baseline()
        try:
            record = await self.store.claim_expired(
                listed.session_id, token=token, claim_ttl=self.claim_ttl
            )
            raise_if_cancel_lost(baseline)
            if record is None:
                return "skipped"
            verdict = await self._ask(record)
            raise_if_cancel_lost(baseline)  # do not start a cleanup while being stopped
            if verdict == "dead":
                return await self._reap(record, token)
            if verdict == "alive":
                return await self._orphaned(record, token)
            return await self._unknown(record, token)
        except Exception as error:
            _log.warning(
                "reaper %r could not finish with session %r; it will be retried",
                self.name,
                listed.session_id,
                exc_info=error,
            )
            self._emit(ReapFailed, listed, error=error)
            return "failed"

    async def _ask(self, record: SessionRecord) -> Verdict:
        try:
            verdict = await self._limited(lambda: self.reconcile(record), self.reconcile_timeout)
        except Exception as error:
            _log.warning(
                "reconcile for session %r failed; counting it as unknown",
                record.session_id,
                exc_info=error,
            )
            return "unknown"
        if verdict not in _VERDICTS:
            _log.warning(
                "reconcile for session %r returned %r, not one of %s; counting it as unknown",
                record.session_id,
                verdict,
                ", ".join(_VERDICTS),
            )
            return "unknown"
        return verdict

    async def _reap(self, record: SessionRecord, token: str) -> _Outcome:
        self._tally(record).answered()
        dead = DeadSession(
            session_id=record.session_id,
            owner=record.owner,
            metadata=record.metadata,
            last_seen=record.last_seen,
            first_silent_leg=first_silent_leg(
                record.last_seen, tie_window=self.tie_window + record.lease_ttl / 3
            ),
            evidence_age=(
                max(0.0, await self.store.now() - record.renewed_at)
                if record.renewed_at > 0
                else None
            ),
            started_at=record.started_at,
        )
        await self._limited(lambda: self.on_dead(dead), self.on_dead_timeout)
        if not await self.store.release(record.session_id, token=token):
            _log.warning(
                "reaper %r cleaned up session %r but its claim had expired; "
                "the lease was left for the reaper that holds it now",
                self.name,
                record.session_id,
            )
        self._tallies.pop(record.session_id, None)
        self._emit(SessionReaped, record, first_silent_leg=dead.first_silent_leg)
        return "reaped"

    async def _orphaned(self, record: SessionRecord, token: str) -> _Outcome:
        tally = self._tally(record)
        tally.answered()
        if not await self.store.extend(record.session_id, token=token, ttl=self.extend_ttl):
            _log.warning(
                "reaper %r lost its claim on orphaned session %r before extending it",
                self.name,
                record.session_id,
            )
            return "skipped"
        tally.orphaned += 1
        _log.warning(
            "session %r is alive but its owner %r stopped renewing its lease; nobody supervises it",
            record.session_id,
            record.owner,
        )
        self._emit(SessionOrphaned, record, count=tally.orphaned)
        if self.on_orphaned is not None:
            on_orphaned = self.on_orphaned
            try:
                await self._limited(lambda: on_orphaned(record), self.on_dead_timeout)
            except Exception as error:
                _log.warning("on_orphaned for session %r failed", record.session_id, exc_info=error)
        return "orphaned"

    async def _unknown(self, record: SessionRecord, token: str) -> _Outcome:
        tally = self._tally(record)
        if tally.unknown == 0:
            tally.unknown_since = self.clock.monotonic()
        tally.unknown += 1
        if not await self.store.unclaim(record.session_id, token=token):
            _log.warning(
                "reaper %r lost its claim on session %r before handing it back",
                self.name,
                record.session_id,
            )
        if tally.unknown >= self.max_unknown:
            self._unresolved(tally, "count")
        elif self._is_overdue(tally):
            self._unresolved(tally, "age")
        return "unknown"

    # --- sessions without an answer for too long ------------------------------------------------

    def _is_overdue(self, tally: _Tally) -> bool:
        return (
            self.unresolved_after is not None
            and tally.unknown > 0
            and not tally.unresolved
            and self.clock.monotonic() - tally.unknown_since >= self.unresolved_after
        )

    async def _check_overdue(self) -> None:
        """Raise the alarm for overdue sessions in the middle of a pass.

        A pass over many sessions takes minutes when every check hangs, so the start of the next
        one would be far too late.
        """
        if not any(self._is_overdue(tally) for tally in self._tallies.values()):
            return
        baseline = cancel_baseline()
        try:
            waiting = await self.store.list_expired(limit=self.limit)
        except Exception as error:
            _log.warning(
                "reaper %r could not look for unresolved sessions", self.name, exc_info=error
            )
            return
        raise_if_cancel_lost(baseline)
        self._report_overdue(waiting)

    def _report_overdue(self, waiting: Sequence[SessionRecord]) -> None:
        """Raise the alarm for each overdue session among those ``waiting`` in the store.

        One that is no longer waiting may have been resolved by another reaper, or is being
        checked right now, so it raises no alarm yet.
        """
        for record in waiting:
            tally = self._tallies.get(record.session_id)
            if tally is not None and self._is_overdue(tally):
                self._unresolved(tally, "age")

    def _unresolved(self, tally: _Tally, limit: Literal["count", "age"]) -> None:
        if tally.unresolved:
            return
        tally.unresolved = True
        self._emit(SessionUnresolved, tally.record, count=tally.unknown, limit=limit)

    # --- helpers --------------------------------------------------------------------------------

    async def _limited(self, call: Callable[[], Awaitable[T]], seconds: float) -> T:
        return await run_with_limit(call, attempt_limit=seconds, clock=self.clock)

    def _tally(self, record: SessionRecord) -> _Tally:
        tally = self._tallies.setdefault(record.session_id, _Tally(record))
        tally.record = record
        tally.touched = self.clock.monotonic()
        return tally

    def _keep_tallies(self, records: Sequence[SessionRecord]) -> None:
        """Count the sessions of the pass that just ended as seen now.

        A pass can take longer than the reaper remembers a session. Without this, it would
        forget what it learned at the start of its own pass.
        """
        for record in records:
            if record.session_id in self._tallies:
                self._tallies[record.session_id].touched = self.clock.monotonic()

    def _forget_old_tallies(self) -> None:
        """Drop counts for sessions not seen for a while, so memory does not grow without end.

        A session comes back at least every ``extend_ttl`` plus ``claim_ttl`` seconds while it
        is orphaned or unknown; twice that, plus a pass, means it is gone.
        """
        horizon = self.clock.monotonic() - 2 * (self.extend_ttl + self.claim_ttl + self.interval)
        for session_id in [s for s, t in self._tallies.items() if t.touched < horizon]:
            del self._tallies[session_id]

    def _emit(self, event_type: type[SessionEvent], record: SessionRecord, **fields: Any) -> None:
        emit(
            self.listener,
            event_type(
                policy_name=self.name,
                attempt=0,
                at=self.clock.monotonic(),
                session_id=record.session_id,
                owner=record.owner,
                **fields,
            ),
        )
