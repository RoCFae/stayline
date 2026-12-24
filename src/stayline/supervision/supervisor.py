"""The session supervisor: a watchdog and a lease around one long-lived streaming session."""

import asyncio
import logging
import math
import os
import socket
import uuid
from collections.abc import Awaitable, Callable, Mapping
from types import TracebackType
from typing import Any, Literal, TypeAlias

from stayline.core._cancel import cancel_baseline, raise_if_cancel_lost
from stayline.core.clock import Clock, RealClock
from stayline.core.errors import LeaseHeld, SessionLeaseLost, SessionStale
from stayline.supervision.lease import LeaseStore
from stayline.supervision.watchdog import Watchdog
from stayline.telemetry.events import (
    LeaseLossCause,
    LeaseLost,
    LeaseRenewed,
    LeaseRenewFailed,
    LeaseTakenOver,
    LegRecovered,
    LegRecovering,
    LegRecoveryFailed,
    LegStale,
    SessionEnded,
    SessionEndReason,
    SessionEvent,
    SessionStarted,
)
from stayline.telemetry.listener import Listener, emit
from stayline.telemetry.reports import DropReport

__all__ = ["OnStale", "Recover", "Session", "SessionSupervisor"]

OnStale: TypeAlias = Callable[[DropReport], Awaitable[None]]
"""Called with the report when a session goes stale, before its body is cancelled."""

Recover: TypeAlias = Callable[[], Awaitable[object]]
"""Replaces a stale leg's connection; returning means the leg is back, raising that it is not."""

_log = logging.getLogger(__name__)

_TIME_EPSILON = 1e-9
"""Tolerance for float rounding when comparing elapsed time with ``lease_ttl``."""


def default_owner() -> str:
    """Name this worker as ``hostname:pid``."""
    return f"{socket.gethostname()}:{os.getpid()}"


class SessionSupervisor:
    """Supervise streaming sessions: detect dead legs, and own each session through a lease.

    Each ``async with supervisor.session(...)`` block runs one session, such as a call with a
    caller leg and a model leg. Inside it, call ``session.beat(leg)`` on every frame or
    heartbeat. The supervisor then:

    - **detects a dead stream.** When a leg shows no activity for its ``stale_after`` seconds,
      it calls ``on_stale(report)`` (limited to ``on_stale_timeout``), cancels the block's body
      and raises :class:`~stayline.core.SessionStale` carrying the report. Reconnecting is up
      to the caller.
    - **holds a lease** on the session ID in ``lease_store``, renewing it every
      ``lease_ttl / 3`` seconds with the legs' latest activity. If this worker dies, the lease
      expires and a reaper can clean the session up. If the lease is lost while the session
      runs, the body is cancelled and :class:`~stayline.core.SessionLeaseLost` is raised
      (``on_lease_lost="continue"`` lets it run instead). Without a lease store, only the
      watchdog runs.

    A cancellation from outside always propagates as ``CancelledError``. If staleness and
    lease loss happen at nearly the same moment, the first one detected is the cause.

    Example:
        >>> import asyncio
        >>> from stayline.core import FakeClock, SessionStale
        >>> from stayline.supervision import MemoryLeaseStore
        >>> async def demo() -> str:
        ...     clock = FakeClock()
        ...     supervisor = SessionSupervisor(MemoryLeaseStore(clock=clock), owner="worker-1")
        ...     async def call() -> None:
        ...         async with supervisor.session("call-1", legs={"caller": 2.0}) as session:
        ...             session.beat("caller")
        ...             await clock.sleep(60)  # the caller's stream stops without a close frame
        ...     task = asyncio.create_task(call())
        ...     await clock.run_until_idle()
        ...     try:
        ...         await task
        ...     except SessionStale as error:
        ...         return f"{error.report.stale_leg} went quiet"
        ...     return "finished"
        >>> asyncio.run(demo())
        'caller went quiet'

    Args:
        lease_store: Where leases live, or ``None`` to run only the watchdog.
        on_stale: Optional async callback receiving the :class:`DropReport` when a session goes
            stale, before the body is cancelled. Errors it raises are logged, not raised.
        on_stale_timeout: Seconds ``on_stale`` may run before it is cancelled (logged) and the
            session is cancelled anyway.
        lease_ttl: Seconds a lease lasts without renewal. A dead worker's sessions are noticed
            after up to ``lease_ttl`` plus the reaper's interval.
        on_lease_lost: ``"cancel"`` (default) or ``"continue"``.
        owner: Names this worker in lease records. Defaults to ``hostname:pid``.
        tie_window: Drop reports name a first silent leg only if it went quiet more than this
            many seconds before the next one.
        name: Reported as ``policy_name`` in every event.
        listener: Receives the session events.
        clock: Measures silence, renewal intervals and timeouts. An explicit clock wins;
            otherwise the lease store's clock if it has one, else ``RealClock``.

    Raises:
        ValueError: If a duration is not a positive finite number or ``on_lease_lost`` is
            unknown.
    """

    def __init__(
        self,
        lease_store: LeaseStore | None = None,
        *,
        on_stale: OnStale | None = None,
        on_stale_timeout: float = 5.0,
        lease_ttl: float = 15.0,
        on_lease_lost: Literal["cancel", "continue"] = "cancel",
        owner: str | None = None,
        tie_window: float = 0.5,
        name: str = "supervisor",
        listener: Listener | None = None,
        clock: Clock | None = None,
    ) -> None:
        for label, value in (("on_stale_timeout", on_stale_timeout), ("lease_ttl", lease_ttl)):
            if not (math.isfinite(value) and value > 0):
                raise ValueError(f"{label} must be a positive finite number, got {value!r}")
        if on_lease_lost not in ("cancel", "continue"):
            raise ValueError(f'on_lease_lost must be "cancel" or "continue", got {on_lease_lost!r}')
        store_clock = getattr(lease_store, "clock", None)
        self.clock: Clock = clock if clock is not None else store_clock or RealClock()
        self.lease_store = lease_store
        self.on_stale = on_stale
        self.on_stale_timeout = on_stale_timeout
        self.lease_ttl = lease_ttl
        self.on_lease_lost = on_lease_lost
        self.owner = owner if owner is not None else default_owner()
        self.tie_window = tie_window
        self.name = name
        self.listener = listener

    def __repr__(self) -> str:
        return f"SessionSupervisor(name={self.name!r}, owner={self.owner!r})"

    def session(
        self,
        session_id: str,
        *,
        legs: Mapping[str, float],
        startup_grace: float = 0.0,
        metadata: Mapping[str, str] | None = None,
        recover: Mapping[str, Recover] | None = None,
        max_recoveries: int = 3,
    ) -> "Session":
        """Supervise one session for the duration of an ``async with`` block.

        A leg listed in ``recover`` does not end the session when it goes stale. Its recovery
        function runs instead, in its own task, while the body keeps running and the other
        legs stay watched. The function must tear down the dead connection and open a new one:
        a body blocked on a half-open socket only unblocks when that socket fails, and must
        then switch to the new connection, usually through a wrapper object. When the function
        returns, the leg's countdown restarts. If it raises, or the leg goes stale more than
        ``max_recoveries`` times, the session ends with ``SessionStale`` as usual.

        Args:
            session_id: Identifies the session, and its lease.
            legs: Each leg's name and its ``stale_after`` limit in seconds (see
                :class:`Watchdog`).
            startup_grace: Extra seconds each leg gets before its first activity.
            metadata: Strings saved in the lease record for a reaper, such as the IDs of the
                vendor connections to close if this worker dies.
            recover: Recovery functions by leg name, for legs that can be reconnected without
                ending the session. A :class:`ReconnectPolicy` is a natural fit:
                ``recover={"model": lambda: reconnect.run(connect_model)}``.
            max_recoveries: How many times each leg may be recovered in this session.

        Raises:
            ValueError: For invalid legs or ``startup_grace`` (see :class:`Watchdog`), a
                ``recover`` entry for an unknown leg, or a negative ``max_recoveries``.
        """
        unknown = sorted(set(recover or {}) - set(legs))
        if unknown:
            raise ValueError(f"recover names legs that are not in legs: {unknown}")
        if max_recoveries < 0:
            raise ValueError(f"max_recoveries must not be negative, got {max_recoveries!r}")
        watchdog = Watchdog(
            session_id,
            legs,
            startup_grace=startup_grace,
            tie_window=self.tie_window,
            clock=self.clock,
        )
        return Session(self, watchdog, dict(metadata or {}), dict(recover or {}), max_recoveries)


class Session:
    """One supervised session: an async context manager with a :meth:`beat` method.

    Create it with :meth:`SessionSupervisor.session`; it can be entered once.

    Raises on exit:
        SessionStale: A leg went stale and the body was cancelled.
        SessionLeaseLost: The lease was lost and the body was cancelled.

    Raises on entry:
        LeaseHeld: Another owner holds a live lease on this session ID (or a reaper is
            cleaning up after its previous owner).
    """

    def __init__(
        self,
        supervisor: SessionSupervisor,
        watchdog: Watchdog,
        metadata: dict[str, str],
        recover: dict[str, Recover],
        max_recoveries: int,
    ) -> None:
        self._sup = supervisor
        self._recover = recover
        self._max_recoveries = max_recoveries
        self._recoveries: dict[str, int] = dict.fromkeys(recover, 0)
        self._recovering: set[asyncio.Task[None]] = set()
        self._stale_cause: BaseException | None = None
        self.watchdog = watchdog
        self.session_id = watchdog.session_id
        self._metadata = metadata
        self._token = uuid.uuid4().hex
        self._entered = False
        self._task: asyncio.Task[Any] | None = None
        self._baseline = 0
        self._monitors: list[asyncio.Task[None]] = []
        self._cause: Literal["stale", "lease_lost"] | None = None
        self._report: DropReport | None = None
        self._cancel_requested = False
        self._lease_gone = False

    def __repr__(self) -> str:
        return f"Session(session_id={self.session_id!r})"

    def beat(self, leg: str) -> None:
        """Record activity on ``leg``. After the session ended this silently does nothing.

        Raises:
            ValueError: If ``leg`` is not one of the session's legs (while it runs).
        """
        self.watchdog.beat(leg)

    def record_close(self, leg: str, *, code: int | None = None, reason: str = "") -> None:
        """Record a close frame received on ``leg``, as evidence for the drop report.

        Only the first close per leg is kept, and after the session ended this does nothing.
        It does not end the session or count as activity.

        Raises:
            ValueError: If ``leg`` is not one of the session's legs (while it runs).
        """
        self.watchdog.record_close(leg, code=code, reason=reason)

    def last_seen(self) -> dict[str, float | None]:
        """Each leg's latest activity as wall-clock time, or ``None``."""
        return self.watchdog.last_seen()

    async def __aenter__(self) -> "Session":
        if self._entered:
            raise RuntimeError("a supervised session can only be entered once")
        self._entered = True
        task = asyncio.current_task()
        if task is None:  # pragma: no cover - async with always runs inside a task
            raise RuntimeError("a supervised session must run inside an asyncio task")
        self._task = task
        sup = self._sup
        if sup.lease_store is not None:
            await self._acquire(sup.lease_store)
        self._baseline = task.cancelling()
        self._emit(SessionStarted)
        self._monitors.append(asyncio.create_task(self._watch()))
        if sup.lease_store is not None:
            self._monitors.append(asyncio.create_task(self._heartbeat(sup.lease_store)))
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool | None:
        self.watchdog.close()
        for monitor in [*self._monitors, *self._recovering]:
            monitor.cancel()
        await self._stop_monitors()
        assert self._task is not None
        error: BaseException | None = None
        outside_cancel = False
        if self._cancel_requested:
            outside_cancel = self._task.uncancel() > self._baseline
            if isinstance(exc, asyncio.CancelledError) and not outside_cancel:
                error = self._error()

        reason: SessionEndReason
        if error is not None:
            assert self._cause is not None
            reason = self._cause
        elif exc is None:
            reason = "completed"  # the body finished, even if it absorbed our cancellation
        elif isinstance(exc, asyncio.CancelledError):
            reason = "cancelled"
        else:
            reason = "error"

        await self._release()
        self._emit(SessionEnded, reason=reason)
        if error is not None:
            raise error from (self._stale_cause if self._stale_cause is not None else exc)
        return None

    async def _stop_monitors(self) -> None:
        """Wait for the cancelled monitors to finish, so none is left pending."""
        results = await asyncio.gather(*self._monitors, *self._recovering, return_exceptions=True)
        for result in results:
            if isinstance(result, Exception):
                _log.error("a monitor of session %r failed", self.session_id, exc_info=result)

    # --- the lease ----------------------------------------------------------------------------

    async def _acquire(self, store: LeaseStore) -> None:
        sup = self._sup
        result = await store.acquire(
            self.session_id,
            token=self._token,
            owner=sup.owner,
            ttl=sup.lease_ttl,
            metadata=self._metadata,
        )
        if not result.acquired:
            holder = result.existing.owner if result.existing is not None else "another owner"
            raise LeaseHeld(f"session {self.session_id!r} is held by {holder!r}")
        if result.existing is not None:
            self._emit(LeaseTakenOver, previous_owner=result.existing.owner)

    async def _heartbeat(self, store: LeaseStore) -> None:
        sup = self._sup
        last_renewed = sup.clock.monotonic()
        baseline = cancel_baseline()
        while True:
            raise_if_cancel_lost(baseline)
            await sup.clock.sleep(sup.lease_ttl / 3)
            try:
                renewed = await store.renew(
                    self.session_id,
                    token=self._token,
                    ttl=sup.lease_ttl,
                    last_seen=self.watchdog.last_seen(),
                )
            except Exception as error:
                raise_if_cancel_lost(baseline)
                _log.warning(
                    "could not renew the lease for session %r; will try again",
                    self.session_id,
                    exc_info=True,
                )
                self._emit(LeaseRenewFailed, error=error)
                # Unreachable cannot last forever: once a full lease_ttl has passed without a
                # successful renewal, the lease has expired as far as anyone else can tell.
                if sup.clock.monotonic() - last_renewed < sup.lease_ttl - _TIME_EPSILON:
                    continue
                self._lose("unreachable")
                return
            raise_if_cancel_lost(baseline)  # the store client may have swallowed it
            if not renewed:
                self._lease_gone = True
                self._lose("gone")
                return
            last_renewed = sup.clock.monotonic()
            self._emit(LeaseRenewed)

    def _lose(self, cause: LeaseLossCause) -> None:
        action = self._sup.on_lease_lost
        self._emit(LeaseLost, cause=cause, action=action)
        if action == "cancel" and self._claim("lease_lost"):
            self._cancel()

    async def _release(self) -> None:
        """Delete the lease, best-effort, so a further cancellation does not interrupt it."""
        store = self._sup.lease_store
        if store is None or self._lease_gone:
            return
        try:
            await asyncio.shield(store.release(self.session_id, token=self._token))
        except Exception:
            _log.warning(
                "could not release the lease for session %r; it will expire after lease_ttl",
                self.session_id,
                exc_info=True,
            )

    # --- staleness ----------------------------------------------------------------------------

    async def _watch(self) -> None:
        baseline = cancel_baseline()
        while True:
            raise_if_cancel_lost(baseline)
            report = await self.watchdog.wait_stale()
            leg = report.stale_leg
            if leg in self._recover and self._recoveries[leg] < self._max_recoveries:
                self._start_recovery(leg, report)
                continue
            await self._go_stale(report)
            return

    def _start_recovery(self, leg: str, report: DropReport) -> None:
        """Run ``leg``'s recovery in its own task while the other legs stay watched."""
        self._recoveries[leg] += 1
        attempt = self._recoveries[leg]
        self.watchdog.suspend(leg)
        self._emit(LegRecovering, attempt=attempt, leg=leg, report=report)
        task = asyncio.create_task(self._recover_leg(leg, attempt))
        self._recovering.add(task)
        task.add_done_callback(self._recovering.discard)

    async def _recover_leg(self, leg: str, attempt: int) -> None:
        started = self._sup.clock.monotonic()
        baseline = cancel_baseline()
        try:
            await self._recover[leg]()
        except Exception as error:
            raise_if_cancel_lost(baseline)  # the session is already ending
            self._emit(LegRecoveryFailed, attempt=attempt, leg=leg, error=error)
            await self._go_stale(self.watchdog.report(leg), cause=error)
            return
        raise_if_cancel_lost(baseline)
        self._emit(
            LegRecovered, attempt=attempt, leg=leg, duration=self._sup.clock.monotonic() - started
        )
        self.watchdog.resume(leg)

    async def _go_stale(self, report: DropReport, *, cause: BaseException | None = None) -> None:
        """Declare the session stale: report it, call ``on_stale``, then cancel the body."""
        leg = report.stale_leg
        self._emit(LegStale, leg=leg, silent_for=report.silent_for(leg))
        if not self._claim("stale"):
            return  # another cause got there first
        self._report = report
        self._stale_cause = cause
        if self._sup.on_stale is not None:
            await self._call_on_stale(self._sup.on_stale(report))
        self._cancel()

    async def _call_on_stale(self, callback: Awaitable[None]) -> None:
        sup = self._sup
        running = asyncio.ensure_future(callback)
        timer = asyncio.create_task(sup.clock.sleep(sup.on_stale_timeout))
        try:
            await asyncio.wait({running, timer}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            timer.cancel()
            if not running.done():
                running.cancel()
                running.add_done_callback(_retrieve)
        if not running.done() or running.cancelled():
            _log.warning(
                "on_stale for session %r did not finish within %gs; cancelling the session anyway",
                self.session_id,
                sup.on_stale_timeout,
            )
        elif running.exception() is not None:
            _log.warning(
                "on_stale for session %r raised; cancelling the session anyway",
                self.session_id,
                exc_info=running.exception(),
            )

    # --- cancelling the body ------------------------------------------------------------------

    def _claim(self, cause: Literal["stale", "lease_lost"]) -> bool:
        """Record ``cause`` as the reason to cancel, unless another cause got there first."""
        if self._cause is not None:
            return False
        self._cause = cause
        return True

    def _cancel(self) -> None:
        assert self._task is not None
        self._cancel_requested = True
        self._task.cancel()

    def _error(self) -> SessionStale | SessionLeaseLost:
        if self._cause == "stale":
            assert self._report is not None
            leg = self._report.stale_leg
            why = (
                "could not be recovered"
                if self._stale_cause is not None
                else "showed no activity within its limit"
            )
            return SessionStale(
                f"session {self.session_id!r} went stale: leg {leg!r} {why}",
                report=self._report,
            )
        return SessionLeaseLost(
            f"lost the lease for session {self.session_id!r}; the session was cancelled"
        )

    def _emit(self, event_type: type[SessionEvent], *, attempt: int = 0, **fields: Any) -> None:
        sup = self._sup
        emit(
            sup.listener,
            event_type(
                policy_name=sup.name,
                attempt=attempt,
                at=sup.clock.monotonic(),
                session_id=self.session_id,
                owner=sup.owner,
                **fields,
            ),
        )


def _retrieve(task: "asyncio.Future[Any]") -> None:
    """Mark a cancelled callback's outcome as seen, so asyncio does not warn about it."""
    if not task.cancelled():
        task.exception()
