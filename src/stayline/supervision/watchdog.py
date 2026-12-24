"""The watchdog: notices when a leg of a streaming session goes quiet for too long."""

import asyncio
import math
from collections.abc import Mapping

from stayline.core.clock import Clock, RealClock
from stayline.supervision.attribution import describe, first_silent_leg
from stayline.telemetry.reports import CloseInfo, DropReport

__all__ = ["Watchdog"]

_TIME_EPSILON = 1e-9
"""Tolerance for float rounding when comparing a computed limit with the clock."""


class Watchdog:
    """Track activity on each leg of a session and detect the first leg to go quiet too long.

    Call :meth:`beat` on every frame or heartbeat a leg sends or receives. Key it on
    transport-level activity, not on content: a caller who is silent still sends audio frames,
    so a quiet caller is not a dead stream. A leg is stale once it shows no activity for its
    ``stale_after`` seconds. Each leg's countdown starts when the watchdog is created, so a leg
    that never sends anything goes stale too; ``startup_grace`` adds time to that first
    countdown only, for connections that are slow to send their first frame.

    The watchdog only observes. :class:`~stayline.supervision.SessionSupervisor` builds on it to
    cancel the session and raise ``SessionStale``; use the watchdog directly when you want to
    react in your own way.

    Example:
        >>> import asyncio
        >>> from stayline.core import FakeClock
        >>> async def demo() -> str:
        ...     clock = FakeClock()
        ...     watchdog = Watchdog("call-1", {"caller": 2.0, "model": 5.0}, clock=clock)
        ...     stale = asyncio.create_task(watchdog.wait_stale())
        ...     for _ in range(4):
        ...         await clock.advance(1.5)
        ...         watchdog.beat("caller")  # the model never answers
        ...     report = await stale
        ...     return f"{report.stale_leg} silent for {report.silent_for('caller')} s"
        >>> asyncio.run(demo())
        'model silent for 0.5 s'

    Args:
        session_id: The session being watched, for reports.
        legs: Each leg's name and its ``stale_after`` limit in seconds, in priority order:
            when two limits run out at the same moment, the first leg listed is reported.
        startup_grace: Extra seconds a leg gets before its first activity.
        tie_window: Reports name a first silent leg only if it went quiet more than this many
            seconds before the next one.
        clock: Measures silence. Defaults to ``RealClock``.

    Raises:
        ValueError: If there are no legs, a limit is not a positive finite number, or
            ``startup_grace`` or ``tie_window`` is negative or not finite.
    """

    def __init__(
        self,
        session_id: str,
        legs: Mapping[str, float],
        *,
        startup_grace: float = 0.0,
        tie_window: float = 0.5,
        clock: Clock | None = None,
    ) -> None:
        if not legs:
            raise ValueError("a watchdog needs at least one leg")
        for leg, limit in legs.items():
            if not (math.isfinite(limit) and limit > 0):
                raise ValueError(
                    f"stale_after for leg {leg!r} must be a positive finite number, got {limit!r}"
                )
        for label, value in (("startup_grace", startup_grace), ("tie_window", tie_window)):
            if not (math.isfinite(value) and value >= 0):
                raise ValueError(f"{label} must be a non-negative finite number, got {value!r}")
        self.session_id = session_id
        self.clock: Clock = clock if clock is not None else RealClock()
        self._limits = dict(legs)
        self._started = self.clock.monotonic()
        self._grace = startup_grace
        self._tie_window = tie_window
        self._seen: dict[str, float | None] = dict.fromkeys(legs)
        self._closes: dict[str, CloseInfo] = {}
        self._suspended: set[str] = set()
        self._wake: asyncio.Future[None] | None = None
        self._closed = False

    def __repr__(self) -> str:
        return f"Watchdog(session_id={self.session_id!r}, legs={self._limits!r})"

    @property
    def closed(self) -> bool:
        """Whether :meth:`close` was called; beats are then ignored."""
        return self._closed

    def beat(self, leg: str) -> None:
        """Record activity on ``leg`` now. Cheap enough to call on every frame.

        After :meth:`close` this does nothing, even for an unknown leg: late frames can race
        with the session's exit, and raising would crash the I/O handler that sent them.

        Raises:
            ValueError: If ``leg`` is not one of the watched legs (before closing).
        """
        if self._closed:
            return
        self._check_leg(leg)
        self._seen[leg] = self.clock.monotonic()

    def _check_leg(self, leg: str) -> None:
        if leg not in self._seen:
            raise ValueError(f"unknown leg {leg!r}; the watched legs are {list(self._seen)}")

    def record_close(self, leg: str, *, code: int | None = None, reason: str = "") -> None:
        """Record a close frame (or equivalent) received on ``leg``, as evidence for reports.

        Only the first close per leg is kept. Recording a close does not count as activity and
        does not end the session: the leg goes stale once its limit runs out. After
        :meth:`close` this does nothing, like :meth:`beat`.

        Raises:
            ValueError: If ``leg`` is not one of the watched legs (before closing).
        """
        if self._closed:
            return
        self._check_leg(leg)
        if leg not in self._closes:
            self._closes[leg] = CloseInfo(code=code, reason=reason, at=self.clock.now())

    def close(self) -> None:
        """Stop recording activity. Later beats are ignored."""
        self._closed = True

    def suspend(self, leg: str) -> None:
        """Stop watching ``leg`` for now, for example while its connection is being replaced.

        A suspended leg never goes stale. Beats on it are still recorded.

        Raises:
            ValueError: If ``leg`` is not one of the watched legs.
        """
        self._check_leg(leg)
        self._suspended.add(leg)

    def resume(self, leg: str) -> None:
        """Watch ``leg`` again, with its countdown restarted from now.

        The leg's recorded close frame is forgotten, since it belonged to the replaced
        connection. A pending :meth:`wait_stale` takes the restarted countdown into account.

        Raises:
            ValueError: If ``leg`` is not one of the watched legs.
        """
        self._check_leg(leg)
        self._suspended.discard(leg)
        self._seen[leg] = self.clock.monotonic()
        self._closes.pop(leg, None)
        if self._wake is not None and not self._wake.done():
            self._wake.set_result(None)

    def stale_leg(self) -> str | None:
        """Return the leg that is stale right now, or ``None`` while every watched leg is alive."""
        first = self._first_deadline()
        if first is None:
            return None
        leg, deadline = first
        return leg if self.clock.monotonic() >= deadline - _TIME_EPSILON else None

    async def wait_stale(self) -> DropReport:
        """Wait until a leg goes stale, then return a report on the session.

        Sleeps on the clock until the earliest limit, checks again, and repeats, so it wakes
        at most about once per limit however often legs beat. Suspended legs are skipped; a
        leg that resumes wakes the wait so its new limit counts.
        """
        while True:
            first = self._first_deadline()
            remaining: float | None = None
            if first is not None:
                leg, deadline = first
                remaining = deadline - self.clock.monotonic()
                if remaining <= _TIME_EPSILON:
                    return self.report(leg)
            await self._sleep_or_wake(remaining)

    async def _sleep_or_wake(self, seconds: float | None) -> None:
        """Sleep for ``seconds`` on the clock (forever if ``None``), or until a leg resumes."""
        wake: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._wake = wake
        sleeper = None if seconds is None else asyncio.ensure_future(self.clock.sleep(seconds))
        try:
            if sleeper is None:
                await wake
            else:
                await asyncio.wait({sleeper, wake}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            if sleeper is not None:
                sleeper.cancel()
            wake.cancel()
            self._wake = None

    def last_seen(self) -> dict[str, float | None]:
        """Each leg's latest activity as wall-clock time (``clock.now()``), or ``None``."""
        offset = self.clock.now() - self.clock.monotonic()
        return {leg: None if seen is None else seen + offset for leg, seen in self._seen.items()}

    def report(self, stale_leg: str) -> DropReport:
        """Build a report naming ``stale_leg``, as of now, with the attribution evidence."""
        last_seen = self.last_seen()
        now = self.clock.now()
        first = first_silent_leg(last_seen, tie_window=self._tie_window)
        started_at = self._started + (now - self.clock.monotonic())
        return DropReport(
            session_id=self.session_id,
            stale_leg=stale_leg,
            last_seen=last_seen,
            detected_at=now,
            first_silent_leg=first,
            close_codes=dict(self._closes),
            evidence=describe(
                last_seen,
                as_of=now,
                first=first,
                tie_window=self._tie_window,
                close_codes=self._closes,
                started_at=started_at,
            ),
        )

    def _first_deadline(self) -> tuple[str, float] | None:
        """The watched leg whose limit runs out first (the first listed on a tie), and when.

        ``None`` while every leg is suspended.
        """
        first: tuple[str, float] | None = None
        for leg, limit in self._limits.items():
            if leg in self._suspended:
                continue
            seen = self._seen[leg]
            start = self._started + self._grace if seen is None else seen
            deadline = start + limit
            if first is None or deadline < first[1]:
                first = (leg, deadline)
        return first
