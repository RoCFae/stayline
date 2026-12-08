"""The watchdog: notices when a leg of a streaming session goes quiet for too long."""

import math
from collections.abc import Mapping

from stayline.core.clock import Clock, RealClock
from stayline.supervision.report import DropReport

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
        clock: Measures silence. Defaults to ``RealClock``.

    Raises:
        ValueError: If there are no legs, a limit is not a positive finite number, or
            ``startup_grace`` is negative or not finite.
    """

    def __init__(
        self,
        session_id: str,
        legs: Mapping[str, float],
        *,
        startup_grace: float = 0.0,
        clock: Clock | None = None,
    ) -> None:
        if not legs:
            raise ValueError("a watchdog needs at least one leg")
        for leg, limit in legs.items():
            if not (math.isfinite(limit) and limit > 0):
                raise ValueError(
                    f"stale_after for leg {leg!r} must be a positive finite number, got {limit!r}"
                )
        if not (math.isfinite(startup_grace) and startup_grace >= 0):
            raise ValueError(
                f"startup_grace must be a non-negative finite number, got {startup_grace!r}"
            )
        self.session_id = session_id
        self.clock: Clock = clock if clock is not None else RealClock()
        self._limits = dict(legs)
        self._started = self.clock.monotonic()
        self._grace = startup_grace
        self._seen: dict[str, float | None] = dict.fromkeys(legs)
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
        if leg not in self._seen:
            raise ValueError(f"unknown leg {leg!r}; the watched legs are {list(self._seen)}")
        self._seen[leg] = self.clock.monotonic()

    def close(self) -> None:
        """Stop recording activity. Later beats are ignored."""
        self._closed = True

    def stale_leg(self) -> str | None:
        """Return the leg that is stale right now, or ``None`` while every leg is alive."""
        leg, deadline = self._first_deadline()
        return leg if self.clock.monotonic() >= deadline - _TIME_EPSILON else None

    async def wait_stale(self) -> DropReport:
        """Wait until a leg goes stale, then return a report on the session.

        Sleeps on the clock until the earliest limit, checks again, and repeats, so it wakes
        at most about once per limit however often legs beat.
        """
        while True:
            leg, deadline = self._first_deadline()
            remaining = deadline - self.clock.monotonic()
            if remaining <= _TIME_EPSILON:
                return self.report(leg)
            await self.clock.sleep(remaining)

    def last_seen(self) -> dict[str, float | None]:
        """Each leg's latest activity as wall-clock time (``clock.now()``), or ``None``."""
        offset = self.clock.now() - self.clock.monotonic()
        return {leg: None if seen is None else seen + offset for leg, seen in self._seen.items()}

    def report(self, stale_leg: str) -> DropReport:
        """Build a report naming ``stale_leg``, as of now."""
        return DropReport(
            session_id=self.session_id,
            stale_leg=stale_leg,
            last_seen=self.last_seen(),
            detected_at=self.clock.now(),
        )

    def _first_deadline(self) -> tuple[str, float]:
        """The leg whose limit runs out first (the first listed on a tie), and when."""
        first: tuple[str, float] | None = None
        for leg, limit in self._limits.items():
            seen = self._seen[leg]
            start = self._started + self._grace if seen is None else seen
            deadline = start + limit
            if first is None or deadline < first[1]:
                first = (leg, deadline)
        assert first is not None  # there is always at least one leg
        return first
