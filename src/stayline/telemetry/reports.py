"""Leaf data types that stayline's errors and events carry.

They are plain frozen dataclasses with no behavior beyond small helpers and no dependencies.
They live in ``telemetry``, the lowest layer, so both the errors in ``stayline.core.errors``
and the events in ``stayline.telemetry.events`` can carry them without any subpackage
depending on a higher one. Import them from their public home, ``stayline.supervision``.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field

__all__ = ["CloseInfo", "DropReport"]


@dataclass(frozen=True, kw_only=True)
class CloseInfo:
    """A close frame (or equivalent) received on a leg.

    Attributes:
        code: The close code, such as a WebSocket close code, or ``None`` if there was none.
        reason: The close reason, if any.
        at: When it was recorded, in wall-clock seconds (``clock.now()``).
    """

    code: int | None = None
    reason: str = ""
    at: float = 0.0


@dataclass(frozen=True, kw_only=True)
class DropReport:
    """Evidence about a session that went quiet, carried by ``SessionStale``.

    It records what was observed, not a verdict on the cause. Fields are keyword-only, and every
    field after ``stale_leg`` has a default, so constructing a report keeps working as it grows.

    Times are wall-clock seconds since the epoch, on the supervisor's clock (``clock.now()``), so
    reports from different workers and from lease records can be compared by a person or a
    reaper. They are evidence, not inputs to expiry decisions.

    Example:
        >>> report = DropReport(
        ...     session_id="call-42",
        ...     stale_leg="model",
        ...     last_seen={"caller": 1000.0, "model": 994.0},
        ...     detected_at=1000.5,
        ... )
        >>> report.silent_for("model")
        6.5

    Attributes:
        session_id: The supervised session.
        stale_leg: The leg whose silence triggered detection. With several quiet legs this is
            the one whose limit ran out first, which is not necessarily the leg that went quiet
            first.
        last_seen: The time of each leg's latest activity, or ``None`` if the leg never showed
            any.
        detected_at: When the session was declared stale.
        first_silent_leg: The leg whose latest activity is oldest (a leg that never showed any
            comes first), or ``None`` when the evidence cannot order the legs: the two oldest
            are within the supervisor's ``tie_window``, or neither ever showed activity.
        close_codes: The first close frame recorded on each leg that received one.
        evidence: Plain-language observations behind the report. None of them states a cause.
    """

    session_id: str
    stale_leg: str
    last_seen: Mapping[str, float | None] = field(default_factory=dict)
    detected_at: float = 0.0
    first_silent_leg: str | None = None
    close_codes: Mapping[str, CloseInfo] = field(default_factory=dict)
    evidence: tuple[str, ...] = ()

    def silent_for(self, leg: str) -> float | None:
        """Seconds between ``leg``'s latest activity and detection, or ``None`` if it never beat.

        Raises:
            KeyError: If ``leg`` is not one of the session's legs.
        """
        seen = self.last_seen[leg]
        return None if seen is None else self.detected_at - seen
