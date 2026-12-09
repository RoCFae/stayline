"""What a supervisor knew about a session when it declared the session stale."""

from collections.abc import Mapping
from dataclasses import dataclass, field

__all__ = ["DropReport"]


@dataclass(frozen=True, kw_only=True)
class DropReport:
    """Evidence about a session that went quiet, carried by ``SessionStale``.

    It records what was observed, not a verdict on the cause. Fields are keyword-only, and every
    field added later has a default, so constructing a report keeps working as it grows.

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
    """

    session_id: str
    stale_leg: str
    last_seen: Mapping[str, float | None] = field(default_factory=dict)
    detected_at: float = 0.0

    def silent_for(self, leg: str) -> float | None:
        """Seconds between ``leg``'s latest activity and detection, or ``None`` if it never beat.

        Raises:
            KeyError: If ``leg`` is not one of the session's legs.
        """
        seen = self.last_seen[leg]
        return None if seen is None else self.detected_at - seen
