"""Drop attribution: which leg of a session went quiet first, and what was observed.

Attribution records evidence, not causes. It orders legs by their latest activity and says so
in plain observations. It names a first silent leg only when the evidence can tell the legs
apart: two legs that went quiet within ``tie_window`` of each other are not ordered.
"""

import math
from collections.abc import Mapping

from stayline.telemetry.reports import CloseInfo

__all__ = ["describe", "first_silent_leg"]


def first_silent_leg(last_seen: Mapping[str, float | None], *, tie_window: float) -> str | None:
    """Return the leg that went quiet first, or ``None`` if the evidence cannot tell.

    A leg that never showed any activity counts as quiet from the start, so it comes first.
    Two legs that never showed activity, or whose latest activity is within ``tie_window``
    seconds, cannot be told apart.

    Example:
        >>> first_silent_leg({"caller": 100.0, "model": 94.0}, tie_window=0.5)
        'model'
        >>> first_silent_leg({"caller": 100.0, "model": 99.8}, tie_window=0.5) is None
        True

    Args:
        last_seen: Each leg's latest activity, ``None`` for a leg that never showed any. All
            times must come from the same clock.
        tie_window: Gaps up to this many seconds are too small to order the legs.
    """
    if not last_seen:
        return None
    ordered = sorted(last_seen.items(), key=lambda item: _time(item[1]))
    if len(ordered) == 1:
        return ordered[0][0]
    (leg, first), (_, second) = ordered[0], ordered[1]
    if second is None:
        return None  # at least two legs never showed any activity
    if first is None:
        return leg
    return leg if second - first > tie_window else None


def describe(
    last_seen: Mapping[str, float | None],
    *,
    as_of: float,
    first: str | None,
    tie_window: float,
    close_codes: Mapping[str, CloseInfo] | None = None,
    started_at: float | None = None,
) -> tuple[str, ...]:
    """Put what was observed into plain sentences, one per fact. None of them states a cause.

    Example:
        >>> for line in describe(
        ...     {"caller": 100.0, "model": 94.0}, as_of=100.5, first="model", tie_window=0.5
        ... ):
        ...     print(line)
        caller: last activity 0.5 s before detection
        model: last activity 6.5 s before detection
        model went quiet first, 6 s before caller

    Args:
        last_seen: Each leg's latest activity, or ``None``.
        as_of: When the observations were made (detection time), on the same clock.
        first: The first silent leg, as :func:`first_silent_leg` returned it.
        tie_window: The window used to order the legs, for the sentence about the order.
        close_codes: Close frames received per leg.
        started_at: When the session started, to describe legs that never showed activity.
    """
    lines = []
    for leg, seen in last_seen.items():
        if seen is not None:
            lines.append(f"{leg}: last activity {_seconds(as_of - seen)} before detection")
        elif started_at is not None:
            lines.append(
                f"{leg}: no activity since the session started "
                f"{_seconds(as_of - started_at)} before detection"
            )
        else:
            lines.append(f"{leg}: no activity recorded")
    for leg, close in (close_codes or {}).items():
        code = "no code" if close.code is None else f"code {close.code}"
        reason = f" ({close.reason!r})" if close.reason else ""
        lines.append(
            f"{leg}: closed with {code}{reason} {_seconds(as_of - close.at)} before detection"
        )
    lines.append(_order(last_seen, first, tie_window))
    return tuple(lines)


def _order(last_seen: Mapping[str, float | None], first: str | None, tie_window: float) -> str:
    ordered = sorted(last_seen.items(), key=lambda item: _time(item[1]))
    if len(ordered) == 1:
        return f"{ordered[0][0]} is the only leg"
    (leg, earliest), (runner_up, second) = ordered[0], ordered[1]
    if first is not None:
        if earliest is None:
            return f"{leg} never showed activity; {runner_up} did"
        assert second is not None
        return f"{leg} went quiet first, {_seconds(second - earliest)} before {runner_up}"
    if earliest is None:
        return f"{leg} and {runner_up} never showed activity; which went quiet first is unknown"
    return (
        f"{leg} and {runner_up} went quiet within {_seconds(tie_window)} of each other; "
        "which was first cannot be told apart"
    )


def _time(seen: float | None) -> float:
    return -math.inf if seen is None else seen


def _seconds(value: float) -> str:
    return f"{round(value, 3):g} s"
