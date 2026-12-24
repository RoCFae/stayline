"""What goes wrong with a fake vendor, and when: a schedule of brownouts and outages.

Times are virtual seconds since the arm started. A window covers ``[start, start + duration)``,
and a call is affected by the windows open at the moment it starts.
"""

import math
from dataclasses import dataclass
from typing import Literal, TypeAlias

__all__ = ["Brownout", "Fault", "Outage", "OutageMode", "flapping"]

OutageMode: TypeAlias = Literal["refuse", "hang"]
"""``"refuse"``: calls fail at once with ``ConnectionRefusedError``. ``"hang"``: calls never get
an answer, so only the caller's own time limit ends them."""


@dataclass(frozen=True, kw_only=True)
class Brownout:
    """The vendor answers, but slowly.

    Attributes:
        start: When it begins.
        duration: Seconds it lasts.
        factor: How many times slower an affected call is.
        affected_fraction: The share of calls affected, each decided at random. ``0.5`` models
            a vendor with one slow replica out of two: a retry often lands on the healthy one.
            With ``1.0`` every call is slow, and retrying cannot help.
    """

    start: float
    duration: float
    factor: float = 10.0
    affected_fraction: float = 1.0

    def __post_init__(self) -> None:
        _check_window(self.start, self.duration)
        if not (math.isfinite(self.factor) and self.factor >= 1):
            raise ValueError(f"factor must be a finite number >= 1, got {self.factor!r}")
        if not 0 <= self.affected_fraction <= 1:
            raise ValueError(
                f"affected_fraction must be between 0 and 1, got {self.affected_fraction!r}"
            )

    def covers(self, at: float) -> bool:
        """Whether the window is open at time ``at``."""
        return self.start <= at < self.start + self.duration


@dataclass(frozen=True, kw_only=True)
class Outage:
    """The vendor does not answer at all.

    Attributes:
        start: When it begins.
        duration: Seconds it lasts. A call that hangs keeps hanging after the outage ends, as
            on a connection whose other side is gone.
        mode: Whether calls are refused at once or hang.
    """

    start: float
    duration: float
    mode: OutageMode = "refuse"

    def __post_init__(self) -> None:
        _check_window(self.start, self.duration)
        if self.mode not in ("refuse", "hang"):
            raise ValueError(f'mode must be "refuse" or "hang", got {self.mode!r}')

    def covers(self, at: float) -> bool:
        """Whether the window is open at time ``at``."""
        return self.start <= at < self.start + self.duration


Fault: TypeAlias = Brownout | Outage
"""One entry of a vendor's fault schedule."""


def flapping(
    *, start: float, duration: float, failing: float, healthy: float, mode: OutageMode = "refuse"
) -> tuple[Outage, ...]:
    """Return the outages of a vendor that keeps failing and coming back.

    From ``start``, it fails for ``failing`` seconds, works for ``healthy`` seconds, and so on
    until ``duration`` seconds have passed.

    Example:
        >>> [(o.start, o.duration) for o in flapping(start=10, duration=12, failing=5, healthy=3)]
        [(10, 5), (18, 4)]
    """
    _check_window(start, duration)
    for label, value in (("failing", failing), ("healthy", healthy)):
        if not (math.isfinite(value) and value > 0):
            raise ValueError(f"{label} must be a positive finite number, got {value!r}")
    outages = []
    cycle = failing + healthy
    # Rounded first: 0.8 / (0.1 + 0.7) is 1.0000000000000002: one cycle, not two.
    for i in range(math.ceil(round(duration / cycle, 9))):
        offset = i * cycle
        outages.append(
            Outage(start=start + offset, duration=min(failing, duration - offset), mode=mode)
        )
    return tuple(outages)


def _check_window(start: float, duration: float) -> None:
    if not (math.isfinite(start) and start >= 0):
        raise ValueError(f"start must be a finite number >= 0, got {start!r}")
    if not (math.isfinite(duration) and duration > 0):
        raise ValueError(f"duration must be a positive finite number, got {duration!r}")
