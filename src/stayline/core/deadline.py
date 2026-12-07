"""The deadline context: an overall time budget that flows down the call tree.

A deadline is only a value that policies read. Entering ``deadline(...)`` never cancels its
body. Instead every policy run inside it limits each attempt to the time that remains and raises
``DeadlineExceeded`` when the deadline is what cut the call short.

The current deadline lives in a :class:`contextvars.ContextVar`, so tasks created inside the
scope inherit it. A nested deadline can only shrink the budget, never extend it.
"""

import contextvars
import math
from dataclasses import dataclass
from types import TracebackType

from stayline.core.clock import Clock, RealClock
from stayline.core.errors import ClockMismatch

__all__ = ["Deadline", "DeadlineScope", "current_deadline", "deadline"]


@dataclass(frozen=True, slots=True)
class Deadline:
    """An absolute point in time on one clock's monotonic scale.

    Attributes:
        at: The deadline, in the same units as ``clock.monotonic()``.
        clock: The clock the deadline is measured on.
    """

    at: float
    clock: Clock

    def remaining(self) -> float:
        """Return the seconds left before the deadline, never less than zero."""
        return max(0.0, self.at - self.clock.monotonic())

    def expired(self) -> bool:
        """Return whether no time is left."""
        return self.remaining() <= 0.0


_current: contextvars.ContextVar[Deadline | None] = contextvars.ContextVar(
    "stayline_deadline", default=None
)


def current_deadline() -> Deadline | None:
    """Return the deadline in effect for the calling context, or ``None`` if there is none."""
    return _current.get()


def deadline(seconds: float, *, clock: Clock | None = None) -> "DeadlineScope":
    """Set an overall time budget for everything run inside the ``async with`` block.

    The budget starts when the block is entered. If a deadline is already in effect, the
    earlier of the two wins, so a nested deadline can only shrink the budget. The block yields
    the deadline that is actually in effect.

    Example:
        >>> import asyncio
        >>> from stayline.core import FakeClock
        >>> async def demo() -> float:
        ...     clock = FakeClock()
        ...     async with deadline(10, clock=clock) as d:
        ...         await clock.advance(4)
        ...         return d.remaining()
        >>> asyncio.run(demo())
        6.0

    Args:
        seconds: The budget. Zero or negative means the deadline has already passed.
        clock: The clock to measure on. Defaults to the clock of the enclosing deadline, or to
            ``RealClock`` when there is none.

    Raises:
        ValueError: If ``seconds`` is NaN.
        ClockMismatch: On entry, if ``clock`` differs from the enclosing deadline's clock.
    """
    return DeadlineScope(seconds, clock=clock)


class DeadlineScope:
    """The async context manager returned by :func:`deadline`."""

    def __init__(self, seconds: float, *, clock: Clock | None = None) -> None:
        if math.isnan(seconds):
            raise ValueError("deadline seconds must not be NaN")
        self._seconds = seconds
        self._clock = clock
        self._token: contextvars.Token[Deadline | None] | None = None

    async def __aenter__(self) -> Deadline:
        outer = _current.get()
        clock = self._clock
        if clock is None:
            clock = outer.clock if outer is not None else RealClock()
        elif outer is not None and clock != outer.clock:
            raise ClockMismatch(
                "a nested deadline must use the same clock as the enclosing deadline"
            )

        new = Deadline(at=clock.monotonic() + self._seconds, clock=clock)
        effective = outer if outer is not None and outer.at <= new.at else new
        self._token = _current.set(effective)
        return effective

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if self._token is not None:
            _current.reset(self._token)
            self._token = None
