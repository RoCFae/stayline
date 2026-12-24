"""Fake streams: frames that arrive steadily, pause now and then, and may stop without a word."""

import asyncio
import math
import random

from stayline.core.clock import Clock

__all__ = ["FakeStream", "StreamEnded"]


class StreamEnded(Exception):
    """The far end closed the stream properly, with a close frame."""


class FakeStream:
    """The receiving side of one streaming connection, such as a caller's audio.

    A frame arrives every ``interval`` seconds. Now and then the network holds one back, so the
    gap grows to anything up to ``longest_gap``. The stream then ends in one of two ways:

    - after ``lasts`` seconds, with a close frame: :meth:`receive` raises :class:`StreamEnded`;
    - after ``silent_after`` seconds, half-open: frames stop, nothing says so, and
      :meth:`receive` waits forever, until someone calls :meth:`tear_down`.

    Args:
        clock: The arm's clock. The stream opens now.
        rng: Draws the late frames. Give each stream its own.
        lasts: Seconds until the far end closes it, or ``inf``.
        silent_after: Seconds until it goes half-open, or ``None`` for never.
        interval: Seconds between frames. Each stands for a batch of real ones.
        late: The share of frames that arrive late.
        longest_gap: The longest gap a late frame leaves, in seconds.
    """

    def __init__(
        self,
        clock: Clock,
        rng: random.Random,
        *,
        lasts: float = math.inf,
        silent_after: float | None = None,
        interval: float = 1.0,
        late: float = 0.01,
        longest_gap: float = 4.0,
    ) -> None:
        if not 0 < interval <= longest_gap:
            raise ValueError(
                f"interval must be positive and at most longest_gap, got {interval!r} "
                f"and {longest_gap!r}"
            )
        self._clock = clock
        self._rng = rng
        opened = clock.monotonic()
        self.ends_at = opened + lasts
        self.silent_at = math.inf if silent_after is None else opened + silent_after
        self._interval = interval
        self._late = late
        self._longest_gap = longest_gap
        self._last = opened
        self._torn_down = asyncio.Event()

    async def receive(self) -> None:
        """Wait for the next frame.

        Raises:
            StreamEnded: The far end closed the stream.
            ConnectionResetError: Our side tore the connection down.
        """
        self._check_open()
        gap = self._interval
        if self._rng.random() < self._late:
            gap = self._rng.uniform(self._interval, self._longest_gap)
        due = self._last + gap
        if min(due, self.ends_at) >= self.silent_at:
            await self._torn_down.wait()  # half-open: no frame and no close frame, ever
        else:
            await self._clock.sleep(min(due, self.ends_at) - self._clock.monotonic())
        self._check_open()
        if due >= self.ends_at:
            raise StreamEnded
        self._last = due

    def tear_down(self) -> None:
        """Close our side of the connection, which wakes a blocked :meth:`receive`."""
        self._torn_down.set()

    def _check_open(self) -> None:
        if self._torn_down.is_set():
            raise ConnectionResetError("the connection was torn down")
