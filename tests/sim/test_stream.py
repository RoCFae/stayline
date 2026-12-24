"""A fake stream delivers frames, ends properly, or goes quiet without a word."""

import asyncio
import random
from itertools import pairwise

import pytest

from sim.stream import FakeStream, StreamEnded
from stayline.core import FakeClock


async def frames(clock: FakeClock, stream: FakeStream) -> list[float]:
    """Read until the stream ends or fails; return when each frame arrived."""
    seen: list[float] = []
    try:
        while True:
            await stream.receive()
            seen.append(clock.monotonic())
    except (StreamEnded, ConnectionResetError):
        return seen


async def test_frames_arrive_steadily_until_the_close_frame() -> None:
    clock = FakeClock()
    stream = FakeStream(clock, random.Random(1), lasts=3.5, late=0)
    task = asyncio.create_task(frames(clock, stream))
    await clock.run_until_idle()
    assert await task == [1, 2, 3]
    assert clock.monotonic() == 3.5


async def test_a_half_open_stream_never_answers_until_it_is_torn_down() -> None:
    clock = FakeClock()
    # Its far end would have closed it at 5 s, but that close frame never arrives either.
    stream = FakeStream(clock, random.Random(1), lasts=5, silent_after=2.5, late=0)
    task = asyncio.create_task(frames(clock, stream))
    await clock.advance(1000)
    assert not task.done()
    stream.tear_down()
    await clock.advance(0)
    assert task.done()  # checked first, so a broken tear_down fails instead of hanging
    assert await task == [1, 2]
    with pytest.raises(ConnectionResetError):
        await stream.receive()


async def test_late_frames_leave_gaps_up_to_the_longest() -> None:
    clock = FakeClock()
    stream = FakeStream(clock, random.Random(1), lasts=2000, late=0.5, longest_gap=4)
    task = asyncio.create_task(frames(clock, stream))
    await clock.run_until_idle()
    seen = await task
    gaps = [after - before for before, after in pairwise(seen)]
    assert min(gaps) == pytest.approx(1)
    assert 3.9 < max(gaps) <= 4 + 1e-9


@pytest.mark.parametrize("interval", [0, 5])
def test_the_interval_must_fit_the_longest_gap(interval: float) -> None:
    with pytest.raises(ValueError, match="interval"):
        FakeStream(FakeClock(), random.Random(1), interval=interval, longest_gap=4)
