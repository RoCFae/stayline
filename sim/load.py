"""Load generators: when requests arrive."""

import asyncio
import random
from collections.abc import Callable, Coroutine
from typing import Any

from stayline.core.clock import Clock

__all__ = ["open_loop"]


async def open_loop(
    clock: Clock,
    rng: random.Random,
    *,
    rate: float,
    duration: float,
    handle: Callable[[int], Coroutine[Any, Any, None]],
) -> int:
    """Start ``handle(i)`` for requests arriving at random, ``rate`` per second on average.

    Arrivals are a Poisson process: they keep coming whether or not earlier requests finished,
    as from many independent callers. It returns once the last request has finished.

    Args:
        clock: Spaces the arrivals.
        rng: Draws the gaps between arrivals.
        rate: Mean arrivals per second.
        duration: Seconds during which requests arrive.
        handle: Handles request ``i`` (numbered from 0). It should record its own outcome and
            not raise: an error it raises stops the whole run.

    Returns:
        How many requests arrived.
    """
    if rate <= 0 or duration <= 0:
        raise ValueError(f"rate and duration must be positive, got {rate!r} and {duration!r}")
    elapsed = 0.0
    arrived = 0
    async with asyncio.TaskGroup() as group:
        while True:
            gap = rng.expovariate(rate)
            if elapsed + gap >= duration:
                break
            await clock.sleep(gap)
            elapsed += gap
            group.create_task(handle(arrived))
            arrived += 1
    return arrived
