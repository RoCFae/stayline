import asyncio
import math
from typing import Any

import pytest

from stayline.bulkhead import Bulkhead
from stayline.core import (
    BulkheadFull,
    ClockMismatch,
    DeadlineExceeded,
    FakeClock,
    Pipeline,
    RunContext,
    deadline,
)


class Gate:
    """A call that holds its bulkhead slot until the test opens the gate."""

    def __init__(self) -> None:
        self.event = asyncio.Event()
        self.entered = 0

    async def __call__(self, value: str = "ok") -> str:
        self.entered += 1
        await self.event.wait()
        return value


async def settle() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


# --- construction --------------------------------------------------------------


def test_defaults() -> None:
    bulkhead = Bulkhead(5)
    assert (bulkhead.max_concurrent, bulkhead.max_wait, bulkhead.max_queue) == (5, 0.0, None)
    assert (bulkhead.active, bulkhead.waiting) == (0, 0)
    assert bulkhead.clock is None


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"max_concurrent": 0}, "max_concurrent"),
        ({"max_concurrent": 1, "max_wait": -1.0}, "max_wait"),
        ({"max_concurrent": 1, "max_wait": math.nan}, "max_wait"),
        ({"max_concurrent": 1, "max_queue": -1}, "max_queue"),
    ],
)
def test_rejects_bad_parameters(kwargs: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        Bulkhead(**kwargs)


# --- without waiting ---------------------------------------------------------------


async def test_allows_up_to_max_concurrent_calls() -> None:
    bulkhead = Bulkhead(2, clock=FakeClock())
    gate = Gate()
    calls = [asyncio.create_task(bulkhead.run(gate)) for _ in range(2)]
    await settle()
    assert (bulkhead.active, gate.entered) == (2, 2)

    gate.event.set()
    assert await asyncio.gather(*calls) == ["ok", "ok"]
    assert bulkhead.active == 0


async def test_a_full_bulkhead_rejects_at_once_by_default() -> None:
    bulkhead = Bulkhead(1, clock=FakeClock())
    gate = Gate()
    holder = asyncio.create_task(bulkhead.run(gate))
    await settle()

    with pytest.raises(BulkheadFull, match="full"):
        await bulkhead.run(gate)
    assert gate.entered == 1

    gate.event.set()
    await holder


@pytest.mark.parametrize("outcome", ["error", "cancelled"])
async def test_the_slot_is_released_however_the_call_ends(outcome: str) -> None:
    bulkhead = Bulkhead(1, clock=FakeClock())

    async def broken() -> None:
        raise ConnectionError("down")

    if outcome == "error":
        with pytest.raises(ConnectionError):
            await bulkhead.run(broken)
    else:
        task = asyncio.create_task(bulkhead.run(Gate()))
        await settle()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert bulkhead.active == 0
    assert await bulkhead.run(_quick) == "quick"


async def _quick() -> str:
    return "quick"


# --- waiting for a slot ------------------------------------------------------------


async def test_waiters_get_slots_in_arrival_order() -> None:
    clock = FakeClock()
    bulkhead = Bulkhead(1, max_wait=60, clock=clock)
    gate = Gate()
    order: list[str] = []

    async def record(name: str) -> str:
        order.append(name)
        return name

    holder = asyncio.create_task(bulkhead.run(gate))
    await settle()
    waiters = [asyncio.create_task(bulkhead.run(record, n)) for n in ("a", "b", "c")]
    await settle()
    assert bulkhead.waiting == 3

    gate.event.set()
    await holder
    assert await asyncio.gather(*waiters) == ["a", "b", "c"]
    assert order == ["a", "b", "c"]
    assert (bulkhead.active, bulkhead.waiting) == (0, 0)


async def test_waiting_gives_up_after_max_wait() -> None:
    clock = FakeClock()
    bulkhead = Bulkhead(1, max_wait=5, clock=clock)
    gate = Gate()
    holder = asyncio.create_task(bulkhead.run(gate))
    await settle()

    waiter = asyncio.create_task(bulkhead.run(_quick))
    await settle()
    await clock.advance(4.9)
    assert not waiter.done()
    await clock.advance(0.1)
    await settle()
    with pytest.raises(BulkheadFull, match="5s"):
        waiter.result()
    assert bulkhead.waiting == 0

    gate.event.set()
    await holder
    assert bulkhead.active == 0


async def test_max_queue_caps_the_waiters() -> None:
    clock = FakeClock()
    bulkhead = Bulkhead(1, max_wait=60, max_queue=1, clock=clock)
    gate = Gate()
    holder = asyncio.create_task(bulkhead.run(gate))
    await settle()
    queued = asyncio.create_task(bulkhead.run(_quick))
    await settle()

    with pytest.raises(BulkheadFull, match="queue"):
        await bulkhead.run(_quick)

    gate.event.set()
    await holder
    assert await queued == "quick"


async def test_a_cancelled_waiter_leaves_the_queue() -> None:
    clock = FakeClock()
    bulkhead = Bulkhead(1, max_wait=60, clock=clock)
    gate = Gate()
    holder = asyncio.create_task(bulkhead.run(gate))
    await settle()
    first = asyncio.create_task(bulkhead.run(_quick))
    second = asyncio.create_task(bulkhead.run(_quick))
    await settle()

    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert bulkhead.waiting == 1

    gate.event.set()
    await holder
    assert await second == "quick"
    assert (bulkhead.active, bulkhead.waiting) == (0, 0)


async def test_a_slot_handed_to_a_waiter_that_is_cancelled_passes_on() -> None:
    # The race needs the hand-over and the cancellation with no event-loop turn in between,
    # so the test holds and releases the slot directly.
    clock = FakeClock()
    bulkhead = Bulkhead(1, max_wait=60, clock=clock)
    await bulkhead._acquire(clock)
    first = asyncio.create_task(bulkhead.run(_quick))
    second = asyncio.create_task(bulkhead.run(_quick))
    await settle()

    bulkhead._release()  # hands the slot to `first`, which has not run yet
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert await second == "quick"
    assert (bulkhead.active, bulkhead.waiting) == (0, 0)


# --- deadlines ---------------------------------------------------------------------


async def test_a_tighter_deadline_cuts_the_wait() -> None:
    clock = FakeClock()
    bulkhead = Bulkhead(1, max_wait=60, clock=clock)
    gate = Gate()
    holder = asyncio.create_task(bulkhead.run(gate))
    await settle()

    async def scenario() -> str:
        async with deadline(3, clock=clock):
            return await bulkhead.run(_quick)

    waiter = asyncio.create_task(scenario())
    await settle()
    await clock.advance(3)
    await settle()
    with pytest.raises(DeadlineExceeded):
        waiter.result()
    assert bulkhead.waiting == 0

    gate.event.set()
    await holder


async def test_an_exhausted_deadline_does_not_queue() -> None:
    clock = FakeClock()
    bulkhead = Bulkhead(1, max_wait=60, clock=clock)
    gate = Gate()
    holder = asyncio.create_task(bulkhead.run(gate))
    await settle()

    async with deadline(0, clock=clock):
        with pytest.raises(DeadlineExceeded):
            await bulkhead.run(_quick)
    assert bulkhead.waiting == 0

    gate.event.set()
    await holder


# --- as a pipeline layer -------------------------------------------------------------


async def test_without_a_clock_it_uses_the_pipeline_clock() -> None:
    clock = FakeClock()
    bulkhead = Bulkhead(1, max_wait=5)
    pipeline = Pipeline([bulkhead], clock=clock)
    gate = Gate()
    holder = asyncio.create_task(pipeline.run(gate))
    await settle()

    waiter = asyncio.create_task(pipeline.run(_quick))
    await settle()
    await clock.advance(5)
    await settle()
    with pytest.raises(BulkheadFull):
        waiter.result()

    gate.event.set()
    await holder


async def test_a_clock_other_than_the_pipeline_clock_is_rejected() -> None:
    async def call(ctx: RunContext) -> str:
        return "ok"

    with pytest.raises(ClockMismatch):
        await Bulkhead(1, clock=FakeClock()).apply(call, RunContext(clock=FakeClock()))
