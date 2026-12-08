import asyncio
import time

import pytest
from hypothesis import given
from hypothesis import strategies as st

from stayline.core import Clock, FakeClock, FakeClockNotIdle, RealClock

# Static conformance: both implementations satisfy the Clock protocol.
_real: Clock = RealClock()
_fake: Clock = FakeClock()


# --- RealClock ---------------------------------------------------------------


def test_real_clock_reads_system_time() -> None:
    clock = RealClock()
    before = time.time()
    now = clock.now()
    after = time.time()
    assert before <= now <= after

    first = clock.monotonic()
    assert clock.monotonic() >= first


async def test_real_clock_sleep_waits() -> None:
    clock = RealClock()
    start = clock.monotonic()
    await clock.sleep(0.02)
    # Generous lower bound: Windows timer resolution is coarse.
    assert clock.monotonic() - start >= 0.01


# --- FakeClock: reading time -------------------------------------------------


def test_fake_clock_starts_at_given_times() -> None:
    clock = FakeClock(start=100.0, wall_start=1_000.0)
    assert clock.monotonic() == 100.0
    assert clock.now() == 1_000.0


async def test_fake_clock_monotonic_and_wall_advance_together() -> None:
    clock = FakeClock(start=5.0, wall_start=1_000.0)
    await clock.advance(2.5)
    assert clock.monotonic() == 7.5
    assert clock.now() == 1_002.5


async def test_advance_rejects_negative() -> None:
    clock = FakeClock()
    with pytest.raises(ValueError, match="negative"):
        await clock.advance(-1)


# --- FakeClock: sleeping -----------------------------------------------------


async def test_sleep_does_not_move_time_until_advanced() -> None:
    clock = FakeClock()
    task = asyncio.create_task(clock.sleep(5))
    await asyncio.sleep(0)
    assert clock.pending_sleepers == 1

    await clock.advance(4.9)
    assert not task.done()

    await clock.advance(0.1)
    assert task.done()
    assert clock.monotonic() == pytest.approx(5.0)
    assert clock.pending_sleepers == 0


async def test_sleep_zero_or_negative_returns_without_advancing() -> None:
    clock = FakeClock()
    await clock.sleep(0)
    await clock.sleep(-3)
    assert clock.monotonic() == 0.0
    assert clock.pending_sleepers == 0


async def test_woken_task_sees_its_own_deadline() -> None:
    clock = FakeClock()
    seen: list[float] = []

    async def sleeper(seconds: float) -> None:
        await clock.sleep(seconds)
        seen.append(clock.monotonic())

    tasks = [asyncio.create_task(sleeper(s)) for s in (3, 1)]
    await asyncio.sleep(0)
    await clock.advance(10)

    assert seen == [1, 3]
    assert clock.monotonic() == 10
    assert all(t.done() for t in tasks)


async def test_ties_wake_in_registration_order() -> None:
    clock = FakeClock()
    order: list[str] = []

    async def sleeper(name: str) -> None:
        await clock.sleep(1)
        order.append(name)

    tasks = [asyncio.create_task(sleeper(n)) for n in ("a", "b", "c")]
    await asyncio.sleep(0)
    await clock.advance(1)

    assert order == ["a", "b", "c"]
    assert all(t.done() for t in tasks)


async def test_sleeps_scheduled_during_advance_are_honoured() -> None:
    # A woken task that sleeps again inside the advanced span must wake in the same advance.
    clock = FakeClock()
    seen: list[float] = []

    async def ticker() -> None:
        for _ in range(3):
            await clock.sleep(1)
            seen.append(clock.monotonic())

    task = asyncio.create_task(ticker())
    await asyncio.sleep(0)
    await clock.advance(10)

    assert seen == [1, 2, 3]
    assert task.done()


async def test_cancelled_sleeper_is_dropped() -> None:
    clock = FakeClock()
    task = asyncio.create_task(clock.sleep(5))
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert clock.pending_sleepers == 0
    await clock.advance(10)  # must not try to wake the cancelled waiter
    assert clock.monotonic() == 10


# --- FakeClock: run_until_idle -----------------------------------------------


async def test_run_until_idle_jumps_to_each_wakeup() -> None:
    clock = FakeClock()
    seen: list[float] = []

    async def sleeper(seconds: float) -> None:
        await clock.sleep(seconds)
        seen.append(clock.monotonic())

    tasks = [asyncio.create_task(sleeper(s)) for s in (7, 2)]
    await clock.run_until_idle()

    assert seen == [2, 7]
    assert clock.monotonic() == 7
    assert all(t.done() for t in tasks)


async def test_run_until_idle_with_no_sleepers_keeps_time() -> None:
    clock = FakeClock(start=3.0)
    await clock.run_until_idle()
    assert clock.monotonic() == 3.0


async def test_run_until_idle_fails_instead_of_looping_forever() -> None:
    clock = FakeClock()

    async def forever() -> None:
        while True:
            await clock.sleep(1)

    task = asyncio.create_task(forever())
    with pytest.raises(FakeClockNotIdle):
        await clock.run_until_idle(max_steps=50)

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@given(st.lists(st.floats(min_value=0.001, max_value=1_000), min_size=1, max_size=20))
def test_every_sleeper_wakes_at_its_deadline_in_order(durations: list[float]) -> None:
    async def scenario() -> None:
        clock = FakeClock()
        woken: list[tuple[float, float]] = []

        async def sleeper(seconds: float) -> None:
            await clock.sleep(seconds)
            woken.append((seconds, clock.monotonic()))

        tasks = [asyncio.create_task(sleeper(d)) for d in durations]
        await clock.run_until_idle()

        assert all(t.done() for t in tasks)
        assert [d for d, _ in woken] == sorted(durations)
        assert all(seen == d for d, seen in woken)

    asyncio.run(scenario())
