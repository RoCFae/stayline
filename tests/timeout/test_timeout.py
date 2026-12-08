import asyncio
import math
from collections.abc import Awaitable, Callable
from typing import Any, Literal

import pytest

from stayline.core import (
    ClockMismatch,
    DeadlineExceeded,
    FakeClock,
    OperationTimeout,
    deadline,
)
from stayline.core._limit import run_with_limit
from stayline.timeout import Timeout


def slow(clock: FakeClock, seconds: float, value: str = "done") -> Callable[[], Awaitable[str]]:
    async def call() -> str:
        await clock.sleep(seconds)
        return value

    return call


async def finish(task: "asyncio.Task[Any]", clock: FakeClock, seconds: float) -> None:
    await asyncio.sleep(0)
    await clock.advance(seconds)
    assert task.done(), "the call should have finished by now"


# --- construction ------------------------------------------------------------


@pytest.mark.parametrize("seconds", [0, -1, math.nan])
def test_rejects_non_positive_or_nan_seconds(seconds: float) -> None:
    with pytest.raises(ValueError, match="positive"):
        Timeout(seconds)


def test_without_a_clock_it_inherits_one() -> None:
    # A policy supplies its clock; a standalone run falls back to RealClock (tested below).
    assert Timeout(1).clock is None


# --- the call finishes in time -----------------------------------------------


async def test_returns_the_result_when_the_call_is_fast_enough() -> None:
    clock = FakeClock()
    task = asyncio.create_task(Timeout(5, clock=clock).run(slow(clock, 3)))
    await finish(task, clock, 3)
    assert task.result() == "done"
    assert clock.pending_sleepers == 0  # the watcher was cancelled


async def test_passes_arguments_through() -> None:
    async def add(a: int, b: int, *, scale: int) -> int:
        return (a + b) * scale

    assert await Timeout(5, clock=FakeClock()).run(add, 1, 2, scale=10) == 30


async def test_errors_from_the_call_propagate_unchanged() -> None:
    async def broken() -> None:
        raise KeyError("boom")

    with pytest.raises(KeyError, match="boom"):
        await Timeout(5, clock=FakeClock()).run(broken)


async def test_rejects_a_call_that_is_not_awaitable() -> None:
    def sync() -> int:
        return 1

    with pytest.raises(TypeError, match="awaitable"):
        await Timeout(5, clock=FakeClock()).run(sync)  # type: ignore[arg-type]


# --- the timeout fires -------------------------------------------------------


async def test_raises_operation_timeout_when_the_limit_passes() -> None:
    clock = FakeClock()
    task = asyncio.create_task(Timeout(5, clock=clock).run(slow(clock, 10)))

    await asyncio.sleep(0)
    await clock.advance(4.9)
    assert not task.done()

    await finish(task, clock, 0.1)
    with pytest.raises(OperationTimeout) as info:
        task.result()
    assert isinstance(info.value, TimeoutError)
    assert isinstance(info.value.__cause__, asyncio.CancelledError)
    assert clock.pending_sleepers == 0  # the guarded sleep was cancelled too


async def test_the_task_is_not_left_cancelling_after_a_timeout() -> None:
    clock = FakeClock()

    async def guarded() -> int:
        with pytest.raises(OperationTimeout):
            await Timeout(1, clock=clock).run(slow(clock, 10))
        current = asyncio.current_task()
        assert current is not None
        return current.cancelling()

    task = asyncio.create_task(guarded())
    await finish(task, clock, 1)
    assert task.result() == 0


async def test_works_with_the_real_clock() -> None:
    with pytest.raises(OperationTimeout):
        await Timeout(0.01).run(asyncio.sleep, 10)


# --- cancellation from outside -----------------------------------------------


async def test_outside_cancellation_is_not_turned_into_a_timeout() -> None:
    clock = FakeClock()
    task = asyncio.create_task(Timeout(5, clock=clock).run(slow(clock, 10)))
    await asyncio.sleep(0)
    await clock.advance(1)

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert clock.pending_sleepers == 0


async def test_outside_cancellation_wins_when_it_arrives_with_the_timeout() -> None:
    clock = FakeClock()

    async def call() -> None:
        try:
            await clock.sleep(10)
        except asyncio.CancelledError:
            # An outside cancel lands while the timeout's own cancel is being delivered.
            current = asyncio.current_task()
            assert current is not None
            current.cancel()
            raise

    task = asyncio.create_task(Timeout(5, clock=clock).run(call))
    await finish(task, clock, 5)
    assert task.cancelled()


async def test_a_call_that_swallows_the_cancel_keeps_its_result() -> None:
    # Same contract as asyncio.timeout: if the body absorbs the cancellation and returns,
    # its value is returned.
    clock = FakeClock()

    async def stubborn() -> str:
        try:
            await clock.sleep(10)
        except asyncio.CancelledError:
            return "finished anyway"
        return "never"

    task = asyncio.create_task(Timeout(5, clock=clock).run(stubborn))
    await finish(task, clock, 5)
    assert task.result() == "finished anyway"


# --- nesting -----------------------------------------------------------------


async def test_outer_timeout_fires_through_a_looser_inner_one() -> None:
    clock = FakeClock()

    async def inner() -> str:
        return await Timeout(10, clock=clock).run(slow(clock, 20))

    task = asyncio.create_task(Timeout(2, clock=clock).run(inner))
    await finish(task, clock, 2)
    with pytest.raises(OperationTimeout):
        task.result()
    assert clock.pending_sleepers == 0


async def test_inner_timeout_fires_first_and_propagates_through_the_outer() -> None:
    clock = FakeClock()
    seen: list[str] = []

    async def inner() -> str:
        try:
            return await Timeout(1, clock=clock).run(slow(clock, 20))
        except OperationTimeout:
            seen.append("inner")
            raise

    task = asyncio.create_task(Timeout(10, clock=clock).run(inner))
    await finish(task, clock, 1)
    with pytest.raises(OperationTimeout):
        task.result()
    assert seen == ["inner"]
    assert clock.pending_sleepers == 0


# --- deadlines -----------------------------------------------------------------


async def test_a_tighter_deadline_raises_deadline_exceeded() -> None:
    clock = FakeClock()

    async def scenario() -> str:
        async with deadline(3, clock=clock):
            return await Timeout(5, clock=clock).run(slow(clock, 10))

    task = asyncio.create_task(scenario())
    await finish(task, clock, 3)
    with pytest.raises(DeadlineExceeded):
        task.result()


async def test_a_tie_counts_as_the_deadline() -> None:
    clock = FakeClock()

    async def scenario() -> str:
        async with deadline(5, clock=clock):
            return await Timeout(5, clock=clock).run(slow(clock, 10))

    task = asyncio.create_task(scenario())
    await finish(task, clock, 5)
    with pytest.raises(DeadlineExceeded):
        task.result()


async def test_a_looser_deadline_leaves_the_timeout_in_charge() -> None:
    clock = FakeClock()

    async def scenario() -> str:
        async with deadline(30, clock=clock):
            return await Timeout(5, clock=clock).run(slow(clock, 10))

    task = asyncio.create_task(scenario())
    await finish(task, clock, 5)
    with pytest.raises(OperationTimeout):
        task.result()


async def test_an_exhausted_deadline_fails_without_calling() -> None:
    clock = FakeClock()
    calls: list[int] = []

    async def call() -> None:
        calls.append(1)

    async with deadline(1, clock=clock):
        await clock.advance(1)
        with pytest.raises(DeadlineExceeded):
            await Timeout(5, clock=clock).run(call)
    assert calls == []


async def test_deadline_on_another_clock_is_rejected() -> None:
    async with deadline(10, clock=FakeClock()):
        with pytest.raises(ClockMismatch):
            await Timeout(5, clock=FakeClock()).run(asyncio.sleep, 0)


# --- the shared engine used by the pipeline ------------------------------------


async def test_engine_enforces_a_deadline_without_a_timeout() -> None:
    clock = FakeClock()
    fired: list[tuple[float, Literal["timeout", "deadline"]]] = []

    async def scenario() -> str:
        async with deadline(4, clock=clock):
            return await run_with_limit(
                slow(clock, 10),
                attempt_limit=None,
                clock=clock,
                on_fired=lambda limit, cause: fired.append((limit, cause)),
            )

    task = asyncio.create_task(scenario())
    await finish(task, clock, 4)
    with pytest.raises(DeadlineExceeded):
        task.result()
    assert fired == [(4, "deadline")]


async def test_engine_reports_a_fired_timeout() -> None:
    clock = FakeClock()
    fired: list[tuple[float, Literal["timeout", "deadline"]]] = []
    task = asyncio.create_task(
        run_with_limit(
            slow(clock, 10),
            attempt_limit=2,
            clock=clock,
            on_fired=lambda limit, cause: fired.append((limit, cause)),
        )
    )
    await finish(task, clock, 2)
    with pytest.raises(OperationTimeout):
        task.result()
    assert fired == [(2, "timeout")]


async def test_engine_without_any_limit_just_awaits() -> None:
    clock = FakeClock()
    task = asyncio.create_task(run_with_limit(slow(clock, 100), attempt_limit=None, clock=clock))
    await finish(task, clock, 100)
    assert task.result() == "done"
