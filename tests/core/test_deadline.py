import asyncio
import math

import pytest

from stayline.core import (
    ClockMismatch,
    Deadline,
    FakeClock,
    RealClock,
    current_deadline,
    deadline,
)


def test_no_deadline_outside_a_scope() -> None:
    assert current_deadline() is None


async def test_remaining_counts_down_on_the_clock() -> None:
    clock = FakeClock()
    async with deadline(10, clock=clock) as d:
        assert current_deadline() is d
        assert d.at == 10
        assert d.remaining() == 10
        assert not d.expired()

        await clock.advance(4)
        assert d.remaining() == 6

        await clock.advance(10)
        assert d.remaining() == 0
        assert d.expired()

    assert current_deadline() is None


async def test_zero_or_negative_budget_is_already_expired() -> None:
    clock = FakeClock()
    async with deadline(0, clock=clock) as d:
        assert d.expired()
    async with deadline(-5, clock=clock) as d:
        assert d.expired()
        assert d.remaining() == 0


async def test_nan_budget_is_rejected() -> None:
    with pytest.raises(ValueError, match="NaN"):
        async with deadline(math.nan, clock=FakeClock()):
            pass


async def test_nested_deadline_can_only_shrink() -> None:
    clock = FakeClock()
    async with deadline(10, clock=clock) as outer:
        async with deadline(20, clock=clock) as looser:
            assert looser is outer
            assert current_deadline() is outer

        async with deadline(3, clock=clock) as tighter:
            assert tighter.at == 3
            assert current_deadline() is tighter

        assert current_deadline() is outer


async def test_nested_deadline_inherits_the_outer_clock() -> None:
    clock = FakeClock(start=100)
    async with deadline(10, clock=clock), deadline(5) as inner:
        assert inner.clock is clock
        assert inner.at == 105


async def test_nested_deadline_with_a_different_clock_is_rejected() -> None:
    async with deadline(10, clock=FakeClock()):
        with pytest.raises(ClockMismatch):
            async with deadline(5, clock=FakeClock()):
                pass


async def test_real_clocks_count_as_the_same_clock() -> None:
    async with deadline(10) as outer, deadline(5, clock=RealClock()) as inner:
        assert isinstance(outer.clock, RealClock)
        assert inner.at <= outer.at


async def test_default_clock_is_real() -> None:
    async with deadline(10) as d:
        assert isinstance(d.clock, RealClock)


async def test_scope_is_restored_when_the_body_raises() -> None:
    clock = FakeClock()
    with pytest.raises(KeyError):
        async with deadline(10, clock=clock):
            raise KeyError("boom")
    assert current_deadline() is None


async def test_budget_starts_when_the_scope_is_entered() -> None:
    clock = FakeClock()
    scope = deadline(10, clock=clock)
    await clock.advance(4)
    async with scope as d:
        assert d.at == 14


async def test_child_tasks_inherit_the_deadline() -> None:
    clock = FakeClock()

    async def read() -> Deadline | None:
        return current_deadline()

    async with deadline(10, clock=clock) as d:
        assert await asyncio.create_task(read()) is d

    assert await asyncio.create_task(read()) is None


def test_deadline_is_immutable() -> None:
    d = Deadline(at=1.0, clock=FakeClock())
    with pytest.raises(AttributeError):
        d.at = 2.0  # type: ignore[misc]
