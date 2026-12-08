import asyncio
from typing import Any

import pytest

from stayline.breaker import CircuitBreaker
from stayline.core import (
    BreakerOpen,
    BulkheadFull,
    ClockMismatch,
    DeadlineExceeded,
    FakeClock,
    OperationTimeout,
    Pipeline,
    RunContext,
)
from stayline.telemetry import BreakerStateChanged, Event


def make(clock: FakeClock, **kwargs: Any) -> CircuitBreaker:
    kwargs.setdefault("failure_rate", 0.5)
    kwargs.setdefault("window", 30.0)
    kwargs.setdefault("min_calls", 4)
    kwargs.setdefault("open_for", 10.0)
    return CircuitBreaker(clock=clock, **kwargs)


async def ok() -> str:
    return "ok"


async def down() -> str:
    raise ConnectionError("down")


async def fail(breaker: CircuitBreaker, times: int = 1) -> None:
    for _ in range(times):
        with pytest.raises(ConnectionError):
            await breaker.run(down)


async def succeed(breaker: CircuitBreaker, times: int = 1) -> None:
    for _ in range(times):
        assert await breaker.run(ok) == "ok"


async def trip(breaker: CircuitBreaker) -> None:
    await fail(breaker, 4)
    assert breaker.state() == "open"


# --- construction --------------------------------------------------------------


def test_defaults_match_the_plan_sketch() -> None:
    breaker = CircuitBreaker()
    assert (
        breaker.failure_rate,
        breaker.window,
        breaker.min_calls,
        breaker.open_for,
        breaker.half_open_max_calls,
    ) == (0.5, 30.0, 20, 10.0, 3)
    assert breaker.clock is None
    assert breaker.state() == "closed"


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"failure_rate": 0.0}, "failure_rate"),
        ({"failure_rate": 1.5}, "failure_rate"),
        ({"window": 0.0}, "window"),
        ({"min_calls": 0}, "min_calls"),
        ({"open_for": 0.0}, "open_for"),
        ({"half_open_max_calls": 0}, "half_open_max_calls"),
    ],
)
def test_rejects_bad_parameters(kwargs: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        CircuitBreaker(**kwargs)


# --- closed ------------------------------------------------------------------------


async def test_closed_passes_results_and_errors_through() -> None:
    breaker = make(FakeClock())
    await succeed(breaker)
    await fail(breaker)
    assert breaker.state() == "closed"


async def test_does_not_open_before_min_calls() -> None:
    breaker = make(FakeClock(), min_calls=4)
    await fail(breaker, 3)
    assert breaker.state() == "closed"


async def test_opens_when_the_failure_rate_reaches_the_threshold() -> None:
    breaker = make(FakeClock(), min_calls=4, failure_rate=0.5)
    await succeed(breaker, 2)
    await fail(breaker, 1)
    assert breaker.state() == "closed"  # 1 of 3 calls, below min_calls
    await fail(breaker, 1)
    assert breaker.state() == "open"  # 2 of 4 calls = 50%


async def test_stays_closed_below_the_threshold() -> None:
    breaker = make(FakeClock(), min_calls=4, failure_rate=0.5)
    await succeed(breaker, 3)
    await fail(breaker, 2)  # 2 of 5 = 40%
    assert breaker.state() == "closed"


async def test_old_failures_leave_the_window() -> None:
    clock = FakeClock()
    breaker = make(clock, window=30.0, min_calls=4)
    await fail(breaker, 3)
    await clock.advance(31)
    await fail(breaker, 1)  # only 1 call in the window now
    assert breaker.state() == "closed"


# --- what counts --------------------------------------------------------------------


async def test_errors_outside_failure_on_count_as_successes() -> None:
    breaker = make(FakeClock(), min_calls=4)

    async def bad_input() -> None:
        raise ValueError("bad input")

    for _ in range(4):
        with pytest.raises(ValueError, match="bad input"):
            await breaker.run(bad_input)
    await fail(breaker, 3)  # 3 failures of 7 calls
    assert breaker.state() == "closed"


async def test_operation_timeouts_count_as_failures() -> None:
    breaker = make(FakeClock(), min_calls=2)

    async def slow() -> None:
        raise OperationTimeout("too slow")

    for _ in range(2):
        with pytest.raises(OperationTimeout):
            await breaker.run(slow)
    assert breaker.state() == "open"


@pytest.mark.parametrize(
    "error",
    [
        DeadlineExceeded("budget"),
        BreakerOpen("inner"),
        BulkheadFull("full"),
        asyncio.CancelledError(),
    ],
    ids=["deadline", "breaker-open", "bulkhead-full", "cancelled"],
)
async def test_own_rejections_and_cancellations_are_not_counted(error: BaseException) -> None:
    breaker = make(FakeClock(), min_calls=2)

    async def rejected() -> None:
        raise error

    for _ in range(5):
        with pytest.raises(type(error)):
            await breaker.run(rejected)
    await fail(breaker, 1)  # the only counted call
    assert breaker.state() == "closed"


async def test_failure_on_accepts_a_predicate() -> None:
    breaker = make(FakeClock(), min_calls=2, failure_on=lambda e: "503" in str(e))

    async def unavailable() -> None:
        raise RuntimeError("HTTP 503")

    for _ in range(2):
        with pytest.raises(RuntimeError):
            await breaker.run(unavailable)
    assert breaker.state() == "open"


async def test_failure_if_result_counts_results_as_failures() -> None:
    breaker = make(FakeClock(), min_calls=2, failure_if_result=lambda r: r == "error page")

    async def degraded() -> str:
        return "error page"

    assert await breaker.run(degraded) == "error page"
    assert await breaker.run(degraded) == "error page"
    assert breaker.state() == "open"


# --- open --------------------------------------------------------------------------


async def test_open_rejects_without_calling() -> None:
    clock = FakeClock()
    breaker = make(clock)
    await trip(breaker)
    calls = 0

    async def counted() -> str:
        nonlocal calls
        calls += 1
        return "ok"

    with pytest.raises(BreakerOpen, match="open"):
        await breaker.run(counted)
    assert calls == 0
    assert not breaker.is_available()


async def test_open_turns_half_open_after_open_for() -> None:
    clock = FakeClock()
    breaker = make(clock, open_for=10.0)
    await trip(breaker)

    await clock.advance(9.9)
    assert breaker.state() == "open"
    await clock.advance(0.1)
    assert breaker.state() == "half_open"
    assert breaker.is_available()


# --- half-open ---------------------------------------------------------------------


async def test_enough_successful_trials_close_the_breaker() -> None:
    clock = FakeClock()
    breaker = make(clock, half_open_max_calls=3)
    await trip(breaker)
    await clock.advance(10)

    await succeed(breaker, 2)
    assert breaker.state() == "half_open"
    await succeed(breaker, 1)
    assert breaker.state() == "closed"


async def test_closing_starts_from_a_clean_window() -> None:
    clock = FakeClock()
    breaker = make(clock, min_calls=4, half_open_max_calls=1)
    await trip(breaker)
    await clock.advance(10)
    await succeed(breaker, 1)
    assert breaker.state() == "closed"

    await fail(breaker, 3)  # the four failures that tripped it are forgotten
    assert breaker.state() == "closed"


async def test_a_failed_trial_reopens_for_another_open_for() -> None:
    clock = FakeClock()
    breaker = make(clock, open_for=10.0)
    await trip(breaker)
    await clock.advance(10)

    await succeed(breaker, 1)
    await fail(breaker, 1)
    assert breaker.state() == "open"
    await clock.advance(9.9)
    assert breaker.state() == "open"
    await clock.advance(0.1)
    assert breaker.state() == "half_open"


async def test_half_open_limits_concurrent_trials() -> None:
    clock = FakeClock()
    breaker = make(clock, half_open_max_calls=2)
    await trip(breaker)
    await clock.advance(10)

    async def slow() -> str:
        await clock.sleep(5)
        return "ok"

    trials = [asyncio.create_task(breaker.run(slow)) for _ in range(2)]
    await asyncio.sleep(0)
    assert not breaker.is_available()
    with pytest.raises(BreakerOpen, match="half-open"):
        await breaker.run(ok)

    await clock.advance(5)
    assert [t.result() for t in trials] == ["ok", "ok"]
    assert breaker.state() == "closed"


async def test_an_uncounted_trial_frees_its_slot() -> None:
    clock = FakeClock()
    breaker = make(clock, half_open_max_calls=1)
    await trip(breaker)
    await clock.advance(10)

    async def out_of_time() -> None:
        raise DeadlineExceeded("caller budget")

    with pytest.raises(DeadlineExceeded):
        await breaker.run(out_of_time)
    assert breaker.state() == "half_open"
    await succeed(breaker, 1)
    assert breaker.state() == "closed"


async def test_a_late_result_from_an_earlier_state_is_ignored() -> None:
    clock = FakeClock()
    breaker = make(clock, min_calls=4)

    async def slow_failure() -> None:
        await clock.sleep(5)
        raise ConnectionError("late")

    late = asyncio.create_task(breaker.run(slow_failure))  # admitted while closed
    await asyncio.sleep(0)
    await trip(breaker)
    await clock.advance(10)  # now half-open; the late call fails at t=5, before that
    with pytest.raises(ConnectionError):
        await late
    assert breaker.state() == "half_open"

    await succeed(breaker, 3)
    assert breaker.state() == "closed"


# --- reset, clocks, standalone use ---------------------------------------------------


async def test_reset_closes_and_forgets() -> None:
    breaker = make(FakeClock())
    await trip(breaker)
    breaker.reset()
    assert breaker.state() == "closed"
    await fail(breaker, 3)
    assert breaker.state() == "closed"


async def test_a_clock_other_than_the_pipeline_clock_is_rejected() -> None:
    breaker = make(FakeClock())

    async def call(ctx: RunContext) -> str:
        return "ok"

    with pytest.raises(ClockMismatch):
        await breaker.apply(call, RunContext(clock=FakeClock()))


async def test_without_a_clock_it_uses_the_pipeline_clock() -> None:
    clock = FakeClock()
    breaker = CircuitBreaker(min_calls=2, open_for=10.0)
    pipeline = Pipeline([breaker], clock=clock)
    for _ in range(2):
        with pytest.raises(ConnectionError):
            await pipeline.run(down)
    assert breaker.state(now=clock.monotonic()) == "open"
    await clock.advance(10)
    assert breaker.state(now=clock.monotonic()) == "half_open"


# --- events ------------------------------------------------------------------------


async def test_state_changes_are_reported() -> None:
    clock = FakeClock()
    breaker = make(clock, min_calls=2, half_open_max_calls=1)
    events: list[Event] = []
    pipeline = Pipeline([breaker], name="vendor", listener=events.append, clock=clock)

    for _ in range(2):
        with pytest.raises(ConnectionError):
            await pipeline.run(down)
    await clock.advance(10)
    await pipeline.run(ok)

    changes = [e for e in events if isinstance(e, BreakerStateChanged)]
    assert changes == [
        BreakerStateChanged(policy_name="vendor", attempt=1, at=0.0, old="closed", new="open"),
        BreakerStateChanged(policy_name="vendor", attempt=1, at=10.0, old="open", new="half_open"),
        BreakerStateChanged(
            policy_name="vendor", attempt=1, at=10.0, old="half_open", new="closed"
        ),
    ]


async def test_reading_the_state_does_not_report_a_change() -> None:
    clock = FakeClock()
    breaker = make(clock, min_calls=2)
    events: list[Event] = []
    pipeline = Pipeline([breaker], listener=events.append, clock=clock)
    for _ in range(2):
        with pytest.raises(ConnectionError):
            await pipeline.run(down)
    await clock.advance(10)

    assert breaker.state() == "half_open"
    assert [type(e) for e in events if isinstance(e, BreakerStateChanged)] == [BreakerStateChanged]


async def test_a_failed_trial_reports_the_reopening() -> None:
    clock = FakeClock()
    breaker = make(clock, min_calls=2)
    events: list[Event] = []
    pipeline = Pipeline([breaker], name="vendor", listener=events.append, clock=clock)

    for _ in range(2):
        with pytest.raises(ConnectionError):
            await pipeline.run(down)
    await clock.advance(10)
    with pytest.raises(ConnectionError):
        await pipeline.run(down)

    transitions = [(e.old, e.new, e.at) for e in events if isinstance(e, BreakerStateChanged)]
    assert transitions == [
        ("closed", "open", 0.0),
        ("open", "half_open", 10.0),
        ("half_open", "open", 10.0),
    ]
