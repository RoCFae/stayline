import asyncio
import logging
from typing import Any

import pytest

from stayline import Policy
from stayline.breaker import CircuitBreaker
from stayline.bulkhead import Bulkhead
from stayline.core import (
    BreakerOpen,
    BulkheadFull,
    ClockMismatch,
    DeadlineExceeded,
    FakeClock,
    NotAwaitable,
    OperationTimeout,
    Pipeline,
    RealClock,
    deadline,
)
from stayline.retry import Constant, Retry
from stayline.telemetry import (
    AttemptFailed,
    AttemptStarted,
    AttemptSucceeded,
    Event,
    RetryScheduled,
    TimeoutFired,
)
from stayline.timeout import Timeout


async def drive(clock: FakeClock, coro: Any) -> "asyncio.Task[Any]":
    async def wrapper() -> Any:
        return await coro

    task = asyncio.create_task(wrapper())
    await clock.run_until_idle()
    assert task.done()
    return task


def describe(events: list[Event]) -> list[tuple[str, int, float]]:
    """Event type, attempt and time: enough to check the order without comparing errors."""
    return [(type(e).__name__, e.attempt, e.at) for e in events]


# --- construction --------------------------------------------------------------


def test_policy_is_exported_from_the_package_root() -> None:
    import stayline

    assert stayline.Policy is Policy


def test_layers_are_in_the_fixed_order() -> None:
    timeout, retry = Timeout(5), Retry()
    policy = Policy(timeout=timeout, retry=retry)
    assert policy.layers == (retry, timeout)


def test_all_four_layers_are_in_the_fixed_order() -> None:
    timeout, retry, breaker, bulkhead = Timeout(5), Retry(), CircuitBreaker(), Bulkhead(10)
    policy = Policy(timeout=timeout, retry=retry, breaker=breaker, bulkhead=bulkhead)
    assert policy.layers == (retry, breaker, bulkhead, timeout)
    assert (policy.breaker, policy.bulkhead) == (breaker, bulkhead)


def test_defaults() -> None:
    policy = Policy()
    assert policy.layers == ()
    assert policy.name == "policy"
    assert policy.clock == RealClock()
    assert policy.is_available()


def test_clock_given_to_the_policy_is_used_by_unconfigured_layers() -> None:
    clock = FakeClock()
    assert Policy(timeout=Timeout(5), retry=Retry(), clock=clock).clock is clock


def test_clock_given_to_a_layer_becomes_the_policy_clock() -> None:
    clock = FakeClock()
    assert Policy(timeout=Timeout(5, clock=clock), retry=Retry()).clock is clock


def test_layers_with_different_clocks_are_rejected() -> None:
    with pytest.raises(ClockMismatch):
        Policy(timeout=Timeout(5, clock=FakeClock()), retry=Retry(clock=FakeClock()))
    with pytest.raises(ClockMismatch):
        Policy(timeout=Timeout(5, clock=FakeClock()), clock=FakeClock())


# --- running ---------------------------------------------------------------------


async def test_runs_the_call_with_its_arguments() -> None:
    async def add(a: int, b: int, *, scale: int) -> int:
        return (a + b) * scale

    assert await Policy().run(add, 1, 2, scale=10) == 30


async def test_a_timed_out_attempt_is_retried() -> None:
    clock = FakeClock()
    calls = 0

    async def call_vendor() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            await clock.sleep(60)
        return "ok"

    policy = Policy(
        timeout=Timeout(2),
        retry=Retry(backoff=Constant(1.0), budget=None),
        clock=clock,
    )
    task = await drive(clock, policy.run(call_vendor))
    assert task.result() == "ok"
    assert calls == 2


async def test_a_sync_callable_fails_once_and_is_not_retried() -> None:
    calls = 0

    def blocking() -> str:
        nonlocal calls
        calls += 1
        return "sync"

    policy = Policy(retry=Retry(retry_on=lambda e: True, budget=None), clock=FakeClock())
    with pytest.raises(NotAwaitable):
        await policy.run(blocking)  # type: ignore[arg-type]
    assert calls == 1


async def test_outside_cancellation_propagates_and_is_not_retried() -> None:
    clock = FakeClock()
    calls = 0

    async def hang() -> None:
        nonlocal calls
        calls += 1
        await clock.sleep(60)

    policy = Policy(timeout=Timeout(30), retry=Retry(budget=None), clock=clock)
    task = asyncio.create_task(policy.run(hang))
    await asyncio.sleep(0)
    await clock.advance(5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert calls == 1
    assert clock.pending_sleepers == 0


# --- deadlines ---------------------------------------------------------------------


async def test_the_deadline_is_enforced_without_a_timeout() -> None:
    clock = FakeClock()
    events: list[Event] = []
    policy = Policy(name="vendor", listener=events.append, clock=clock)

    async def scenario() -> None:
        async with deadline(4, clock=clock):
            await policy.run(clock.sleep, 60)

    task = await drive(clock, scenario())
    with pytest.raises(DeadlineExceeded):
        task.result()
    assert describe(events) == [
        ("AttemptStarted", 1, 0.0),
        ("TimeoutFired", 1, 4.0),
        ("AttemptFailed", 1, 4.0),
    ]
    fired = events[1]
    assert isinstance(fired, TimeoutFired)
    assert (fired.limit, fired.cause) == (4.0, "deadline")


async def test_retries_stop_when_the_deadline_runs_out() -> None:
    # Timeout 2 s, backoff 1 s, deadline 5 s: attempt 1 times out at t=2, attempt 2 starts at
    # t=3 with 2 s left (a tie with the timeout, so the deadline wins) and is cut at t=5.
    clock = FakeClock()
    starts: list[float] = []

    async def hang() -> None:
        starts.append(clock.monotonic())
        await clock.sleep(60)

    policy = Policy(
        timeout=Timeout(2),
        retry=Retry(attempts=10, backoff=Constant(1.0), budget=None),
        clock=clock,
    )

    async def scenario() -> None:
        async with deadline(5, clock=clock):
            await policy.run(hang)

    task = await drive(clock, scenario())
    with pytest.raises(DeadlineExceeded):
        task.result()
    assert starts == [0.0, 3.0]
    assert clock.monotonic() == 5.0


async def test_an_exhausted_deadline_fails_before_calling() -> None:
    clock = FakeClock()
    calls = 0

    async def call() -> None:
        nonlocal calls
        calls += 1

    async with deadline(0, clock=clock):
        with pytest.raises(DeadlineExceeded):
            await Policy(retry=Retry(budget=None), clock=clock).run(call)
    assert calls == 0


# --- telemetry ---------------------------------------------------------------------


async def test_full_event_sequence_for_a_timeout_then_success() -> None:
    clock = FakeClock()
    events: list[Event] = []
    calls = 0

    async def call_vendor() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            await clock.sleep(60)
        return "ok"

    policy = Policy(
        timeout=Timeout(2),
        retry=Retry(backoff=Constant(1.0), budget=None),
        name="vendor",
        listener=events.append,
        clock=clock,
    )
    await drive(clock, policy.run(call_vendor))

    assert describe(events) == [
        ("AttemptStarted", 1, 0.0),
        ("TimeoutFired", 1, 2.0),
        ("AttemptFailed", 1, 2.0),
        ("RetryScheduled", 1, 2.0),
        ("AttemptStarted", 2, 3.0),
        ("AttemptSucceeded", 2, 3.0),
    ]
    assert all(e.policy_name == "vendor" for e in events)
    started, fired, failed, scheduled, _, succeeded = events
    assert isinstance(started, AttemptStarted)
    assert isinstance(fired, TimeoutFired)
    assert (fired.limit, fired.cause) == (2.0, "timeout")
    assert isinstance(failed, AttemptFailed)
    assert isinstance(failed.error, OperationTimeout)
    assert failed.duration == 2.0
    assert isinstance(scheduled, RetryScheduled)
    assert scheduled.delay == 1.0
    assert isinstance(succeeded, AttemptSucceeded)
    assert succeeded.duration == 0.0


async def test_without_retry_the_run_is_reported_as_one_attempt() -> None:
    events: list[Event] = []

    async def call() -> str:
        return "ok"

    await Policy(timeout=Timeout(5), listener=events.append, clock=FakeClock()).run(call)
    assert describe(events) == [("AttemptStarted", 1, 0.0), ("AttemptSucceeded", 1, 0.0)]


async def test_a_broken_listener_does_not_break_the_call(
    caplog: pytest.LogCaptureFixture,
) -> None:
    def broken(event: Event) -> None:
        raise RuntimeError("listener bug")

    async def call() -> str:
        return "ok"

    with caplog.at_level(logging.ERROR, logger="stayline"):
        assert await Policy(listener=broken, clock=FakeClock()).run(call) == "ok"
    assert len(caplog.records) == 2  # AttemptStarted and AttemptSucceeded both failed


# --- a custom order --------------------------------------------------------------


async def test_a_timeout_outside_retry_limits_all_attempts_together() -> None:
    clock = FakeClock()
    starts: list[float] = []

    async def always_down() -> None:
        starts.append(clock.monotonic())
        raise ConnectionError("down")

    pipeline = Pipeline(
        [Timeout(5), Retry(attempts=10, backoff=Constant(2.0), budget=None)], clock=clock
    )
    task = await drive(clock, pipeline.run(always_down))
    with pytest.raises(OperationTimeout):
        task.result()
    assert starts == [0.0, 2.0, 4.0]  # cut during the backoff before the attempt at t=6
    assert clock.monotonic() == 5.0


# --- breaker and bulkhead inside a policy -------------------------------------------


async def test_every_attempt_is_counted_by_the_breaker() -> None:
    # Retry is outside the breaker, so one call with three failing attempts adds three
    # failures to the window and trips a breaker with min_calls=3.
    clock = FakeClock()
    breaker = CircuitBreaker(min_calls=3, failure_rate=0.5, open_for=10)
    policy = Policy(
        retry=Retry(attempts=3, backoff=Constant(1.0), budget=None), breaker=breaker, clock=clock
    )

    async def down() -> None:
        raise ConnectionError("down")

    task = await drive(clock, policy.run(down))
    with pytest.raises(ConnectionError):
        task.result()
    assert breaker.state(now=clock.monotonic()) == "open"
    assert not policy.is_available()


async def test_retry_stops_at_an_open_breaker() -> None:
    clock = FakeClock()
    breaker = CircuitBreaker(min_calls=2, failure_rate=0.5, open_for=60)
    calls = 0

    async def down() -> None:
        nonlocal calls
        calls += 1
        raise ConnectionError("down")

    policy = Policy(
        retry=Retry(attempts=5, backoff=Constant(1.0), budget=None, retry_on=lambda e: True),
        breaker=breaker,
        clock=clock,
    )
    task = await drive(clock, policy.run(down))
    with pytest.raises(BreakerOpen):
        task.result()
    assert calls == 2  # the third attempt hit the open breaker and was not retried


async def test_is_available_follows_the_breaker_on_the_policy_clock() -> None:
    clock = FakeClock()
    breaker = CircuitBreaker(min_calls=1, open_for=10)
    policy = Policy(breaker=breaker, clock=clock)
    assert policy.is_available()

    async def down() -> None:
        raise ConnectionError("down")

    with pytest.raises(ConnectionError):
        await policy.run(down)
    assert not policy.is_available()
    await clock.advance(10)
    assert policy.is_available()


async def test_a_full_bulkhead_is_not_retried_and_not_counted_by_the_breaker() -> None:
    clock = FakeClock()
    breaker = CircuitBreaker(min_calls=1, failure_rate=0.5)
    bulkhead = Bulkhead(1)
    policy = Policy(
        retry=Retry(attempts=5, budget=None, retry_on=lambda e: True),
        breaker=breaker,
        bulkhead=bulkhead,
        clock=clock,
    )
    release = asyncio.Event()
    holder = asyncio.create_task(policy.run(release.wait))
    await asyncio.sleep(0)

    with pytest.raises(BulkheadFull):
        await policy.run(release.wait)
    assert breaker.state(now=clock.monotonic()) == "closed"

    release.set()
    await holder


async def test_the_bulkhead_slot_is_free_during_backoff() -> None:
    clock = FakeClock()
    bulkhead = Bulkhead(1)
    policy = Policy(
        retry=Retry(attempts=2, backoff=Constant(5.0), budget=None),
        bulkhead=bulkhead,
        clock=clock,
    )
    attempts = 0

    async def flaky() -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise ConnectionError("blip")
        return "ok"

    task = asyncio.create_task(policy.run(flaky))
    await asyncio.sleep(0)
    await clock.advance(1)  # in the middle of the 5 s backoff
    assert (attempts, bulkhead.active) == (1, 0)
    await clock.advance(4)
    assert await task == "ok"
