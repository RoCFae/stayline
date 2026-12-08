import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

from stayline.core import (
    BreakerOpen,
    BulkheadFull,
    ClockMismatch,
    DeadlineExceeded,
    FakeClock,
    OperationTimeout,
    RunContext,
    deadline,
)
from stayline.retry import Constant, Exponential, Retry, RetryBudget
from stayline.telemetry import (
    AttemptFailed,
    AttemptStarted,
    AttemptSucceeded,
    Event,
    RetriesExhausted,
    RetryDenied,
    RetryScheduled,
)


class Flaky:
    """Fails with the given errors in order, then returns ``value``; records call times."""

    def __init__(self, clock: FakeClock, *errors: BaseException, value: str = "ok") -> None:
        self.clock = clock
        self.errors = list(errors)
        self.value = value
        self.calls: list[float] = []

    async def __call__(self) -> str:
        self.calls.append(self.clock.monotonic())
        if self.errors:
            raise self.errors.pop(0)
        return self.value


def retry(clock: FakeClock, **kwargs: Any) -> Retry:
    kwargs.setdefault("backoff", Constant(1.0))
    kwargs.setdefault("budget", None)
    return Retry(clock=clock, **kwargs)


async def drive(clock: FakeClock, coro: Awaitable[Any]) -> "asyncio.Task[Any]":
    async def wrapper() -> Any:
        return await coro

    task = asyncio.create_task(wrapper())
    await clock.run_until_idle()
    assert task.done()
    return task


# --- construction ------------------------------------------------------------


def test_defaults() -> None:
    policy = Retry()
    assert policy.attempts == 3
    assert isinstance(policy.backoff, Exponential)
    assert isinstance(policy.budget, RetryBudget)


def test_each_instance_gets_its_own_budget_by_default() -> None:
    assert Retry().budget is not Retry().budget


def test_budget_none_disables_it() -> None:
    assert Retry(budget=None).budget is None


@pytest.mark.parametrize("attempts", [0, -1])
def test_rejects_fewer_than_one_attempt(attempts: int) -> None:
    with pytest.raises(ValueError, match="attempts"):
        Retry(attempts=attempts)


# --- the basic loop ----------------------------------------------------------


async def test_success_on_the_first_attempt_does_not_retry() -> None:
    clock = FakeClock()
    call = Flaky(clock)
    assert await retry(clock).run(call) == "ok"
    assert call.calls == [0.0]


async def test_retries_transient_errors_with_backoff() -> None:
    clock = FakeClock()
    call = Flaky(clock, ConnectionError("a"), OperationTimeout("b"))
    task = await drive(clock, retry(clock).run(call))
    assert task.result() == "ok"
    assert call.calls == [0.0, 1.0, 2.0]


async def test_attempts_counts_total_calls_and_reraises_the_last_error() -> None:
    clock = FakeClock()
    errors = [ConnectionError(f"failure {i}") for i in range(5)]
    call = Flaky(clock, *errors)
    task = await drive(clock, retry(clock, attempts=3).run(call))
    with pytest.raises(ConnectionError) as info:
        task.result()
    assert info.value is errors[2]
    assert len(call.calls) == 3


async def test_passes_arguments_through() -> None:
    async def add(a: int, b: int, *, scale: int) -> int:
        return (a + b) * scale

    assert await retry(FakeClock()).run(add, 1, 2, scale=10) == 30


async def test_rejects_a_sync_callable_without_retrying() -> None:
    calls: list[int] = []

    def sync() -> int:
        calls.append(1)
        return 1

    with pytest.raises(TypeError, match="awaitable"):
        await retry(FakeClock(), retry_on=lambda e: True).run(sync)  # type: ignore[arg-type]
    assert calls == [1]


# --- what gets retried -------------------------------------------------------


async def test_other_errors_are_not_retried() -> None:
    clock = FakeClock()
    call = Flaky(clock, ValueError("bad input"))
    with pytest.raises(ValueError, match="bad input"):
        await retry(clock).run(call)
    assert len(call.calls) == 1


async def test_retry_on_accepts_a_single_type() -> None:
    clock = FakeClock()
    call = Flaky(clock, KeyError("k"))
    task = await drive(clock, retry(clock, retry_on=KeyError).run(call))
    assert task.result() == "ok"


async def test_retry_on_accepts_a_tuple_of_types() -> None:
    clock = FakeClock()
    call = Flaky(clock, KeyError("k"), PermissionError("p"))
    task = await drive(clock, retry(clock, retry_on=(KeyError, OSError)).run(call))
    assert task.result() == "ok"


async def test_retry_on_accepts_a_predicate() -> None:
    clock = FakeClock()
    call = Flaky(clock, ValueError("retry me"), ValueError("not me"))
    policy = retry(clock, retry_on=lambda e: str(e) == "retry me")
    task = await drive(clock, policy.run(call))
    with pytest.raises(ValueError, match="not me"):
        task.result()
    assert len(call.calls) == 2


@pytest.mark.parametrize(
    "error",
    [DeadlineExceeded("out of time"), BreakerOpen("open"), BulkheadFull("full")],
    ids=["deadline", "breaker-open", "bulkhead-full"],
)
async def test_protective_errors_are_never_retried(error: Exception) -> None:
    clock = FakeClock()
    call = Flaky(clock, error)
    with pytest.raises(type(error)):
        await retry(clock, retry_on=lambda e: True).run(call)
    assert len(call.calls) == 1


async def test_cancellation_is_never_retried() -> None:
    clock = FakeClock()
    call = Flaky(clock, asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await retry(clock, retry_on=lambda e: True).run(call)
    assert len(call.calls) == 1


async def test_retry_if_result_retries_rejected_results() -> None:
    clock = FakeClock()
    results = iter(["pending", "pending", "ready"])

    async def poll() -> str:
        return next(results)

    policy = retry(clock, attempts=5, retry_if_result=lambda r: r == "pending")
    task = await drive(clock, policy.run(poll))
    assert task.result() == "ready"


async def test_a_rejected_last_result_is_returned() -> None:
    clock = FakeClock()

    async def poll() -> str:
        return "pending"

    policy = retry(clock, attempts=2, retry_if_result=lambda r: r == "pending")
    task = await drive(clock, policy.run(poll))
    assert task.result() == "pending"


# --- delay hints -------------------------------------------------------------


async def test_a_larger_delay_hint_wins() -> None:
    clock = FakeClock()
    call = Flaky(clock, ConnectionError("slow down"))
    policy = retry(clock, delay_hint=lambda outcome: 7.0)
    await drive(clock, policy.run(call))
    assert call.calls == [0.0, 7.0]


async def test_a_smaller_or_missing_hint_keeps_the_backoff() -> None:
    clock = FakeClock()
    call = Flaky(clock, ConnectionError("a"), ConnectionError("b"))
    hints = iter([0.1, None])
    policy = retry(clock, delay_hint=lambda outcome: next(hints))
    await drive(clock, policy.run(call))
    assert call.calls == [0.0, 1.0, 2.0]


async def test_the_hint_receives_the_error_or_the_result() -> None:
    clock = FakeClock()
    seen: list[object] = []
    error = ConnectionError("x")
    results = iter(["again", "done"])

    async def call() -> str:
        if not seen:
            seen.append("first")
            raise error
        return next(results)

    def hint(outcome: object) -> None:
        seen.append(outcome)

    policy = retry(clock, retry_if_result=lambda r: r == "again", delay_hint=hint)
    task = await drive(clock, policy.run(call))
    assert task.result() == "done"
    assert seen == ["first", error, "again"]


# --- deadlines ---------------------------------------------------------------


async def test_no_backoff_that_would_use_up_the_deadline() -> None:
    clock = FakeClock()
    call = Flaky(clock, ConnectionError("a"), ConnectionError("b"))

    async def scenario() -> str:
        async with deadline(1.5, clock=clock):
            return await retry(clock).run(call)

    task = await drive(clock, scenario())
    with pytest.raises(ConnectionError, match="b"):
        task.result()
    assert call.calls == [0.0, 1.0]  # the second backoff (to t=2) would pass t=1.5


async def test_a_backoff_that_exactly_reaches_the_deadline_is_not_taken() -> None:
    clock = FakeClock()
    call = Flaky(clock, ConnectionError("a"))

    async def scenario() -> str:
        async with deadline(1.0, clock=clock):
            return await retry(clock).run(call)

    task = await drive(clock, scenario())
    with pytest.raises(ConnectionError):
        task.result()
    assert call.calls == [0.0]


async def test_deadline_on_another_clock_is_rejected() -> None:
    clock = FakeClock()
    call = Flaky(clock, ConnectionError("a"))
    async with deadline(10, clock=FakeClock()):
        with pytest.raises(ClockMismatch):
            await retry(clock).run(call)


# --- budget ------------------------------------------------------------------


async def test_an_empty_budget_stops_retries() -> None:
    clock = FakeClock()
    budget = RetryBudget(ratio=0.0, min_retries_per_second=0.1, window=10.0)  # one retry
    call = Flaky(clock, *[ConnectionError(str(i)) for i in range(5)])
    task = await drive(clock, retry(clock, attempts=5, budget=budget).run(call))
    with pytest.raises(ConnectionError, match="1"):
        task.result()
    assert len(call.calls) == 2


async def test_a_shared_budget_is_shared() -> None:
    clock = FakeClock()
    budget = RetryBudget(ratio=0.0, min_retries_per_second=0.1, window=10.0)  # one retry
    first = Flaky(clock, ConnectionError("a"))
    second = Flaky(clock, ConnectionError("b"))

    await drive(clock, retry(clock, budget=budget).run(first))
    task = await drive(clock, retry(clock, budget=budget).run(second))

    with pytest.raises(ConnectionError):
        task.result()
    assert len(first.calls) == 2
    assert len(second.calls) == 1


async def test_budget_caps_retry_amplification() -> None:
    # A retry storm: every call fails and would retry up to 9 times. With a 10% budget and no
    # reserve, total calls stay within 10% of the first attempts.
    clock = FakeClock()
    budget = RetryBudget(ratio=0.1, min_retries_per_second=0.0, window=10.0)
    policy = retry(clock, attempts=10, backoff=Constant(0.0), budget=budget)
    calls = 0

    async def always_down() -> None:
        nonlocal calls
        calls += 1
        raise ConnectionError("down")

    for _ in range(1_000):
        with pytest.raises(ConnectionError):
            await policy.run(always_down)

    assert calls == 1_100


# --- events (reported when retry runs as a pipeline layer) ---------------------


async def run_with_events(
    policy: Retry, clock: FakeClock, call: Callable[[RunContext], Awaitable[Any]]
) -> tuple["asyncio.Task[Any]", list[Event]]:
    events: list[Event] = []
    ctx = RunContext(clock=clock, listener=events.append, policy_name="vendor")
    task = await drive(clock, policy.apply(call, ctx))
    return task, events


def decisions(events: list[Event]) -> list[Event]:
    """Only the retry decisions, without the per-attempt events."""
    return [e for e in events if isinstance(e, RetryScheduled | RetryDenied | RetriesExhausted)]


async def test_each_attempt_gets_its_number_and_attempt_events() -> None:
    clock = FakeClock()
    error = ConnectionError("a")
    attempts_seen: list[int] = []

    async def call(ctx: RunContext) -> str:
        attempts_seen.append(ctx.attempt)
        if ctx.attempt == 1:
            raise error
        return "ok"

    task, events = await run_with_events(retry(clock), clock, call)
    assert task.result() == "ok"
    assert attempts_seen == [1, 2]
    assert events == [
        AttemptStarted(policy_name="vendor", attempt=1, at=0.0),
        AttemptFailed(policy_name="vendor", attempt=1, at=0.0, error=error, duration=0.0),
        RetryScheduled(policy_name="vendor", attempt=1, at=0.0, delay=1.0, error=error),
        AttemptStarted(policy_name="vendor", attempt=2, at=1.0),
        AttemptSucceeded(policy_name="vendor", attempt=2, at=1.0, duration=0.0),
    ]


async def test_events_for_retries_and_exhaustion() -> None:
    clock = FakeClock()
    first, second = ConnectionError("a"), ConnectionError("b")
    errors = [first, second]

    async def call(ctx: RunContext) -> str:
        raise errors.pop(0)

    task, events = await run_with_events(retry(clock, attempts=2), clock, call)
    with pytest.raises(ConnectionError):
        task.result()
    assert decisions(events) == [
        RetryScheduled(policy_name="vendor", attempt=1, at=0.0, delay=1.0, error=first),
        RetriesExhausted(policy_name="vendor", attempt=2, at=1.0, error=second),
    ]


async def test_event_when_a_rejected_result_exhausts_attempts() -> None:
    clock = FakeClock()

    async def call(ctx: RunContext) -> str:
        return "pending"

    policy = retry(clock, attempts=2, retry_if_result=lambda r: r == "pending")
    task, events = await run_with_events(policy, clock, call)
    assert task.result() == "pending"
    assert decisions(events) == [
        RetryScheduled(policy_name="vendor", attempt=1, at=0.0, delay=1.0, error=None),
        RetriesExhausted(policy_name="vendor", attempt=2, at=1.0, error=None),
    ]


async def test_event_when_the_budget_denies() -> None:
    clock = FakeClock()
    error = ConnectionError("a")

    async def call(ctx: RunContext) -> str:
        raise error

    budget = RetryBudget(ratio=0.0, min_retries_per_second=0.0)
    task, events = await run_with_events(retry(clock, budget=budget), clock, call)
    with pytest.raises(ConnectionError):
        task.result()
    assert decisions(events) == [
        RetryDenied(policy_name="vendor", attempt=1, at=0.0, reason="budget", error=error)
    ]


async def test_event_when_the_deadline_denies() -> None:
    clock = FakeClock()
    error = ConnectionError("a")

    async def call(ctx: RunContext) -> str:
        raise error

    async def scenario() -> tuple["asyncio.Task[Any]", list[Event]]:
        async with deadline(0.5, clock=clock):
            return await run_with_events(retry(clock), clock, call)

    task, events = await scenario()
    with pytest.raises(ConnectionError):
        task.result()
    assert decisions(events) == [
        RetryDenied(policy_name="vendor", attempt=1, at=0.0, reason="deadline", error=error)
    ]


async def test_a_clock_other_than_the_pipeline_clock_is_rejected() -> None:
    async def call(ctx: RunContext) -> str:
        return "ok"

    with pytest.raises(ClockMismatch):
        await Retry(clock=FakeClock()).apply(call, RunContext(clock=FakeClock()))


async def test_without_a_clock_it_uses_the_pipeline_clock() -> None:
    clock = FakeClock()
    call = Flaky(clock, ConnectionError("a"))
    policy = Retry(backoff=Constant(2.0), budget=None)
    task = await drive(clock, policy.apply(lambda ctx: call(), RunContext(clock=clock)))
    assert task.result() == "ok"
    assert call.calls == [0.0, 2.0]


async def test_a_deadline_denial_does_not_spend_budget() -> None:
    clock = FakeClock()
    budget = RetryBudget(ratio=0.0, min_retries_per_second=0.1, window=10.0)  # one retry
    call = Flaky(clock, ConnectionError("a"))

    async def scenario() -> str:
        async with deadline(0.5, clock=clock):
            return await retry(clock, budget=budget).run(call)

    await drive(clock, scenario())
    assert budget.try_withdraw(now=clock.monotonic())
