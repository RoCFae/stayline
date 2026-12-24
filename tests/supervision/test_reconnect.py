"""The reconnect policy on the fake clock: attempts, give_up_after and the caller's deadline."""

import asyncio
import pickle
from collections.abc import Callable, Coroutine
from typing import Any

import pytest

from stayline.core import DeadlineExceeded, FakeClock, ReconnectFailed, deadline
from stayline.retry import Constant, Exponential
from stayline.supervision import ReconnectPolicy
from stayline.telemetry import Event, RetriesExhausted, RetryDenied, RetryScheduled


class Endpoint:
    """A connect function that fails a set number of times, optionally hanging instead."""

    def __init__(
        self,
        clock: FakeClock,
        failures: int = 0,
        error: Exception | None = None,
        hang: bool = False,
    ) -> None:
        self.clock = clock
        self.failures = failures
        self.error = error or ConnectionRefusedError("endpoint not ready")
        self.hang = hang
        self.calls: list[float] = []

    async def __call__(self) -> str:
        self.calls.append(self.clock.monotonic())
        if self.hang:
            await self.clock.sleep(3600)
        if len(self.calls) <= self.failures:
            raise self.error
        return "connected"


def policy(clock: FakeClock, **kwargs: Any) -> tuple[ReconnectPolicy, list[Event]]:
    events: list[Event] = []
    kwargs.setdefault("backoff", Exponential(0.3, jitter="none"))
    return ReconnectPolicy(clock=clock, listener=events.append, **kwargs), events


async def drive(
    clock: FakeClock, call: Callable[[], Coroutine[Any, Any, str]]
) -> "asyncio.Task[str]":
    task = asyncio.create_task(call())
    await clock.run_until_idle()
    return task


# --- reconnecting -----------------------------------------------------------------------------


async def test_a_first_attempt_that_succeeds_needs_no_retry() -> None:
    clock = FakeClock()
    endpoint = Endpoint(clock)
    reconnect, events = policy(clock)
    assert await reconnect.run(endpoint) == "connected"
    assert not any(isinstance(event, RetryScheduled) for event in events)


async def test_failed_attempts_are_retried_with_backoff() -> None:
    clock = FakeClock()
    endpoint = Endpoint(clock, failures=2)
    reconnect, events = policy(clock, name="model-reconnect")
    task = await drive(clock, lambda: reconnect.run(endpoint))
    assert await task == "connected"
    assert endpoint.calls == pytest.approx([0.0, 0.3, 0.9])
    scheduled = [event for event in events if isinstance(event, RetryScheduled)]
    assert [event.delay for event in scheduled] == [0.3, 0.6]
    assert all(event.policy_name == "model-reconnect" for event in events)


@pytest.mark.parametrize(
    "error", [ConnectionResetError("reset"), TimeoutError("connect timed out"), OSError("dns")]
)
async def test_every_os_error_is_retried_by_default(error: Exception) -> None:
    clock = FakeClock()
    endpoint = Endpoint(clock, failures=1, error=error)
    reconnect, _ = policy(clock)
    task = await drive(clock, lambda: reconnect.run(endpoint))
    assert await task == "connected"


async def test_an_error_that_is_not_a_connection_problem_propagates_at_once() -> None:
    clock = FakeClock()
    endpoint = Endpoint(clock, failures=5, error=ValueError("bad credentials"))
    reconnect, _ = policy(clock)
    with pytest.raises(ValueError, match="bad credentials"):
        await reconnect.run(endpoint)
    assert len(endpoint.calls) == 1


async def test_retry_on_can_be_narrowed() -> None:
    clock = FakeClock()
    endpoint = Endpoint(clock, failures=1, error=OSError("dns"))
    reconnect, _ = policy(clock, retry_on=ConnectionError)
    with pytest.raises(OSError, match="dns"):
        await reconnect.run(endpoint)


# --- giving up --------------------------------------------------------------------------------


async def test_running_out_of_attempts_raises_reconnect_failed() -> None:
    clock = FakeClock()
    endpoint = Endpoint(clock, failures=10)
    reconnect, events = policy(clock, max_attempts=3)
    task = await drive(clock, lambda: reconnect.run(endpoint))
    with pytest.raises(ReconnectFailed, match="after 3 attempt") as caught:
        await task
    assert caught.value.attempts == 3
    assert isinstance(caught.value.last_error, ConnectionRefusedError)
    assert caught.value.__cause__ is caught.value.last_error
    assert isinstance(events[-1], RetriesExhausted)


async def test_give_up_after_stops_before_a_wait_that_would_overrun_it() -> None:
    clock = FakeClock()
    endpoint = Endpoint(clock, failures=10)
    reconnect, events = policy(clock, max_attempts=10, backoff=Constant(0.6), give_up_after=1.0)
    task = await drive(clock, lambda: reconnect.run(endpoint))
    with pytest.raises(ReconnectFailed, match="give_up_after") as caught:
        await task
    assert endpoint.calls == [0.0, 0.6]  # a third attempt would start after the limit
    assert caught.value.attempts == 2
    assert isinstance(caught.value.last_error, ConnectionRefusedError)
    assert isinstance(caught.value.__cause__, DeadlineExceeded)  # the deadline is the cause
    denied = [event for event in events if isinstance(event, RetryDenied)]
    assert [event.reason for event in denied] == ["deadline"]


async def test_give_up_after_cuts_off_an_attempt_that_hangs() -> None:
    clock = FakeClock()
    endpoint = Endpoint(clock, hang=True)
    reconnect, _ = policy(clock, give_up_after=5.0)
    task = await drive(clock, lambda: reconnect.run(endpoint))
    with pytest.raises(ReconnectFailed, match="give_up_after") as caught:
        await task
    assert clock.monotonic() == 5.0
    assert caught.value.attempts == 1
    assert isinstance(caught.value.__cause__, DeadlineExceeded)
    assert clock.pending_sleepers == 0


async def test_without_give_up_after_only_attempts_limit_it() -> None:
    clock = FakeClock()
    endpoint = Endpoint(clock, failures=10)
    reconnect, _ = policy(clock, max_attempts=4, give_up_after=None)
    task = await drive(clock, lambda: reconnect.run(endpoint))
    with pytest.raises(ReconnectFailed):
        await task
    assert len(endpoint.calls) == 4


# --- the caller's deadline ----------------------------------------------------------------------


async def test_a_shorter_caller_deadline_propagates_as_deadline_exceeded() -> None:
    clock = FakeClock()
    endpoint = Endpoint(clock, failures=10)
    reconnect, _ = policy(clock, max_attempts=10, backoff=Constant(0.6), give_up_after=20.0)

    async def call() -> str:
        async with deadline(1.0, clock=clock):
            return await reconnect.run(endpoint)

    task = await drive(clock, call)
    with pytest.raises(DeadlineExceeded) as caught:
        await task
    assert isinstance(caught.value.__cause__, ConnectionRefusedError)


async def test_a_shorter_caller_deadline_cuts_off_a_hanging_attempt() -> None:
    clock = FakeClock()
    endpoint = Endpoint(clock, hang=True)
    reconnect, _ = policy(clock, give_up_after=20.0)

    async def call() -> str:
        async with deadline(2.0, clock=clock):
            return await reconnect.run(endpoint)

    task = await drive(clock, call)
    with pytest.raises(DeadlineExceeded):
        await task
    assert clock.monotonic() == 2.0


async def test_a_longer_caller_deadline_leaves_give_up_after_in_charge() -> None:
    clock = FakeClock()
    endpoint = Endpoint(clock, hang=True)
    reconnect, _ = policy(clock, give_up_after=3.0)

    async def call() -> str:
        async with deadline(60.0, clock=clock):
            return await reconnect.run(endpoint)

    task = await drive(clock, call)
    with pytest.raises(ReconnectFailed):
        await task
    assert clock.monotonic() == 3.0


async def test_the_caller_deadline_without_give_up_after() -> None:
    clock = FakeClock()
    endpoint = Endpoint(clock, failures=10)
    reconnect, _ = policy(clock, max_attempts=10, backoff=Constant(0.6), give_up_after=None)

    async def call() -> str:
        async with deadline(1.0, clock=clock):
            return await reconnect.run(endpoint)

    task = await drive(clock, call)
    with pytest.raises(DeadlineExceeded):
        await task


async def test_the_clock_defaults_to_the_caller_deadline_s_clock() -> None:
    clock = FakeClock()
    endpoint = Endpoint(clock, failures=1)
    reconnect = ReconnectPolicy(backoff=Exponential(0.3, jitter="none"))  # no clock given

    async def call() -> str:
        async with deadline(10.0, clock=clock):
            return await reconnect.run(endpoint)

    task = await drive(clock, call)
    assert await task == "connected"
    assert endpoint.calls == [0.0, 0.3]


# --- cancellation, sharing and settings ---------------------------------------------------------


async def test_a_cancellation_from_outside_propagates() -> None:
    clock = FakeClock()
    endpoint = Endpoint(clock, failures=10)
    reconnect, _ = policy(clock)
    task = asyncio.create_task(reconnect.run(endpoint))
    await clock.advance(0.1)  # waiting for the first retry
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert clock.pending_sleepers == 0


async def test_one_policy_can_reconnect_several_legs_at_once() -> None:
    clock = FakeClock()
    model = Endpoint(clock, failures=2)
    tts = Endpoint(clock, failures=10)
    reconnect, _ = policy(clock, max_attempts=3)
    first = asyncio.create_task(reconnect.run(model))
    second = asyncio.create_task(reconnect.run(tts))
    await clock.run_until_idle()
    assert await first == "connected"
    with pytest.raises(ReconnectFailed) as caught:
        await second
    assert caught.value.attempts == 3  # each run counts its own attempts


def test_defaults() -> None:
    reconnect = ReconnectPolicy()
    assert (reconnect.max_attempts, reconnect.give_up_after) == (3, 20.0)
    assert repr(reconnect.backoff) == repr(Exponential(0.3))
    assert reconnect.retry_on is OSError


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"max_attempts": 0}, "max_attempts"),
        ({"give_up_after": 0}, "give_up_after"),
        ({"give_up_after": float("inf")}, "give_up_after"),
        ({"give_up_after": float("nan")}, "give_up_after"),
    ],
)
def test_rejects_bad_settings(kwargs: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        ReconnectPolicy(**kwargs)


def test_reconnect_failed_keeps_its_details_and_pickles() -> None:
    error = ReconnectFailed("gave up", attempts=3, last_error=ConnectionResetError("reset"))
    restored = pickle.loads(pickle.dumps(error))
    assert str(restored) == "gave up"
    assert restored.attempts == 3
    assert isinstance(restored.last_error, ConnectionResetError)
