import asyncio
import pickle
from typing import Any

import pytest

from stayline import Policy
from stayline.breaker import CircuitBreaker
from stayline.core import (
    BulkheadFull,
    ClockMismatch,
    DeadlineExceeded,
    FakeClock,
    FallbackExhausted,
    NotAwaitable,
    OperationTimeout,
    deadline,
)
from stayline.fallback import DEFAULT_FALL_THROUGH, FallbackChain, Target
from stayline.telemetry import Event, TargetFailed, TargetSkipped, TargetSucceeded
from stayline.timeout import Timeout


class Vendor:
    """A fake dependency that raises the given error (if any) and records its calls."""

    def __init__(self, name: str, error: BaseException | None = None) -> None:
        self.name = name
        self.error = error
        self.calls: list[tuple[Any, ...]] = []

    async def __call__(self, payload: str) -> str:
        self.calls.append((payload,))
        if self.error is not None:
            raise self.error
        return f"{self.name} handled {payload}"


async def tripped_policy(clock: FakeClock) -> Policy:
    policy = Policy(breaker=CircuitBreaker(min_calls=1, open_for=60), clock=clock)
    with pytest.raises(ConnectionError):
        await policy.run(Vendor("x", ConnectionError("down")), "warm-up")
    assert not policy.is_available()
    return policy


# --- construction ------------------------------------------------------------------


def test_rejects_an_empty_chain() -> None:
    with pytest.raises(ValueError, match="at least one"):
        FallbackChain([])


def test_rejects_duplicate_names() -> None:
    with pytest.raises(ValueError, match="unique"):
        FallbackChain([Target("a", Vendor("a")), Target("a", Vendor("b"))])


def test_accepts_tuples() -> None:
    policy = Policy()
    chain = FallbackChain([("a", Vendor("a"), policy), ("b", Vendor("b"), None)])
    assert [t.name for t in chain.targets] == ["a", "b"]
    assert chain.targets[0].policy is policy


# --- trying targets in order ---------------------------------------------------------


async def test_the_first_healthy_target_answers() -> None:
    a, b = Vendor("a"), Vendor("b")
    chain = FallbackChain([Target("a", a), Target("b", b)])
    assert await chain.run("order-1") == "a handled order-1"
    assert b.calls == []


async def test_a_transient_failure_falls_through_with_the_same_arguments() -> None:
    a, b = Vendor("a", ConnectionError("down")), Vendor("b")
    chain = FallbackChain([Target("a", a), Target("b", b)])
    assert await chain.run("order-1") == "b handled order-1"
    assert a.calls == b.calls == [("order-1",)]


@pytest.mark.parametrize(
    "error",
    [ConnectionError("down"), OperationTimeout("slow"), BulkheadFull("full"), TimeoutError()],
    ids=["connection", "operation-timeout", "bulkhead-full", "timeout"],
)
async def test_default_fall_through_errors(error: Exception) -> None:
    chain = FallbackChain([Target("a", Vendor("a", error)), Target("b", Vendor("b"))])
    assert await chain.run("x") == "b handled x"


async def test_other_errors_raise_at_once() -> None:
    b = Vendor("b")
    chain = FallbackChain([Target("a", Vendor("a", ValueError("invalid payload"))), Target("b", b)])
    with pytest.raises(ValueError, match="invalid payload"):
        await chain.run("x")
    assert b.calls == []


async def test_deadline_exceeded_stops_the_chain() -> None:
    b = Vendor("b")
    chain = FallbackChain(
        [Target("a", Vendor("a", DeadlineExceeded("budget"))), Target("b", b)],
        fall_through_on=lambda e: True,
    )
    with pytest.raises(DeadlineExceeded):
        await chain.run("x")
    assert b.calls == []


async def test_an_exhausted_deadline_stops_before_the_next_target() -> None:
    clock = FakeClock()
    b = Vendor("b")

    async def slow_failure(payload: str) -> str:
        await clock.sleep(5)
        raise ConnectionError("down")

    chain = FallbackChain([Target("a", slow_failure), Target("b", b)], clock=clock)

    async def scenario() -> str:
        async with deadline(5, clock=clock):
            return await chain.run("x")

    task = asyncio.create_task(scenario())
    await clock.run_until_idle()
    with pytest.raises(DeadlineExceeded):
        task.result()
    assert b.calls == []


async def test_a_hanging_target_without_a_policy_is_cut_by_the_deadline() -> None:
    clock = FakeClock()
    b = Vendor("b")

    async def hangs(payload: str) -> str:
        await clock.sleep(3600)
        return "late"

    chain = FallbackChain([Target("a", hangs), Target("b", b)], clock=clock)

    async def scenario() -> str:
        async with deadline(10, clock=clock):
            return await chain.run("x")

    task = asyncio.create_task(scenario())
    await clock.run_until_idle()
    with pytest.raises(DeadlineExceeded):
        task.result()
    assert clock.monotonic() == 10.0
    assert b.calls == []
    assert clock.pending_sleepers == 0


async def test_without_a_deadline_a_target_without_a_policy_is_not_limited() -> None:
    clock = FakeClock()

    async def slow(payload: str) -> str:
        await clock.sleep(3600)
        return f"slow handled {payload}"

    chain = FallbackChain([Target("a", slow)], clock=clock)
    task = asyncio.create_task(chain.run("x"))
    await clock.run_until_idle()
    assert await task == "slow handled x"
    assert clock.monotonic() == 3600.0


async def test_a_deadline_on_another_clock_is_rejected() -> None:
    chain = FallbackChain([Target("a", Vendor("a"))], clock=FakeClock())
    async with deadline(10, clock=FakeClock()):
        with pytest.raises(ClockMismatch):
            await chain.run("x")


def test_the_default_fall_through_set_extends_by_tuple_concatenation() -> None:
    assert isinstance(DEFAULT_FALL_THROUGH, tuple)
    assert all(isinstance(t, type) and issubclass(t, BaseException) for t in DEFAULT_FALL_THROUGH)
    extended = DEFAULT_FALL_THROUGH + (KeyError,)  # noqa: RUF005 - the documented way to extend
    FallbackChain([Target("a", Vendor("a"))], fall_through_on=extended)


async def test_cancellation_propagates() -> None:
    b = Vendor("b")
    chain = FallbackChain(
        [Target("a", Vendor("a", asyncio.CancelledError())), Target("b", b)],
        fall_through_on=lambda e: True,
    )
    with pytest.raises(asyncio.CancelledError):
        await chain.run("x")
    assert b.calls == []


async def test_a_sync_target_is_a_programming_error() -> None:
    def blocking(payload: str) -> str:
        return payload

    chain = FallbackChain(
        [Target("a", blocking), Target("b", Vendor("b"))],  # type: ignore[arg-type]
        fall_through_on=lambda e: True,
    )
    with pytest.raises(NotAwaitable):
        await chain.run("x")


async def test_custom_fall_through_on() -> None:
    chain = FallbackChain(
        [Target("a", Vendor("a", KeyError("missing"))), Target("b", Vendor("b"))],
        fall_through_on=KeyError,
    )
    assert await chain.run("x") == "b handled x"


# --- policies and skipping -------------------------------------------------------------


async def test_each_target_runs_through_its_own_policy() -> None:
    clock = FakeClock()

    async def hangs(payload: str) -> str:
        await clock.sleep(60)
        return "late"

    chain = FallbackChain(
        [Target("a", hangs, Policy(timeout=Timeout(2), clock=clock)), Target("b", Vendor("b"))],
        clock=clock,
    )
    task = asyncio.create_task(chain.run("x"))
    await clock.run_until_idle()
    assert await task == "b handled x"
    assert clock.monotonic() == 2.0


async def test_a_target_with_an_open_breaker_is_skipped() -> None:
    clock = FakeClock()
    a = Vendor("a")
    chain = FallbackChain(
        [Target("a", a, await tripped_policy(clock)), Target("b", Vendor("b"))], clock=clock
    )
    assert await chain.run("x") == "b handled x"
    assert a.calls == []


# --- exhaustion ---------------------------------------------------------------------


async def test_exhaustion_reports_errors_and_skipped_targets() -> None:
    clock = FakeClock()
    down_a, down_c = ConnectionError("a down"), OperationTimeout("c slow")
    chain = FallbackChain(
        [
            Target("a", Vendor("a", down_a)),
            Target("b", Vendor("b"), await tripped_policy(clock)),
            Target("c", Vendor("c", down_c)),
        ],
        clock=clock,
    )
    with pytest.raises(FallbackExhausted) as info:
        await chain.run("x")

    error = info.value
    assert error.errors == {"a": down_a, "c": down_c}
    assert error.skipped == ("b",)
    assert "a: ConnectionError" in str(error)
    assert "b: skipped" in str(error)


def test_fallback_exhausted_survives_pickling() -> None:
    error = FallbackExhausted("all failed", errors={"a": ConnectionError("down")}, skipped=("b",))
    restored = pickle.loads(pickle.dumps(error))
    assert type(restored) is FallbackExhausted
    assert str(restored) == "all failed"
    assert restored.skipped == ("b",)
    assert type(restored.errors["a"]) is ConnectionError


# --- events --------------------------------------------------------------------------


async def test_events_describe_each_target() -> None:
    clock = FakeClock()
    events: list[Event] = []
    down = ConnectionError("down")
    chain = FallbackChain(
        [
            Target("a", Vendor("a", down)),
            Target("b", Vendor("b"), await tripped_policy(clock)),
            Target("c", Vendor("c")),
        ],
        name="payments",
        listener=events.append,
        clock=clock,
    )
    await chain.run("x")
    assert events == [
        TargetFailed(policy_name="payments", attempt=0, at=0.0, target="a", error=down),
        TargetSkipped(policy_name="payments", attempt=0, at=0.0, target="b"),
        TargetSucceeded(policy_name="payments", attempt=0, at=0.0, target="c"),
    ]
