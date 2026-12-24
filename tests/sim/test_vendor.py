"""The fake vendor and its fault schedule, on the fake clock."""

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

from sim.faults import Brownout, Outage, flapping
from sim.recorder import Recorder, percentile
from sim.scenario import Context
from sim.seeds import stream
from sim.vendor import FakeVendor, Latency, VendorError, VendorOverloaded
from stayline.core import FakeClock, OperationTimeout
from stayline.retry import Constant, Retry
from stayline.timeout import Timeout

STEADY = Latency(median=0.1, p99=0.1)
SPREAD = Latency(median=0.1, p99=0.4)


def context(seed: int = 1) -> Context:
    clock = FakeClock()
    return Context(scenario_id="T", seed=seed, clock=clock, recorder=Recorder(clock))


async def drive(ctx: Context, call: Callable[[], Awaitable[Any]]) -> Any:
    """Await ``call()`` while virtual time runs as far as it needs."""

    async def run() -> Any:
        return await call()

    task = asyncio.create_task(run())
    await ctx.clock.run_until_idle()
    assert task.done()
    return task.result()


async def timed(ctx: Context, vendor: FakeVendor) -> float:
    """How long one successful call takes."""
    started = ctx.clock.monotonic()
    assert await drive(ctx, vendor.call) == vendor.name
    return ctx.clock.monotonic() - started


# --- latency and errors ---------------------------------------------------------------------


def test_latencies_match_the_median_and_p99() -> None:
    rng = stream(1, "latency")
    values = [SPREAD.sample(rng) for _ in range(20_000)]
    assert percentile(values, 0.5) == pytest.approx(0.1, rel=0.05)
    assert percentile(values, 0.99) == pytest.approx(0.4, rel=0.1)


def test_equal_median_and_p99_give_a_constant_latency() -> None:
    assert STEADY.sample(stream(1, "x")) == pytest.approx(0.1)


@pytest.mark.parametrize(("median", "p99"), [(0, 1), (2, 1), (1, float("inf"))])
def test_bad_latencies_are_rejected(median: float, p99: float) -> None:
    with pytest.raises(ValueError, match="0 < median <= p99"):
        Latency(median, p99)


async def test_a_healthy_call_takes_its_latency_and_names_the_vendor() -> None:
    ctx = context()
    assert await timed(ctx, FakeVendor(ctx, "main", latency=STEADY)) == pytest.approx(0.1)
    assert ctx.recorder.counters() == {"vendor.main.calls": 1, "vendor.main.ok": 1}


async def test_the_error_rate_fails_that_share_of_calls_after_their_latency() -> None:
    ctx = context()
    vendor = FakeVendor(ctx, "main", latency=STEADY, error_rate=0.2)

    async def many() -> None:
        results = await asyncio.gather(
            *(vendor.call() for _ in range(2000)), return_exceptions=True
        )
        assert all(r == "main" or type(r) is VendorError for r in results)

    await drive(ctx, many)
    assert ctx.clock.monotonic() == pytest.approx(0.1)
    assert ctx.recorder.total("vendor.main.error") == pytest.approx(400, abs=80)
    assert ctx.recorder.total("vendor.main.calls") == 2000


# --- brownouts ------------------------------------------------------------------------------


async def test_a_brownout_slows_calls_only_inside_its_window() -> None:
    ctx = context()
    brownout = Brownout(start=10, duration=5, factor=10)
    vendor = FakeVendor(ctx, "main", latency=STEADY, faults=[brownout])
    took = []
    for at in (9.5, 10, 14.5, 15.5):
        await ctx.clock.advance(at - ctx.clock.monotonic())
        took.append(await timed(ctx, vendor))
    assert took == pytest.approx([0.1, 1.0, 1.0, 0.1])


async def test_a_partial_brownout_hits_its_share_of_calls() -> None:
    ctx = context()
    brownout = Brownout(start=0, duration=60, factor=10, affected_fraction=0.5)
    vendor = FakeVendor(ctx, "main", latency=STEADY, faults=[brownout])
    durations: list[float] = []

    async def one() -> None:
        await vendor.call()
        durations.append(ctx.clock.monotonic())

    async def many() -> None:
        await asyncio.gather(*(one() for _ in range(2000)))

    await drive(ctx, many)
    slow = [d for d in durations if d == pytest.approx(1.0)]
    fast = [d for d in durations if d == pytest.approx(0.1)]
    assert len(slow) + len(fast) == 2000
    assert len(slow) == pytest.approx(1000, abs=120)


async def test_adding_a_fault_does_not_shift_the_other_random_numbers() -> None:
    async def latencies(faults: list[Brownout]) -> list[float]:
        ctx = context(seed=3)
        vendor = FakeVendor(ctx, "main", latency=SPREAD, error_rate=0.0, faults=faults)
        return [await timed(ctx, vendor) for _ in range(20)]

    healthy = await latencies([])
    browned = await latencies([Brownout(start=0, duration=1000, factor=10)])
    assert browned == pytest.approx([10 * value for value in healthy])


# --- outages --------------------------------------------------------------------------------


async def test_a_refusing_outage_fails_calls_at_once() -> None:
    ctx = context()
    vendor = FakeVendor(ctx, "main", latency=STEADY, faults=[Outage(start=0, duration=5)])
    with pytest.raises(ConnectionRefusedError):
        await vendor.call()
    assert ctx.clock.monotonic() == 0
    await ctx.clock.advance(5)
    assert await timed(ctx, vendor) == pytest.approx(0.1)  # back again
    assert ctx.recorder.total("vendor.main.refused") == 1


async def test_a_hanging_outage_ends_only_when_the_caller_gives_up() -> None:
    ctx = context()
    outage = Outage(start=0, duration=5, mode="hang")
    vendor = FakeVendor(ctx, "main", latency=STEADY, faults=[outage])
    call = asyncio.create_task(vendor.call())
    await ctx.clock.advance(1000)  # long after the outage ended
    assert not call.done()
    assert vendor.in_flight == 1
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    assert vendor.in_flight == 0
    assert ctx.recorder.counters() == {"vendor.main.abandoned": 1, "vendor.main.calls": 1}


def test_flapping_alternates_and_stops_at_its_duration() -> None:
    outages = flapping(start=10, duration=20, failing=5, healthy=3, mode="hang")
    assert [(o.start, o.duration, o.mode) for o in outages] == [
        (10, 5, "hang"),
        (18, 5, "hang"),
        (26, 4, "hang"),
    ]


def test_flapping_ignores_float_noise_in_the_number_of_cycles() -> None:
    # 0.8 / (0.1 + 0.7) is 1.0000000000000002, which is one cycle, not two.
    assert len(flapping(start=0, duration=0.8, failing=0.1, healthy=0.7)) == 1


# --- capacity -------------------------------------------------------------------------------


async def test_calls_past_the_capacity_are_turned_away_at_once() -> None:
    ctx = context()
    vendor = FakeVendor(ctx, "main", latency=STEADY, max_concurrent=2)
    busy = [asyncio.create_task(vendor.call()) for _ in range(2)]
    await ctx.clock.advance(0)
    with pytest.raises(VendorOverloaded):
        await vendor.call()
    assert ctx.clock.monotonic() == 0

    await ctx.clock.run_until_idle()
    assert [task.result() for task in busy] == ["main", "main"]
    assert await timed(ctx, vendor) == pytest.approx(0.1)  # there is room again


# --- with stayline's policies ---------------------------------------------------------------


async def test_a_timeout_cuts_a_hanging_call_and_frees_the_vendor() -> None:
    ctx = context()
    vendor = FakeVendor(
        ctx, "main", latency=STEADY, faults=[Outage(start=0, duration=5, mode="hang")]
    )
    with pytest.raises(OperationTimeout):
        await drive(ctx, lambda: Timeout(2, clock=ctx.clock).run(vendor.call))
    assert ctx.clock.monotonic() == 2
    assert vendor.in_flight == 0


async def test_the_vendor_s_failures_are_retried_by_default() -> None:
    ctx = context()
    vendor = FakeVendor(ctx, "main", latency=STEADY, faults=[Outage(start=0, duration=1)])
    retry = Retry(attempts=3, backoff=Constant(0.6), clock=ctx.clock)
    assert await drive(ctx, lambda: retry.run(vendor.call)) == "main"
    assert ctx.recorder.total("vendor.main.refused") == 2
    assert issubclass(VendorOverloaded, ConnectionError)


# --- configuration --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("build", "message"),
    [
        (lambda: Brownout(start=-1, duration=1), "start must be"),
        (lambda: Outage(start=0, duration=0), "duration must be"),
        (lambda: Brownout(start=0, duration=1, factor=0.5), "factor must be"),
        (lambda: Brownout(start=0, duration=1, affected_fraction=1.1), "affected_fraction must"),
        (lambda: Outage(start=0, duration=1, mode="slow"), "mode must be"),  # type: ignore[arg-type]
        (lambda: flapping(start=0, duration=9, failing=0, healthy=1), "failing must be"),
        (lambda: FakeVendor(context(), "v", latency=STEADY, error_rate=2), "error_rate must"),
        (lambda: FakeVendor(context(), "v", latency=STEADY, max_concurrent=0), "max_concurrent"),
    ],
)
def test_bad_settings_are_rejected(build: Callable[[], object], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        build()
