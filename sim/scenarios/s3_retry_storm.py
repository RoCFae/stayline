"""S3: a vendor loses most of its capacity, and its callers' retries multiply the load on it.

Every call becomes 10x slower for 60 seconds, so the vendor can finish only a tenth of its usual
throughput and turns the rest away. Naive callers retry at once, sending the most traffic when
the vendor can take the least.

The naive retries add load and help no one: both arms answer the same share of requests. What a
budget saves is load on the vendor, not requests.
"""

from collections.abc import Callable, Mapping

from sim.faults import Brownout
from sim.scenario import Arm, Context, Scenario
from sim.traffic import Call, serve_through_brownout
from sim.vendor import FakeVendor, Latency
from stayline import Policy
from stayline.retry import Exponential, Retry, RetryBudget

__all__ = ["S3"]

ATTEMPTS = 4
"""Attempts per request in both arms: the first, and up to 3 retries."""

BROWNOUT = Brownout(start=30, duration=60, factor=10)


async def _naive(context: Context) -> Mapping[str, float]:
    def with_retries(vendor: Call) -> Call:
        async def call() -> str:
            for _ in range(ATTEMPTS - 1):
                try:
                    return await vendor()
                except ConnectionError:
                    pass  # try again at once
            return await vendor()

        return call

    return await _measure(context, with_retries)


async def _budgeted(context: Context) -> Mapping[str, float]:
    policy = Policy(
        retry=Retry(
            attempts=ATTEMPTS,
            backoff=Exponential(0.2, rng=context.rng("backoff")),
            budget=RetryBudget(),
        ),
        listener=context.recorder.listener,
        clock=context.clock,
    )
    return await _measure(context, lambda vendor: lambda: policy.run(vendor))


async def _measure(context: Context, wrap: Callable[[Call], Call]) -> Mapping[str, float]:
    vendor = FakeVendor(
        context,
        "main",
        latency=Latency(median=0.2, p99=0.5),
        faults=[BROWNOUT],
        max_concurrent=25,
    )
    metrics = await serve_through_brownout(
        context, vendor, wrap, brownout=BROWNOUT, rate=40, duration=120, patience=5
    )
    return {**metrics, "turned_away": context.recorder.total("vendor.main.overloaded")}


S3 = Scenario(
    id="S3",
    title="Retry storm: the vendor loses 90% of its capacity for 60 s",
    compares="naive retries vs a retry budget",
    key_metrics=("amplification", "turned_away", "success_rate", "p99"),
    arms=(
        Arm("before", "3 immediate retries, no jitter, no budget", _naive),
        Arm("after", "3 retries with jittered backoff and the default 10% budget", _budgeted),
    ),
)
