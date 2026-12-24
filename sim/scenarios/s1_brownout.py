"""S1: a partially degraded vendor. Half its calls are 10x slower for 60 seconds.

It models a vendor with one slow replica out of two, so a retry often lands on the healthy one.
If every call were 10x slower, retrying could not help, and only the timeout's benefit (failing
sooner) would show.

A retry budget protects a struggling vendor from extra load, and that has a price here. Half the
calls time out, so a request needs about one retry on average, and the default budget (retries
for 10% of calls) refuses most of them. With it, callers wait less than in the naive arm, but
fewer succeed. The tuned arm allows up to one retry per call. That rescues most requests, at the
cost of nearly twice the load on the vendor, so it suits only a vendor with capacity to spare.
"""

from collections.abc import Callable, Mapping

from sim.faults import Brownout
from sim.scenario import Arm, Context, Scenario
from sim.traffic import Call, serve_through_brownout
from sim.vendor import FakeVendor, Latency
from stayline import Policy
from stayline.retry import Exponential, Retry, RetryBudget
from stayline.timeout import Timeout

__all__ = ["DEFAULT_BUDGET", "S1", "TUNED_BUDGET"]


DEFAULT_BUDGET = "after (default budget)"
"""The arm that uses stayline's default retry budget."""

TUNED_BUDGET = "after (ratio 1.0, tuned for this failure)"
"""The arm whose retry budget was chosen for this failure. It is not the default."""

BROWNOUT = Brownout(start=30, duration=60, factor=10, affected_fraction=0.5)


async def _measure(context: Context, wrap: Callable[[Call], Call]) -> Mapping[str, float]:
    vendor = FakeVendor(context, "main", latency=Latency(median=0.5, p99=0.7), faults=[BROWNOUT])
    return await serve_through_brownout(
        context, vendor, wrap, brownout=BROWNOUT, rate=20, duration=120, patience=5
    )


async def _naive(context: Context) -> Mapping[str, float]:
    return await _measure(context, lambda vendor: vendor)


async def _default_budget(context: Context) -> Mapping[str, float]:
    return await _with_policy(context, RetryBudget())


async def _tuned_budget(context: Context) -> Mapping[str, float]:
    return await _with_policy(context, RetryBudget(ratio=1.0))


async def _with_policy(context: Context, budget: RetryBudget) -> Mapping[str, float]:
    policy = Policy(
        timeout=Timeout(0.8),  # just above the healthy p99
        retry=Retry(
            attempts=6, backoff=Exponential(0.05, rng=context.rng("backoff")), budget=budget
        ),
        listener=context.recorder.listener,
        clock=context.clock,
    )
    return await _measure(context, lambda vendor: lambda: policy.run(vendor))


S1 = Scenario(
    id="S1",
    title="Brownout: half the calls 10x slower for 60 s",
    compares="naive vs timeout and retry",
    key_metrics=("success_rate", "p50", "p90", "p99", "amplification"),
    arms=(
        Arm("before", "no per-attempt timeout; the caller gives up after 5 s", _naive),
        Arm(DEFAULT_BUDGET, "0.8 s timeout, retries, the default 10% budget", _default_budget),
        Arm(TUNED_BUDGET, "the same with a budget of one retry per call", _tuned_budget),
    ),
)
