"""S2: the main vendor refuses every call for 60 seconds, and a second vendor could do the job."""

from collections.abc import Mapping

from sim.faults import Outage
from sim.scenario import Arm, Context, Scenario
from sim.traffic import serve
from sim.vendor import FakeVendor, Latency
from stayline import Policy
from stayline.breaker import CircuitBreaker
from stayline.fallback import FallbackChain, Target
from stayline.telemetry import BreakerStateChanged, Event
from stayline.timeout import Timeout

__all__ = ["OUTAGE", "S2"]

OUTAGE = Outage(start=30, duration=60)
"""When the main vendor is down."""


def _main(context: Context) -> FakeVendor:
    return FakeVendor(context, "main", latency=Latency(median=0.3, p99=0.8), faults=[OUTAGE])


async def _primary_only(context: Context) -> Mapping[str, float]:
    metrics = await serve(context, _main(context).call, rate=20, duration=120, patience=5)
    return {**metrics, "refused_calls": context.recorder.total("vendor.main.refused")}


async def _chain(context: Context) -> Mapping[str, float]:
    changes: list[BreakerStateChanged] = []

    def listener(event: Event) -> None:
        context.recorder.listener(event)
        if isinstance(event, BreakerStateChanged):
            changes.append(event)

    main = _main(context)
    second = FakeVendor(context, "second", latency=Latency(median=0.5, p99=1.2))
    chain = FallbackChain(
        [
            Target(
                "main",
                main.call,
                Policy(
                    timeout=Timeout(2),
                    breaker=CircuitBreaker(window=10, min_calls=20, open_for=10),
                    listener=listener,
                    clock=context.clock,
                ),
            ),
            Target("second", second.call, Policy(timeout=Timeout(2), clock=context.clock)),
        ],
        listener=listener,
        clock=context.clock,
    )
    metrics = await serve(context, chain.run, rate=20, duration=120, patience=5)
    opened = next(change.at for change in changes if change.new == "open")
    closed = max(change.at for change in changes if change.new == "closed")
    return {
        **metrics,
        "refused_calls": context.recorder.total("vendor.main.refused"),
        "failover_time": opened - OUTAGE.start,
        "return_time": closed - (OUTAGE.start + OUTAGE.duration),
    }


S2 = Scenario(
    id="S2",
    title="Hard outage of the main vendor for 60 s",
    compares="one vendor vs a fallback chain",
    key_metrics=("success_rate", "p99", "refused_calls", "failover_time", "return_time"),
    arms=(
        Arm("before", "the main vendor only", _primary_only),
        Arm("after", "a fallback chain, with a circuit breaker on the main vendor", _chain),
    ),
)
