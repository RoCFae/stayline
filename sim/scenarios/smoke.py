"""A trivial scenario that exercises the simulator itself, not a failure worth showing."""

from collections.abc import Mapping

from sim.load import open_loop
from sim.scenario import Arm, Context, Scenario

__all__ = ["SMOKE"]


async def _flaky(context: Context) -> Mapping[str, float]:
    return await _serve(context, failure_rate=0.5)


async def _steady(context: Context) -> Mapping[str, float]:
    return await _serve(context, failure_rate=0.0)


async def _serve(context: Context, *, failure_rate: float) -> Mapping[str, float]:
    outcomes = context.rng("outcomes")
    latencies = context.rng("latencies")
    recorder = context.recorder

    async def handle(i: int) -> None:
        latency = latencies.uniform(0.05, 0.15)
        await context.clock.sleep(latency)
        recorder.observe("latency", latency)
        recorder.count("ok" if outcomes.random() >= failure_rate else "failed")

    requests = await open_loop(
        context.clock, context.rng("arrivals"), rate=10, duration=10, handle=handle
    )
    return {"requests": requests, "success_rate": recorder.total("ok") / requests}


SMOKE = Scenario(
    id="smoke",
    title="Smoke test of the simulator",
    compares="flaky vs steady",
    key_metrics=("success_rate",),
    arms=(Arm("before", "fails half the requests", _flaky), Arm("after", "never fails", _steady)),
    default=False,
)
