"""Run a scenario's arms, each on its own fake clock, and collect the results."""

import asyncio

from sim.recorder import Recorder
from sim.result import ArmResult, ScenarioResult
from sim.scenario import Arm, Context, Scenario
from stayline.core.clock import FakeClock

__all__ = ["MAX_WAKEUPS", "ArmStalled", "run_scenario"]

MAX_WAKEUPS = 10_000_000
"""How many clock wake-ups one arm may take before the run counts as stuck in a loop."""


class ArmStalled(RuntimeError):
    """An arm stopped making progress while waiting on something other than its clock."""


def run_scenario(scenario: Scenario, *, seed: int) -> ScenarioResult:
    """Run every arm of ``scenario`` with ``seed`` and return what they measured.

    Each arm gets a fresh :class:`FakeClock` starting at 0, its own recorder, and the same
    random streams as the other arms.
    """
    arms = tuple(asyncio.run(_run_arm(scenario, arm, seed)) for arm in scenario.arms)
    return ScenarioResult(
        id=scenario.id,
        title=scenario.title,
        compares=scenario.compares,
        seed=seed,
        key_metrics=scenario.key_metrics,
        arms=arms,
    )


async def _run_arm(scenario: Scenario, arm: Arm, seed: int) -> ArmResult:
    clock = FakeClock()
    recorder = Recorder(clock)
    context = Context(scenario_id=scenario.id, seed=seed, clock=clock, recorder=recorder)
    task = asyncio.create_task(arm.run(context))
    await clock.run_until_idle(max_steps=MAX_WAKEUPS)
    for _ in range(100):  # let the task finish work that needs no clock
        if task.done():
            break
        await asyncio.sleep(0)
    if not task.done():
        task.cancel()
        raise ArmStalled(
            f"{scenario.id} arm {arm.name!r} is waiting on something other than its clock, "
            "with no clock wake-up left to unblock it"
        )
    metrics = task.result()
    return ArmResult(
        name=arm.name,
        label=arm.label,
        metrics=dict(metrics),
        counters=recorder.counters(),
        observations=recorder.summaries(),
        series=recorder.series(),
    )
