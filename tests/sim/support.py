"""Shared by the scenario tests: each scenario's seed 1 result, computed once per run."""

from functools import cache

from sim.cli import DEFAULT_SEED
from sim.result import ScenarioResult
from sim.runner import run_scenario
from sim.scenarios import SCENARIOS


@cache
def result(scenario_id: str) -> ScenarioResult:
    """Run the scenario with the default seed, or return what the first run gave."""
    return run_scenario(SCENARIOS[scenario_id], seed=DEFAULT_SEED)
