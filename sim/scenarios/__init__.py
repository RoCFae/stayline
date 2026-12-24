"""The scenarios, by ID."""

from sim.scenario import Scenario
from sim.scenarios.s1_brownout import S1
from sim.scenarios.s2_outage import S2
from sim.scenarios.s3_retry_storm import S3
from sim.scenarios.s4_duplicate_webhooks import S4
from sim.scenarios.s5_worker_crash import S5
from sim.scenarios.s6_silent_stream import S6
from sim.scenarios.s7_half_open_model import S7
from sim.scenarios.s8_killed_worker import S8
from sim.scenarios.s9_reconcile import S9
from sim.scenarios.s10_flapping import S10
from sim.scenarios.smoke import SMOKE

__all__ = ["SCENARIOS", "find"]

SCENARIOS: dict[str, Scenario] = {
    scenario.id: scenario for scenario in (S1, S2, S3, S4, S5, S6, S7, S8, S9, S10, SMOKE)
}
"""Every scenario, by ID, in the order ``python -m sim`` runs them."""


def find(scenario_id: str) -> Scenario:
    """Return the scenario with this ID, ignoring case.

    Raises:
        KeyError: If there is none.
    """
    for key, scenario in SCENARIOS.items():
        if key.lower() == scenario_id.lower():
            return scenario
    raise KeyError(scenario_id)
