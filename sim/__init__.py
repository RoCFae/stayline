"""A fault-injecting simulator that measures stayline's policies against naive baselines.

Every scenario runs on a :class:`~stayline.core.FakeClock`, in virtual time: once with a naive
"before" arm and once with each stayline "after" arm, under the same seeded load and faults.
Same seed, same results, byte for byte.

Run it with ``uv run python -m sim`` (see ``python -m sim --help``). The simulator uses only
the standard library and ``stayline``.
"""

from sim.recorder import Recorder, Summary
from sim.result import ArmResult, ScenarioResult, to_json
from sim.runner import run_scenario
from sim.scenario import Arm, Context, Scenario
from sim.seeds import derive_seed, stream

__all__ = [
    "Arm",
    "ArmResult",
    "Context",
    "Recorder",
    "Scenario",
    "ScenarioResult",
    "Summary",
    "derive_seed",
    "run_scenario",
    "stream",
    "to_json",
]
