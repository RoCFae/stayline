"""What a scenario is: a named comparison of two or more arms under the same seeded conditions."""

import random
from collections.abc import Callable, Coroutine, Mapping
from dataclasses import dataclass
from typing import Any

from sim.recorder import Recorder
from sim.seeds import stream
from stayline.core.clock import FakeClock

__all__ = ["Arm", "ArmRun", "Context", "Scenario"]


@dataclass(frozen=True)
class Context:
    """What one arm of a scenario runs with.

    Attributes:
        scenario_id: The scenario's ID, such as ``"S1"``.
        seed: The master seed of the run.
        clock: The arm's own fake clock, starting at 0. Pass it to every policy and store.
        recorder: Collects the arm's numbers.
    """

    scenario_id: str
    seed: int
    clock: FakeClock
    recorder: Recorder

    def rng(self, name: str) -> random.Random:
        """Return the random stream ``name``.

        The stream depends on the seed, the scenario and ``name``, not on the arm, so every arm
        of a scenario sees the same arrivals and the same faults.
        """
        return stream(self.seed, self.scenario_id, name)


ArmRun = Callable[[Context], Coroutine[Any, Any, Mapping[str, float]]]
"""Runs one arm to completion on the context's clock and returns its headline metrics."""


@dataclass(frozen=True)
class Arm:
    """One side of a comparison.

    Attributes:
        name: Stable, such as ``"before"`` or ``"after"``; used as a JSON key. If one of several
            "after" arms is tuned for the failure, its name says so.
        label: What the arm does, for people, such as ``"retries without a budget"``.
        run: Runs the arm and returns its metrics.
    """

    name: str
    label: str
    run: ArmRun


@dataclass(frozen=True)
class Scenario:
    """A failure, and the arms compared under it.

    Attributes:
        id: Short and stable, such as ``"S1"``; names the JSON file.
        title: What happens, such as ``"Brownout (latency 10x for 60 s)"``.
        compares: What the arms are, such as ``"naive vs policy"``.
        key_metrics: The metrics that make the point, in the order to show them.
        arms: The arms, "before" first.
        default: Whether ``python -m sim`` without arguments runs it.
    """

    id: str
    title: str
    compares: str
    key_metrics: tuple[str, ...]
    arms: tuple[Arm, ...]
    default: bool = True
