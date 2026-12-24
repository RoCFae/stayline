"""Scenario results, and their JSON form: rounded and sorted, for byte-identical runs."""

import json
import math
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field

from sim.recorder import Summary

__all__ = ["DECIMALS", "ArmResult", "ScenarioResult", "rounded", "to_json"]

DECIMALS = 6
"""Every float is rounded to this many decimals before it is written. Functions such as ``exp``
and ``log`` may differ in the last digit between machines; rounding keeps results comparable."""


@dataclass(frozen=True)
class ArmResult:
    """What one arm measured.

    Attributes:
        name: The arm's name.
        label: What the arm does.
        metrics: The arm's headline metrics, computed by the scenario.
        counters: Every counter's total.
        observations: The distribution of every observed quantity.
        series: Per-second time series (see :meth:`sim.recorder.Recorder.series`).
    """

    name: str
    label: str
    metrics: Mapping[str, float]
    counters: Mapping[str, int] = field(default_factory=dict)
    observations: Mapping[str, Summary] = field(default_factory=dict)
    series: Mapping[str, object] = field(default_factory=dict)


@dataclass(frozen=True)
class ScenarioResult:
    """What a scenario measured, arm by arm.

    Attributes:
        id: The scenario's ID.
        title: What happens in it.
        compares: What the arms are.
        seed: The master seed of the run.
        key_metrics: The metrics that make the point.
        arms: Each arm's result, "before" first.
    """

    id: str
    title: str
    compares: str
    seed: int
    key_metrics: tuple[str, ...]
    arms: tuple[ArmResult, ...]

    def arm(self, name: str) -> ArmResult:
        """Return the arm called ``name``.

        Raises:
            KeyError: If there is no such arm.
        """
        for arm in self.arms:
            if arm.name == name:
                return arm
        raise KeyError(name)


def rounded(value: object) -> object:
    """Round every float in ``value``, recursively, to :data:`DECIMALS` decimals.

    Example:
        >>> rounded({"a": [0.1 + 0.2, -0.0, 3]})
        {'a': [0.3, 0.0, 3]}

    Raises:
        ValueError: For a NaN or an infinity, which JSON cannot hold.
    """
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"cannot write {value!r} as JSON")
        return round(value, DECIMALS) + 0.0  # + 0.0 turns -0.0 into 0.0
    if isinstance(value, Mapping):
        return {str(key): rounded(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [rounded(item) for item in value]
    return value


def to_json(result: ScenarioResult) -> str:
    """Return ``result`` as JSON with sorted keys and rounded floats."""
    data = {
        "id": result.id,
        "title": result.title,
        "compares": result.compares,
        "seed": result.seed,
        "key_metrics": list(result.key_metrics),
        "arms": {
            arm.name: {
                "label": arm.label,
                "metrics": dict(arm.metrics),
                "counters": dict(arm.counters),
                "observations": {name: asdict(s) for name, s in arm.observations.items()},
                "series": dict(arm.series),
            }
            for arm in result.arms
        },
        "arm_order": [arm.name for arm in result.arms],
    }
    return json.dumps(rounded(data), sort_keys=True, indent=2, allow_nan=False) + "\n"
