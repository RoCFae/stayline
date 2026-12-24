"""The result tables in docs/simulator.md match what the simulator produces."""

import re
from collections.abc import Callable
from pathlib import Path

import pytest

from tests.sim.support import result

DOCUMENT = Path(__file__).resolve().parents[2] / "docs" / "simulator.md"

NOT_APPLICABLE = "\N{EN DASH}"


def percent(value: float) -> str:
    return f"{value:.1%}"


def seconds(value: float) -> str:
    return f"{value:.1f} s"


COLUMNS: dict[str, tuple[str, Callable[[float], str]]] = {
    "Success rate": ("success_rate", percent),
    "p90": ("p90", seconds),
    "p99": ("p99", seconds),
    "Amplification": ("amplification", "{:.2f}".format),
    "Refused calls": ("refused_calls", "{:.0f}".format),
    "Failover time": ("failover_time", seconds),
    "Events": ("events", "{:.0f}".format),
    "Copies": ("copies", "{:.0f}".format),
    "Crashes": ("crashes", "{:.0f}".format),
    "Duplicate effects": ("duplicate_effects", "{:.0f}".format),
    "Repeats rejected downstream": ("rejected_repeats", "{:.0f}".format),
    "Missing effects": ("missing_effects", "{:.0f}".format),
    "Calls": ("calls", "{:.0f}".format),
    "Silent calls": ("silent_calls", "{:.0f}".format),
    "Median detection": ("detected_p50", seconds),
    "Slowest detection": ("detected_max", seconds),
    "Healthy calls cut": ("healthy_calls_cut", "{:.0f}".format),
    "Half-open": ("half_open", "{:.0f}".format),
    "Recovered": ("recovered", "{:.0f}".format),
    "Calls completed": ("completed_rate", percent),
    "Median silence": ("silence_p50", seconds),
    "Longest silence": ("silence_max", seconds),
    "Median recovery": ("recovery_p50", seconds),
    "Slowest recovery": ("recovery_max", seconds),
    "Calls turned away": ("turned_away", "{:.0f}".format),
}


def table(scenario_id: str) -> list[list[str]]:
    """Return the header and the rows of the scenario's table, without the separator."""
    text = DOCUMENT.read_text(encoding="utf-8")
    section = re.split(r"^## ", text.split(f"\n## {scenario_id}: ")[1], flags=re.MULTILINE)[0]
    lines = [line for line in section.splitlines() if line.startswith("|")]
    rows = [[cell.strip() for cell in line.strip("|").split("|")] for line in lines]
    return [rows[0], *rows[2:]]


@pytest.mark.parametrize("scenario_id", ["S1", "S2", "S3", "S4", "S5", "S6", "S7"])
def test_the_documented_results_are_the_real_ones(scenario_id: str) -> None:
    header, *rows = table(scenario_id)
    expected = []
    for arm in result(scenario_id).arms:
        cells = [arm.name]
        for title in header[1:]:
            metric, show = COLUMNS[title]
            cells.append(show(arm.metrics[metric]) if metric in arm.metrics else NOT_APPLICABLE)
        expected.append(cells)
    assert rows == expected
