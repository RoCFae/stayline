"""The results quoted in docs/simulator.md and the README match what the simulator produces."""

import re
from collections.abc import Callable
from pathlib import Path

import pytest

from sim.scenarios.s1_brownout import DEFAULT_BUDGET, TUNED_BUDGET
from sim.scenarios.s5_worker_crash import CRASH_AFTER, CRASH_BEFORE
from sim.scenarios.s7_half_open_model import RECOVERY, WATCHDOG_ONLY
from sim.scenarios.s9_reconcile import ASK, ASK_WRONG, ASSUME_DEAD
from sim.scenarios.s10_flapping import PROBING, WITHOUT_PROBING
from tests.sim.support import result

ROOT = Path(__file__).resolve().parents[2]
DOCUMENT = ROOT / "docs" / "simulator.md"
README = ROOT / "README.md"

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
    "Killed calls": ("killed_sessions", "{:.0f}".format),
    "Slots reclaimed": ("slots_reclaimed", "{:.0f}".format),
    "Zombie-seconds in 6 minutes": ("zombie_seconds", "{:.0f}".format),
    "New calls refused": ("refused_calls", "{:.0f}".format),
    "Median time to free": ("freed_p50", seconds),
    "Slowest": ("freed_max", seconds),
    "Lease renewals": ("lease_renewals", "{:.0f}".format),
    "Renewals per live call per minute": ("renewals_per_call_minute", "{:.1f}".format),
    "Live calls ended": ("wrongly_ended", "{:.0f}".format),
    "Stale slots freed": ("stale_freed", "{:.0f}".format),
    "Median wait": ("stale_p50", seconds),
    "Slowest wait": ("stale_max", seconds),
    "Alarms": ("alarms", "{:.0f}".format),
    "Trips": ("trips", "{:.0f}".format),
    "Closed while down": ("closed_while_down", "{:.0f}".format),
    "All state changes": ("state_changes", "{:.0f}".format),
    "Rejected while up": ("rejected_while_up", "{:.0f}".format),
    "Median recovery": ("recovery_p50", seconds),
    "Slowest recovery": ("recovery_max", seconds),
    "Calls turned away": ("turned_away", "{:.0f}".format),
}


def section(scenario_id: str) -> str:
    text = DOCUMENT.read_text(encoding="utf-8")
    return re.split(r"^## ", text.split(f"\n## {scenario_id}: ")[1], flags=re.MULTILINE)[0]


def tables(scenario_id: str) -> list[list[list[str]]]:
    """Return the section's tables of arms, each as its header and rows, without the separator."""
    found = []
    for block in re.findall(r"(?:^\|.*\n)+", section(scenario_id), flags=re.MULTILINE):
        rows = [[cell.strip() for cell in row.strip("|").split("|")] for row in block.splitlines()]
        if rows[0][0] == "Arm":  # other tables hold one-off measurements, and say so
            found.append([rows[0], *rows[2:]])
    return found


DOCUMENTED = ["S1", "S2", "S3", "S4", "S5", "S6", "S7", "S8", "S9", "S10"]
"""Listed by hand, so that a new scenario can be committed before its documentation."""


@pytest.mark.parametrize("scenario_id", DOCUMENTED)
def test_the_documented_results_are_the_real_ones(scenario_id: str) -> None:
    arms = {arm.name: arm.metrics for arm in result(scenario_id).arms}
    first, *_ = documented = tables(scenario_id)
    assert [row[0] for row in first[1:]] == list(arms)  # the main table shows every arm
    for header, *rows in documented:
        for name, *cells in rows:
            expected = []
            for title in header[1:]:
                metric, show = COLUMNS[title]
                known = metric in arms[name]
                expected.append(show(arms[name][metric]) if known else NOT_APPLICABLE)
            assert cells == expected


def test_the_orphaned_calls_mentioned_for_s8_are_the_real_ones() -> None:
    found = result("S8").arm("after").metrics["found_alive"]
    assert f"The reaper found {found:.0f} calls" in section("S8")


# What each cell of the README's table quotes, in order: an arm, and a column title from above.
QUOTED: dict[str, list[list[tuple[str, str]]]] = {
    "S1": [
        [("before", "Success rate")],
        [(TUNED_BUDGET, "Success rate")],
        [(TUNED_BUDGET, "Amplification"), (DEFAULT_BUDGET, "Success rate")],
    ],
    "S2": [[("before", "Success rate")], [("after", "Success rate")], []],
    "S3": [
        [("before", "Amplification")],
        [("after", "Amplification")],
        [("before", "Success rate"), ("after", "Success rate")],
    ],
    "S4": [[("before", "Duplicate effects")], [("after", "Duplicate effects")], []],
    "S5": [[], [(CRASH_BEFORE, "Duplicate effects"), (CRASH_AFTER, "Duplicate effects")], []],
    "S6": [[("before", "Median detection")], [("after", "Median detection")], []],
    "S7": [
        [(WATCHDOG_ONLY, "Calls completed")],
        [(RECOVERY, "Calls completed")],
        [(RECOVERY, "Median silence")],
    ],
    "S8": [
        [("before", "Zombie-seconds in 6 minutes")],
        [("after", "Zombie-seconds in 6 minutes")],
        [],
    ],
    "S9": [
        [(ASSUME_DEAD, "Live calls ended")],
        [(ASK, "Live calls ended")],
        [(ASK_WRONG, "Live calls ended"), (ASK, "Median wait")],
    ],
    "S10": [
        [(WITHOUT_PROBING, "Trips")],
        [(PROBING, "Trips")],
        [(WITHOUT_PROBING, "Success rate"), (PROBING, "Success rate")],
    ],
}


@pytest.mark.parametrize("scenario_id", DOCUMENTED)
def test_the_readme_quotes_the_real_results(scenario_id: str) -> None:
    lines = README.read_text(encoding="utf-8").splitlines()
    (row,) = [line for line in lines if line.startswith(f"| **{scenario_id}** ")]
    _, *cells = [cell.strip() for cell in row.strip("|").split("|")]
    for cell, quotes in zip(cells, QUOTED[scenario_id], strict=True):
        position = 0
        for arm, title in quotes:
            metric, show = COLUMNS[title]
            value = re.escape(show(result(scenario_id).arm(arm).metrics[metric]))
            match = re.compile(rf"(?<![\d.]){value}(?![\d.]*\d)").search(cell, position)
            assert match, f"{title} of {arm!r} ({value}) is not in {cell!r}"
            position = match.end()
