"""The command line: ``python -m sim [SCENARIO ...] [--seed N] [--out DIR] [--list]``."""

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import TextIO

from sim.result import ScenarioResult, to_json
from sim.runner import run_scenario
from sim.scenarios import SCENARIOS, find

__all__ = ["DEFAULT_SEED", "main"]

DEFAULT_SEED = 1
"""The seed used when ``--seed`` is not given."""


def main(argv: Sequence[str] | None = None, *, out: TextIO | None = None) -> int:
    """Run scenarios, write one JSON file each, and print a summary. Returns the exit code."""
    stdout = out if out is not None else sys.stdout
    parser = argparse.ArgumentParser(
        prog="python -m sim",
        description="Run stayline's failure scenarios in virtual time and compare the arms.",
    )
    parser.add_argument(
        "scenarios", nargs="*", metavar="SCENARIO", help="IDs to run, such as S1 (default: all)"
    )
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="master random seed")
    parser.add_argument(
        "--out", type=Path, default=Path("results"), help="folder for the JSON results"
    )
    parser.add_argument("--list", action="store_true", help="list the scenarios and exit")
    args = parser.parse_args(argv)

    if args.list:
        for scenario in SCENARIOS.values():
            note = "" if scenario.default else "  (only when named)"
            print(f"{scenario.id:8} {scenario.title}{note}", file=stdout)
        return 0
    try:
        chosen = (
            [find(name) for name in args.scenarios]
            if args.scenarios
            else [s for s in SCENARIOS.values() if s.default]
        )
    except KeyError as error:
        parser.error(f"unknown scenario {error.args[0]!r}; see --list")

    args.out.mkdir(parents=True, exist_ok=True)
    for scenario in chosen:
        result = run_scenario(scenario, seed=args.seed)
        path = args.out / f"{scenario.id}.json"
        path.write_text(to_json(result), encoding="utf-8")
        print(summary(result), file=stdout)
        print(f"  -> {path}", file=stdout)
    return 0


def summary(result: ScenarioResult) -> str:
    """Return a short table of the key metrics, one column per arm."""
    lines = [f"{result.id}  {result.title}  ({result.compares}, seed {result.seed})"]
    widths = [max(14, len(arm.name) + 2) for arm in result.arms]
    columns = list(zip(result.arms, widths, strict=True))
    lines.append("  " + f"{'metric':28}" + "".join(f"{arm.name:>{w}}" for arm, w in columns))
    for metric in result.key_metrics:
        cells = "".join(f"{_number(arm.metrics.get(metric)):>{w}}" for arm, w in columns)
        lines.append(f"  {metric:28}{cells}")
    return "\n".join(lines)


def _number(value: float | None) -> str:
    return "-" if value is None else f"{value:.6g}"
