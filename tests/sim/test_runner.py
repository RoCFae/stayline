"""Running scenarios: the same seed gives the same bytes, and the command line works."""

import ast
import asyncio
import io
import json
import sys
from collections.abc import Mapping
from pathlib import Path

import pytest

from sim.cli import main, summary
from sim.load import open_loop
from sim.result import ArmResult, ScenarioResult, to_json
from sim.runner import ArmStalled, run_scenario
from sim.scenario import Arm, Context, Scenario
from sim.scenarios import SCENARIOS, find
from sim.scenarios.smoke import SMOKE
from sim.seeds import stream
from stayline.core import FakeClock

SIM = Path(__file__).resolve().parents[2] / "sim"


def test_the_same_seed_gives_byte_identical_results() -> None:
    assert to_json(run_scenario(SMOKE, seed=7)) == to_json(run_scenario(SMOKE, seed=7))


def test_another_seed_gives_other_results() -> None:
    assert to_json(run_scenario(SMOKE, seed=7)) != to_json(run_scenario(SMOKE, seed=8))


def test_every_arm_sees_the_same_load() -> None:
    result = run_scenario(SMOKE, seed=7)
    before, after = result.arm("before"), result.arm("after")
    assert before.metrics["requests"] == after.metrics["requests"] > 50
    assert before.observations["latency"] == after.observations["latency"]
    assert before.metrics["success_rate"] < 0.7
    assert after.metrics["success_rate"] == 1.0


def test_an_arm_runs_on_a_fresh_clock_from_zero() -> None:
    seen: list[float] = []

    async def arm(context: Context) -> Mapping[str, float]:
        seen.append(context.clock.monotonic())
        await context.clock.sleep(5)
        return {}

    scenario = Scenario("T", "t", "a vs b", (), (Arm("a", "a", arm), Arm("b", "b", arm)))
    run_scenario(scenario, seed=1)
    assert seen == [0.0, 0.0]


def test_an_arm_waiting_on_something_other_than_the_clock_is_reported() -> None:
    async def stuck(context: Context) -> Mapping[str, float]:
        await asyncio.Event().wait()
        return {}

    scenario = Scenario("T", "t", "a vs b", (), (Arm("before", "stuck", stuck),))
    with pytest.raises(ArmStalled, match="T arm 'before'"):
        run_scenario(scenario, seed=1)


async def test_open_loop_arrivals_average_the_rate_and_stop_at_the_duration() -> None:
    clock = FakeClock()
    started: list[float] = []

    async def handle(i: int) -> None:
        started.append(clock.monotonic())
        await clock.sleep(1)

    task = asyncio.create_task(
        open_loop(clock, stream(1, "t"), rate=50, duration=100, handle=handle)
    )
    await clock.run_until_idle(max_steps=100_000)
    arrived = await task
    assert arrived == len(started)
    assert 4500 < arrived < 5500
    assert max(started) < 100
    assert clock.monotonic() == pytest.approx(max(started) + 1)  # waits for the last request


@pytest.mark.parametrize(("rate", "duration"), [(0, 1), (1, 0)])
async def test_open_loop_needs_a_positive_rate_and_duration(rate: float, duration: float) -> None:
    async def handle(i: int) -> None:
        pass

    with pytest.raises(ValueError, match="must be positive"):
        await open_loop(FakeClock(), stream(1, "t"), rate=rate, duration=duration, handle=handle)


# --- the command line -----------------------------------------------------------------------


def test_the_command_line_writes_json_and_prints_a_summary(tmp_path: Path) -> None:
    out = io.StringIO()
    assert main(["smoke", "--seed", "7", "--out", str(tmp_path)], out=out) == 0
    written = (tmp_path / "smoke.json").read_text(encoding="utf-8")
    assert written == to_json(run_scenario(SMOKE, seed=7))
    assert json.loads(written)["seed"] == 7
    text = out.getvalue()
    assert "smoke  Smoke test of the simulator" in text
    assert "success_rate" in text


def test_scenario_ids_ignore_case(tmp_path: Path) -> None:
    assert main(["SMOKE", "--out", str(tmp_path)], out=io.StringIO()) == 0
    assert find("Smoke") is SMOKE


def test_long_arm_names_do_not_run_into_each_other() -> None:
    arms = tuple(ArmResult(name, name, {"m": 1.0}) for name in ("before", "a_rather_long_name"))
    header = summary(ScenarioResult("X", "t", "c", 1, ("m",), arms)).splitlines()[1]
    assert header.split() == ["metric", "before", "a_rather_long_name"]


def test_list_names_every_scenario() -> None:
    out = io.StringIO()
    assert main(["--list"], out=out) == 0
    assert "smoke" in out.getvalue()
    assert "(only when named)" in out.getvalue()


def test_an_unknown_scenario_is_an_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exit_info:
        main(["S99", "--out", str(tmp_path)], out=io.StringIO())
    assert exit_info.value.code == 2
    assert "unknown scenario 'S99'" in capsys.readouterr().err


def test_without_arguments_only_default_scenarios_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def quick(scenario: Scenario, *, seed: int) -> ScenarioResult:
        return ScenarioResult(scenario.id, "t", "c", seed, (), (ArmResult("a", "a", {}),))

    monkeypatch.setattr("sim.cli.run_scenario", quick)  # which ones run, not what they measure
    assert main(["--out", str(tmp_path)], out=io.StringIO()) == 0
    expected = {f"{s.id}.json" for s in SCENARIOS.values() if s.default}
    assert {path.name for path in tmp_path.iterdir()} == expected


# --- what the simulator may import ----------------------------------------------------------


def test_the_simulator_uses_only_the_standard_library_and_stayline() -> None:
    outside = []
    for path in sorted(SIM.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                names = [node.module]
            else:
                continue
            for name in names:
                top = name.split(".")[0]
                if top not in {"sim", "stayline"} and top not in sys.stdlib_module_names:
                    outside.append(f"{path.relative_to(SIM.parent)}:{node.lineno} {name}")
    assert outside == []
