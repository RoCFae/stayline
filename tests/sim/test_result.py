"""The JSON form of results: rounded, sorted and stable."""

import json

import pytest

from sim.recorder import Summary
from sim.result import ArmResult, ScenarioResult, rounded, to_json


def result(metric: float) -> ScenarioResult:
    return ScenarioResult(
        id="X",
        title="t",
        compares="a vs b",
        seed=3,
        key_metrics=("m",),
        arms=(
            ArmResult(
                name="before",
                label="b",
                metrics={"m": metric},
                counters={"ok": 2},
                observations={"lat": Summary.of([0.1, 0.2])},
                series={"seconds": 1},
            ),
            ArmResult(name="after", label="a", metrics={"m": 1.0}),
        ),
    )


def test_floats_are_rounded_to_six_decimals() -> None:
    assert rounded(1 / 3) == 0.333333
    assert rounded({"x": (0.1 + 0.2, [2.0000004])}) == {"x": [0.3, [2.0]]}


def test_values_that_differ_only_past_six_decimals_write_the_same_bytes() -> None:
    assert to_json(result(0.1234561)) == to_json(result(0.12345614))


def test_negative_zero_is_written_as_zero() -> None:
    assert '"m": 0.0' in to_json(result(-0.0000001))


@pytest.mark.parametrize("bad", [float("nan"), float("inf")])
def test_non_finite_numbers_are_refused(bad: float) -> None:
    with pytest.raises(ValueError, match="cannot write"):
        to_json(result(bad))


def test_the_layout() -> None:
    data = json.loads(to_json(result(0.5)))
    assert data["id"] == "X"
    assert data["seed"] == 3
    assert data["key_metrics"] == ["m"]
    assert data["arm_order"] == ["before", "after"]  # the keys of "arms" are sorted
    before = data["arms"]["before"]
    assert before["metrics"] == {"m": 0.5}
    assert before["observations"]["lat"]["p99"] == 0.2
    assert result(0.5).arm("after").label == "a"
    with pytest.raises(KeyError):
        result(0.5).arm("other")
