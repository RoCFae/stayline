import itertools
import math
import random
from collections.abc import Iterator

import pytest
from hypothesis import given
from hypothesis import strategies as st

from stayline.retry import Backoff, Constant, Exponential, Jitter

# Static conformance with the Backoff protocol.
_exp: Backoff = Exponential()
_const: Backoff = Constant(1.0)


def take(delays: Iterator[float], n: int) -> list[float]:
    return list(itertools.islice(delays, n))


# --- Exponential ---------------------------------------------------------------


def test_exponential_defaults_match_the_plan() -> None:
    backoff = Exponential()
    assert (backoff.base, backoff.multiplier, backoff.cap, backoff.jitter) == (
        0.2,
        2.0,
        30.0,
        "full",
    )


def test_exponential_without_jitter_grows_then_caps() -> None:
    backoff = Exponential(base=0.5, multiplier=2.0, cap=5.0, jitter="none")
    assert take(backoff.delays(), 6) == [0.5, 1.0, 2.0, 4.0, 5.0, 5.0]


def test_exponential_never_overflows() -> None:
    backoff = Exponential(base=1.0, multiplier=10.0, cap=60.0, jitter="none")
    delays = take(backoff.delays(), 2_000)
    assert delays[-1] == 60.0
    assert all(math.isfinite(d) for d in delays)


def test_full_jitter_stays_between_zero_and_the_exponential_delay() -> None:
    backoff = Exponential(base=1.0, cap=100.0, jitter="full", rng=random.Random(1))
    for n, delay in enumerate(take(backoff.delays(), 50)):
        assert 0.0 <= delay <= min(100.0, 2.0**n)


def test_equal_jitter_keeps_at_least_half_the_delay() -> None:
    backoff = Exponential(base=1.0, cap=100.0, jitter="equal", rng=random.Random(2))
    for n, delay in enumerate(take(backoff.delays(), 50)):
        ceiling = min(100.0, 2.0**n)
        assert ceiling / 2 <= delay <= ceiling


def test_decorrelated_jitter_stays_within_its_bounds() -> None:
    backoff = Exponential(base=0.5, cap=20.0, jitter="decorrelated", rng=random.Random(3))
    previous = 0.5
    for delay in take(backoff.delays(), 200):
        assert 0.5 <= delay <= min(20.0, previous * 3)
        previous = delay


def test_decorrelated_state_is_per_retry_sequence() -> None:
    backoff = Exponential(base=1.0, cap=1_000.0, jitter="decorrelated", rng=random.Random(4))
    grown = take(backoff.delays(), 30)
    assert grown[-1] > 3.0  # the first sequence has grown well past its start

    fresh = next(backoff.delays())
    assert 1.0 <= fresh <= 3.0  # a new sequence starts again from base


@pytest.mark.parametrize("jitter", ["none", "full", "equal", "decorrelated"])
def test_seeded_strategies_repeat_exactly(jitter: Jitter) -> None:
    def run() -> list[float]:
        return take(Exponential(jitter=jitter, rng=random.Random(42)).delays(), 20)

    assert run() == run()


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"base": 0.0}, "base"),
        ({"base": -1.0}, "base"),
        ({"multiplier": 0.5}, "multiplier"),
        ({"base": 2.0, "cap": 1.0}, "cap"),
        ({"base": math.nan}, "base"),
        ({"jitter": "sometimes"}, "jitter"),
    ],
)
def test_exponential_rejects_bad_parameters(kwargs: dict[str, object], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        Exponential(**kwargs)  # type: ignore[arg-type]


# --- Constant ------------------------------------------------------------------


def test_constant_without_jitter_repeats_the_delay() -> None:
    assert take(Constant(1.5).delays(), 4) == [1.5, 1.5, 1.5, 1.5]


def test_constant_with_full_jitter() -> None:
    backoff = Constant(2.0, jitter="full", rng=random.Random(5))
    assert all(0.0 <= d <= 2.0 for d in take(backoff.delays(), 100))


def test_constant_with_equal_jitter() -> None:
    backoff = Constant(2.0, jitter="equal", rng=random.Random(6))
    assert all(1.0 <= d <= 2.0 for d in take(backoff.delays(), 100))


def test_constant_zero_delay_is_allowed() -> None:
    assert take(Constant(0.0).delays(), 2) == [0.0, 0.0]


def test_constant_rejects_decorrelated_jitter() -> None:
    with pytest.raises(ValueError, match="decorrelated"):
        Constant(1.0, jitter="decorrelated")  # type: ignore[arg-type]


@pytest.mark.parametrize("delay", [-1.0, math.nan])
def test_constant_rejects_bad_delay(delay: float) -> None:
    with pytest.raises(ValueError, match="delay"):
        Constant(delay)


# --- properties ------------------------------------------------------------------


@given(
    base=st.floats(min_value=0.001, max_value=10.0),
    multiplier=st.floats(min_value=1.0, max_value=10.0),
    extra_cap=st.floats(min_value=0.0, max_value=100.0),
    jitter=st.sampled_from(["none", "full", "equal", "decorrelated"]),
    seed=st.integers(min_value=0, max_value=2**32 - 1),
)
def test_every_delay_is_finite_and_within_the_cap(
    base: float, multiplier: float, extra_cap: float, jitter: Jitter, seed: int
) -> None:
    cap = base + extra_cap
    backoff = Exponential(
        base=base, multiplier=multiplier, cap=cap, jitter=jitter, rng=random.Random(seed)
    )
    for delay in take(backoff.delays(), 60):
        assert math.isfinite(delay)
        assert 0.0 <= delay <= cap
