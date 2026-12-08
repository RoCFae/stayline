import math
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from stayline.breaker._window import SlidingWindow, WindowCounts


def test_starts_empty() -> None:
    counts = SlidingWindow(30.0).counts(now=0.0)
    assert counts == WindowCounts(calls=0, failures=0)
    assert counts.failure_rate == 0.0


def test_counts_successes_and_failures() -> None:
    window = SlidingWindow(30.0)
    window.record_success(now=0.0)
    window.record_failure(now=1.0)
    window.record_failure(now=2.0)
    window.record_success(now=3.0)

    counts = window.counts(now=3.0)
    assert counts == WindowCounts(calls=4, failures=2)
    assert counts.failure_rate == 0.5


def test_outcomes_expire_after_the_window() -> None:
    # 30 s window in 10 buckets of 3 s: an outcome in the bucket starting at t=0 is still
    # counted at t=29.9 and gone once t reaches 30.
    window = SlidingWindow(30.0, buckets=10)
    window.record_failure(now=0.0)
    window.record_success(now=15.0)

    assert window.counts(now=29.9) == WindowCounts(calls=2, failures=1)
    assert window.counts(now=30.0) == WindowCounts(calls=1, failures=0)
    assert window.counts(now=45.0) == WindowCounts(calls=0, failures=0)


def test_long_gaps_reuse_buckets_correctly() -> None:
    window = SlidingWindow(10.0, buckets=10)
    window.record_failure(now=3.0)
    window.record_success(now=1_003.0)  # same bucket position, a thousand seconds later
    assert window.counts(now=1_003.0) == WindowCounts(calls=1, failures=0)


def test_clear_forgets_everything() -> None:
    window = SlidingWindow(30.0)
    window.record_failure(now=0.0)
    window.clear()
    assert window.counts(now=0.0) == WindowCounts(calls=0, failures=0)


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"seconds": 0.0}, "seconds"),
        ({"seconds": -1.0}, "seconds"),
        ({"seconds": math.inf}, "seconds"),
        ({"seconds": math.nan}, "seconds"),
        ({"seconds": 10.0, "buckets": 0}, "buckets"),
    ],
)
def test_rejects_bad_parameters(kwargs: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        SlidingWindow(**kwargs)


@given(
    events=st.lists(
        st.tuples(st.floats(min_value=0.0, max_value=5.0), st.booleans()), max_size=200
    ),
    buckets=st.integers(min_value=1, max_value=20),
)
def test_matches_a_reference_model(events: list[tuple[float, bool]], buckets: int) -> None:
    # Reference: an outcome counts while its bucket is one of the last `buckets` buckets.
    seconds = 10.0
    bucket_length = seconds / buckets
    window = SlidingWindow(seconds, buckets=buckets)
    history: list[tuple[int, bool]] = []
    now = 0.0
    for gap, failed in events:
        now += gap
        if failed:
            window.record_failure(now)
        else:
            window.record_success(now)
        history.append((math.floor(now / bucket_length), failed))

        current = math.floor(now / bucket_length)
        live = [f for bucket, f in history if current - bucket < buckets]
        assert window.counts(now) == WindowCounts(calls=len(live), failures=sum(live))
