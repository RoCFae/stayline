"""The recorder: totals, distributions and per-second series on the fake clock."""

from sim.recorder import Recorder, Summary, percentile
from stayline.core import FakeClock
from stayline.telemetry import RetryScheduled


async def test_counts_land_in_the_second_they_happen() -> None:
    clock = FakeClock(start=100.0)  # seconds count from the recorder's creation
    recorder = Recorder(clock)
    recorder.count("ok")
    await clock.advance(0.999)
    recorder.count("ok", 2)
    await clock.advance(1.5)  # t = 2.499
    recorder.count("failed")

    assert recorder.counters() == {"failed": 1, "ok": 3}
    assert recorder.total("ok") == 3
    assert recorder.total("never") == 0
    series = recorder.series()
    assert series["seconds"] == 3
    assert series["counters"] == {"failed": [0, 0, 1], "ok": [3, 0, 0]}


async def test_observations_give_a_summary_and_per_second_percentiles() -> None:
    clock = FakeClock()
    recorder = Recorder(clock)
    for value in (0.1, 0.2, 0.3, 0.4):
        recorder.observe("latency", value)
    await clock.advance(2)
    recorder.observe("latency", 5.0)

    assert recorder.summaries() == {
        "latency": Summary(count=5, mean=1.2, p50=0.3, p90=5.0, p99=5.0, max=5.0)
    }
    assert recorder.values("latency") == [0.1, 0.2, 0.3, 0.4, 5.0]
    assert recorder.series()["observations"] == {
        "latency": {"p50": [0.2, 0.0, 5.0], "p99": [0.4, 0.0, 5.0]}
    }


async def test_levels_hold_until_changed() -> None:
    clock = FakeClock()
    recorder = Recorder(clock)
    recorder.level("slots", 3)
    await clock.advance(2.5)
    recorder.level("slots", 1)
    await clock.advance(1)  # nothing set during second 3
    recorder.count("tick")
    assert recorder.series()["levels"] == {"slots": [3, 3, 1, 1]}


def test_events_are_counted_by_type() -> None:
    recorder = Recorder(FakeClock())
    event = RetryScheduled(policy_name="p", attempt=1, at=0.0, delay=0.1, error=None)
    recorder.listener(event)
    recorder.listener(event)
    assert recorder.counters() == {"event.RetryScheduled": 2}


def test_percentiles_use_the_nearest_rank() -> None:
    values = [float(v) for v in range(1, 101)]
    assert (percentile(values, 0.5), percentile(values, 0.99), percentile(values, 1.0)) == (
        50.0,
        99.0,
        100.0,
    )
    assert percentile([], 0.5) == 0.0
    assert Summary.of([]) == Summary(count=0, mean=0.0, p50=0.0, p90=0.0, p99=0.0, max=0.0)
