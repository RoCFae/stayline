"""S10: a vendor keeps failing and coming back. Does the breaker look before it closes again?

Both arms protect the vendor with stayline's ``CircuitBreaker`` and its default settings. They
differ in what happens when the open period ends:

- **without probing** closes at once, so every call goes through again, whether or not the vendor
  is back, as a breaker with only two states does. The arm resets the breaker at that moment, so
  the missing trial calls are the only difference.
- **with probing** leaves the breaker alone: it lets a few trial calls through first, and closes
  only if they all succeed.

A half-open state adds state changes of its own, so counting those would not compare the arms
fairly. The scenario counts trips (closed to open) and reports all state changes next to them.
"""

from collections.abc import Mapping

from sim.faults import flapping
from sim.scenario import Arm, Context, Scenario
from sim.traffic import serve
from sim.vendor import FakeVendor, Latency
from stayline import Policy
from stayline.breaker import CircuitBreaker
from stayline.core import BreakerOpen
from stayline.telemetry import BreakerStateChanged, Event

__all__ = ["PROBING", "S10", "WITHOUT_PROBING"]

WITHOUT_PROBING = "without probing"
"""The arm whose breaker closes as soon as its open period ends."""

PROBING = "with probing"
"""The arm with stayline's breaker, which makes trial calls first."""

START = 30.0
"""When the vendor starts to flap."""

FLAPPING_FOR = 240.0

FAILING = 40.0
"""Seconds the vendor refuses every call, each time."""

HEALTHY = 20.0
"""Seconds it then works, before it fails again."""

ERROR_RATE = 0.01
"""The share of calls that fail even while the vendor is up."""

RATE = 20.0

DURATION = 300.0


async def _without_probing(context: Context) -> Mapping[str, float]:
    return await _run(context, probing=False)


async def _probing(context: Context) -> Mapping[str, float]:
    return await _run(context, probing=True)


async def _run(context: Context, *, probing: bool) -> Mapping[str, float]:
    clock, recorder = context.clock, context.recorder
    outages = flapping(start=START, duration=FLAPPING_FOR, failing=FAILING, healthy=HEALTHY)
    vendor = FakeVendor(
        context,
        "main",
        latency=Latency(median=0.3, p99=0.8),
        error_rate=ERROR_RATE,
        faults=outages,
    )

    def is_down(at: float) -> bool:
        return any(outage.covers(at) for outage in outages)

    first_trip = 0.0

    def on_change(old: str, new: str, at: float) -> None:
        nonlocal first_trip
        first_trip = first_trip or at
        recorder.count("state_changes")
        if (old, new) == ("closed", "open"):
            recorder.count("trips")
        if new == "closed" and is_down(at):
            recorder.count("closed_while_down")

    def listener(event: Event) -> None:
        recorder.listener(event)
        if isinstance(event, BreakerStateChanged):
            on_change(event.old, event.new, event.at)

    breaker = CircuitBreaker(clock=clock)
    policy = Policy(breaker=breaker, listener=listener, clock=clock)

    async def call() -> str:
        now = clock.monotonic()
        down = is_down(now)
        if not probing and breaker.state() == "half_open":
            breaker.reset()  # closes with a clean window; it reports no event
            on_change("open", "closed", now)
        try:
            return await policy.run(vendor.call)
        except BreakerOpen:
            recorder.count("rejected_while_down" if down else "rejected_while_up")
            raise

    metrics = await serve(context, call, rate=RATE, duration=DURATION, patience=5)
    return {
        **metrics,
        "outages": len(outages),
        "trips": recorder.total("trips"),
        "first_trip_after": first_trip - START,
        "closed_while_down": recorder.total("closed_while_down"),
        "state_changes": recorder.total("state_changes"),
        "refused_calls": recorder.total("vendor.main.refused"),
        "rejected_while_up": recorder.total("rejected_while_up"),
        "rejected_while_down": recorder.total("rejected_while_down"),
    }


S10 = Scenario(
    id="S10",
    title="A vendor that keeps failing for 40 s and coming back for 20 s",
    compares="a breaker that closes when its time is up vs one that makes trial calls first",
    key_metrics=(
        "trips",
        "closed_while_down",
        "state_changes",
        "refused_calls",
        "rejected_while_up",
        "success_rate",
        "outages",
    ),
    arms=(
        Arm(WITHOUT_PROBING, "closes as soon as its open period ends", _without_probing),
        Arm(PROBING, "makes trial calls before it closes (CircuitBreaker)", _probing),
    ),
)
