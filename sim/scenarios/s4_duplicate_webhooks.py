"""S4: a webhook sender delivers one event in five twice, often before the first one is handled.

At-least-once senders do this whenever an acknowledgement is slow or lost. Some copies arrive
while the first delivery is still being handled, others after it has finished. No worker crashes
here; S5 covers that.
"""

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from typing import TypeAlias

from sim.ledger import Ledger
from sim.load import open_loop
from sim.scenario import Arm, Context, Scenario
from sim.vendor import Latency
from stayline.core import IdempotencyInProgress
from stayline.idempotency import MemoryStore, idempotent

__all__ = ["S4"]

DUPLICATED = 0.2
"""The share of events delivered twice."""

COPY_DELAY = 2.0
"""A copy arrives up to this many seconds after the first delivery."""

HANDLING = Latency(median=0.5, p99=1.5)

Handler: TypeAlias = Callable[[str, float], Awaitable[None]]
"""Handles a delivery, given the event's ID and how long the work takes."""


def _event_id(event_id: str, work: float, /) -> str:
    # The key and the payload. How long the simulated work takes is part of neither.
    return event_id


async def _no_guard(context: Context) -> Mapping[str, float]:
    return await _deliver(context, lambda handle: handle)


async def _idempotent(context: Context) -> Mapping[str, float]:
    guard = idempotent(
        store=MemoryStore(clock=context.clock),
        key=_event_id,
        fingerprint=_event_id,
        wait=10,
        listener=context.recorder.listener,
    )
    metrics = await _deliver(context, guard)
    return {**metrics, "waited_for_first": context.recorder.total("event.DuplicateInProgress")}


async def _deliver(context: Context, guard: Callable[[Handler], Handler]) -> Mapping[str, float]:
    clock, recorder = context.clock, context.recorder
    ledger = Ledger(recorder)
    copies, latencies = context.rng("copies"), context.rng("handling")
    events: list[str] = []

    async def charge(event_id: str, work: float) -> None:
        await clock.sleep(work)
        ledger.apply(event_id)

    handler = guard(charge)

    async def deliver(event_id: str, delay: float, work: float) -> None:
        await clock.sleep(delay)
        recorder.count("requests")
        started = clock.monotonic()
        try:
            await handler(event_id, work)
        except IdempotencyInProgress:
            recorder.count("failed")
        else:
            recorder.count("ok")
        recorder.observe("latency", clock.monotonic() - started)

    async def send(i: int) -> None:
        # Drawn before anything runs, so both arms get the same copies and the same work.
        duplicated = copies.random() < DUPLICATED
        delay = copies.uniform(0, COPY_DELAY)
        first, second = HANDLING.sample(latencies), HANDLING.sample(latencies)
        event_id = f"evt-{i}"
        events.append(event_id)
        deliveries = [deliver(event_id, 0, first)]
        if duplicated:
            recorder.count("copies")
            deliveries.append(deliver(event_id, delay, second))
        await asyncio.gather(*deliveries)

    await open_loop(clock, context.rng("arrivals"), rate=10, duration=120, handle=send)
    return {
        "events": len(events),
        "copies": recorder.total("copies"),
        "duplicate_effects": ledger.duplicates,
        "missing_effects": ledger.missing(events),
        "p99": recorder.summaries()["latency"].p99,
    }


S4 = Scenario(
    id="S4",
    title="Duplicate webhooks: one event in five delivered twice",
    compares="no guard vs @idempotent",
    key_metrics=("events", "copies", "duplicate_effects", "missing_effects", "p99"),
    arms=(
        Arm("before", "every delivery is handled", _no_guard),
        Arm(
            "after", "@idempotent, keyed by the event's ID; copies wait for the first", _idempotent
        ),
    ),
)
