"""S5: workers are killed in the middle of an ``@idempotent`` operation, and the queue redelivers.

This scenario shows a limit, not a win. The first two arms are the moments a worker can die, and
the third is the remedy, which is not stayline's:

- **Before the side effect.** The lock expires, a redelivery runs the operation, and the effect
  happens once.
- **After the side effect, before the result is stored.** The store cannot know that the effect
  happened, so the redelivery repeats it.
- **After the side effect, with a downstream system that enforces the key.** The redelivery still
  asks for the effect again, and the downstream system rejects the repeat. ``@idempotent`` is
  used exactly as in the other arms.

In all three, recovery has to wait for the dead worker's lock to expire.
"""

import asyncio
from collections.abc import Mapping
from typing import Literal

from sim.ledger import Ledger
from sim.load import open_loop
from sim.scenario import Arm, Context, Scenario
from sim.vendor import Latency
from sim.worker import KillableStore, Worker, WorkerKilled
from stayline.core import IdempotencyInProgress
from stayline.idempotency import MemoryStore, idempotent

__all__ = ["CRASH_AFTER", "CRASH_BEFORE", "DOWNSTREAM_KEY", "LOCK_TTL", "REDELIVERY", "S5"]

CRASH_BEFORE = "crash before the effect"
"""The arm whose workers die before the side effect."""

CRASH_AFTER = "crash after the effect"
"""The arm whose workers die between the side effect and storing the result."""

DOWNSTREAM_KEY = "crash after the effect, downstream enforces the key"
"""The same crash, with the repeat rejected by the downstream system, not by stayline."""

LOCK_TTL = 30.0
"""``@idempotent``'s default: a dead worker's lock lasts this long."""

REDELIVERY = 8.0
"""The queue delivers an unacknowledged event again after this many seconds.

It does not divide ``LOCK_TTL``: a redelivery never lands on the very moment the lock expires.
"""

CRASHES = 0.05
"""The share of events whose first worker is killed."""

PREPARING = Latency(median=0.5, p99=1.5)
FINISHING = Latency(median=0.2, p99=0.5)


async def _crash_before(context: Context) -> Mapping[str, float]:
    return await _process(context, "before")


async def _crash_after(context: Context) -> Mapping[str, float]:
    return await _process(context, "after")


async def _downstream_key(context: Context) -> Mapping[str, float]:
    return await _process(context, "after", downstream_key=True)


async def _process(
    context: Context, crash: Literal["before", "after"], *, downstream_key: bool = False
) -> Mapping[str, float]:
    clock, recorder = context.clock, context.recorder
    shared = MemoryStore(clock=clock)
    ledger = Ledger(recorder, unique=downstream_key)
    crashes, latencies = context.rng("crashes"), context.rng("handling")
    events: list[str] = []

    async def handle(worker: Worker, event_id: str, preparing: float, finishing: float) -> None:
        @idempotent(
            store=KillableStore(shared, worker),
            key=lambda event_id: event_id,
            lock_ttl=LOCK_TTL,
            listener=worker.listener(recorder.listener),
        )
        async def charge(event_id: str) -> None:
            await clock.sleep(preparing)
            ledger.apply(event_id)
            await clock.sleep(finishing)

        await charge(event_id)

    async def kill(worker: Worker, after: float) -> None:
        await clock.sleep(after)
        recorder.count("crashes")
        worker.kill()

    async def process(i: int) -> None:
        # Drawn before anything runs, so both arms crash on the same events.
        crashing = crashes.random() < CRASHES
        moment = crashes.uniform(0.1, 0.9)  # how far into the phase the worker dies
        preparing, finishing = PREPARING.sample(latencies), FINISHING.sample(latencies)
        dies_after = preparing * moment if crash == "before" else preparing + finishing * moment

        event_id = f"evt-{i}"
        events.append(event_id)
        recorder.count("requests")
        died = clock.monotonic() + dies_after
        delivery = 0
        while True:
            delivery += 1
            delivered = clock.monotonic()
            worker = Worker(f"{event_id}/{delivery}")
            work = worker.run(handle(worker, event_id, preparing, finishing))
            try:
                if crashing and delivery == 1:
                    await asyncio.gather(work, kill(worker, dies_after))
                else:
                    await work
            except (WorkerKilled, IdempotencyInProgress):
                # Not acknowledged: the queue delivers it again, REDELIVERY after this delivery.
                await clock.sleep(delivered + REDELIVERY - clock.monotonic())
                recorder.count("redeliveries")
                continue
            break
        recorder.count("ok")
        if crashing:
            recorder.observe("recovery", clock.monotonic() - died)

    await open_loop(clock, context.rng("arrivals"), rate=10, duration=120, handle=process)
    recovery = recorder.summaries()["recovery"]
    return {
        "events": len(events),
        "crashes": recorder.total("crashes"),
        "duplicate_effects": ledger.duplicates,
        "rejected_repeats": recorder.total("rejected_repeats"),
        "missing_effects": ledger.missing(events),
        "recovery_p50": recovery.p50,
        "recovery_max": recovery.max,
    }


S5 = Scenario(
    id="S5",
    title="Workers killed mid-operation: one event in twenty",
    compares="@idempotent, killed before vs after the side effect",
    key_metrics=(
        "events",
        "crashes",
        "duplicate_effects",
        "rejected_repeats",
        "missing_effects",
        "recovery_p50",
        "recovery_max",
    ),
    arms=(
        Arm(CRASH_BEFORE, "the worker dies before the side effect", _crash_before),
        Arm(CRASH_AFTER, "the worker dies before it can store the result", _crash_after),
        Arm(
            DOWNSTREAM_KEY,
            "the same, and the downstream system rejects repeats of an event's ID",
            _downstream_key,
        ),
    ),
)
