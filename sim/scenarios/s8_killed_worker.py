"""S8: workers are killed while they hold live calls, and nobody frees the calls' slots.

Every call takes one of a limited number of slots, such as a vendor's concurrent-call limit, and its
worker gives the slot back at the end. A killed worker never does, so its slots stay taken and,
kill by kill, fewer are left for new callers.

The stayline arm holds a lease per call. A dead worker's leases expire, and a reaper asks the phone
provider whether each call is over and frees its slot. Some callers stay on the line for a while
after their worker died. The reaper then finds the call alive, extends its lease and checks again
later, so those slots take longer.

Without a lease nothing ever frees the slots, so the naive arm's zombie-seconds only measure how
long the run goes on after the kills.
"""

import asyncio
from collections.abc import Callable, Coroutine, Mapping
from typing import Any, TypeAlias

from sim.load import open_loop
from sim.scenario import Arm, Context, Scenario
from sim.stream import FakeStream, StreamEnded
from sim.worker import KillableLeaseStore, Worker, WorkerKilled
from stayline.supervision import (
    DeadSession,
    MemoryLeaseStore,
    Reaper,
    SessionRecord,
    SessionSupervisor,
    Verdict,
)

__all__ = ["END", "S8", "SLOTS"]

SLOTS = 80
"""How many calls may run at once, over all workers. About 48 are needed on average.

Sized so that the leak runs out of slots within the run. A larger pool only delays that for as
long as workers keep dying, and barely changes the zombie-seconds.
"""

WORKERS = 4

KILLS = (60.0, 120.0, 180.0, 240.0)
"""When a worker is killed, a different one each time. Its replacement starts at once."""

END = 360.0
"""When the run ends, in seconds."""

LONGEST_CALL = 90.0

API_TIME = 0.1
"""Seconds one request to the provider or the slot pool takes the reaper."""

Handle: TypeAlias = Callable[[Worker, str, FakeStream], Coroutine[Any, Any, None]]
"""Handles one call on a worker until the caller hangs up, which raises ``StreamEnded``."""


class CallCenter:
    """The world outside the workers: the slots, and which calls are really still going."""

    def __init__(self, context: Context) -> None:
        self._clock = context.clock
        self._recorder = context.recorder
        self._taken: set[str] = set()
        self._ends: dict[str, float] = {}
        self._died: dict[str, float] = {}

    def take_slot(self, call_id: str, ends_at: float) -> bool:
        """Start a call that lasts until ``ends_at``, unless every slot is taken."""
        if len(self._taken) >= SLOTS:
            return False
        self._taken.add(call_id)
        self._ends[call_id] = ends_at
        self._update()
        return True

    def free_slot(self, call_id: str) -> None:
        """Give the call's slot back. Safe to call twice."""
        if call_id not in self._taken:
            return
        self._taken.remove(call_id)
        if call_id in self._died:
            self._recorder.count("reclaimed")
            self._recorder.observe("zombie", self._clock.monotonic() - self._died[call_id])
        self._update()

    def lose_worker(self, call_id: str, hangs_up_after: float) -> None:
        """Note that the call's worker died; the caller hangs up a little later."""
        now = self._clock.monotonic()
        self._died[call_id] = now
        self._ends[call_id] = min(self._ends[call_id], now + hangs_up_after)
        self._recorder.count("killed_sessions")
        self._update()

    def is_over(self, call_id: str) -> bool:
        """What the phone provider says about the call."""
        return self._clock.monotonic() >= self._ends[call_id]

    def zombie_seconds(self) -> float:
        """Time from each worker's death to its slots being freed, or to now, over all calls."""
        now = self._clock.monotonic()
        held = [now - died for call_id, died in self._died.items() if call_id in self._taken]
        return sum(self._recorder.values("zombie")) + sum(held)

    def _update(self) -> None:
        self._recorder.level("slots_taken", len(self._taken))
        self._recorder.level("zombie_slots", len(self._taken & self._died.keys()))


async def _no_lease(context: Context) -> Mapping[str, float]:
    async def handle(worker: Worker, call_id: str, stream: FakeStream) -> None:
        while True:
            await stream.receive()

    return await _take_calls(context, CallCenter(context), handle)


async def _lease_and_reaper(context: Context) -> Mapping[str, float]:
    clock, recorder = context.clock, context.recorder
    center = CallCenter(context)
    leases = MemoryLeaseStore(clock=clock)

    async def handle(worker: Worker, call_id: str, stream: FakeStream) -> None:
        supervisor = SessionSupervisor(
            KillableLeaseStore(leases, worker),
            owner=worker.name,
            listener=worker.listener(recorder.listener),
        )
        async with supervisor.session(call_id, legs={"caller": 5.0}) as session:
            while True:
                await stream.receive()
                session.beat("caller")

    async def reconcile(record: SessionRecord) -> Verdict:
        await clock.sleep(API_TIME)
        return "dead" if center.is_over(record.session_id) else "alive"

    async def free(session: DeadSession) -> None:
        await clock.sleep(API_TIME)
        center.free_slot(session.session_id)

    reaper = Reaper(
        leases,
        reconcile=reconcile,
        on_dead=free,
        rng=context.rng("reaper"),
        listener=recorder.listener,
    )
    async with reaper:
        metrics = await _take_calls(context, center, handle)
    freed = recorder.summaries()["zombie"]
    renewals = recorder.total("event.LeaseRenewed")
    return {
        **metrics,
        "freed_p50": freed.p50,
        "freed_max": freed.max,
        "found_alive": recorder.total("event.SessionOrphaned"),
        "lease_renewals": renewals,
        "renewals_per_call_minute": renewals / (sum(recorder.values("handled")) / 60),
    }


async def _take_calls(context: Context, center: CallCenter, handle: Handle) -> Mapping[str, float]:
    clock, recorder, calls = context.clock, context.recorder, context.rng("calls")
    workers = [Worker(f"worker-{n}") for n in range(WORKERS)]

    async def kill(n: int) -> None:
        await clock.sleep(KILLS[n])
        old, workers[n] = workers[n], Worker(f"worker-{n}-replacement")
        old.kill()

    async def take(i: int) -> None:
        # Drawn before anything runs, so both arms get the same calls.
        lasts = calls.uniform(30, LONGEST_CALL)
        hangs_up_after = calls.uniform(2, 20)
        call_id, worker = f"call-{i}", workers[i % WORKERS]
        started = clock.monotonic()
        stream = FakeStream(clock, context.rng(f"stream.{i}"), lasts=lasts)
        recorder.count("requests")
        if not center.take_slot(call_id, stream.ends_at):
            recorder.count("refused")
            recorder.count("failed")
            return
        try:
            await worker.run(handle(worker, call_id, stream))
        except StreamEnded:
            recorder.count("ok")
            center.free_slot(call_id)
        except WorkerKilled:  # a dead process frees nothing
            recorder.count("failed")
            center.lose_worker(call_id, hangs_up_after)
        recorder.observe("handled", clock.monotonic() - started)  # by a live worker

    kills = [asyncio.create_task(kill(n)) for n in range(len(KILLS))]
    started = await open_loop(
        clock, context.rng("arrivals"), rate=0.8, duration=END - LONGEST_CALL, handle=take
    )
    await asyncio.gather(*kills)
    await clock.sleep(END - clock.monotonic())
    return {
        "calls": started,
        "killed_sessions": recorder.total("killed_sessions"),
        "slots_reclaimed": recorder.total("reclaimed"),
        "zombie_seconds": center.zombie_seconds(),
        "refused_calls": recorder.total("refused"),
    }


S8 = Scenario(
    id="S8",
    title="Four workers killed, one a minute, each holding live calls",
    compares="no lease vs a lease and a reaper",
    key_metrics=(
        "zombie_seconds",
        "refused_calls",
        "calls",
        "killed_sessions",
        "slots_reclaimed",
        "freed_p50",
        "freed_max",
        "found_alive",
        "lease_renewals",
        "renewals_per_call_minute",
    ),
    arms=(
        Arm("before", "a killed worker's slots stay taken", _no_lease),
        Arm(
            "after",
            "a lease per call, and a reaper that frees dead workers' slots",
            _lease_and_reaper,
        ),
    ),
)
