"""S9: after a worker dies, can its calls be cleaned up without asking whether they are over?

Workers are killed while they hold live calls. Some callers hang up soon after. The others stay on
the line, for example because the provider moved them to a person, so those calls go on with nobody
supervising them. A reaper finds the dead workers' leases, and the arms differ in what its
``reconcile`` does:

- **assume dead** never asks. It frees every slot at once, those of live calls too.
- **ask the provider** asks the phone provider, which is unreachable for a minute: requests hang.
- **ask a provider that is sometimes wrong** adds a provider that now and then says a live call is
  over. Nothing in stayline can tell that answer from a correct one. ``FALSE_DEAD`` is an arbitrary
  parameter, not a measurement of any real provider.

In both arms that ask, the provider also notices hangups late: a call that ended may be listed as
alive for up to ``LISTING_LAG`` seconds more. That costs time, not calls.
"""

import asyncio
import math
from collections.abc import Mapping
from typing import Literal, TypeAlias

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

__all__ = ["ASK", "ASK_WRONG", "ASSUME_DEAD", "S9"]

ASSUME_DEAD = "assume dead"
"""The arm whose ``reconcile`` never asks anyone."""

ASK = "ask the provider"
"""The arm that asks the provider, whose answers are correct when they come."""

ASK_WRONG = "ask a provider that is sometimes wrong"
"""The arm whose provider sometimes says that a live call is over."""

WORKERS = 4

KILLS = (60.0, 120.0, 180.0, 240.0)
"""When a worker is killed, a different one each time. Its replacement starts at once."""

OUTAGE = (125.0, 185.0)
"""When the provider is unreachable: a minute, starting just after the second kill."""

OUTAGE_MODE: Literal["hang", "refuse"] = "hang"
"""Whether a request during the outage gets no answer at all, or an error at once."""

CONCURRENCY = 1
"""How many calls the reaper checks at a time. 1 is its default."""

LISTING_LAG = 30.0
"""The provider notices a hangup up to this many seconds late."""

FALSE_DEAD = 0.05
"""How often, per check, the wrong provider says that a live call is over. An arbitrary value."""

ARRIVALS_END = 240.0

LONGEST_CALL = 240.0

END = 540.0
"""When the run ends, in seconds: long after the last call."""

API_TIME = 0.1
"""Seconds one request to the provider or the slot pool takes the reaper."""

Answers: TypeAlias = Literal["none", "correct", "sometimes wrong"]


class Calls:
    """What is really going on: which calls are live, who still holds a slot, and why it ended."""

    def __init__(self, context: Context) -> None:
        self._clock = context.clock
        self._recorder = context.recorder
        self._ends: dict[str, float] = {}
        self._died: dict[str, float] = {}
        self._freed: set[str] = set()

    def start(self, call_id: str, ends_at: float) -> None:
        """Start a call whose caller will hang up at ``ends_at``."""
        self._ends[call_id] = ends_at

    def lose_worker(self, call_id: str, hangs_up_after: float) -> None:
        """Note that the call's worker died; the caller hangs up a little later, or stays."""
        now = self._clock.monotonic()
        self._died[call_id] = now
        self._ends[call_id] = min(self._ends[call_id], now + hangs_up_after)
        self._recorder.count("killed_sessions")

    def ended_at(self, call_id: str) -> float:
        """When the caller hangs up, or hung up."""
        return self._ends[call_id]

    def clean_up(self, call_id: str) -> None:
        """Free a dead worker's slot. If the caller is still talking, this ends the call."""
        if call_id in self._freed:
            self._recorder.count("cleaned_twice")
            return
        self._freed.add(call_id)
        now, ended = self._clock.monotonic(), self._ends[call_id]
        if now < ended:
            self._recorder.count("wrongly_ended")
            self._ends[call_id] = now
        else:
            self._recorder.count("stale_freed")
            self._recorder.observe("stale", now - ended)

    def unsupervised_minutes(self) -> float:
        """How long calls went on after their worker died, added up, in minutes."""
        return sum(self._ends[call_id] - died for call_id, died in self._died.items()) / 60


async def _assume_dead(context: Context) -> Mapping[str, float]:
    return await _run(context, "none")


async def _ask(context: Context) -> Mapping[str, float]:
    return await _run(context, "correct")


async def _ask_wrong(context: Context) -> Mapping[str, float]:
    return await _run(context, "sometimes wrong")


async def _run(context: Context, answers: Answers) -> Mapping[str, float]:
    clock, recorder = context.clock, context.recorder
    calls = Calls(context)
    leases = MemoryLeaseStore(clock=clock)

    async def ask_provider(record: SessionRecord) -> Verdict:
        recorder.count("checks")
        if OUTAGE[0] <= clock.monotonic() < OUTAGE[1]:
            recorder.count("unanswered")
            if OUTAGE_MODE == "refuse":
                raise ConnectionRefusedError("the provider is down")
            await asyncio.Event().wait()  # no answer: the reaper's own timeout ends this
        await clock.sleep(API_TIME)
        call_id, now = record.session_id, clock.monotonic()
        if now < calls.ended_at(call_id):
            false_dead = context.rng(f"answer.{call_id}.{now}").random() < FALSE_DEAD
            return "dead" if answers == "sometimes wrong" and false_dead else "alive"
        lag = context.rng(f"lag.{call_id}").uniform(0, LISTING_LAG)
        return "dead" if now >= calls.ended_at(call_id) + lag else "alive"

    async def assume_dead(record: SessionRecord) -> Verdict:
        return "dead"

    async def clean_up(session: DeadSession) -> None:
        await clock.sleep(API_TIME)
        calls.clean_up(session.session_id)

    reaper = Reaper(
        leases,
        reconcile=assume_dead if answers == "none" else ask_provider,
        on_dead=clean_up,
        concurrency=CONCURRENCY,
        rng=context.rng("reaper"),
        listener=recorder.listener,
    )
    async with reaper:
        started = await _take_calls(context, calls, leases)
        await clock.sleep(END - clock.monotonic())
    stale = recorder.summaries()["stale"]
    return {
        "calls": started,
        "killed_sessions": recorder.total("killed_sessions"),
        "wrongly_ended": recorder.total("wrongly_ended"),
        "stale_freed": recorder.total("stale_freed"),
        "stale_p50": stale.p50,
        "stale_max": stale.max,
        "cleaned_twice": recorder.total("cleaned_twice"),
        "checks": recorder.total("checks"),
        "unanswered": recorder.total("unanswered"),
        "alarms": recorder.total("event.SessionUnresolved"),
        "unsupervised_minutes": calls.unsupervised_minutes(),
    }


async def _take_calls(context: Context, calls: Calls, leases: MemoryLeaseStore) -> int:
    clock, recorder, draws = context.clock, context.recorder, context.rng("calls")
    workers = [Worker(f"worker-{n}") for n in range(WORKERS)]

    async def kill(n: int) -> None:
        await clock.sleep(KILLS[n])
        old, workers[n] = workers[n], Worker(f"worker-{n}-replacement")
        old.kill()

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

    async def take(i: int) -> None:
        # Drawn before anything runs, so every arm gets the same calls.
        lasts = draws.uniform(60, LONGEST_CALL)
        stays, patience = draws.random() < 0.5, draws.uniform(2, 20)
        call_id, worker = f"call-{i}", workers[i % WORKERS]
        stream = FakeStream(clock, context.rng(f"stream.{i}"), lasts=lasts, interval=2)
        calls.start(call_id, stream.ends_at)
        recorder.count("requests")
        try:
            await worker.run(handle(worker, call_id, stream))
        except StreamEnded:
            recorder.count("ok")
        except WorkerKilled:
            recorder.count("failed")
            calls.lose_worker(call_id, math.inf if stays else patience)

    kills = [asyncio.create_task(kill(n)) for n in range(len(KILLS))]
    started = await open_loop(
        clock, context.rng("arrivals"), rate=0.4, duration=ARRIVALS_END, handle=take
    )
    await asyncio.gather(*kills)
    return started


S9 = Scenario(
    id="S9",
    title="Workers killed while some callers stay on the line; the provider is down for 60 s",
    compares="assuming a call is over vs asking the provider",
    key_metrics=(
        "wrongly_ended",
        "stale_freed",
        "stale_p50",
        "stale_max",
        "killed_sessions",
        "cleaned_twice",
        "checks",
        "unanswered",
        "alarms",
        "unsupervised_minutes",
    ),
    arms=(
        Arm(ASSUME_DEAD, "reconcile always answers dead", _assume_dead),
        Arm(ASK, "reconcile asks the provider", _ask),
        Arm(ASK_WRONG, "the same, and 5% of answers about live calls are wrong", _ask_wrong),
    ),
)
