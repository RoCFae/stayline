"""Property tests: duplicates and crashes, in any interleaving, on the memory store.

The guarantee under test is the one stayline documents, and no more: **at most one call per key
completes and records its result**, assuming no worker pauses for longer than ``lock_ttl``. Side
effects are a different matter: a worker that crashes *after* its side effect but *before* the
result is stored leaves no record, so a retry runs the operation again. The properties below
allow exactly that, and the dedicated tests at the end demonstrate it.

A crash is simulated the way a real one behaves: the crashed worker stops, makes no further
store calls (its release and renewals are dropped), and its lock expires after ``lock_ttl``.
"""

import asyncio
import contextlib
from collections import Counter
from dataclasses import dataclass, field
from typing import Literal

from hypothesis import given, settings
from hypothesis import strategies as st

from stayline.core import FakeClock, IdempotencyInProgress
from stayline.idempotency import FailureInfo, IdempotencyRecord, MemoryStore, idempotent

LOCK_TTL = 10.0
RESULT_TTL = 10_000.0


class WorkerCrashed(BaseException):
    """Stands in for a process dying: nothing after it runs in the worker."""


class CrashableStore(MemoryStore):
    """A memory store where a crashed worker's later calls never reach the data.

    It also counts how many results were recorded per key, which is what the guarantee is
    about.
    """

    def __init__(self, clock: FakeClock) -> None:
        super().__init__(clock=clock)
        self._token_of_task: dict[asyncio.Task[object], str] = {}
        self._dead: set[str] = set()
        self.recorded: Counter[str] = Counter()

    def crash_current_worker(self) -> None:
        task = asyncio.current_task()
        assert task is not None
        self._dead.add(self._token_of_task[task])

    async def acquire(
        self, key: str, *, fingerprint: str, token: str, lock_ttl: float
    ) -> IdempotencyRecord | None:
        record = await super().acquire(key, fingerprint=fingerprint, token=token, lock_ttl=lock_ttl)
        task = asyncio.current_task()
        if record is None and task is not None:
            self._token_of_task[task] = token
        return record

    async def renew(self, key: str, *, token: str, lock_ttl: float) -> bool:
        if token in self._dead:
            return False
        return await super().renew(key, token=token, lock_ttl=lock_ttl)

    async def complete(
        self,
        key: str,
        *,
        token: str,
        result: object,
        result_ttl: float,
        replayable: bool = True,
    ) -> bool:
        if token in self._dead:
            return False
        stored = await super().complete(
            key, token=token, result=result, result_ttl=result_ttl, replayable=replayable
        )
        if stored:
            self.recorded[key] += 1
        return stored

    async def fail(self, key: str, *, token: str, failure: FailureInfo, failure_ttl: float) -> bool:
        if token in self._dead:
            return False
        return await super().fail(key, token=token, failure=failure, failure_ttl=failure_ttl)

    async def release(self, key: str, *, token: str) -> bool:
        if token in self._dead:
            return False
        return await super().release(key, token=token)


Crash = Literal["none", "before_effect", "after_effect"]


@dataclass(frozen=True)
class Worker:
    key: str
    start: int
    before_effect: int
    after_effect: int
    crash: Crash


@dataclass
class Outcome:
    effects: Counter[str] = field(default_factory=Counter)
    crashed_after_effect: Counter[str] = field(default_factory=Counter)
    results: list[str] = field(default_factory=list)
    in_progress: int = 0


async def simulate(workers: list[Worker], *, wait: float) -> tuple[CrashableStore, Outcome]:
    clock = FakeClock()
    store = CrashableStore(clock)
    outcome = Outcome()

    @idempotent(
        store=store,
        key=lambda worker: worker.key,
        fingerprint=lambda worker: worker.key,  # every worker sends the same payload per key
        lock_ttl=LOCK_TTL,
        result_ttl=RESULT_TTL,
        wait=wait,
        wait_interval=1.0,
    )
    async def charge(worker: Worker) -> str:
        await clock.sleep(worker.before_effect)
        if worker.crash == "before_effect":
            store.crash_current_worker()
            raise WorkerCrashed
        outcome.effects[worker.key] += 1  # the side effect
        await clock.sleep(worker.after_effect)
        if worker.crash == "after_effect":
            outcome.crashed_after_effect[worker.key] += 1
            store.crash_current_worker()
            raise WorkerCrashed
        return f"charged {worker.key}"

    async def run(worker: Worker) -> None:
        await clock.sleep(worker.start)
        try:
            outcome.results.append(await charge(worker))
        except IdempotencyInProgress:
            outcome.in_progress += 1
        except WorkerCrashed:
            pass

    tasks = [asyncio.create_task(run(worker)) for worker in workers]
    await clock.run_until_idle(max_steps=100_000)
    await asyncio.gather(*tasks)
    return store, outcome


workers_strategy = st.lists(
    st.builds(
        Worker,
        key=st.sampled_from(["a", "b"]),
        start=st.integers(min_value=0, max_value=40),
        before_effect=st.integers(min_value=0, max_value=30),
        after_effect=st.integers(min_value=0, max_value=30),
        crash=st.sampled_from(["none", "none", "before_effect", "after_effect"]),
    ),
    min_size=1,
    max_size=6,
)


@settings(max_examples=300, deadline=None)  # virtual time: wall-clock limits mean nothing
@given(workers=workers_strategy, wait=st.sampled_from([0.0, 25.0, 200.0]))
def test_at_most_one_result_is_recorded_per_key(workers: list[Worker], wait: float) -> None:
    store, outcome = asyncio.run(simulate(workers, wait=wait))

    for key in ("a", "b"):
        # The guarantee: at most one call per key completes and records its result.
        assert store.recorded[key] <= 1
        # Side effects repeat only when a worker crashed after its effect and before the
        # result was stored: the documented limit, never otherwise.
        assert outcome.effects[key] <= 1 + outcome.crashed_after_effect[key]

    # Every caller that got an answer got the same answer for its key.
    assert set(outcome.results) <= {"charged a", "charged b"}
    # Every answer comes from a recorded result.
    for result in outcome.results:
        assert store.recorded[result.removeprefix("charged ")] == 1


@settings(max_examples=300, deadline=None)  # virtual time: wall-clock limits mean nothing
@given(
    workers=st.lists(
        st.builds(
            Worker,
            key=st.just("a"),
            start=st.integers(min_value=0, max_value=40),
            before_effect=st.integers(min_value=0, max_value=30),
            after_effect=st.integers(min_value=0, max_value=30),
            crash=st.just("none"),
        ),
        min_size=2,
        max_size=8,
    ),
    wait=st.sampled_from([0.0, 25.0, 200.0]),
)
def test_without_crashes_duplicates_never_repeat_the_effect(
    workers: list[Worker], wait: float
) -> None:
    store, outcome = asyncio.run(simulate(workers, wait=wait))

    assert outcome.effects["a"] == 1
    assert store.recorded["a"] == 1
    # Each duplicate either got the stored result or was told the first call was running.
    assert len(outcome.results) + outcome.in_progress == len(workers)
    assert set(outcome.results) == {"charged a"}


# --- the documented limit: crash after the effect, before the result is stored ----------------


async def test_a_crash_after_the_effect_lets_a_retry_repeat_it() -> None:
    """S5: the side effect happens twice. This is the honest limit of the guarantee.

    The first worker charges the card, then dies before recording the result. Its lock expires
    after ``lock_ttl``, and the retry sees no record: from the store's point of view the first
    attempt never finished. The operation runs again, and the card is charged twice. Exactly one
    result is still recorded.
    """
    first = Worker(key="a", start=0, before_effect=1, after_effect=1, crash="after_effect")
    retry = Worker(key="a", start=5, before_effect=1, after_effect=1, crash="none")
    store, outcome = await simulate([first, retry], wait=200.0)

    assert outcome.effects["a"] == 2  # the documented duplicate effect
    assert store.recorded["a"] == 1  # still at most one recorded result
    assert outcome.results == ["charged a"]


async def test_a_crash_before_the_effect_does_not_repeat_it() -> None:
    first = Worker(key="a", start=0, before_effect=1, after_effect=1, crash="before_effect")
    retry = Worker(key="a", start=5, before_effect=1, after_effect=1, crash="none")
    store, outcome = await simulate([first, retry], wait=200.0)

    assert outcome.effects["a"] == 1
    assert store.recorded["a"] == 1


async def test_a_downstream_idempotency_key_absorbs_the_repeated_call() -> None:
    """The fix for the S5 duplicate: the downstream system deduplicates by the same key.

    stayline cannot make the charge itself exactly-once. Passing the idempotency key on to a
    payment provider that enforces it turns the repeated call into a no-op there.
    """
    clock = FakeClock()
    store = CrashableStore(clock)
    provider_charges: dict[str, int] = {}  # a downstream service that honors idempotency keys

    @idempotent(store=store, key=lambda key: key, lock_ttl=LOCK_TTL, wait=200.0)
    async def charge(key: str) -> str:
        provider_charges.setdefault(key, 100)  # charged once per key, however often it is asked
        await clock.sleep(1)
        if len(attempts) == 1:
            store.crash_current_worker()
            raise WorkerCrashed
        return "charged"

    attempts: list[float] = []

    async def worker(start: float) -> None:
        await clock.sleep(start)
        attempts.append(clock.monotonic())
        with contextlib.suppress(WorkerCrashed):
            await charge("order-1")

    tasks = [asyncio.create_task(worker(0)), asyncio.create_task(worker(5))]
    await clock.run_until_idle()
    await asyncio.gather(*tasks)

    assert attempts == [0.0, 5.0]  # the operation ran twice
    assert provider_charges == {"order-1": 100}  # but the customer was charged once
    assert store.recorded["order-1"] == 1
