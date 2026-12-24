"""The reaper on the fake clock: one pass (reconcile, clean up, orphaned and unknown sessions)
and the loop that repeats it."""

import asyncio
import logging
import random
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

from stayline.core import FakeClock, OperationTimeout
from stayline.supervision import (
    DeadSession,
    MemoryLeaseStore,
    Reaper,
    ReapSummary,
    SessionRecord,
    Verdict,
)
from stayline.telemetry import (
    Event,
    ReapFailed,
    SessionOrphaned,
    SessionReaped,
    SessionUnresolved,
)

Answer = Verdict | Callable[[], Awaitable[Verdict]]


class Env:
    """A memory lease store on a fake clock, a source of truth and a cleanup that records calls."""

    def __init__(self) -> None:
        self.clock = FakeClock()
        self.store = MemoryLeaseStore(clock=self.clock)
        self.events: list[Event] = []
        self.answers: dict[str, Answer] = {}
        self.asked: list[str] = []
        self.cleaned: list[DeadSession] = []
        self.cleanup_time = 0.0
        self.cleanup_error: Exception | None = None
        self.orphans: list[SessionRecord] = []

    async def reconcile(self, record: SessionRecord) -> Verdict:
        self.asked.append(record.session_id)
        answer = self.answers.get(record.session_id, "dead")
        return answer if isinstance(answer, str) else await answer()

    async def on_dead(self, session: DeadSession) -> None:
        if self.cleanup_time:
            await self.clock.sleep(self.cleanup_time)
        if self.cleanup_error is not None:
            raise self.cleanup_error
        self.cleaned.append(session)

    async def on_orphaned(self, record: SessionRecord) -> None:
        self.orphans.append(record)

    def reaper(self, **kwargs: Any) -> Reaper:
        kwargs.setdefault("on_orphaned", self.on_orphaned)
        return Reaper(
            self.store,
            reconcile=self.reconcile,
            on_dead=self.on_dead,
            listener=self.events.append,
            **kwargs,
        )

    async def dead_worker(self, *session_ids: str, ttl: float = 15, owner: str = "w1") -> None:
        """Start sessions on a worker, then let it die: its leases expire."""
        for session_id in session_ids:
            await self.store.acquire(session_id, token=f"t-{session_id}", owner=owner, ttl=ttl)
        await self.clock.advance(ttl)

    async def run(self, reaper: Reaper) -> ReapSummary:
        """One pass, letting fake time run while it waits on timeouts or slow callbacks."""
        task = asyncio.create_task(reaper.run_once())
        await self.clock.run_until_idle()
        return await task

    def of(self, kind: type[Event]) -> list[Any]:
        return [event for event in self.events if isinstance(event, kind)]

    async def listed(self) -> list[str]:
        return [record.session_id for record in await self.store.list_expired()]


@pytest.fixture
def env() -> Env:
    return Env()


# --- dead sessions --------------------------------------------------------------------------


async def test_a_dead_session_is_cleaned_up_and_its_lease_removed(env: Env) -> None:
    await env.dead_worker("call-1")
    reaper = env.reaper(name="reaper-a")

    assert await env.run(reaper) == ReapSummary(reaped=("call-1",))
    assert [session.session_id for session in env.cleaned] == ["call-1"]
    assert await env.store.get("call-1") is None
    [event] = env.of(SessionReaped)
    assert (event.policy_name, event.session_id, event.owner, event.attempt) == (
        "reaper-a",
        "call-1",
        "w1",
        0,
    )
    assert event.at == env.clock.monotonic()


async def test_the_dead_session_carries_the_lease_record_s_evidence(env: Env) -> None:
    started = env.clock.now()
    await env.store.acquire("call-1", token="t1", owner="w1", ttl=15, metadata={"vendor": "conn-7"})
    await env.clock.advance(5)
    seen = {"caller": started - 20.0, "model": started + 4.0}  # the caller went quiet long ago
    await env.store.renew("call-1", token="t1", ttl=15, last_seen=seen)
    await env.clock.advance(18)  # the worker died after that renewal; the lease expired at 20

    await env.run(env.reaper())
    assert env.cleaned == [
        DeadSession(
            session_id="call-1",
            owner="w1",
            metadata={"vendor": "conn-7"},
            last_seen=seen,
            first_silent_leg="caller",
            evidence_age=18.0,  # measured on the store's clock, from the last renewal
            started_at=started,
        )
    ]
    assert env.of(SessionReaped)[0].first_silent_leg == "caller"


@pytest.mark.parametrize(
    ("gap", "first"),
    [
        (5.0, None),  # within tie_window + lease_ttl / 3 = 0.5 + 5: cannot be told apart
        (5.6, "model"),
    ],
)
async def test_the_tie_window_widens_by_a_third_of_the_lease_ttl(
    env: Env, gap: float, first: str | None
) -> None:
    await env.store.acquire("call-1", token="t1", owner="w1", ttl=15)
    await env.store.renew(
        "call-1", token="t1", ttl=15, last_seen={"caller": 100.0 + gap, "model": 100.0}
    )
    await env.clock.advance(15)
    await env.run(env.reaper())
    assert env.cleaned[0].first_silent_leg == first


async def test_a_record_without_a_renewal_time_has_no_evidence_age(env: Env) -> None:
    class OldRecords(MemoryLeaseStore):
        async def claim_expired(
            self, session_id: str, *, token: str, claim_ttl: float
        ) -> SessionRecord | None:
            record = await super().claim_expired(session_id, token=token, claim_ttl=claim_ttl)
            return record and SessionRecord(session_id=record.session_id, owner=record.owner)

    env.store = OldRecords(clock=env.clock)
    await env.dead_worker("call-1")
    await env.run(env.reaper())
    assert env.cleaned[0].evidence_age is None


async def test_live_sessions_are_left_alone(env: Env) -> None:
    await env.store.acquire("live", token="t1", owner="w1", ttl=15)
    assert await env.run(env.reaper()) == ReapSummary()
    assert env.asked == []
    assert await env.store.renew("live", token="t1", ttl=15, last_seen={})


# --- failed cleanup -------------------------------------------------------------------------


async def test_a_failed_cleanup_is_retried_once_the_claim_expires(
    env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    await env.dead_worker("call-1")
    reaper = env.reaper(claim_ttl=60)
    env.cleanup_error = ConnectionError("provider API down")

    assert await env.run(reaper) == ReapSummary(failed=("call-1",))
    [event] = env.of(ReapFailed)
    assert event.error is env.cleanup_error
    assert event.owner == "w1"
    assert "could not finish with session 'call-1'" in caplog.text
    assert await env.listed() == []  # still claimed: no reaper retries it at once
    assert await env.run(reaper) == ReapSummary()

    env.cleanup_error = None
    await env.clock.advance(60)  # the claim expires
    assert await env.run(reaper) == ReapSummary(reaped=("call-1",))
    assert env.asked == ["call-1", "call-1"]  # checked and cleaned up a second time


async def test_a_cleanup_past_its_timeout_is_cancelled_and_retried(env: Env) -> None:
    await env.dead_worker("call-1")
    env.cleanup_time = 100
    reaper = env.reaper(on_dead_timeout=30)

    started = env.clock.monotonic()
    assert await env.run(reaper) == ReapSummary(failed=("call-1",))
    assert env.clock.monotonic() - started == 30
    assert isinstance(env.of(ReapFailed)[0].error, OperationTimeout)
    assert env.cleaned == []
    assert await env.store.get("call-1") is not None


async def test_a_store_error_for_one_session_does_not_stop_the_others(env: Env) -> None:
    class Flaky(MemoryLeaseStore):
        async def claim_expired(
            self, session_id: str, *, token: str, claim_ttl: float
        ) -> SessionRecord | None:
            if session_id == "bad":
                raise ConnectionError("store unreachable")
            return await super().claim_expired(session_id, token=token, claim_ttl=claim_ttl)

    env.store = Flaky(clock=env.clock)
    await env.dead_worker("bad", "good")
    assert await env.run(env.reaper()) == ReapSummary(reaped=("good",), failed=("bad",))
    assert [event.session_id for event in env.of(ReapFailed)] == ["bad"]


async def test_a_store_error_while_listing_propagates(env: Env) -> None:
    class Down(MemoryLeaseStore):
        async def list_expired(self, *, limit: int = 100) -> list[SessionRecord]:
            raise ConnectionError("store unreachable")

    env.store = Down(clock=env.clock)
    with pytest.raises(ConnectionError):
        await env.run(env.reaper())


# --- orphaned sessions ----------------------------------------------------------------------


async def test_an_orphaned_session_is_extended_reported_and_handed_on(
    env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    await env.dead_worker("call-1")
    env.answers["call-1"] = "alive"
    reaper = env.reaper(extend_ttl=15)

    assert await env.run(reaper) == ReapSummary(orphaned=("call-1",))
    assert env.cleaned == []
    assert [record.session_id for record in env.orphans] == ["call-1"]
    [event] = env.of(SessionOrphaned)
    assert (event.session_id, event.owner, event.count) == ("call-1", "w1", 1)
    assert "nobody supervises it" in caplog.text

    assert await env.listed() == []  # extended: not checked again at once
    await env.clock.advance(15)
    assert await env.run(reaper) == ReapSummary(orphaned=("call-1",))
    assert [event.count for event in env.of(SessionOrphaned)] == [1, 2]  # a running count


async def test_an_owner_that_was_only_slow_keeps_its_session(env: Env) -> None:
    await env.dead_worker("call-1")
    env.answers["call-1"] = "alive"
    await env.run(env.reaper())
    assert await env.store.renew("call-1", token="t-call-1", ttl=15, last_seen={})


async def test_on_orphaned_is_optional_and_its_errors_are_logged(
    env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    async def broken(record: SessionRecord) -> None:
        raise RuntimeError("pager down")

    await env.dead_worker("a", "b")
    env.answers.update(a="alive", b="alive")
    assert await env.run(env.reaper(on_orphaned=None)) == ReapSummary(orphaned=("a", "b"))
    assert env.orphans == []
    await env.clock.advance(15)  # the extended leases expire again
    assert await env.run(env.reaper(on_orphaned=broken)) == ReapSummary(orphaned=("a", "b"))
    assert "on_orphaned for session 'a' failed" in caplog.text


async def test_orphan_counts_are_forgotten_for_sessions_long_gone(env: Env) -> None:
    reaper = env.reaper()
    await env.dead_worker("call-1")
    env.answers["call-1"] = "alive"
    await env.run(reaper)
    assert await env.store.release("call-1", token="t-call-1")  # the owner came back and ended

    await env.clock.advance(1000)
    await env.run(reaper)
    await env.dead_worker("call-1")  # the same ID, much later, orphaned again
    await env.run(reaper)
    assert [event.count for event in env.of(SessionOrphaned)] == [1, 1]


# --- unknown sessions -----------------------------------------------------------------------


async def test_an_unknown_session_is_handed_back_and_checked_again_next_pass(env: Env) -> None:
    await env.dead_worker("call-1")
    env.answers["call-1"] = "unknown"
    reaper = env.reaper(claim_ttl=60)

    assert await env.run(reaper) == ReapSummary(unknown=("call-1",))
    assert await env.listed() == ["call-1"]  # unclaimed: not hidden for claim_ttl
    assert await env.run(reaper) == ReapSummary(unknown=("call-1",))
    assert env.asked == ["call-1", "call-1"]


async def failing() -> Verdict:
    raise ConnectionError("provider API down")


async def nonsense() -> Verdict:
    return "probably dead"  # type: ignore[return-value]


@pytest.mark.parametrize("answer", [failing, nonsense], ids=["error", "bad answer"])
async def test_a_failing_or_bad_answer_counts_as_unknown(
    env: Env, answer: Answer, caplog: pytest.LogCaptureFixture
) -> None:
    await env.dead_worker("call-1")
    env.answers["call-1"] = answer
    assert await env.run(env.reaper()) == ReapSummary(unknown=("call-1",))
    assert "counting it as unknown" in caplog.text
    assert env.of(ReapFailed) == []


async def test_a_slow_answer_times_out_as_unknown(env: Env) -> None:
    async def slow() -> Verdict:
        await env.clock.sleep(100)
        return "dead"

    await env.dead_worker("call-1")
    env.answers["call-1"] = slow
    started = env.clock.monotonic()
    assert await env.run(env.reaper(reconcile_timeout=10)) == ReapSummary(unknown=("call-1",))
    assert env.clock.monotonic() - started == 10
    assert env.cleaned == []


async def test_unresolved_is_reported_once_per_streak(env: Env) -> None:
    await env.dead_worker("call-1")
    env.answers["call-1"] = "unknown"
    reaper = env.reaper(max_unknown=3)

    for _ in range(5):
        await env.run(reaper)
    [event] = env.of(SessionUnresolved)
    assert (event.session_id, event.owner, event.count) == ("call-1", "w1", 3)
    assert event.limit == "count"


async def test_a_definite_answer_starts_the_unknown_count_again(env: Env) -> None:
    await env.dead_worker("call-1")
    reaper = env.reaper(max_unknown=3, extend_ttl=15)
    env.answers["call-1"] = "unknown"
    await env.run(reaper)
    await env.run(reaper)
    env.answers["call-1"] = "alive"
    await env.run(reaper)
    await env.clock.advance(15)

    env.answers["call-1"] = "unknown"
    await env.run(reaper)
    await env.run(reaper)
    assert env.of(SessionUnresolved) == []  # only 2 in a row since the "alive"
    await env.run(reaper)
    assert [event.count for event in env.of(SessionUnresolved)] == [3]


# --- sessions without an answer for too long ------------------------------------------------


async def hang() -> Verdict:
    await asyncio.Event().wait()  # until the reaper's reconcile_timeout
    raise AssertionError("unreachable")


async def test_with_a_hanging_provider_the_first_alarm_comes_close_to_the_threshold(
    env: Env,
) -> None:
    # One pass over 12 hanging checks takes 2 minutes, so no session gets a second check, and no
    # new pass starts, before the alarm is due.
    names = [f"s{n}" for n in range(12)]
    env.answers = dict.fromkeys(names, hang)
    await env.dead_worker(*names)
    started = env.clock.monotonic()
    async with env.reaper(jitter=0):
        await env.clock.advance(69)  # the first unknown answer comes at 10 s
        assert env.of(SessionUnresolved) == []
        await env.clock.advance(11)
        first = env.of(SessionUnresolved)[0]
        assert (first.session_id, first.count, first.limit) == ("s0", 1, "age")
        assert 70 <= first.at - started <= 80
        # Then one per session, and none again on later passes.
        await env.clock.advance(1000)
    assert sorted(event.session_id for event in env.of(SessionUnresolved)) == sorted(names)
    assert {event.limit for event in env.of(SessionUnresolved)} == {"age"}


async def test_a_provider_that_refuses_at_once_reaches_the_count_first(env: Env) -> None:
    await env.dead_worker("call-1")
    env.answers["call-1"] = "unknown"
    started = env.clock.monotonic()
    async with env.reaper(jitter=0):
        await env.clock.advance(300)
    [event] = env.of(SessionUnresolved)
    assert (event.at - started, event.count, event.limit) == (20, 5, "count")


async def test_the_age_alarm_can_be_turned_off(env: Env) -> None:
    await env.dead_worker("call-1")
    env.answers["call-1"] = "unknown"
    async with env.reaper(jitter=0, unresolved_after=None, max_unknown=50):
        await env.clock.advance(200)
        assert env.of(SessionUnresolved) == []
        await env.clock.advance(100)
    assert [event.limit for event in env.of(SessionUnresolved)] == ["count"]


@pytest.mark.parametrize("answer", ["dead", "alive"])
async def test_a_late_answer_clears_the_record_and_no_alarm_comes(
    env: Env, answer: Verdict
) -> None:
    await env.dead_worker("call-1")
    env.answers["call-1"] = hang
    async with env.reaper(jitter=0):
        await env.clock.advance(50)  # unanswered since 10 s
        assert len(env.asked) >= 3
        env.answers["call-1"] = answer
        await env.clock.advance(300)
    assert env.of(SessionUnresolved) == []


async def test_a_definite_answer_starts_the_age_again_and_allows_a_new_alarm(env: Env) -> None:
    await env.dead_worker("call-1")
    env.answers["call-1"] = "unknown"
    async with env.reaper(jitter=0, max_unknown=1000):
        await env.clock.advance(62)
        assert len(env.of(SessionUnresolved)) == 1
        env.answers["call-1"] = "alive"
        await env.clock.advance(10)
        env.answers["call-1"] = "unknown"
        asked = len(env.asked)
        await env.clock.advance(60)
        assert len(env.asked) > asked
        assert len(env.of(SessionUnresolved)) == 1  # the new streak is younger than 60 s
        await env.clock.advance(30)
    assert [event.limit for event in env.of(SessionUnresolved)] == ["age", "age"]


async def test_no_alarm_for_a_session_another_reaper_resolved(env: Env) -> None:
    await env.dead_worker("call-1")
    env.answers["call-1"] = "unknown"
    first, second = env.reaper(name="r1"), env.reaper(name="r2")
    await env.run(first)
    env.answers["call-1"] = "dead"
    assert (await env.run(second)).reaped == ("call-1",)
    await env.clock.advance(60)
    await env.run(first)
    assert env.of(SessionUnresolved) == []


async def test_a_pass_longer_than_the_reaper_s_memory_keeps_its_counts(env: Env) -> None:
    # 20 hanging checks take 200 s; a session is forgotten after 160 s without news.
    names = [f"s{n}" for n in range(20)]
    env.answers = dict.fromkeys(names, hang)
    await env.dead_worker(*names)
    async with env.reaper(jitter=0, unresolved_after=None, max_unknown=2):
        await env.clock.advance(1000)
    events = env.of(SessionUnresolved)
    assert sorted(event.session_id for event in events) == sorted(names)
    assert {event.count for event in events} == {2}


async def test_slow_alarm_handling_in_its_own_task_does_not_hold_up_the_reaper(env: Env) -> None:
    paging: list[asyncio.Task[None]] = []

    def listener(event: Event) -> None:
        if isinstance(event, SessionUnresolved):
            paging.append(asyncio.create_task(env.clock.sleep(10_000)))

    await env.dead_worker("stuck", "ends-later")
    env.answers.update({"stuck": "unknown", "ends-later": "unknown"})
    reaper = Reaper(
        env.store, reconcile=env.reconcile, on_dead=env.on_dead, jitter=0, listener=listener
    )
    async with reaper:
        await env.clock.advance(25)
        assert len(paging) == 2
        env.answers["ends-later"] = "dead"
        await env.clock.advance(5)
        assert [session.session_id for session in env.cleaned] == ["ends-later"]
    for task in paging:
        assert not task.done()
        task.cancel()


async def test_a_store_error_while_looking_for_overdue_sessions_does_not_stop_the_pass(
    env: Env, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    names = [f"s{n}" for n in range(12)]
    env.answers = dict.fromkeys(names, hang)
    await env.dead_worker(*names)
    listing, calls = env.store.list_expired, 0

    async def flaky(*, limit: int = 100) -> list[SessionRecord]:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise ConnectionError("store unreachable")
        return await listing(limit=limit)

    monkeypatch.setattr(env.store, "list_expired", flaky)
    summary = await env.run(env.reaper())
    assert summary.unknown == tuple(names)
    assert "could not look for unresolved sessions" in caplog.text
    assert env.of(SessionUnresolved)[0].session_id == "s0"  # raised at the next look


# --- several sessions and reapers -----------------------------------------------------------


async def test_a_pass_takes_on_at_most_limit_sessions_longest_expired_first(env: Env) -> None:
    for i, session_id in enumerate(["a", "b", "c"]):
        await env.store.acquire(session_id, token="t", owner="w1", ttl=10 + i)
    await env.clock.advance(20)
    assert await env.run(env.reaper(limit=2)) == ReapSummary(reaped=("a", "b"))
    assert await env.listed() == ["c"]


@pytest.mark.parametrize(("concurrency", "took"), [(1, 4.0), (2, 2.0), (4, 1.0)])
async def test_concurrency_bounds_how_many_sessions_are_handled_at_once(
    env: Env, concurrency: int, took: float
) -> None:
    await env.dead_worker("a", "b", "c", "d")
    env.cleanup_time = 1.0
    started = env.clock.monotonic()
    summary = await env.run(env.reaper(concurrency=concurrency))
    assert summary == ReapSummary(reaped=("a", "b", "c", "d"))
    assert env.clock.monotonic() - started == took


async def test_two_reapers_never_clean_up_the_same_session(env: Env) -> None:
    await env.dead_worker("a", "b", "c")
    env.cleanup_time = 1.0
    first, second = env.reaper(name="r1"), env.reaper(name="r2")

    tasks = [asyncio.create_task(first.run_once()), asyncio.create_task(second.run_once())]
    await env.clock.run_until_idle()
    one, two = [await task for task in tasks]
    assert sorted(one.reaped + two.reaped) == ["a", "b", "c"]
    assert sorted(one.skipped + two.skipped) == ["a", "b", "c"]  # each lost the other's
    assert sorted(session.session_id for session in env.cleaned) == ["a", "b", "c"]


async def test_a_slow_pass_claims_each_session_only_when_its_turn_comes(env: Env) -> None:
    # A provider that hangs makes one pass over 12 sessions last 2 minutes, twice the claim's
    # 60 s. Claimed up front, the last ones would expire and be handled twice.
    names = [f"s{n}" for n in range(12)]
    recovers_at = env.clock.monotonic() + 15 + 75
    checking: set[str] = set()

    def answer(name: str) -> Callable[[], Awaitable[Verdict]]:
        async def check() -> Verdict:
            assert name not in checking, "two reapers are checking the same session"
            checking.add(name)
            try:
                if env.clock.monotonic() < recovers_at:
                    await asyncio.Event().wait()  # hangs until reconcile_timeout
                return "dead"
            finally:
                checking.remove(name)

        return check

    env.answers = {name: answer(name) for name in names}
    env.cleanup_time = 29  # just under on_dead_timeout, so a claim is held as long as possible
    await env.dead_worker(*names)
    async with env.reaper(name="r1", jitter=0), env.reaper(name="r2", jitter=0):
        await env.clock.advance(1)
        assert len(await env.store.list_expired()) == 10  # one claimed by each reaper
        await env.clock.advance(600)
    assert sorted(session.session_id for session in env.cleaned) == sorted(names)
    assert not [event for event in env.events if isinstance(event, ReapFailed)]


async def test_cancelling_a_pass_leaves_its_claims_to_expire(env: Env) -> None:
    await env.dead_worker("call-1")
    env.cleanup_time = 5
    reaper = env.reaper(claim_ttl=60)
    task = asyncio.create_task(reaper.run_once())
    await env.clock.advance(1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await env.listed() == []
    await env.clock.advance(60)
    assert await env.listed() == ["call-1"]


# --- configuration --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"interval": 0}, "interval must be a positive"),
        ({"claim_ttl": float("inf")}, "claim_ttl must be a positive"),
        ({"on_dead_timeout": -1}, "on_dead_timeout must be a positive"),
        ({"reconcile_timeout": float("nan")}, "reconcile_timeout must be a positive"),
        ({"extend_ttl": 0}, "extend_ttl must be a positive"),
        ({"unresolved_after": 0}, "unresolved_after must be a positive"),
        ({"unresolved_after": float("inf")}, "unresolved_after must be a positive"),
        ({"tie_window": -0.1}, "tie_window must be"),
        ({"jitter": -0.1}, "jitter must be at least 0"),
        ({"jitter": 1.0}, "less than 1"),
        ({"max_unknown": 0}, "max_unknown must be at least 1"),
        ({"concurrency": 0}, "concurrency must be at least 1"),
        ({"limit": 0}, "limit must be at least 1"),
        ({"on_dead_timeout": 60}, "must be less than claim_ttl"),
        ({"claim_ttl": 40}, "must be less than claim_ttl"),  # 10 + 30 is not less than 40
    ],
)
def test_bad_settings_are_rejected(env: Env, kwargs: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        env.reaper(**kwargs)


def test_the_defaults(env: Env) -> None:
    reaper = env.reaper()
    assert (reaper.interval, reaper.claim_ttl, reaper.on_dead_timeout) == (5.0, 60.0, 30.0)
    assert (reaper.reconcile_timeout, reaper.extend_ttl, reaper.max_unknown) == (10.0, 15.0, 5)
    assert (reaper.concurrency, reaper.limit, reaper.tie_window) == (1, 100, 0.5)
    assert (reaper.jitter, reaper.unresolved_after) == (0.1, 60.0)
    assert reaper.name == "reaper"
    assert reaper.clock is env.clock  # taken from the store
    assert repr(reaper) == f"Reaper(name='reaper', store={env.store!r}, interval=5)"


def test_an_explicit_clock_wins(env: Env) -> None:
    other = FakeClock()
    assert env.reaper(clock=other).clock is other


async def test_logs_go_to_the_stayline_logger(env: Env, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger="stayline")
    await env.dead_worker("call-1")
    env.answers["call-1"] = "alive"
    await env.run(env.reaper())
    assert {record.name for record in caplog.records} == {"stayline.supervision.reaper"}


# --- the loop -------------------------------------------------------------------------------


class Counting(MemoryLeaseStore):
    """Records when each pass starts (each pass lists the expired leases once)."""

    def __init__(self, clock: FakeClock) -> None:
        super().__init__(clock=clock)
        self.passes: list[float] = []
        self.down = False

    async def list_expired(self, *, limit: int = 100) -> list[SessionRecord]:
        self.passes.append(self.clock.monotonic())
        if self.down:
            raise ConnectionError("store unreachable")
        return await super().list_expired(limit=limit)


def counting(env: Env) -> Counting:
    env.store = Counting(env.clock)
    return env.store


async def test_the_loop_makes_a_pass_every_interval(env: Env) -> None:
    store = counting(env)
    async with env.reaper(interval=5, jitter=0):
        await env.clock.advance(12)
    assert store.passes == [0, 5, 10]


async def test_the_interval_counts_from_the_end_of_a_pass(env: Env) -> None:
    store = counting(env)
    await env.dead_worker("call-1")
    start = env.clock.monotonic()
    env.cleanup_time = 2
    async with env.reaper(interval=5, jitter=0):
        await env.clock.advance(10)
    assert [at - start for at in store.passes] == [0, 7]  # the first pass took 2 s


async def test_the_loop_reaps_a_worker_that_dies_later(env: Env) -> None:
    async with env.reaper(interval=5, jitter=0):
        await env.dead_worker("call-1")  # expires at 15; the pass at 15 finds it
        assert [session.session_id for session in env.cleaned] == ["call-1"]
        assert await env.store.get("call-1") is None


async def test_jitter_spreads_the_waits_and_a_seed_repeats_them(env: Env) -> None:
    def waits(seed: int) -> list[float]:
        reaper = env.reaper(interval=10, jitter=0.2, rng=random.Random(seed))
        return [reaper._next_wait() for _ in range(50)]

    first = waits(7)
    assert all(8 <= wait <= 12 for wait in first)
    assert len(set(first)) == 50  # not all the same
    assert waits(7) == first
    assert waits(8) != first


async def test_jittered_passes_follow_the_seeded_waits(env: Env) -> None:
    store = counting(env)
    expected = random.Random(3)
    async with env.reaper(interval=10, jitter=0.2, rng=random.Random(3)):
        await env.clock.advance(35)
    at = 0.0
    times = [at]
    for _ in range(len(store.passes) - 1):
        at += 10 * expected.uniform(0.8, 1.2)
        times.append(at)
    assert store.passes == pytest.approx(times)
    assert len(store.passes) >= 3


async def test_a_failed_pass_is_logged_and_the_loop_goes_on(
    env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    store = counting(env)
    await env.dead_worker("call-1")
    start = env.clock.monotonic()
    store.down = True
    async with env.reaper(interval=5, jitter=0, name="r1"):
        await env.clock.advance(6)
        assert "reaper 'r1' pass failed" in caplog.text
        assert env.cleaned == []
        store.down = False
        await env.clock.advance(5)
        assert [session.session_id for session in env.cleaned] == ["call-1"]
    assert [at - start for at in store.passes] == [0, 5, 10]


async def test_leaving_the_block_stops_the_loop_and_a_pass_in_progress(env: Env) -> None:
    store = counting(env)
    await env.dead_worker("call-1")
    env.cleanup_time = 10
    reaper = env.reaper(interval=5, jitter=0, claim_ttl=60)
    async with reaper:
        await env.clock.advance(1)  # on_dead is running
    assert env.clock.pending_sleepers == 0  # nothing left sleeping: the loop is gone
    await env.clock.advance(100)
    assert len(store.passes) == 1
    assert env.cleaned == []
    assert await env.listed() == ["call-1"]  # its claim expired; another reaper may take it


async def test_the_block_can_be_entered_again_but_not_twice_at_once(env: Env) -> None:
    store = counting(env)
    reaper = env.reaper(interval=5, jitter=0)
    async with reaper:
        with pytest.raises(RuntimeError, match="already running"):
            async with reaper:
                pytest.fail("must not run")
        await env.clock.advance(1)
    async with reaper:
        await env.clock.advance(1)
    assert len(store.passes) == 2


async def test_an_error_in_the_block_propagates_and_stops_the_loop(env: Env) -> None:
    reaper = env.reaper(interval=5)

    async def body() -> None:
        async with reaper:
            await env.clock.advance(1)
            raise KeyError("boom")

    with pytest.raises(KeyError):
        await body()
    assert env.clock.pending_sleepers == 0


async def test_cancelling_the_block_from_outside_propagates(env: Env) -> None:
    reaper = env.reaper(interval=5)
    entered = asyncio.Event()

    async def body() -> None:
        async with reaper:
            entered.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(body())
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert env.clock.pending_sleepers == 0
    async with reaper:  # stopped cleanly, so it can run again
        pass


async def test_run_stops_when_cancelled(env: Env) -> None:
    store = counting(env)
    task = asyncio.create_task(env.reaper(interval=5, jitter=0).run())
    await env.clock.advance(7)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert store.passes == [0, 5]


async def test_cancelling_while_the_loop_winds_down_still_propagates(env: Env) -> None:
    async def slow_to_stop(session: DeadSession) -> None:
        try:
            await env.clock.sleep(100)
        except asyncio.CancelledError:
            await env.clock.sleep(1)  # takes a moment to tidy up before stopping
            raise

    await env.dead_worker("call-1")
    reaper = Reaper(env.store, reconcile=env.reconcile, on_dead=slow_to_stop)

    async def body() -> None:
        async with reaper:
            await env.clock.sleep(1)

    task = asyncio.create_task(body())
    await env.clock.advance(1)  # the block ends; leaving it waits for on_dead to stop
    task.cancel()  # cancelled from outside during that wait
    await env.clock.advance(1)
    with pytest.raises(asyncio.CancelledError):
        await task
