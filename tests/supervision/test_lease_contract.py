"""The behavior every lease store must have, run against each store implementation."""

import dataclasses

import pytest

from stayline.supervision import AcquireResult, SessionRecord
from tests.supervision.support import LeaseEnv

SEEN = {"caller": 100.0, "model": None}


def about(env: LeaseEnv, units: float) -> object:
    """``units`` of store time, give or take the slack a real server and a CI runner need."""
    return pytest.approx(units * env.unit, abs=0.4 * env.unit)


async def record(env: LeaseEnv, session_id: str) -> SessionRecord:
    found = await env.store.get(session_id)
    assert found is not None
    return found


async def acquire(env: LeaseEnv, session_id: str, token: str, owner: str, ttl: float) -> bool:
    result = await env.store.acquire(session_id, token=token, owner=owner, ttl=ttl * env.unit)
    return result.acquired


# --- acquiring ------------------------------------------------------------------------------


async def test_a_new_session_is_acquired(lease_env: LeaseEnv) -> None:
    env = lease_env
    result = await env.store.acquire(
        "s1", token="t1", owner="w1", ttl=2 * env.unit, metadata={"vendor": "conn-7"}
    )
    assert result == AcquireResult(acquired=True, existing=None)
    found = await record(env, "s1")
    assert dataclasses.replace(found, started_at=0, renewed_at=0, lease_ttl=0) == SessionRecord(
        session_id="s1", owner="w1", metadata={"vendor": "conn-7"}
    )


async def test_a_live_lease_is_not_taken(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 2)
    result = await env.store.acquire("s1", token="t2", owner="w2", ttl=2 * env.unit)
    assert not result.acquired
    assert result.existing is not None
    assert result.existing.owner == "w1"


async def test_an_expired_lease_is_taken_over_and_its_old_owner_is_locked_out(
    lease_env: LeaseEnv,
) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 1)
    await env.advance(1.5 * env.unit)

    result = await env.store.acquire("s1", token="t2", owner="w2", ttl=2 * env.unit)
    assert result.acquired
    assert result.existing is not None
    assert result.existing.owner == "w1"  # the takeover names the previous owner
    record = await env.store.get("s1")
    assert record is not None
    assert record.owner == "w2"

    assert not await env.store.renew("s1", token="t1", ttl=env.unit, last_seen=SEEN)
    assert not await env.store.release("s1", token="t1")
    assert await env.store.renew("s1", token="t2", ttl=env.unit, last_seen=SEEN)


async def test_sessions_are_independent(lease_env: LeaseEnv) -> None:
    env = lease_env
    assert await acquire(env, "s1", "t1", "w1", 2)
    assert await acquire(env, "s2", "t2", "w1", 2)


# --- renewing -------------------------------------------------------------------------------


async def test_renewing_keeps_the_lease_and_saves_activity(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 2)
    await env.advance(1.0 * env.unit)
    assert await env.store.renew("s1", token="t1", ttl=2 * env.unit, last_seen=SEEN)
    await env.advance(1.5 * env.unit)  # past the first expiry at 2 units

    assert not await acquire(env, "s1", "t2", "w2", 2)
    assert await env.store.list_expired() == []
    record = await env.store.get("s1")
    assert record is not None
    assert record.last_seen == SEEN


async def test_only_the_owner_renews(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 2)
    assert not await env.store.renew("s1", token="t2", ttl=env.unit, last_seen=SEEN)
    assert not await env.store.renew("missing", token="t1", ttl=env.unit, last_seen=SEEN)


async def test_an_expired_lease_cannot_be_renewed(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 1)
    await env.advance(1.5 * env.unit)
    assert not await env.store.renew("s1", token="t1", ttl=env.unit, last_seen=SEEN)
    assert [r.session_id for r in await env.store.list_expired()] == ["s1"]


# --- releasing ------------------------------------------------------------------------------


async def test_the_owner_releases(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 2)
    assert not await env.store.release("s1", token="t2")
    assert await env.store.release("s1", token="t1")
    assert await env.store.get("s1") is None
    assert await acquire(env, "s1", "t2", "w2", 2)


async def test_the_owner_may_release_its_own_expired_lease(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 1)
    await env.advance(1.5 * env.unit)
    assert await env.store.release("s1", token="t1")
    assert await env.store.list_expired() == []


# --- expired leases and reapers -------------------------------------------------------------


async def test_list_expired_returns_dead_sessions_longest_expired_first(
    lease_env: LeaseEnv,
) -> None:
    env = lease_env
    await acquire(env, "late", "t1", "w1", 2)
    await acquire(env, "early", "t2", "w1", 1)
    await acquire(env, "alive", "t3", "w1", 10)
    await env.advance(3 * env.unit)

    assert [r.session_id for r in await env.store.list_expired()] == ["early", "late"]
    assert [r.session_id for r in await env.store.list_expired(limit=1)] == ["early"]


async def test_exactly_one_reaper_claims_an_expired_lease(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 1)
    assert await env.store.claim_expired("s1", token="r1", claim_ttl=5 * env.unit) is None  # live

    await env.advance(1.5 * env.unit)
    claimed = await env.store.claim_expired("s1", token="r1", claim_ttl=5 * env.unit)
    assert claimed is not None
    assert claimed.owner == "w1"
    assert await env.store.claim_expired("s1", token="r2", claim_ttl=5 * env.unit) is None
    assert await env.store.list_expired() == []  # claimed leases are not offered again


async def test_a_claimed_lease_blocks_new_owners_and_the_old_one(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 1)
    await env.advance(1.5 * env.unit)
    await env.store.claim_expired("s1", token="r1", claim_ttl=5 * env.unit)

    result = await env.store.acquire("s1", token="t2", owner="w2", ttl=env.unit)
    assert not result.acquired  # a reaper is cleaning up
    assert not await env.store.release("s1", token="t1")
    assert await env.store.release("s1", token="r1")  # the reaper finished cleaning up
    assert await env.store.get("s1") is None


async def test_a_crashed_reaper_s_claim_expires(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 1)
    await env.advance(1.5 * env.unit)
    await env.store.claim_expired("s1", token="r1", claim_ttl=2 * env.unit)
    await env.advance(2.5 * env.unit)  # reaper r1 died mid-cleanup

    assert [r.session_id for r in await env.store.list_expired()] == ["s1"]
    assert await env.store.claim_expired("s1", token="r2", claim_ttl=2 * env.unit) is not None
    assert not await env.store.extend("s1", token="r1", ttl=env.unit)
    assert not await env.store.release("s1", token="r1")
    assert await env.store.release("s1", token="r2")


async def test_extend_brings_a_live_session_back(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 1)
    await env.advance(1.5 * env.unit)
    await env.store.claim_expired("s1", token="r1", claim_ttl=5 * env.unit)

    assert not await env.store.extend("s1", token="r2", ttl=2 * env.unit)
    assert await env.store.extend("s1", token="r1", ttl=2 * env.unit)
    assert await env.store.list_expired() == []
    assert not await acquire(env, "s1", "t2", "w2", 1)  # live again
    assert not await env.store.release("s1", token="r1")  # the claim is gone
    # The owner was only slow: it can renew again.
    assert await env.store.renew("s1", token="t1", ttl=2 * env.unit, last_seen=SEEN)


async def test_an_extended_lease_expires_again_without_renewals(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 1)
    await env.advance(1.5 * env.unit)
    await env.store.claim_expired("s1", token="r1", claim_ttl=5 * env.unit)
    await env.store.extend("s1", token="r1", ttl=env.unit)
    await env.advance(1.5 * env.unit)
    assert [r.session_id for r in await env.store.list_expired()] == ["s1"]


async def test_an_abandoned_claim_waits_from_when_the_claim_expired(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "a", "t1", "w1", 1)
    await acquire(env, "b", "t2", "w1", 2)
    await env.advance(1.5 * env.unit)
    await env.store.claim_expired("a", token="r1", claim_ttl=2 * env.unit)  # until 3.5
    await env.advance(2.5 * env.unit)  # now 4: b waits since 2, a since 3.5
    assert [r.session_id for r in await env.store.list_expired()] == ["b", "a"]


# --- times on the store's clock -------------------------------------------------------------


async def test_a_new_record_says_when_and_for_how_long_it_was_acquired(lease_env: LeaseEnv) -> None:
    env = lease_env
    before = await env.store.now()
    await acquire(env, "s1", "t1", "w1", 2)
    found = await record(env, "s1")
    assert found.started_at == found.renewed_at
    assert found.started_at - before == about(env, 0)
    assert found.lease_ttl == pytest.approx(2 * env.unit)


async def test_the_store_clock_moves_with_time(lease_env: LeaseEnv) -> None:
    env = lease_env
    start = await env.store.now()
    await env.advance(1.0 * env.unit)
    assert await env.store.now() - start == about(env, 1)


async def test_renewing_records_when_the_evidence_was_saved(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 2)
    await env.advance(1.0 * env.unit)
    await env.store.renew("s1", token="t1", ttl=3 * env.unit, last_seen=SEEN)
    await env.advance(1.0 * env.unit)

    found = await record(env, "s1")
    assert found.renewed_at - found.started_at == about(env, 1)
    assert await env.store.now() - found.renewed_at == about(env, 1)  # how old the evidence is
    assert found.lease_ttl == pytest.approx(3 * env.unit)


async def test_a_failed_renewal_changes_no_times(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 2)
    before = await record(env, "s1")
    await env.advance(0.5 * env.unit)
    assert not await env.store.renew("s1", token="t2", ttl=5 * env.unit, last_seen=SEEN)
    assert await record(env, "s1") == before


async def test_a_takeover_starts_a_new_record(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 1)
    await env.advance(1.5 * env.unit)
    await acquire(env, "s1", "t2", "w2", 2)
    found = await record(env, "s1")
    assert found.started_at == found.renewed_at
    assert await env.store.now() - found.started_at == about(env, 0)
    assert found.lease_ttl == pytest.approx(2 * env.unit)


async def test_extending_keeps_the_owner_s_times_and_ttl(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 1)
    before = await record(env, "s1")
    await env.advance(1.5 * env.unit)
    await env.store.claim_expired("s1", token="r1", claim_ttl=5 * env.unit)
    assert await env.store.extend("s1", token="r1", ttl=4 * env.unit)
    assert await record(env, "s1") == before  # the evidence is no fresher


# --- unclaiming -----------------------------------------------------------------------------


async def test_unclaim_hands_the_lease_back_at_once(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 1)
    await env.advance(1.5 * env.unit)
    await env.store.claim_expired("s1", token="r1", claim_ttl=50 * env.unit)

    assert await env.store.unclaim("s1", token="r1")
    assert [r.session_id for r in await env.store.list_expired()] == ["s1"]  # not after 50 units
    assert await env.store.claim_expired("s1", token="r2", claim_ttl=5 * env.unit) is not None
    # The first reaper's claim is gone for good.
    assert not await env.store.unclaim("s1", token="r1")
    assert not await env.store.extend("s1", token="r1", ttl=env.unit)
    assert not await env.store.release("s1", token="r1")
    assert await env.store.release("s1", token="r2")


async def test_an_unclaimed_lease_is_still_expired(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 1)
    await env.advance(1.5 * env.unit)
    await env.store.claim_expired("s1", token="r1", claim_ttl=5 * env.unit)
    await env.store.unclaim("s1", token="r1")

    assert not await env.store.renew("s1", token="t1", ttl=env.unit, last_seen=SEEN)
    assert await acquire(env, "s1", "t2", "w2", 2)  # free to take over, as before the claim


async def test_an_unclaimed_lease_keeps_its_place_in_line(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "a", "t1", "w1", 1)
    await acquire(env, "b", "t2", "w1", 2)
    await env.advance(2.5 * env.unit)
    await env.store.claim_expired("a", token="r1", claim_ttl=5 * env.unit)
    await env.store.unclaim("a", token="r1")
    assert [r.session_id for r in await env.store.list_expired()] == ["a", "b"]


async def test_only_a_live_claim_can_be_unclaimed(lease_env: LeaseEnv) -> None:
    env = lease_env
    await acquire(env, "s1", "t1", "w1", 1)
    assert not await env.store.unclaim("s1", token="t1")  # live: no claim
    assert not await env.store.unclaim("missing", token="r1")
    await env.advance(1.5 * env.unit)
    assert not await env.store.unclaim("s1", token="r1")  # expired, nobody claimed it

    await env.store.claim_expired("s1", token="r1", claim_ttl=1 * env.unit)
    assert not await env.store.unclaim("s1", token="r2")  # someone else's claim
    assert not await env.store.unclaim("s1", token="t1")  # the owner cannot
    await env.advance(1.5 * env.unit)
    assert not await env.store.unclaim("s1", token="r1")  # the claim itself expired
