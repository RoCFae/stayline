"""The behavior every lease store must have, run against each store implementation."""

from stayline.supervision import AcquireResult, SessionRecord
from tests.supervision.support import LeaseEnv

SEEN = {"caller": 100.0, "model": None}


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
    assert await env.store.get("s1") == SessionRecord(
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
