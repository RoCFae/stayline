"""The behavior every idempotency store must have, run against each store implementation."""

from stayline.idempotency import FailureInfo, IdempotencyRecord
from tests.idempotency.support import StoreEnv

FP = "fingerprint-1"


async def test_acquiring_a_new_key_succeeds_and_marks_it_in_progress(env: StoreEnv) -> None:
    assert await env.store.acquire("k", fingerprint=FP, token="t1", lock_ttl=env.unit) is None
    assert await env.store.get("k") == IdempotencyRecord(
        key="k", state="in_progress", fingerprint=FP
    )


async def test_a_locked_key_returns_the_running_record(env: StoreEnv) -> None:
    await env.store.acquire("k", fingerprint=FP, token="t1", lock_ttl=env.unit)
    record = await env.store.acquire("k", fingerprint=FP, token="t2", lock_ttl=env.unit)
    assert record == IdempotencyRecord(key="k", state="in_progress", fingerprint=FP)


async def test_a_different_fingerprint_gets_the_original_record_back(env: StoreEnv) -> None:
    await env.store.acquire("k", fingerprint=FP, token="t1", lock_ttl=env.unit)
    record = await env.store.acquire("k", fingerprint="other", token="t2", lock_ttl=env.unit)
    assert record is not None
    assert record.fingerprint == FP


async def test_keys_are_independent(env: StoreEnv) -> None:
    await env.store.acquire("a", fingerprint=FP, token="t1", lock_ttl=env.unit)
    assert await env.store.acquire("b", fingerprint=FP, token="t2", lock_ttl=env.unit) is None


# --- completing ------------------------------------------------------------------------


async def test_the_owner_completes_and_later_calls_get_the_result(env: StoreEnv) -> None:
    await env.store.acquire("k", fingerprint=FP, token="t1", lock_ttl=env.unit)
    assert await env.store.complete("k", token="t1", result=b"42", result_ttl=5 * env.unit)

    expected = IdempotencyRecord(key="k", state="completed", fingerprint=FP, result=b"42")
    assert await env.store.get("k") == expected
    assert await env.store.acquire("k", fingerprint=FP, token="t2", lock_ttl=env.unit) == expected


async def test_a_result_that_could_not_be_encoded_still_blocks_the_key(env: StoreEnv) -> None:
    await env.store.acquire("k", fingerprint=FP, token="t1", lock_ttl=env.unit)
    assert await env.store.complete(
        "k", token="t1", result=None, result_ttl=5 * env.unit, replayable=False
    )

    expected = IdempotencyRecord(
        key="k", state="completed", fingerprint=FP, result=None, replayable=False
    )
    assert await env.store.get("k") == expected
    assert await env.store.acquire("k", fingerprint=FP, token="t2", lock_ttl=env.unit) == expected


async def test_only_the_owner_can_complete(env: StoreEnv) -> None:
    await env.store.acquire("k", fingerprint=FP, token="t1", lock_ttl=env.unit)
    assert not await env.store.complete("k", token="t2", result=b"x", result_ttl=5 * env.unit)
    record = await env.store.get("k")
    assert record is not None
    assert record.state == "in_progress"


async def test_a_completed_result_expires_after_result_ttl(env: StoreEnv) -> None:
    await env.store.acquire("k", fingerprint=FP, token="t1", lock_ttl=env.unit)
    await env.store.complete("k", token="t1", result=b"42", result_ttl=2 * env.unit)
    await env.advance(2.5 * env.unit)
    assert await env.store.get("k") is None
    assert await env.store.acquire("k", fingerprint=FP, token="t2", lock_ttl=env.unit) is None


# --- the lock ---------------------------------------------------------------------------


async def test_an_expired_lock_can_be_taken_over(env: StoreEnv) -> None:
    await env.store.acquire("k", fingerprint=FP, token="t1", lock_ttl=env.unit)
    await env.advance(1.5 * env.unit)
    assert await env.store.acquire("k", fingerprint=FP, token="t2", lock_ttl=env.unit) is None

    # The first owner lost the lock: it can no longer renew, complete or release it.
    assert not await env.store.renew("k", token="t1", lock_ttl=env.unit)
    assert not await env.store.complete("k", token="t1", result=b"x", result_ttl=env.unit)
    assert not await env.store.release("k", token="t1")
    assert await env.store.complete("k", token="t2", result=b"y", result_ttl=5 * env.unit)


async def test_an_expired_lock_cannot_be_completed_by_its_old_owner(env: StoreEnv) -> None:
    await env.store.acquire("k", fingerprint=FP, token="t1", lock_ttl=env.unit)
    await env.advance(1.5 * env.unit)
    assert not await env.store.complete("k", token="t1", result=b"x", result_ttl=env.unit)
    assert await env.store.get("k") is None


async def test_renewing_keeps_the_lock_past_its_first_expiry(env: StoreEnv) -> None:
    await env.store.acquire("k", fingerprint=FP, token="t1", lock_ttl=2 * env.unit)
    await env.advance(1.0 * env.unit)
    assert await env.store.renew("k", token="t1", lock_ttl=2 * env.unit)
    await env.advance(1.5 * env.unit)  # past the original expiry at 2 units

    record = await env.store.acquire("k", fingerprint=FP, token="t2", lock_ttl=env.unit)
    assert record is not None
    assert record.state == "in_progress"


async def test_only_the_owner_can_renew(env: StoreEnv) -> None:
    await env.store.acquire("k", fingerprint=FP, token="t1", lock_ttl=env.unit)
    assert not await env.store.renew("k", token="t2", lock_ttl=env.unit)
    assert not await env.store.renew("missing", token="t1", lock_ttl=env.unit)


async def test_a_completed_record_cannot_be_renewed(env: StoreEnv) -> None:
    await env.store.acquire("k", fingerprint=FP, token="t1", lock_ttl=env.unit)
    await env.store.complete("k", token="t1", result=b"42", result_ttl=5 * env.unit)
    assert not await env.store.renew("k", token="t1", lock_ttl=env.unit)


# --- releasing and failing ------------------------------------------------------------------


async def test_releasing_frees_the_key(env: StoreEnv) -> None:
    await env.store.acquire("k", fingerprint=FP, token="t1", lock_ttl=env.unit)
    assert not await env.store.release("k", token="t2")
    assert await env.store.release("k", token="t1")
    assert await env.store.get("k") is None
    assert await env.store.acquire("k", fingerprint=FP, token="t2", lock_ttl=env.unit) is None


async def test_a_completed_record_cannot_be_released(env: StoreEnv) -> None:
    await env.store.acquire("k", fingerprint=FP, token="t1", lock_ttl=env.unit)
    await env.store.complete("k", token="t1", result=b"42", result_ttl=5 * env.unit)
    assert not await env.store.release("k", token="t1")
    record = await env.store.get("k")
    assert record is not None
    assert record.state == "completed"


async def test_a_stored_failure_is_returned_until_it_expires(env: StoreEnv) -> None:
    failure = FailureInfo(error_type="PaymentDeclined", message="card declined")
    await env.store.acquire("k", fingerprint=FP, token="t1", lock_ttl=env.unit)
    assert await env.store.fail("k", token="t1", failure=failure, failure_ttl=2 * env.unit)
    assert not await env.store.fail("k", token="t2", failure=failure, failure_ttl=env.unit)

    expected = IdempotencyRecord(key="k", state="failed", fingerprint=FP, failure=failure)
    assert await env.store.acquire("k", fingerprint=FP, token="t2", lock_ttl=env.unit) == expected

    await env.advance(2.5 * env.unit)
    assert await env.store.acquire("k", fingerprint=FP, token="t3", lock_ttl=env.unit) is None
