import asyncio
import dataclasses
import logging
import socket
import ssl
from typing import Any

import pytest

from stayline.core import (
    BreakerOpen,
    DeadlineExceeded,
    FakeClock,
    IdempotencyConflict,
    IdempotencyInProgress,
    IdempotencyLockLost,
    NotAwaitable,
    NotSerializable,
    ReplayedFailure,
    ResultNotReplayable,
    deadline,
)
from stayline.idempotency import Codec, MemoryStore, PassThrough, idempotent
from stayline.telemetry import (
    DuplicateInProgress,
    Event,
    FingerprintConflict,
    HeartbeatFailed,
    LockLost,
    LockRenewed,
    OperationExecuted,
    ResultNotStored,
    ResultReplayed,
)


class LosableStore(MemoryStore):
    """A memory store whose lock can be taken away, as if it expired during a long pause."""

    def lose(self, key: str) -> None:
        del self._entries[key]


class Handler:
    """An idempotent operation that records every real execution."""

    def __init__(self, clock: FakeClock, duration: float = 0.0, result: Any = "done") -> None:
        self.clock = clock
        self.duration = duration
        self.result = result
        self.runs: list[float] = []

    async def __call__(self, event: dict[str, Any]) -> Any:
        self.runs.append(self.clock.monotonic())
        if self.duration:
            await self.clock.sleep(self.duration)
        return self.result


def by_id(event: dict[str, Any]) -> str:
    return str(event["id"])


def setup(**kwargs: Any) -> tuple[FakeClock, MemoryStore, list[Event]]:
    clock = FakeClock()
    store = kwargs.pop("store_type", MemoryStore)(clock=clock)
    return clock, store, []


EVENT = {"id": "evt-1", "amount": 10}


# --- construction --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"lock_ttl": 0}, "lock_ttl"),
        ({"result_ttl": -1}, "result_ttl"),
        ({"failure_ttl": 0}, "failure_ttl"),
        ({"wait": -1}, "wait"),
        ({"wait_interval": 0}, "wait_interval"),
        ({"on_lock_lost": "ignore"}, "on_lock_lost"),
    ],
)
def test_rejects_bad_settings(kwargs: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        idempotent(store=MemoryStore(), key=by_id, **kwargs)


class SharedStore(MemoryStore):
    """Stands in for a store that keeps results outside the process, as Redis does."""

    needs_serialized_results = True


class RejectingStore(MemoryStore):
    """Rejects the first result it is asked to store, as a store refusing its format would."""

    unreachable = False

    async def complete(
        self, key: str, *, token: str, result: object, result_ttl: float, replayable: bool = True
    ) -> bool:
        if self.unreachable:
            raise ConnectionError("store unreachable")
        if replayable:
            raise NotSerializable("this store cannot keep that result")
        return await super().complete(
            key, token=token, result=result, result_ttl=result_ttl, replayable=replayable
        )


@pytest.mark.parametrize(
    "codec", [PassThrough(), Codec(encode=lambda v: v, decode=lambda v: v, serialized=False)]
)
def test_a_codec_that_does_not_serialize_is_refused_with_a_shared_store(codec: Codec) -> None:
    with pytest.raises(ValueError, match="SharedStore keeps results outside this process"):
        idempotent(store=SharedStore(), key=by_id, codec=codec)


def test_serializing_codecs_and_in_process_stores_are_accepted() -> None:
    idempotent(store=SharedStore(), key=by_id)  # the default JsonCodec serializes
    idempotent(store=SharedStore(), key=by_id, codec=Codec(encode=str.encode, decode=bytes.decode))
    idempotent(store=MemoryStore(), key=by_id, codec=PassThrough())


def test_keeps_the_function_name_and_docstring() -> None:
    @idempotent(store=MemoryStore(), key=by_id)
    async def handle_webhook(event: dict[str, Any]) -> str:
        """Handle one webhook delivery."""
        return "ok"

    assert handle_webhook.__name__ == "handle_webhook"
    assert handle_webhook.__doc__ == "Handle one webhook delivery."


# --- executing and replaying -----------------------------------------------------------------


async def test_a_duplicate_gets_the_stored_result_without_running_again() -> None:
    clock, store, _ = setup()
    handler = Handler(clock, result={"charged": 10, "items": (1, 2)})
    handle = idempotent(store=store, key=by_id)(handler)

    first = await handle(EVENT)
    second = await handle(EVENT)
    assert first == {"charged": 10, "items": (1, 2)}
    assert second == {"charged": 10, "items": [1, 2]}  # the default codec returns plain data
    assert len(handler.runs) == 1


async def test_decode_rebuilds_typed_results() -> None:
    @dataclasses.dataclass
    class Receipt:
        charged: int

    clock, store, _ = setup()
    handle = idempotent(store=store, key=by_id, decode=lambda data: Receipt(**data))(
        Handler(clock, result=Receipt(10))
    )
    await handle(EVENT)
    assert await handle(EVENT) == Receipt(10)


async def test_pass_through_replays_the_same_object() -> None:
    clock, store, _ = setup()
    result = object()
    handle = idempotent(store=store, key=by_id, codec=PassThrough())(Handler(clock, result=result))
    await handle(EVENT)
    assert await handle(EVENT) is result


async def test_different_keys_run_separately() -> None:
    clock, store, _ = setup()
    handler = Handler(clock)
    handle = idempotent(store=store, key=by_id)(handler)
    await handle({"id": "a"})
    await handle({"id": "b"})
    assert len(handler.runs) == 2


async def test_the_result_expires_after_result_ttl() -> None:
    clock, store, _ = setup()
    handler = Handler(clock)
    handle = idempotent(store=store, key=by_id, result_ttl=60)(handler)
    await handle(EVENT)
    await clock.advance(60)
    await handle(EVENT)
    assert handler.runs == [0.0, 60.0]


# --- conflicts and bad input -----------------------------------------------------------------


async def test_reusing_a_key_with_a_different_payload_is_refused() -> None:
    clock, store, events = setup()
    handler = Handler(clock)
    handle = idempotent(store=store, key=by_id, listener=events.append)(handler)
    await handle(EVENT)
    with pytest.raises(IdempotencyConflict, match="evt-1"):
        await handle({"id": "evt-1", "amount": 99})
    assert len(handler.runs) == 1
    assert isinstance(events[-1], FingerprintConflict)


async def test_a_custom_fingerprint_decides_what_counts_as_the_same_payload() -> None:
    clock, store, _ = setup()
    handler = Handler(clock)
    handle = idempotent(store=store, key=by_id, fingerprint=lambda event: str(event["amount"]))(
        handler
    )
    await handle({"id": "evt-1", "amount": 10, "received_at": "t1"})
    await handle({"id": "evt-1", "amount": 10, "received_at": "t2"})  # same fingerprint
    assert len(handler.runs) == 1


async def test_the_key_function_must_return_a_string() -> None:
    clock, store, _ = setup()
    handle = idempotent(store=store, key=lambda event: event["amount"])(Handler(clock))
    with pytest.raises(TypeError, match="str"):
        await handle(EVENT)


async def test_unsupported_arguments_need_a_custom_fingerprint() -> None:
    clock, store, _ = setup()
    handle = idempotent(store=store, key=lambda event: "k")(Handler(clock))
    with pytest.raises(NotSerializable, match="fingerprint="):
        await handle({"id": "evt-1", "raw": object()})


async def test_a_result_the_codec_cannot_store_blocks_the_key_instead_of_rerunning() -> None:
    clock, store, events = setup()
    handler = Handler(clock, result=object())
    handle = idempotent(store=store, key=by_id, result_ttl=60, listener=events.append)(handler)

    with pytest.raises(NotSerializable, match="codec="):
        await handle(EVENT)  # the first caller sees the programming error at once
    record = await store.get("evt-1")
    assert record is not None
    assert (record.state, record.replayable) == ("completed", False)
    assert isinstance(events[-1], ResultNotStored)

    with pytest.raises(ResultNotReplayable, match="evt-1"):
        await handle(EVENT)  # a duplicate does not repeat the side effect
    assert len(handler.runs) == 1
    latest: Event = events[-1]
    assert latest == ResultReplayed(
        policy_name="idempotent", attempt=0, at=0.0, key="evt-1", outcome="not_replayable"
    )

    await clock.advance(60)
    with pytest.raises(NotSerializable):
        await handle(EVENT)  # once the record expires, the key runs again
    assert len(handler.runs) == 2


async def test_a_result_the_store_rejects_is_marked_instead_of_left_to_expire() -> None:
    clock, store, events = setup(store_type=RejectingStore)
    handler = Handler(clock)
    handle = idempotent(store=store, key=by_id, lock_ttl=10, result_ttl=60, listener=events.append)(
        handler
    )

    with pytest.raises(NotSerializable, match="cannot keep"):
        await handle(EVENT)  # the effect ran; the caller sees why its result was not kept
    record = await store.get("evt-1")
    assert record is not None
    assert (record.state, record.result, record.replayable) == ("completed", None, False)
    latest: Event = events[-1]
    assert isinstance(latest, ResultNotStored)
    assert isinstance(latest.error, NotSerializable)

    await clock.advance(30)  # well past lock_ttl: the marker, not the lock, holds the key
    with pytest.raises(ResultNotReplayable):
        await handle(EVENT)
    assert len(handler.runs) == 1

    await clock.advance(30)  # result_ttl has passed
    with pytest.raises(NotSerializable):
        await handle(EVENT)
    assert len(handler.runs) == 2


async def test_if_even_the_marker_cannot_be_written_the_lock_ttl_settles_the_key(
    caplog: pytest.LogCaptureFixture,
) -> None:
    clock = FakeClock()
    store = RejectingStore(clock=clock)
    store.unreachable = True
    handler = Handler(clock)
    handle = idempotent(store=store, key=by_id, lock_ttl=10, result_ttl=60)(handler)

    with pytest.raises(ConnectionError):
        await handle(EVENT)
    assert "could not update the idempotency record" in caplog.text
    record = await store.get("evt-1")
    assert record is not None
    assert record.state == "in_progress"  # nothing else could be written

    await clock.advance(10)
    store.unreachable = False
    with pytest.raises(NotSerializable):
        await handle(EVENT)  # the lock expired, so the key ran again
    assert len(handler.runs) == 2


async def test_a_sync_function_is_rejected_and_releases_the_lock() -> None:
    _clock, store, _ = setup()

    def blocking(event: dict[str, Any]) -> str:
        return "sync"

    handle: Any = idempotent(store=store, key=by_id)(blocking)  # type: ignore[arg-type]
    with pytest.raises(NotAwaitable):
        await handle(EVENT)
    assert await store.get("evt-1") is None


# --- duplicates while the first call runs ------------------------------------------------------


async def test_a_concurrent_duplicate_is_refused_at_once_by_default() -> None:
    clock, store, events = setup()
    handler = Handler(clock, duration=5)
    handle = idempotent(store=store, key=by_id, listener=events.append)(handler)

    first = asyncio.create_task(handle(EVENT))
    await asyncio.sleep(0)
    with pytest.raises(IdempotencyInProgress, match="evt-1"):
        await handle(EVENT)
    assert any(isinstance(e, DuplicateInProgress) for e in events)

    await clock.run_until_idle()
    assert await first == "done"
    assert len(handler.runs) == 1


async def test_a_waiting_duplicate_gets_the_result_when_the_first_call_finishes() -> None:
    clock, store, _ = setup()
    handler = Handler(clock, duration=2)
    handle = idempotent(store=store, key=by_id, wait=5, wait_interval=0.5)(handler)

    first = asyncio.create_task(handle(EVENT))
    await asyncio.sleep(0)
    duplicate = asyncio.create_task(handle(EVENT))
    await clock.run_until_idle()
    assert await first == await duplicate == "done"
    assert len(handler.runs) == 1


async def test_a_waiting_duplicate_gives_up_after_wait() -> None:
    clock, store, _ = setup()
    handle = idempotent(store=store, key=by_id, wait=3, wait_interval=0.5)(
        Handler(clock, duration=10)
    )
    first = asyncio.create_task(handle(EVENT))
    await asyncio.sleep(0)
    duplicate = asyncio.create_task(handle(EVENT))
    await clock.advance(3)
    await asyncio.sleep(0)
    assert duplicate.done()
    with pytest.raises(IdempotencyInProgress):
        duplicate.result()
    await clock.run_until_idle()
    await first


async def test_the_deadline_limits_the_wait() -> None:
    clock, store, _ = setup()
    handle = idempotent(store=store, key=by_id, wait=60, wait_interval=0.5)(
        Handler(clock, duration=10)
    )
    first = asyncio.create_task(handle(EVENT))
    await asyncio.sleep(0)

    async def duplicate() -> Any:
        async with deadline(2, clock=clock):
            return await handle(EVENT)

    late = asyncio.create_task(duplicate())
    await clock.run_until_idle()
    with pytest.raises(DeadlineExceeded):
        late.result()
    await first


async def test_a_duplicate_runs_the_operation_if_the_first_call_failed_meanwhile() -> None:
    clock, store, _ = setup()
    attempts = 0

    async def flaky(event: dict[str, Any]) -> str:
        nonlocal attempts
        attempts += 1
        await clock.sleep(1)
        if attempts == 1:
            raise ConnectionError("down")
        return "done"

    handle = idempotent(store=store, key=by_id, wait=5, wait_interval=0.5)(flaky)
    first = asyncio.create_task(handle(EVENT))
    await asyncio.sleep(0)
    duplicate = asyncio.create_task(handle(EVENT))
    await clock.run_until_idle()
    with pytest.raises(ConnectionError):
        await first
    assert await duplicate == "done"
    assert attempts == 2


# --- failures -------------------------------------------------------------------------------


async def test_a_failure_releases_the_lock_so_a_retry_runs() -> None:
    _clock, store, _ = setup()
    attempts = 0

    async def flaky(event: dict[str, Any]) -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise ValueError("bad state")
        return "done"

    handle = idempotent(store=store, key=by_id)(flaky)
    with pytest.raises(ValueError, match="bad state"):
        await handle(EVENT)
    assert await handle(EVENT) == "done"


async def test_replayed_failures_are_raised_again_without_running() -> None:
    clock, store, events = setup()
    attempts = 0

    class PaymentDeclined(Exception):
        pass

    async def charge(event: dict[str, Any]) -> str:
        nonlocal attempts
        attempts += 1
        raise PaymentDeclined("card declined")

    handle = idempotent(
        store=store, key=by_id, replay_failures=True, failure_ttl=60, listener=events.append
    )(charge)
    with pytest.raises(PaymentDeclined):
        await handle(EVENT)
    with pytest.raises(ReplayedFailure) as info:
        await handle(EVENT)
    assert (info.value.error_type, info.value.message) == ("PaymentDeclined", "card declined")
    assert attempts == 1
    assert events[-1] == ResultReplayed(
        policy_name="idempotent", attempt=0, at=0.0, key="evt-1", outcome="failed"
    )

    await clock.advance(60)
    with pytest.raises(PaymentDeclined):
        await handle(EVENT)
    assert attempts == 2


@pytest.mark.parametrize(
    "error",
    [
        ConnectionError("down"),
        TimeoutError("slow"),
        socket.gaierror("name resolution failed"),
        ssl.SSLError("handshake failed"),
        OSError("network unreachable"),
    ],
    ids=["connection", "timeout", "dns", "tls", "oserror"],
)
async def test_transient_failures_are_not_stored(error: Exception) -> None:
    _clock, store, _ = setup()
    attempts = 0

    async def flaky(event: dict[str, Any]) -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise error
        return "done"

    handle = idempotent(store=store, key=by_id, replay_failures=True)(flaky)
    with pytest.raises(type(error)):
        await handle(EVENT)
    assert await handle(EVENT) == "done"


async def test_a_predicate_decides_which_failures_are_stored() -> None:
    _clock, store, _ = setup()
    attempts = 0

    async def charge(event: dict[str, Any]) -> str:
        nonlocal attempts
        attempts += 1
        raise PermissionError(event["reason"])

    handle = idempotent(
        store=store,
        key=by_id,
        replay_failures=lambda error: "declined" in str(error),
    )(charge)

    with pytest.raises(PermissionError):
        await handle({"id": "a", "reason": "card declined"})
    with pytest.raises(ReplayedFailure) as info:
        await handle({"id": "a", "reason": "card declined"})
    assert (info.value.error_type, info.value.message) == ("PermissionError", "card declined")

    with pytest.raises(PermissionError):
        await handle({"id": "b", "reason": "rate limited"})
    with pytest.raises(PermissionError):
        await handle({"id": "b", "reason": "rate limited"})  # not stored: runs again
    assert attempts == 3


async def test_stayline_errors_are_never_stored_even_by_a_predicate() -> None:
    _clock, store, _ = setup()
    attempts = 0

    async def guarded(event: dict[str, Any]) -> str:
        nonlocal attempts
        attempts += 1
        raise BreakerOpen("open")

    handle = idempotent(store=store, key=by_id, replay_failures=lambda error: True)(guarded)
    for _ in range(2):
        with pytest.raises(BreakerOpen):
            await handle(EVENT)
    assert attempts == 2


async def test_a_cancelled_call_releases_the_lock() -> None:
    clock, store, _ = setup()
    handler = Handler(clock, duration=10)
    handle = idempotent(store=store, key=by_id)(handler)
    task = asyncio.create_task(handle(EVENT))
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await store.get("evt-1") is None
    assert clock.pending_sleepers == 0


class SlowReleaseStore(MemoryStore):
    """A memory store whose release waits for a gate, to cancel a call in the middle of it."""

    gate: asyncio.Event

    async def release(self, key: str, *, token: str) -> bool:
        await self.gate.wait()
        return await super().release(key, token=token)


async def test_a_second_cancellation_does_not_interrupt_the_release() -> None:
    clock = FakeClock()
    store = SlowReleaseStore(clock=clock)
    store.gate = asyncio.Event()
    handle = idempotent(store=store, key=by_id)(Handler(clock, duration=10))

    task = asyncio.create_task(handle(EVENT))
    await asyncio.sleep(0)
    task.cancel()  # the call starts releasing its lock
    await asyncio.sleep(0)
    task.cancel()  # a second cancellation arrives during the release
    with pytest.raises(asyncio.CancelledError):
        await task

    store.gate.set()
    for _ in range(5):
        await asyncio.sleep(0)
    assert await store.get("evt-1") is None  # the shielded release still finished


async def test_an_unreachable_store_leaves_the_lock_to_its_ttl(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class DownOnRelease(MemoryStore):
        async def release(self, key: str, *, token: str) -> bool:
            raise ConnectionError("store unreachable")

    clock = FakeClock()
    store = DownOnRelease(clock=clock)
    events: list[Event] = []

    async def broken(event: dict[str, Any]) -> str:
        raise ValueError("bad state")

    handle = idempotent(store=store, key=by_id, lock_ttl=30, listener=events.append)(broken)
    with (
        caplog.at_level(logging.WARNING, logger="stayline"),
        pytest.raises(ValueError, match="bad state"),
    ):
        await handle(EVENT)  # the original error, not the store's
    assert "could not update the idempotency record" in caplog.text
    assert not any(isinstance(e, LockLost) for e in events)

    record = await store.get("evt-1")
    assert record is not None
    assert record.state == "in_progress"
    await clock.advance(30)
    assert await store.get("evt-1") is None


# --- the heartbeat ----------------------------------------------------------------------------


async def test_the_heartbeat_keeps_a_long_operation_locked() -> None:
    clock, store, events = setup()
    handler = Handler(clock, duration=100)
    handle = idempotent(store=store, key=by_id, lock_ttl=30, listener=events.append)(handler)

    first = asyncio.create_task(handle(EVENT))
    await asyncio.sleep(0)
    await clock.advance(50)  # well past the 30 s lock_ttl
    with pytest.raises(IdempotencyInProgress):
        await handle(EVENT)

    await clock.run_until_idle()
    assert await first == "done"
    renewals = [e.at for e in events if isinstance(e, LockRenewed)]
    assert renewals == [10.0 * n for n in range(1, 10)]
    assert clock.pending_sleepers == 0


async def test_a_lost_lock_lets_the_operation_finish_without_storing_its_result() -> None:
    clock, store, events = setup(store_type=LosableStore)
    assert isinstance(store, LosableStore)
    first_handler = Handler(clock, duration=25, result="first")
    second_handler = Handler(clock, result="second")
    first = asyncio.create_task(
        idempotent(store=store, key=by_id, lock_ttl=30, listener=events.append)(first_handler)(
            EVENT
        )
    )
    await asyncio.sleep(0)
    await clock.advance(5)
    store.lose("evt-1")  # as if the lock had expired during a long pause
    assert await idempotent(store=store, key=by_id)(second_handler)(EVENT) == "second"

    await clock.run_until_idle()
    assert await first == "first"  # the caller still gets its own result
    assert events[-1] == LockLost(
        policy_name="idempotent", attempt=0, at=10.0, key="evt-1", action="continue"
    )
    record = await store.get("evt-1")
    assert record is not None
    assert record.result == b'"second"'  # the other call's record was not overwritten


async def test_a_lost_lock_can_cancel_the_operation() -> None:
    clock, store, events = setup(store_type=LosableStore)
    assert isinstance(store, LosableStore)
    handler = Handler(clock, duration=25)
    handle = idempotent(
        store=store, key=by_id, lock_ttl=30, on_lock_lost="cancel", listener=events.append
    )(handler)
    task = asyncio.create_task(handle(EVENT))
    await asyncio.sleep(0)
    await clock.advance(5)
    store.lose("evt-1")
    await clock.advance(5)
    await asyncio.sleep(0)

    with pytest.raises(IdempotencyLockLost, match="cancelled"):
        await task
    assert isinstance(events[-1], LockLost)
    assert events[-1].action == "cancel"
    assert clock.pending_sleepers == 0


async def test_a_lock_lost_just_before_storing_is_reported() -> None:
    clock, store, events = setup(store_type=LosableStore)
    assert isinstance(store, LosableStore)
    handle = idempotent(store=store, key=by_id, lock_ttl=30, listener=events.append)(
        Handler(clock, duration=5)
    )
    task = asyncio.create_task(handle(EVENT))
    await asyncio.sleep(0)
    await clock.advance(2)
    store.lose("evt-1")  # lost between heartbeats: only the final store notices
    await clock.run_until_idle()
    assert await task == "done"
    assert isinstance(events[-1], LockLost)
    assert await store.get("evt-1") is None


async def test_a_failing_renewal_is_logged_and_retried(caplog: pytest.LogCaptureFixture) -> None:
    class UnreliableStore(MemoryStore):
        failures = 1

        async def renew(self, key: str, *, token: str, lock_ttl: float) -> bool:
            if self.failures:
                self.failures -= 1
                raise ConnectionError("store unreachable")
            return await super().renew(key, token=token, lock_ttl=lock_ttl)

    clock = FakeClock()
    store = UnreliableStore(clock=clock)
    events: list[Event] = []
    handle = idempotent(store=store, key=by_id, lock_ttl=30, listener=events.append)(
        Handler(clock, duration=25)
    )
    with caplog.at_level(logging.WARNING, logger="stayline"):
        task = asyncio.create_task(handle(EVENT))
        await clock.run_until_idle()
        assert await task == "done"
    assert "could not renew" in caplog.text
    assert [e.at for e in events if isinstance(e, HeartbeatFailed)] == [10.0]
    assert [e.at for e in events if isinstance(e, LockRenewed)] == [20.0]
    assert not any(isinstance(e, LockLost) for e in events)


class StoreDownForRenewals(MemoryStore):
    """A memory store that cannot be reached for renewals."""

    async def renew(self, key: str, *, token: str, lock_ttl: float) -> bool:
        raise ConnectionError("store unreachable")


async def test_renewals_failing_for_a_full_lock_ttl_count_as_a_lost_lock() -> None:
    clock = FakeClock()
    store = StoreDownForRenewals(clock=clock)
    events: list[Event] = []
    handle = idempotent(store=store, key=by_id, lock_ttl=30, listener=events.append)(
        Handler(clock, duration=50)
    )
    task = asyncio.create_task(handle(EVENT))
    await clock.run_until_idle()
    assert await task == "done"  # left to finish by default

    assert [e.at for e in events if isinstance(e, HeartbeatFailed)] == [10.0, 20.0, 30.0]
    assert [(e.at, e.action) for e in events if isinstance(e, LockLost)] == [(30.0, "continue")]
    assert await store.get("evt-1") is None  # expired, and the result was not stored


async def test_renewals_failing_for_a_full_lock_ttl_can_cancel() -> None:
    clock = FakeClock()
    store = StoreDownForRenewals(clock=clock)
    handle = idempotent(store=store, key=by_id, lock_ttl=3, on_lock_lost="cancel")(
        Handler(clock, duration=50)
    )
    task = asyncio.create_task(handle(EVENT))
    await clock.run_until_idle()
    with pytest.raises(IdempotencyLockLost):
        await task
    assert clock.monotonic() == pytest.approx(3.0)


# --- events -------------------------------------------------------------------------------


async def test_events_for_execution_and_replay() -> None:
    clock, store, events = setup()
    handle = idempotent(store=store, key=by_id, name="webhooks", listener=events.append)(
        Handler(clock)
    )
    await handle(EVENT)
    await handle(EVENT)
    assert events == [
        OperationExecuted(policy_name="webhooks", attempt=0, at=0.0, key="evt-1"),
        ResultReplayed(policy_name="webhooks", attempt=0, at=0.0, key="evt-1", outcome="completed"),
    ]


def test_an_explicit_clock_wins_over_the_store_clock() -> None:
    store_clock, explicit = FakeClock(start=1.0), FakeClock(start=500.0)
    events: list[Event] = []

    async def scenario() -> None:
        handle = idempotent(
            store=MemoryStore(clock=store_clock), key=by_id, listener=events.append, clock=explicit
        )(Handler(explicit))
        await handle(EVENT)

    asyncio.run(scenario())
    assert events[0].at == 500.0


def test_the_clock_defaults_to_the_store_clock() -> None:
    clock = FakeClock(start=42.0)
    events: list[Event] = []

    async def scenario() -> None:
        handle = idempotent(store=MemoryStore(clock=clock), key=by_id, listener=events.append)(
            Handler(clock)
        )
        await handle(EVENT)

    asyncio.run(scenario())
    assert events[0].at == 42.0
