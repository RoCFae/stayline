"""``@idempotent``: run an operation at most once per key, and replay its outcome to duplicates.

Delivery of messages, webhooks and retried requests is at-least-once: the same operation can
arrive twice. ``@idempotent`` turns that into **effectively-once** effects. The first call with
a key takes an expiring lock, runs the operation and stores its result; a duplicate gets the
stored result instead of running it again.

What it guarantees, precisely: at most one call per key completes and records its result,
assuming no call pauses for longer than ``lock_ttl``. It does not make side effects exactly-once:

- If a worker crashes after its side effect but before the result is stored, the lock expires
  and a retry runs the operation again.
- If a worker pauses for longer than ``lock_ttl`` (a long garbage-collection pause, a network
  partition), its lock can expire and another call can run the operation at the same time.

For effects that must never repeat, the downstream system must enforce its own idempotency key
as well.
"""

import asyncio
import functools
import logging
import math
import uuid
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any, Literal, ParamSpec, TypeAlias, TypeVar

from stayline.core._cancel import cancel_baseline, raise_if_cancel_lost
from stayline.core._limit import ensure_awaitable
from stayline.core.clock import Clock, RealClock
from stayline.core.deadline import current_deadline
from stayline.core.errors import (
    DeadlineExceeded,
    IdempotencyConflict,
    IdempotencyInProgress,
    IdempotencyLockLost,
    ReplayedFailure,
    ResultNotReplayable,
    StaylineError,
)
from stayline.idempotency.codec import Codec, JsonCodec
from stayline.idempotency.fingerprint import default_fingerprint
from stayline.idempotency.store import FailureInfo, IdempotencyRecord, IdempotencyStore
from stayline.telemetry.events import (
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
from stayline.telemetry.listener import Listener, emit

__all__ = ["ReplayFailures", "idempotent"]

P = ParamSpec("P")
T = TypeVar("T")

_log = logging.getLogger(__name__)

ReplayFailures: TypeAlias = bool | Callable[[Exception], bool]
"""``True`` to store non-transient failures, ``False`` for none, or a predicate that decides."""

# A failure worth replaying describes the request, not a passing condition. stayline's own
# errors (a deadline, an open breaker, a full bulkhead) are about this moment, never the request.
_NEVER_STORED: tuple[type[BaseException], ...] = (StaylineError,)
# Transient by default: OSError covers ConnectionError, TimeoutError, DNS and TLS errors, which
# may well succeed on the next try.
_TRANSIENT: tuple[type[BaseException], ...] = (OSError,)

# Absorbs float rounding when heartbeat intervals of lock_ttl / 3 are added up.
_TIME_EPSILON = 1e-9


def idempotent(
    *,
    store: IdempotencyStore,
    key: Callable[P, str],
    result_ttl: float = 86_400.0,
    lock_ttl: float = 30.0,
    codec: Codec | None = None,
    decode: Callable[[Any], Any] | None = None,
    fingerprint: Callable[P, str] | None = None,
    replay_failures: ReplayFailures = False,
    failure_ttl: float = 300.0,
    wait: float = 0.0,
    wait_interval: float = 0.1,
    on_lock_lost: Literal["continue", "cancel"] = "continue",
    name: str = "idempotent",
    listener: Listener | None = None,
    clock: Clock | None = None,
) -> Callable[[Callable[P, Awaitable[T]]], Callable[P, Coroutine[Any, Any, T]]]:
    """Make an async function run at most once per idempotency key.

    Example:
        >>> import asyncio
        >>> from stayline.idempotency import MemoryStore
        >>> charges = []
        >>> @idempotent(store=MemoryStore(), key=lambda event: event["id"])
        ... async def handle_payment(event: dict[str, object]) -> dict[str, object]:
        ...     charges.append(event["id"])  # the side effect
        ...     return {"charged": event["amount"]}
        >>> async def deliver_twice() -> list[dict[str, object]]:
        ...     event = {"id": "evt-1", "amount": 10}
        ...     return [await handle_payment(event), await handle_payment(event)]
        >>> asyncio.run(deliver_twice()), charges
        ([{'charged': 10}, {'charged': 10}], ['evt-1'])

    For each call:

    1. ``key(*args, **kwargs)`` gives the idempotency key and ``fingerprint`` the payload's
       fingerprint.
    2. If the key is new (or its lock or record expired), the call takes the lock, runs the
       function, stores the encoded result for ``result_ttl`` and returns it. While it runs, a
       heartbeat renews the lock every ``lock_ttl / 3`` seconds.
    3. If the key has a stored result, the call returns it without running the function. With
       the default codec that result is plain data (see :class:`JsonCodec`); pass ``decode=``
       to rebuild your types.
    4. If the key was used with a different payload, :class:`IdempotencyConflict` is raised.
    5. If another call is still running, :class:`IdempotencyInProgress` is raised at once, or
       after polling for up to ``wait`` seconds (never past the current deadline).

    If the function raises, the lock is released so a later call can try again. With
    ``replay_failures=True`` the failure's type and message are stored instead, for
    ``failure_ttl``, and duplicates get a :class:`ReplayedFailure` carrying them (the original
    exception cannot be rebuilt from stored data). Transient failures (any ``OSError``,
    including ``ConnectionError``, ``TimeoutError``, DNS and TLS errors) are not stored; pass a
    predicate as ``replay_failures`` to choose yourself. stayline's own errors are never stored.
    A cancelled call releases its lock too. Releasing is best-effort and is not interrupted by a
    further cancellation; if the store cannot be reached, the lock's TTL settles the key.

    If the function succeeds but its result cannot be stored (the codec cannot encode it, or
    the store rejects it), the caller gets that error, which points at the problem. The key is
    still recorded as completed, without a result, so the operation does not run again;
    duplicates get :class:`ResultNotReplayable` until ``result_ttl`` passes. If even that
    record cannot be written (the store is unreachable), the lock's TTL settles the key.

    If the heartbeat finds the lock lost (it expired, or another call took it over), or cannot
    reach the store for a full ``lock_ttl``, the operation is left to finish by default,
    because its side effects cannot be undone. Its result is returned to the caller but not
    stored, so the other call's record is never overwritten. With ``on_lock_lost="cancel"`` the
    operation is cancelled instead and the caller gets :class:`IdempotencyLockLost`.

    Args:
        store: Where records and locks live.
        key: Returns the idempotency key from the call's arguments.
        result_ttl: Seconds a completed result is kept and replayed.
        lock_ttl: Seconds the lock lasts without renewal. A crashed worker's lock expires after
            this long, so a retry can run.
        codec: Encodes results for the store. Defaults to :class:`JsonCodec`.
        decode: Optional function applied to a replayed result after the codec, to rebuild
            typed results.
        fingerprint: Returns a stable string for the call's payload. Defaults to
            :func:`default_fingerprint` of all arguments.
        replay_failures: ``True`` to store non-transient failures and replay them to
            duplicates, or a predicate deciding which failures to store.
        failure_ttl: Seconds a stored failure is replayed.
        wait: Seconds a duplicate may wait for a running call to finish. 0 raises at once.
        wait_interval: Seconds between checks while waiting.
        on_lock_lost: ``"continue"`` (default) or ``"cancel"``.
        name: Reported as ``policy_name`` in every event.
        listener: Receives ``OperationExecuted``, ``ResultReplayed``, ``DuplicateInProgress``,
            ``FingerprintConflict``, ``LockRenewed``, ``HeartbeatFailed``, ``LockLost`` and
            ``ResultNotStored``.
        clock: Clock for the heartbeat, waiting and event times. An explicit clock wins;
            otherwise the store's clock if it has one (the memory store does), else
            ``RealClock`` (a server-backed store measures expiry on the server).

    Raises:
        ValueError: If a duration is out of range, ``on_lock_lost`` is unknown, or the codec
            does not serialize results but the store needs it (``PassThrough`` with Redis).
    """
    for label, value in (
        ("result_ttl", result_ttl),
        ("lock_ttl", lock_ttl),
        ("failure_ttl", failure_ttl),
        ("wait_interval", wait_interval),
    ):
        if not (math.isfinite(value) and value > 0):
            raise ValueError(f"{label} must be a positive finite number, got {value!r}")
    if math.isnan(wait) or wait < 0:
        raise ValueError(f"wait must be a non-negative number, got {wait!r}")
    if on_lock_lost not in ("continue", "cancel"):
        raise ValueError(f'on_lock_lost must be "continue" or "cancel", got {on_lock_lost!r}')

    resolved_codec = codec if codec is not None else JsonCodec()
    if getattr(store, "needs_serialized_results", False) and not resolved_codec.serialized:
        raise ValueError(
            f"{type(store).__name__} keeps results outside this process, so it needs a codec "
            f"that serializes them, but {type(resolved_codec).__name__} keeps Python objects as "
            "they are; use the default JsonCodec or a Codec whose encode returns bytes"
        )
    store_clock = getattr(store, "clock", None)
    resolved_clock: Clock = clock if clock is not None else store_clock or RealClock()
    settings = _Settings(
        store=store,
        result_ttl=result_ttl,
        lock_ttl=lock_ttl,
        codec=resolved_codec,
        decode=decode,
        replay_failures=replay_failures,
        failure_ttl=failure_ttl,
        wait=wait,
        wait_interval=wait_interval,
        on_lock_lost=on_lock_lost,
        name=name,
        listener=listener,
        clock=resolved_clock,
    )

    def decorate(fn: Callable[P, Awaitable[T]]) -> Callable[P, Coroutine[Any, Any, T]]:
        @functools.wraps(fn)
        async def wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
            idempotency_key = key(*args, **kwargs)
            if not isinstance(idempotency_key, str):
                raise TypeError(
                    f"the key function must return a str, got {type(idempotency_key).__name__}"
                )
            payload = (fingerprint or default_fingerprint)(*args, **kwargs)
            call = _Call(settings, idempotency_key, payload)
            return await call.run(lambda: fn(*args, **kwargs))

        return wrapper

    return decorate


class _Settings:
    """The decorator's configuration, shared by every call."""

    def __init__(
        self,
        *,
        store: IdempotencyStore,
        result_ttl: float,
        lock_ttl: float,
        codec: Codec,
        decode: Callable[[Any], Any] | None,
        replay_failures: ReplayFailures,
        failure_ttl: float,
        wait: float,
        wait_interval: float,
        on_lock_lost: Literal["continue", "cancel"],
        name: str,
        listener: Listener | None,
        clock: Clock,
    ) -> None:
        self.store = store
        self.result_ttl = result_ttl
        self.lock_ttl = lock_ttl
        self.codec = codec
        self.decode = decode
        self.replay_failures = replay_failures
        self.failure_ttl = failure_ttl
        self.wait = wait
        self.wait_interval = wait_interval
        self.on_lock_lost = on_lock_lost
        self.name = name
        self.listener = listener
        self.clock = clock


class _Call:
    """One call through ``@idempotent``."""

    def __init__(self, settings: _Settings, key: str, fingerprint: str) -> None:
        self.s = settings
        self.key = key
        self.fingerprint = fingerprint
        self.token = uuid.uuid4().hex
        self.lost = False
        self.cancel_requested = False

    async def run(self, call: Callable[[], Awaitable[T]]) -> T:
        existing = await self._acquire()
        if existing is not None:
            return self._replay(existing)  # type: ignore[no-any-return]
        self._emit(OperationExecuted, key=self.key)
        return await self._execute(call)

    async def _acquire(self) -> IdempotencyRecord | None:
        """Take the lock, or return a finished record to replay; wait while one is running."""
        s = self.s
        started = s.clock.monotonic()
        reported = False
        while True:
            record = await s.store.acquire(
                self.key, fingerprint=self.fingerprint, token=self.token, lock_ttl=s.lock_ttl
            )
            if record is None:
                return None
            if record.fingerprint != self.fingerprint:
                self._emit(FingerprintConflict, key=self.key)
                raise IdempotencyConflict(
                    f"idempotency key {self.key!r} was already used with a different payload"
                )
            if record.state != "in_progress":
                return record

            if not reported:
                self._emit(DuplicateInProgress, key=self.key)
                reported = True
            delay = min(s.wait_interval, s.wait - (s.clock.monotonic() - started))
            current = current_deadline()
            if current is not None:
                if current.expired():
                    raise DeadlineExceeded(
                        f"the deadline ran out while key {self.key!r} was still in progress"
                    )
                delay = min(delay, current.remaining())
            if delay <= 0:
                raise IdempotencyInProgress(
                    f"another call with idempotency key {self.key!r} is still running"
                )
            await s.clock.sleep(delay)

    def _replay(self, record: IdempotencyRecord) -> Any:
        if record.state == "failed" and record.failure is not None:
            self._emit(ResultReplayed, key=self.key, outcome="failed")
            raise ReplayedFailure(record.failure.error_type, record.failure.message)
        if not record.replayable:
            self._emit(ResultReplayed, key=self.key, outcome="not_replayable")
            raise ResultNotReplayable(
                f"the operation for idempotency key {self.key!r} already completed, but its "
                "result could not be stored; it will not run again until the record expires"
            )
        self._emit(ResultReplayed, key=self.key, outcome="completed")
        value = self.s.codec.decode(record.result)
        return self.s.decode(value) if self.s.decode is not None else value

    async def _execute(self, call: Callable[[], Awaitable[T]]) -> T:
        task = asyncio.current_task()
        if task is None:  # pragma: no cover - awaiting always happens inside a task
            raise RuntimeError("@idempotent functions must be awaited inside an asyncio task")
        baseline = task.cancelling()
        heartbeat = asyncio.create_task(self._heartbeat(task))
        try:
            result = await ensure_awaitable(call())
        except BaseException as error:
            heartbeat.cancel()
            if self.cancel_requested:
                outside_cancel_pending = task.uncancel() > baseline
                if isinstance(error, asyncio.CancelledError) and not outside_cancel_pending:
                    raise IdempotencyLockLost(
                        f"lost the lock for idempotency key {self.key!r}; the operation was "
                        "cancelled"
                    ) from error
            if not self.lost:
                await self._settle_failure(error)
            raise
        heartbeat.cancel()
        if self.cancel_requested:
            task.uncancel()  # the operation finished before our cancellation reached it
        if not self.lost:
            await self._store(result)
        return result

    async def _heartbeat(self, task: "asyncio.Task[Any]") -> None:
        s = self.s
        last_renewed = s.clock.monotonic()
        baseline = cancel_baseline()
        while True:
            raise_if_cancel_lost(baseline)
            await s.clock.sleep(s.lock_ttl / 3)
            try:
                renewed = await s.store.renew(self.key, token=self.token, lock_ttl=s.lock_ttl)
            except Exception as error:
                raise_if_cancel_lost(baseline)
                _log.warning(
                    "could not renew the idempotency lock for key %r; will try again",
                    self.key,
                    exc_info=True,
                )
                self._emit(HeartbeatFailed, key=self.key, error=error)
                # Unknown cannot last forever: once a full lock_ttl has passed without a
                # successful renewal, the lock has expired as far as anyone else can tell.
                if s.clock.monotonic() - last_renewed < s.lock_ttl - _TIME_EPSILON:
                    continue
            else:
                raise_if_cancel_lost(baseline)  # the store client may have swallowed it
                if renewed:
                    last_renewed = s.clock.monotonic()
                    self._emit(LockRenewed, key=self.key)
                    continue
            self._lose(task)
            return

    def _lose(self, task: "asyncio.Task[Any]") -> None:
        self.lost = True
        self._emit(LockLost, key=self.key, action=self.s.on_lock_lost)
        if self.s.on_lock_lost == "cancel":
            self.cancel_requested = True
            task.cancel()

    async def _settle_failure(self, error: BaseException) -> None:
        s = self.s
        if self._should_store(error):
            failure = FailureInfo(error_type=type(error).__name__, message=str(error))
            stored = await self._best_effort(
                s.store.fail(self.key, token=self.token, failure=failure, failure_ttl=s.failure_ttl)
            )
        else:
            stored = await self._best_effort(s.store.release(self.key, token=self.token))
        if stored is False:
            self._emit(LockLost, key=self.key, action="continue")

    def _should_store(self, error: BaseException) -> bool:
        """Decide whether a failure is stored for replay."""
        replay = self.s.replay_failures
        if not isinstance(error, Exception) or isinstance(error, _NEVER_STORED):
            return False
        if isinstance(replay, bool):
            return replay and not isinstance(error, _TRANSIENT)
        return replay(error)

    async def _store(self, result: object) -> None:
        s = self.s
        try:
            encoded = s.codec.encode(result)
            stored = await s.store.complete(
                self.key, token=self.token, result=encoded, result_ttl=s.result_ttl
            )
        except Exception as error:
            # The side effects already happened, so the key must not run again: mark it
            # completed without a result (no codec needed), then surface the error.
            self._emit(ResultNotStored, key=self.key, error=error)
            marked = await self._best_effort(
                s.store.complete(
                    self.key,
                    token=self.token,
                    result=None,
                    result_ttl=s.result_ttl,
                    replayable=False,
                )
            )
            if marked is False:
                self._emit(LockLost, key=self.key, action="continue")
            raise
        if not stored:
            self._emit(LockLost, key=self.key, action="continue")

    async def _best_effort(self, update: Coroutine[Any, Any, bool]) -> bool | None:
        """Run a store update that a further cancellation must not interrupt.

        Returns the store's answer, or ``None`` if the store could not be reached; the lock's
        TTL then settles the key.
        """
        try:
            return await asyncio.shield(update)
        except Exception:
            _log.warning(
                "could not update the idempotency record for key %r; its lock will expire "
                "after lock_ttl",
                self.key,
                exc_info=True,
            )
            return None

    def _emit(self, event_type: type[Event], **fields: Any) -> None:
        emit(
            self.s.listener,
            event_type(policy_name=self.s.name, attempt=0, at=self.s.clock.monotonic(), **fields),
        )
