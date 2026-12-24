# Idempotency

Messages, webhooks and retried requests are delivered **at least once**: the same operation can
arrive twice, for example when a sender retries after a timeout that hid a success. Running it
twice can mean charging a customer twice or sending an email twice.

`@idempotent` turns at-least-once delivery into **effectively-once effects**. The first call
with a key takes an expiring lock, runs the operation and stores its result. A duplicate gets
the stored result back instead of running the operation again.

```python
import asyncio

from stayline.idempotency import MemoryStore, idempotent

charges: list[str] = []


@idempotent(store=MemoryStore(), key=lambda event: event["id"])
async def handle_payment(event: dict) -> dict:
    charges.append(event["id"])  # the side effect: charge the customer
    return {"status": "charged", "amount": event["amount"]}


async def main() -> None:
    event = {"id": "evt-1", "amount": 25}
    print(await handle_payment(event))  # runs: {'status': 'charged', 'amount': 25}
    print(await handle_payment(event))  # a duplicate delivery gets the same result back
    print(charges)  # ['evt-1']: charged once


asyncio.run(main())
```

It is not exactly-once delivery or processing, and nothing on top of an unreliable network can
be. Read [what is guaranteed](#what-is-guaranteed-and-what-is-not) before relying on it.

## How it works

Each key has one record in a store. A record is in one of three states:

| State | Means | A duplicate call |
|---|---|---|
| **in progress** | a call holds the lock and is running the operation | raises `IdempotencyInProgress`, or waits (see [duplicates that arrive while the first call runs](#duplicates-that-arrive-while-the-first-call-runs)) |
| **completed** | the result is stored, for `result_ttl` seconds | gets the stored result |
| **failed** | a failure is stored for replay, for `failure_ttl` seconds (only with `replay_failures`) | raises `ReplayedFailure` |

When a record expires, the key is free again and the next call runs the operation.

The lock expires after `lock_ttl` seconds (default 30) unless it is renewed. While the
operation runs, a heartbeat renews it every `lock_ttl / 3` seconds, so a slow but live call
keeps its lock however long it takes, and a crashed worker's lock expires so a retry can run.
Every change to a record checks a random token that identifies the call holding the lock, so a
call that lost its lock can never overwrite another call's record.

| Setting | Default | Meaning |
|---|---|---|
| `result_ttl` | 86400 (one day) | how long a completed result is kept and replayed |
| `lock_ttl` | 30 | how long the lock lasts without renewal |
| `failure_ttl` | 300 | how long a stored failure is replayed |
| `wait` | 0 | how long a duplicate waits for a running call (0 raises at once) |
| `wait_interval` | 0.1 | seconds between checks while waiting |

## Keys and fingerprints

`key=` is required. It receives the call's arguments and returns the idempotency key as a
`str`: a webhook's event ID, a message ID, or an `Idempotency-Key` header sent by a client. A key
should name one logical operation, so pick something the sender reuses when it retries.

The arguments themselves are **fingerprinted**: by default, the SHA-256 of their canonical JSON
(sorted keys, no extra whitespace). Reusing a key with different arguments is almost always a
bug in the sender, so it raises `IdempotencyConflict` instead of silently returning the
other call's result:

```python
import asyncio

from stayline.core import IdempotencyConflict
from stayline.idempotency import MemoryStore, idempotent


@idempotent(store=MemoryStore(), key=lambda event: event["id"])
async def handle_payment(event: dict) -> str:
    return "charged"


async def main() -> None:
    await handle_payment({"id": "evt-1", "amount": 25})
    try:
        await handle_payment({"id": "evt-1", "amount": 99})
    except IdempotencyConflict as error:
        print(error)  # idempotency key 'evt-1' was already used with a different payload


asyncio.run(main())
```

The default fingerprint accepts JSON types plus dataclasses, `Enum`, `UUID`, `datetime`, `date`
and `Decimal`. For anything else, or to ignore fields that legitimately change between
deliveries (such as a delivery attempt counter), pass `fingerprint=`, a function of the same
arguments that returns a string.

## Results and codecs

A stored result goes through a codec. The default, `JsonCodec`, stores compact UTF-8 JSON, so a
**replayed result is plain data**: a dataclass comes back as a dict, a tuple as a list, a
`datetime` as an ISO 8601 string. The first call returns the original object, so to give every
caller the same type, pass `decode=` to rebuild it:

```python
import asyncio
from dataclasses import dataclass

from stayline.idempotency import MemoryStore, idempotent


@dataclass
class Receipt:
    order: str
    amount: int


@idempotent(store=MemoryStore(), key=lambda order: order, decode=lambda data: Receipt(**data))
async def charge(order: str) -> Receipt:
    return Receipt(order, 25)


async def main() -> None:
    first = await charge("order-1")
    again = await charge("order-1")  # replayed from JSON, then rebuilt by decode=
    print(first == again, type(again).__name__)  # True Receipt


asyncio.run(main())
```

For full control, pass `codec=Codec(encode=..., decode=...)`. Pickle is never used by default,
because unpickling stored data can run arbitrary code.

`PassThrough()` stores result objects as they are, without encoding. It only works with a store
in the same process, and `@idempotent` raises `ValueError` if you combine it with a store
shared between processes such as Redis. Even with the memory store, prefer the default codec in
tests: it surfaces serialization problems that would otherwise appear only in production.

If the operation succeeds but its result cannot be stored (the codec cannot encode it, or the
store rejects it), the side effect has already happened, so the key must not run again. The
caller gets the error that explains why. The key is recorded as completed without a result
for `result_ttl`, and duplicates raise `ResultNotReplayable`.

## Duplicates that arrive while the first call runs

By default a duplicate that finds the key in progress raises `IdempotencyInProgress` at once.
For a message queue that is usually right: the message is redelivered later, by which time the
result is stored.

For a caller that needs the answer now, such as an HTTP client retrying a request, pass
`wait=` (seconds). The duplicate checks the store every `wait_interval` seconds and returns the
result at the first check after it is stored. It raises `IdempotencyInProgress` if `wait` runs out, and
`DeadlineExceeded` if an active [deadline](timeouts-and-deadlines.md) runs out first.

Each check is one round trip to the store. Many callers waiting on Redis with a short
`wait_interval` add steady load to it, so keep `wait_interval` modest and `wait` short.

## Failures

By default **failures are not stored**. If the operation raises, the lock is released and the
error propagates, so the next call with the same key runs the operation again. A failed charge
can then be retried.

With `replay_failures=True`, a failure is stored for `failure_ttl` seconds instead, and
duplicates raise `ReplayedFailure` carrying the original exception's type name and message (the
exception object itself cannot be rebuilt from stored data):

```python
import asyncio

from stayline.core import ReplayedFailure
from stayline.idempotency import MemoryStore, idempotent


class CardDeclined(Exception):
    pass


@idempotent(store=MemoryStore(), key=lambda order: order, replay_failures=True)
async def charge(order: str) -> str:
    raise CardDeclined("card declined")


async def main() -> None:
    try:
        await charge("order-1")
    except CardDeclined:
        print("declined")
    try:
        await charge("order-1")  # not run again: the stored failure is replayed
    except ReplayedFailure as error:
        print(error.error_type, error.message)  # CardDeclined card declined


asyncio.run(main())
```

With `True`, transient errors are not stored, because the next attempt may well succeed:
every `OSError`, which includes `ConnectionError`, `TimeoutError`, and DNS and TLS errors. To
choose yourself, pass a predicate instead, such as
`replay_failures=lambda error: isinstance(error, CardDeclined)`; it decides for every other
error. stayline's own errors (such as `DeadlineExceeded` or `BreakerOpen`) and cancellation are
never stored, whatever the setting.

Releasing the lock after a failure or a cancellation is best-effort and is not interrupted by a
further cancellation. If the store cannot be reached, the lock simply expires after
`lock_ttl`.

## What is guaranteed, and what is not

The guarantee, stated precisely: **at most one call per key completes and records its result,
assuming no call pauses for longer than `lock_ttl`.** Everything else follows from what that
sentence leaves out.

- **A crash after the side effect repeats it.** If a worker charges the card and then dies
  before the result is stored, the store never learns that the operation finished. The lock
  expires after `lock_ttl` and a retry charges the card again. No store can close this gap,
  because the side effect and the record are written to different systems. The
  [simulator](simulator.md#s5-a-worker-crash-in-the-middle-of-an-operation) shows it happening.
- **A long pause can let two calls run at once.** If a worker stalls for longer than `lock_ttl`
  (a long garbage-collection pause, a network partition), its heartbeat stops, its lock
  expires, and another call can take the key while the first one is still running. There are
  no fencing tokens in this version.
- **A lost lock is reported, not undone.** If the heartbeat finds the lock gone, or cannot
  reach the store for a full `lock_ttl`, the operation is left to finish by default, because
  its side effects cannot be undone. Its result goes back to its caller but is not stored,
  so the other call's record is never overwritten, and a `LockLost` event is emitted. With
  `on_lock_lost="cancel"` the operation is cancelled instead and the caller gets
  `IdempotencyLockLost`.
- **Redis failover can lose a lock.** Redis copies writes to replicas after acknowledging them.
  If a primary fails right after granting a lock, the promoted replica may never have seen it,
  and a second call can take the same key.

For effects that must never repeat, such as payments, the downstream system has to enforce its
own idempotency: pass the same key on to a payment provider that deduplicates by it, or record
the effect and the outcome in one database transaction. `@idempotent` then keeps the repeat
rare and visible, and the downstream key makes it harmless.

## Stores

### Memory store

`MemoryStore()` keeps records in a dict. It catches duplicates within one process only, so use
it for tests, the simulator and single-process services. Expiry is measured on its clock
(`RealClock` by default). Pass a `FakeClock` in tests, and `@idempotent` uses the same clock
for its heartbeat and waiting.

### Redis store

`RedisStore` shares records between every process connected to the same Redis server. It needs
the optional `redis` extra (`pip install "stayline[redis]"`, which installs redis-py 5 or
later) and Redis 7 or later.

```python
import asyncio

from redis.asyncio import Redis

from stayline.idempotency import RedisStore, idempotent


async def main() -> None:
    client = Redis.from_url("redis://localhost:6379/0")
    store = RedisStore(client)  # records live at keys like stayline:idem:evt-1

    @idempotent(store=store, key=lambda event: event["id"], result_ttl=86400, lock_ttl=30)
    async def handle_webhook(event: dict) -> dict:
        return {"handled": event["id"]}

    try:
        print(await handle_webhook({"id": "evt-1"}))  # runs
        print(await handle_webhook({"id": "evt-1"}))  # replayed, from any process
    finally:
        await client.aclose()


asyncio.run(main())
```

- **Client:** pass a `redis.asyncio.Redis` client created without `decode_responses=True`:
  results are stored as raw bytes. The store does not close the client.
- **Keys:** each idempotency key is one Redis hash at `prefix + key`. The default prefix is
  `stayline:idem:`. Give applications that share one Redis different prefixes.
- **Expiry:** locks and results expire through Redis's own `PEXPIRE`, measured by the server,
  so clock differences between workers never decide when a lock expires.
- **Atomic, token-checked updates:** taking the lock, renewing it, storing a result or failure
  and releasing it each run as one Lua script on the server, which checks the caller's token.
- **Not supported in this version:** Redis Cluster. See the failover limit
  [above](#what-is-guaranteed-and-what-is-not).

To try it locally, start a throwaway Redis 7 with Docker:

```sh
docker run --rm -p 6379:6379 redis:7
```

### Your own store

A store implements the `IdempotencyStore` protocol: `acquire`, `get`, `renew`, `complete`,
`fail` and `release`. Every change must be atomic and check the token, and expired locks and
records must disappear. The protocol's docstrings spell out each method. A store that keeps
results outside the process sets `needs_serialized_results = True`, so `@idempotent` refuses
codecs such as `PassThrough` that do not serialize. The stayline test suite runs the same
contract tests against every built-in store, and they are a good starting point for a new one.

## Telemetry

Pass `listener=` to receive events, and `name=` to tell several idempotent functions apart in
them (it is reported as `policy_name`). Every event carries the `key`.

| Event | When |
|---|---|
| `OperationExecuted` | a call took the lock and is running the operation |
| `ResultReplayed` | a duplicate got a stored outcome; `outcome` is `"completed"`, `"failed"` or `"not_replayable"` |
| `DuplicateInProgress` | a duplicate found the key in progress (once per call, even while waiting) |
| `FingerprintConflict` | the key was reused with different arguments |
| `LockRenewed` | the heartbeat renewed the lock |
| `HeartbeatFailed` | a renewal raised; it is retried at the next interval |
| `LockLost` | the lock was lost; `action` is `"continue"` or `"cancel"` |
| `ResultNotStored` | the operation succeeded but its result could not be stored |

## Testing

With a `MemoryStore` on a `FakeClock`, lock expiry, heartbeats and waiting are all
deterministic. Here a duplicate arrives while the first call is running, and then again after
it finishes:

```python
import asyncio

from stayline.core import FakeClock, IdempotencyInProgress
from stayline.idempotency import MemoryStore, idempotent


async def main() -> None:
    clock = FakeClock()
    runs: list[str] = []

    @idempotent(store=MemoryStore(clock=clock), key=lambda order: order, lock_ttl=10)
    async def charge(order: str) -> str:
        runs.append(order)
        await clock.sleep(25)  # longer than lock_ttl: the heartbeat keeps the lock
        return f"charged {order}"

    first = asyncio.create_task(charge("order-1"))
    await asyncio.sleep(0)  # let the first call take the lock

    await clock.advance(20)
    try:
        await charge("order-1")
    except IdempotencyInProgress:
        print("still running")

    await clock.advance(5)
    print(await first)  # charged order-1
    print(await charge("order-1"))  # charged order-1 (replayed)
    print(runs)  # ['order-1']


asyncio.run(main())
```

To simulate a worker that crashes without releasing its lock, cancelling the task is not
enough: a cancelled call releases its lock on the way out. Wrap the store so that, once the
worker is "killed", its `renew`, `complete`, `fail` and `release` calls do nothing, then
cancel the task. Only the lock's TTL frees the key, as after a real crash. The property tests
in `tests/idempotency/test_properties.py` use this technique.
