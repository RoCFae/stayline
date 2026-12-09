# Session supervision

Long-lived streaming sessions fail in ways a request/response call does not. Take a voice call
with two legs: the caller's audio stream and a speech model's stream.

- **A stream can stop without a close frame.** A half-open connection looks connected, but no
  frames arrive. Nothing raises an error, so the session waits forever.
- **A worker can die mid-session.** It holds a slot and vendor connections that nobody
  releases, and its session records are never finalized. Those are zombie sessions.

`SessionSupervisor` handles both. A **watchdog** notices a leg that goes quiet for too long,
and a **lease** shows other processes which worker owns each session, so a dead worker's
sessions can be found and cleaned up.

```python
import asyncio

from stayline.core import FakeClock, SessionStale
from stayline.supervision import MemoryLeaseStore, SessionSupervisor


async def main() -> None:
    clock = FakeClock()  # in production, leave clock out (real time)
    supervisor = SessionSupervisor(MemoryLeaseStore(clock=clock), owner="worker-1")

    async def handle_call() -> None:
        legs = {"caller": 2.0, "model": 5.0}  # seconds of silence before a leg counts as stale
        async with supervisor.session("call-42", legs=legs) as session:
            for _ in range(3):
                await clock.sleep(1.0)  # stands in for receiving frames
                session.beat("caller")
                session.beat("model")
            await clock.sleep(60)  # the model's stream stops without a close frame

    task = asyncio.create_task(handle_call())
    await clock.run_until_idle()
    try:
        await task
    except SessionStale as error:
        report = error.report
        print(report.stale_leg, report.silent_for("caller"))  # caller 2.0


asyncio.run(main())
```

Both streams stopped at t=3. The caller's 2-second limit ran out first, at t=5, so the caller
is reported as the stale leg. The body of the `async with` block was cancelled and
`SessionStale` was raised.

## The watchdog

Each leg has its own `stale_after` limit in seconds. Call `session.beat(leg)` on every frame or
heartbeat that leg sends or receives. A beat only records the time, so it is cheap enough for
every frame.

- **Beat on transport activity, not on content.** A caller who says nothing still sends audio
  frames, so a quiet caller is not a dead stream. Beating only when speech is recognized would
  hang up on people who pause.
- **Countdowns start with the session.** A leg that never sends anything goes stale too. Use
  `startup_grace=` to give every leg extra time before its first beat, for connections that
  are slow to send their first frame.
- **The reported leg is the first limit to run out.** That is not necessarily the leg that
  went quiet first. A caller with a 10-second limit may have gone quiet before a model with a
  2-second limit, but the model is reported. `DropReport.last_seen` keeps every leg's latest
  activity, so you can see the order.
- **Late beats are harmless.** After the session ends, `beat()` does nothing, so frames that
  race with the exit cannot crash your I/O handlers. While the session runs, a leg name it
  does not know raises `ValueError`, which catches typos.

The watchdog is also available on its own, as `Watchdog`, when you want to react to a quiet
leg your own way instead of having the session cancelled:

```python
import asyncio

from stayline.core import FakeClock
from stayline.supervision import Watchdog


async def main() -> None:
    clock = FakeClock()
    watchdog = Watchdog("call-42", {"caller": 2.0}, clock=clock)
    stale = asyncio.create_task(watchdog.wait_stale())
    await clock.advance(1.0)
    watchdog.beat("caller")
    print(watchdog.stale_leg())  # None: still alive
    await clock.advance(2.0)
    report = await stale
    print(report.stale_leg, report.silent_for("caller"))  # caller 2.0


asyncio.run(main())
```

## When a leg goes stale

1. A `LegStale` event is emitted.
2. `on_stale(report)` runs, if you passed one, while the session's body is still running.
   It is limited to `on_stale_timeout` seconds (default 5). If it runs over or raises, that is
   logged on the `stayline` logger and the session is cancelled anyway.
3. The body is cancelled, and `SessionStale` is raised with the `DropReport`.

`SessionStale` is deliberately not a `TimeoutError`: retry policies retry timeouts by default,
and blindly retrying a dead stream is rarely right. **Reconnecting is up to you.** Catch
`SessionStale`, decide whether to reconnect, and start a new session. A reconnect policy is
planned.

A `DropReport` holds evidence, not a verdict. It records what was observed (each leg's latest
activity and when the session was declared stale), not why the stream stopped.

## Leases

With a lease store, the supervisor holds a **lease** on the session ID while the session runs:

- **Taking the lease.** Entering the session takes the lease. If another worker holds a live
  lease on the same ID, entering raises `LeaseHeld` and the body never runs. An expired lease
  does not block: it is taken over, and a `LeaseTakenOver` event names the previous owner.
  That way a caller who reconnects to a new worker after a crash is not kept waiting.
- **Renewing it.** The lease lasts `lease_ttl` seconds (default 15) and is renewed every
  `lease_ttl / 3`. Each renewal also saves every leg's latest activity in the lease record.
- **Releasing it.** The lease is released when the session ends, however it ends. That step
  is not interrupted by a further cancellation. If the store cannot be reached, it is logged
  and the lease simply expires.
- **Metadata.** Strings you pass as `metadata=` are saved in the record, such as the IDs of
  the vendor connections someone must close if this worker dies.

`owner=` names the worker in lease records. It defaults to `hostname:pid`. A random token per
session does the actual ownership checks.

### Losing the lease

The lease can be lost while the session runs, for example after a long pause. How the loss is
noticed depends on what the store says:

- **The store says the lease is gone,** expired or held by someone else: it is lost at once.
- **The store cannot be reached:** each failed renewal emits `LeaseRenewFailed` and is retried.
  The lease counts as lost only once a full `lease_ttl` has passed without a successful
  renewal. Renewals happen every `lease_ttl / 3`, so the lease survives one missed renewal but
  not two in a row: by the third, it has expired.

When the lease is lost, a `LeaseLost` event is emitted. By default the body is then cancelled and
`SessionLeaseLost` is raised, because someone may already be cleaning up the session. With
`on_lease_lost="continue"`, the body keeps running without a lease.

If staleness and lease loss happen at nearly the same moment, the first one detected is the
cause. A cancellation from outside always propagates as `CancelledError`, as with every
stayline policy.

### How a session ends

| The session ended because | You get | `SessionEnded.reason` |
|---|---|---|
| the body finished (even if it caught the cancellation and returned) | its result | `completed` |
| a leg went stale | `SessionStale` | `stale` |
| the lease was lost | `SessionLeaseLost` | `lease_lost` |
| the body raised | that error | `error` |
| it was cancelled from outside | `CancelledError` | `cancelled` |

Without a lease store, `SessionSupervisor()` runs only the watchdog.

## Dead workers and reapers

A worker that dies stops renewing its leases, so they expire. Expired leases are **kept**, not
deleted, so a reaper can find them. A reaper process is planned. Until it is available, the
lease store has everything needed to write one:

```python
import asyncio
import uuid

from stayline.core import FakeClock
from stayline.supervision import MemoryLeaseStore


async def reap(store: MemoryLeaseStore) -> list[str]:
    cleaned = []
    for record in await store.list_expired():
        token = uuid.uuid4().hex
        # Claim it first: of several reapers, exactly one gets each dead session.
        if await store.claim_expired(record.session_id, token=token, claim_ttl=60) is None:
            continue
        # Clean up: free the slot, close record.metadata's vendor connections, finalize.
        cleaned.append(f"{record.session_id} (owner {record.owner})")
        await store.release(record.session_id, token=token)
    return cleaned


async def main() -> None:
    clock = FakeClock()
    store = MemoryLeaseStore(clock=clock)
    await store.acquire("call-42", token="t", owner="worker-1", ttl=15)
    await clock.advance(15)  # worker-1 died: nobody renews the lease
    print(await reap(store))  # ['call-42 (owner worker-1)']


asyncio.run(main())
```

- **Claim before cleaning up.** `claim_expired` gives each dead session to exactly one
  reaper. A claim has its own TTL: if the reaper crashes mid-cleanup, the claim expires and
  another reaper can take over.
- **Bring a live session back.** If your source of truth shows the session is still running,
  call `extend(session_id, token=claim_token, ttl=...)` instead of cleaning up. The lease is
  live again and the original owner can keep renewing it. A session whose owner really died
  stays up without a supervisor, and its lease expires again.
- **A claimed session cannot be taken.** While a reaper holds the claim, entering that session
  raises `LeaseHeld`, so a new owner cannot start while its predecessor is being cleaned up.

Two limits to keep in mind:

- **Detection takes time.** A dead worker is noticed after up to `lease_ttl` plus the reaper's
  polling interval: about 20 seconds with a 15-second TTL and a 5-second interval. A shorter
  TTL notices sooner, but renews more often and gives a slow worker less slack.
- **The evidence is a little old.** A dead worker's lease record holds the legs' activity as of
  its last renewal, which can be up to `lease_ttl / 3` old. Take that into account when
  reading `last_seen` to work out which leg went quiet first.

## Lease stores

### Memory lease store

`MemoryLeaseStore()` keeps leases in a dict, so only one process sees them. Use it for tests,
the simulator and single-process services. Expiry is measured on its clock. Pass a `FakeClock`
in tests, and the supervisor uses the same clock.

### Redis lease store

`RedisLeaseStore` shares leases between every worker and reaper connected to the same Redis
server. It needs the optional `redis` extra (`pip install "stayline[redis]"`) and Redis 7 or
later.

```python
import asyncio

from redis.asyncio import Redis

from stayline.supervision import RedisLeaseStore, SessionSupervisor


async def main() -> None:
    client = Redis.from_url("redis://localhost:6379/0")
    supervisor = SessionSupervisor(RedisLeaseStore(client), lease_ttl=15)
    try:
        async with supervisor.session("call-42", legs={"caller": 2.0}) as session:
            session.beat("caller")  # stands in for frames arriving
            print("supervised")
    finally:
        await client.aclose()


asyncio.run(main())
```

- **Keys:** each session is a hash at `stayline:lease:s:<session_id>`, and one sorted set,
  `stayline:lease:expiry`, orders sessions by when a reaper may act on them. Change the
  prefix with `prefix=` to keep applications that share one Redis apart.
- **Server time:** every operation is a Lua script that reads the time from the Redis server
  (`TIME`), so clock differences between workers never decide when a lease expires.
- **Expired leases stay until someone cleans them up.** Leases do not use Redis key expiry,
  because Redis would delete expired leases before a reaper could find them. Dead workers'
  records therefore stay until a reaper releases them, so run one.
- **Not supported:** Redis Cluster, because each script touches two keys.
- **Replication:** Redis acknowledges writes before copying them to replicas, so a failover
  can lose a recent renewal or claim.

To try it locally, start a throwaway Redis 7 with Docker:

```sh
docker run --rm -p 6379:6379 redis:7
```

### Your own store

A lease store implements the `LeaseStore` protocol: `acquire`, `get`, `renew`, `release`,
`list_expired`, `claim_expired` and `extend`. Every change must be atomic and check the
caller's token. The documentation of `stayline.supervision.lease` has a table of which token
may do what in each state. The stayline test suite runs the same contract tests against every
built-in lease store, and they are a good starting point for a new one.

## Telemetry

Pass `listener=` to receive events, and `name=` to tell supervisors apart (it is reported as
`policy_name`). Every event carries `session_id` and `owner`.

| Event | When |
|---|---|
| `SessionStarted` | the session began (its lease is held and its watchdog runs) |
| `LegStale` | a leg's limit ran out; `leg`, and `silent_for` (`None` if it never beat) |
| `SessionEnded` | the session ended; `reason` as in the table above |
| `LeaseRenewed` | the lease was renewed and the legs' activity saved |
| `LeaseRenewFailed` | the store could not be reached; the renewal is retried |
| `LeaseLost` | the lease was lost; `cause` is `"gone"` or `"unreachable"`, `action` is `"cancel"` or `"continue"` |
| `LeaseTakenOver` | an expired lease was taken over; `previous_owner` names the dead owner |

## Testing

With a `MemoryLeaseStore` on a `FakeClock`, staleness, renewals and expiry are all exact and
instant, as in the examples above. Two tips:

- **The heartbeat keeps sleeping.** A running session renews its lease periodically, so
  `run_until_idle` returns only after the session ends. To observe a session mid-way, use
  `advance`.
- **Cancelling the task is not a crash.** To simulate a worker that is killed, cancelling its
  task is not enough: a cancelled session releases its lease on the way out. Wrap the store so
  that, once the worker is "killed", its `renew` and `release` calls do nothing, then cancel
  the task. Only the lease's expiry tells others that it died, as after a real crash.
