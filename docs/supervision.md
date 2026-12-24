# Session supervision

Long-lived streaming sessions fail in ways a request/response call does not. Take a voice call
with two legs: the caller's audio stream and a speech model's stream.

- **A stream can stop without a close frame.** A half-open connection looks connected, but no
  frames arrive. Nothing raises an error, so the session waits forever.
- **A worker can die mid-session.** It holds a slot and vendor connections that nobody
  releases, and its session records are never finalized. Those are zombie sessions.

`SessionSupervisor` handles both. A **watchdog** notices a leg that goes quiet for too long,
and a **lease** shows other processes which worker owns each session, so a **reaper** can find
a dead worker's sessions and clean them up. A leg that goes quiet can be **recovered** without
ending the session, and every drop comes with a **report** of what was observed.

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
  2-second limit, but the model is reported as `stale_leg`. `DropReport.first_silent_leg` says
  which leg went quiet first (see [drop attribution](#drop-attribution)).
- **Beat on what proves the session is alive.** The watchdog only sees what you beat on.
  Transport-level heartbeats, such as WebSocket ping/pong or keep-alive frames, can keep coming
  after the call itself has ended: the far end hung up, but the connection stays open. A
  session beating only on those looks alive forever. Beat on media frames where you can, and
  end the session yourself on a hangup event. A reaper does not catch this case either: it
  only checks sessions whose lease expired, and a live worker keeps renewing its leases.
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
and blindly retrying a dead stream is rarely right. Either catch `SessionStale` and decide
whether to start a new session, or let the supervisor
[recover the leg](#recovering-a-leg) without ending the session.

## Drop attribution

A `DropReport` holds evidence, not a verdict. It records what was observed, never why the
stream stopped:

| Field | What it holds |
|---|---|
| `stale_leg` | the leg whose limit ran out first |
| `last_seen` | each leg's latest activity (wall-clock seconds), or `None` if it never beat |
| `detected_at` | when the session was declared stale, on the same clock |
| `first_silent_leg` | the leg that went quiet first, or `None` if that cannot be told |
| `close_codes` | close frames received, per leg, as `CloseInfo(code, reason, at)` |
| `evidence` | the observations above as plain sentences, for logs and incident notes |

`silent_for(leg)` returns how long a leg had been quiet when the session was declared stale.

```python
import asyncio

from stayline.core import FakeClock, SessionStale
from stayline.supervision import SessionSupervisor


async def main() -> None:
    clock = FakeClock()
    supervisor = SessionSupervisor(clock=clock)  # no lease store: only the watchdog

    async def handle_call() -> None:
        async with supervisor.session("call-42", legs={"caller": 4.0, "model": 4.0}) as session:
            session.beat("caller")
            session.beat("model")
            await clock.sleep(1.0)
            session.beat("caller")  # the model has gone quiet; the caller still sends audio
            await clock.sleep(1.0)
            session.record_close("caller", code=1000, reason="caller hung up")
            await clock.sleep(60)

    task = asyncio.create_task(handle_call())
    await clock.run_until_idle()
    try:
        await task
    except SessionStale as error:
        report = error.report
        print(report.stale_leg, report.first_silent_leg)  # model model
        print(report.close_codes["caller"].code)  # 1000
        for line in report.evidence:
            print(line)
        # caller: last activity 3 s before detection
        # model: last activity 4 s before detection
        # caller: closed with code 1000 ('caller hung up') 2 s before detection
        # model went quiet first, 1 s before caller


asyncio.run(main())
```

- **Which leg went quiet first.** The leg with the oldest activity. A leg that never beat
  counts as first. If the two oldest went quiet within `tie_window` seconds of each other
  (default 0.5, set on `SessionSupervisor`), `first_silent_leg` is `None`: beats arrive in
  batches and over networks, so a small gap proves nothing.
- **Close frames.** Call `session.record_close(leg, code=..., reason=...)` when a leg sends a
  close frame. It does not end the session and is not activity. Only the first close per leg
  is kept, since later ones usually echo it.
- **Evidence, not causes.** "model went quiet first" is an observation. The model's server
  may have failed, or the network between you and it, or your own process may have stalled
  reading it. The report gives you the facts to work that out, not the answer.

## Recovering a leg

Some legs can be reconnected without ending the session: a dropped speech model can be
replaced while the caller stays on the line. Pass a recovery function per leg as `recover=`:

```python
import asyncio

from stayline.core import FakeClock
from stayline.retry import Constant
from stayline.supervision import ReconnectPolicy, SessionSupervisor
from stayline.telemetry import Event


class ModelLink:
    """The body reads the model's stream through this, so it can be swapped for a new one."""

    def __init__(self) -> None:
        self.connection = 1
        self.alive = True


async def main() -> None:
    clock = FakeClock()
    events: list[Event] = []
    supervisor = SessionSupervisor(clock=clock, listener=events.append)
    link = ModelLink()
    reconnect = ReconnectPolicy(
        max_attempts=5, backoff=Constant(0.5), give_up_after=10, clock=clock
    )
    attempts = 0

    async def connect_model() -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise ConnectionRefusedError("model endpoint restarting")
        link.connection += 1
        link.alive = True

    async def recover_model() -> None:
        link.alive = False  # tear down the dead connection first
        await reconnect.run(connect_model)

    async def handle_call() -> None:
        legs = {"caller": 2.0, "model": 2.0}
        recover = {"model": recover_model}
        async with supervisor.session("call-42", legs=legs, recover=recover) as session:
            for second in range(10):
                await clock.sleep(1.0)  # stands in for receiving frames
                session.beat("caller")
                if second == 2:
                    link.alive = False  # the model's stream stops without a close frame
                if link.alive:
                    session.beat("model")

    task = asyncio.create_task(handle_call())
    await clock.run_until_idle()
    await task
    print(f"finished on model connection {link.connection}")  # finished on model connection 2
    print([type(event).__name__ for event in events][1:-1])  # ['LegRecovering', 'LegRecovered']


asyncio.run(main())
```

When a leg with a recovery function goes stale:

1. Its countdown pauses and `LegRecovering` is emitted with the stale leg's `DropReport`.
   `LegStale` is not emitted, because the session is not ending.
2. The recovery function runs in its own task. The body keeps running and the other legs stay
   watched.
3. When it returns, `LegRecovered` is emitted and the leg's countdown restarts from then.
4. If it raises, `LegRecoveryFailed` is emitted and the session ends as stale: `on_stale` runs
   and `SessionStale` is raised, with the recovery's error as its cause.

Each leg may be recovered `max_recoveries` times per session (default 3). The next time it
goes stale, the session ends as stale. If the session ends while a recovery runs, for whatever
reason, the recovery is cancelled. The event's `attempt` field is the leg's recovery number.

**The recovery function must tear down the dead connection.** A body blocked reading a
half-open socket only wakes up when that socket fails, so close it, then open the new one.
The body must then use the new connection, which is easiest when it reads through a wrapper
object, like `ModelLink` above, rather than holding the socket itself.

## Reconnect policy

`ReconnectPolicy` opens a connection again after it dropped. Use it in a recovery function,
as above, or after catching `SessionStale`. It is a `Retry` tuned for reconnecting:

```python
from stayline.retry import Exponential
from stayline.supervision import ReconnectPolicy

reconnect = ReconnectPolicy(max_attempts=3, backoff=Exponential(0.3), give_up_after=20.0)
# These are the defaults. In a recovery function: await reconnect.run(connect_model)
```

- **`retry_on` defaults to `OSError`,** which covers refused and reset connections, DNS and
  TLS errors, and `TimeoutError`. That is broader than `Retry`'s default
  (`TimeoutError` and `ConnectionError`), because reconnecting is about sockets. An error that
  does not match, such as an authentication error, propagates at once.
- **`max_attempts`** caps the attempts per reconnect, the first included. There is no retry
  budget.
- **`give_up_after`** is a time limit for the whole reconnect, attempts and waits included.
  A shorter deadline already set by the caller still wins.

`await reconnect.run(connect, *args)` returns what `connect` returns. When it gives up, it
raises `ReconnectFailed`, with `attempts` and `last_error`. Its cause is the last connection
error when the attempts ran out, or `DeadlineExceeded` when `give_up_after` did. If the
caller's own deadline runs out first, `DeadlineExceeded` propagates instead. It reports the
same events as `Retry`.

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
deleted, so a `Reaper` can find them. For each one, it asks your source of truth whether the
session is still going, and cleans up if it is not:

```python
import asyncio

from stayline.core import FakeClock
from stayline.supervision import (
    DeadSession,
    MemoryLeaseStore,
    Reaper,
    SessionRecord,
    Verdict,
)


async def main() -> None:
    clock = FakeClock()  # in production, leave clock out (real time)
    store = MemoryLeaseStore(clock=clock)
    slots = {"call-42", "call-43"}  # what the dead worker's calls hold

    async def reconcile(record: SessionRecord) -> Verdict:
        # Ask the source of truth, such as the telephony provider's API.
        return "alive" if record.session_id == "call-43" else "dead"

    async def cleanup(session: DeadSession) -> None:
        # Free the slot, close session.metadata's vendor connections, finalize the record.
        slots.discard(session.session_id)

    reaper = Reaper(store, reconcile=reconcile, on_dead=cleanup, interval=5)
    for call in ("call-42", "call-43"):
        await store.acquire(call, token=f"t-{call}", owner="worker-1", ttl=15)

    async with reaper:  # passes every 5 seconds, in the background
        await clock.advance(20)  # worker-1 died at once: nobody renews its leases

    print(slots)  # {'call-43'}: still going, with nobody supervising it


asyncio.run(main())
```

`reconcile(record)` answers `"dead"`, `"alive"` or `"unknown"`:

- **`"dead"`:** `on_dead(DeadSession)` cleans up: free the slot, close the vendor
  connections named in `metadata`, finalize the session's record. Then the lease is removed
  and `SessionReaped` is emitted.
- **`"alive"`:** the session is running with nobody supervising it, an **orphaned** session.
  That is an operational alarm: the call is up, but nothing notices if it goes quiet, and
  its slot is counted against a dead worker. The reaper extends the lease by `extend_ttl`
  (default 15 s), so it does not ask again at once, emits `SessionOrphaned` with a running
  count, and calls `on_orphaned(record)` if you passed one. Only `on_orphaned`, or a person,
  resolves it, for example by ending the call or handing it to a live worker. If the owner
  was only slow, it renews the extended lease and carries on.
- **`"unknown"`:** the source of truth could not tell. The lease is handed back at once, so
  the next pass asks again. An error, a time-out (`reconcile_timeout`, default 10 s) or any
  other answer counts as `"unknown"` too. A session that stays unanswered raises
  [an alarm](#when-the-source-of-truth-does-not-answer), and the reaper keeps asking.

**Return `"unknown"` unless you are sure.** The reaper cannot check the answer, and a wrong
`"dead"` cleans up a session that is still going. A session missing from a list, an error or an
empty response does not prove that it ended. The
[simulator](simulator.md#s9-asking-whether-a-call-is-over) shows what a wrong answer costs.

**`on_dead` must be safe to run twice.** Cleanup is at-least-once: if `on_dead` raises or runs
past `on_dead_timeout` (default 30 s), `ReapFailed` is emitted and the session is retried once
its claim expires (`claim_ttl`, default 60 s). The same happens if the reaper itself dies
mid-cleanup. So freeing a slot that is already free, or closing a connection that is already
closed, must not fail.

The settings must satisfy `reconcile_timeout + on_dead_timeout < claim_ttl` (10 + 30 < 60 with
the defaults), or the constructor raises `ValueError`. The claim is taken before `reconcile`
runs, so it has to outlast both. Otherwise a slow `reconcile` could let the claim expire
mid-cleanup, and a second reaper would run `on_dead` at the same time.

### When the source of truth does not answer

`SessionUnresolved` is the alarm for a session the reaper cannot get an answer about. It is
emitted when either limit is reached, and its `limit` field says which one:

- **`"count"`:** `max_unknown` (default 5) `"unknown"` answers in a row.
- **`"age"`:** `unresolved_after` seconds (default 60) since the first of those answers. Checks
  that hang are slow to add up, so for them this limit comes first. `None` turns it off.

Each session raises the alarm once. A definite answer, `"dead"` or `"alive"`, clears its record,
and only a new series of unknown answers can raise it again.

- **It can be a little late.** The reaper looks at the age when a pass starts and before each
  session's turn, including sessions that are still waiting to be checked again. So the alarm can
  be late by one check and its cleanup, or by `interval`.
- **Each reaper knows only its own answers.** No alarm is raised for a session that another reaper
  has cleaned up. But if another reaper found it alive since this one's last check, this one may
  still raise the alarm.
- **Do slow work in a task.** The alarm goes to the `listener`, which is an ordinary function and
  runs on the event loop. To page someone, start a task from it, or put the event on a queue.

**This alarm detects a source of truth that cannot be reached, not one that is wrong.** It fires
only while `reconcile` gives no definite answer. If the provider wrongly says "dead", the reaper
believes it, cleans up and clears the record, and no alarm is raised. So let `reconcile` raise or
return `"unknown"` when the provider fails. Turning an error into `"dead"` or `"alive"` also
hides the outage from this alarm.

### What a dead session tells you

`DeadSession` carries the lease record's `session_id`, `owner`, `metadata`, `last_seen` and
`started_at`, plus two pieces of attribution:

- **`evidence_age`:** how old `last_seen` is, in seconds. The worker saved it at its last
  renewal, so it can be up to `lease_ttl / 3` old when the worker died, and older by the time
  the reaper looks. It is measured on the lease store's clock (the Redis server's, with
  Redis), never by comparing clocks on different machines.
- **`first_silent_leg`:** as in a [drop report](#drop-attribution), but with a wider tie
  window: `tie_window` plus `lease_ttl / 3`. Activity after the last renewal was never saved,
  so legs that look a few seconds apart may have stopped together, when the worker died.

### Running reapers

- **`await reaper.run_once()`** makes one pass and returns a `ReapSummary` with the session
  IDs it `reaped`, found `orphaned`, left `unknown`, `failed` to clean up, or `skipped`
  because another reaper got to them first.
- **`await reaper.run()`** makes passes forever. A pass that fails, for example because the
  store is unreachable, is logged on the `stayline` logger and the loop goes on.
- **`async with reaper:`** runs that loop in the background until the block ends. Leaving
  the block stops any pass in progress; its claims expire and another reaper takes over.

The first pass runs at once. After that, each pass starts `interval` seconds (default 5) after
the previous one finished, give or take `jitter` (default 0.1, so 10%), so passes never
overlap. Pass a seeded `random.Random` as `rng=` for repeatable waits.

**Run as many reapers as you like.** Each lease is claimed by exactly one of them, atomically,
so two reapers never clean up the same session at the same time. The jitter keeps them from
polling the store in lockstep, and reapers that restart together and pass at once do no harm.
One pass handles up to `limit` sessions (default 100), `concurrency` at a time (default 1), so
a host that dies with hundreds of sessions is cleaned up over a few passes, without flooding
your source of truth. If your source of truth can hang, raise `concurrency` or lower
`reconcile_timeout`: with one check at a time, each one that hangs holds up the rest of the pass.

Two limits to keep in mind:

- **Detection takes time.** A dead worker's sessions are found within `lease_ttl`, plus the
  time a pass in progress takes to finish, plus `interval` (up to 10% more with the jitter):
  about 20 seconds with the defaults and quick passes. A shorter TTL notices sooner, but
  renews more often and gives a slow worker less slack. The
  [simulator](simulator.md#s8-killed-workers) shows both sides.
- **Only expired leases are checked.** A session whose call ended while its worker is alive
  and renewing is the watchdog's job, not the reaper's (see the watchdog's notes on
  transport-level heartbeats).

### Using the lease store directly

The reaper uses these operations, and you can too: `list_expired()` returns expired,
unclaimed leases, the longest waiting first. `claim_expired(...)` claims one for cleanup;
exactly one caller wins, and the claim has its own TTL. Then `release` removes the lease,
`extend` makes it live again for its original owner, or `unclaim` hands it back for later.
While a reaper holds the claim, entering that session raises `LeaseHeld`, so a new owner
cannot start while its predecessor is being cleaned up.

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
`list_expired`, `claim_expired`, `extend`, `unclaim` and `now`. Records carry `started_at` and
`renewed_at` on the store's own clock, which `now()` reads, and the owner's `lease_ttl`. Every
change must be atomic and check the
caller's token. The documentation of `stayline.supervision.lease` has a table of which token
may do what in each state. The stayline test suite runs the same contract tests against every
built-in lease store, and they are a good starting point for a new one.

## Telemetry

Pass `listener=` to receive events, and `name=` to tell supervisors and reapers apart (it is
reported as `policy_name`). Every event carries `session_id` and `owner`. In a reaper's
events, `owner` is the worker named in the lease record, usually the dead one.

| Event | When |
|---|---|
| `SessionStarted` | the session began (its lease is held and its watchdog runs) |
| `LegStale` | a leg's limit ran out; `leg`, and `silent_for` (`None` if it never beat) |
| `SessionEnded` | the session ended; `reason` as in the table above |
| `LeaseRenewed` | the lease was renewed and the legs' activity saved |
| `LeaseRenewFailed` | the store could not be reached; the renewal is retried |
| `LeaseLost` | the lease was lost; `cause` is `"gone"` or `"unreachable"`, `action` is `"cancel"` or `"continue"` |
| `LeaseTakenOver` | an expired lease was taken over; `previous_owner` names the dead owner |
| `LegRecovering` | a leg went stale and its recovery function started; `leg`, `report` |
| `LegRecovered` | the recovery function returned; `leg`, `duration` |
| `LegRecoveryFailed` | the recovery function raised and the session is ending; `leg`, `error` |

From a reaper:

| Event | When |
|---|---|
| `SessionReaped` | a dead session was cleaned up and its lease removed; `first_silent_leg` |
| `ReapFailed` | cleanup failed and will be retried; `error` |
| `SessionOrphaned` | the session is alive with nobody supervising it; `count` |
| `SessionUnresolved` | `reconcile` gave no definite answer `max_unknown` times in a row, or for `unresolved_after` seconds; `count`, `limit` |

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
- **Reapers on the fake clock.** A reaper takes the store's clock. Call `run_once()` to test
  one pass, or enter `async with reaper:` and `advance` the clock to let passes happen. Pass
  `jitter=0` for passes exactly `interval` apart.
