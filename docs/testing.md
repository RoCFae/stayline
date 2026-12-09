# Testing with the fake clock

Everything time-dependent in stayline reads time and sleeps through a `Clock`. In production
that is `RealClock`. In tests, pass a `FakeClock`: time then moves only when you tell it to, so
timing tests are exact, repeatable and fast. A test that covers a minute of timeouts and backoff
runs in milliseconds.

## How it works

- `clock.monotonic()` and `clock.now()` start at fixed values and move together.
- `await clock.sleep(seconds)` suspends the task without moving time.
- `await clock.advance(seconds)` moves time forward and wakes every sleeper that comes due, in
  deadline order. A woken task sees exactly its own wake-up time.
- `await clock.run_until_idle()` keeps jumping to the next wake-up until nothing is sleeping.
  It raises `FakeClockNotIdle` after a step limit, so code that sleeps in a loop forever fails
  the test instead of hanging it.
- `clock.pending_sleepers` tells you how many tasks are waiting, which is handy for checking
  that nothing was left behind.

## A typical test

Start the code under test as a task, drive the clock, then check the outcome:

```python
import asyncio

from stayline import Policy
from stayline.core import FakeClock
from stayline.retry import Constant, Retry
from stayline.timeout import Timeout


async def test_hanging_attempt_is_retried() -> None:
    clock = FakeClock()
    starts: list[float] = []

    async def call() -> str:
        starts.append(clock.monotonic())
        if len(starts) == 1:
            await clock.sleep(3600)  # hangs for an hour
        return "ok"

    policy = Policy(
        timeout=Timeout(5),
        retry=Retry(backoff=Constant(1.0), budget=None),
        clock=clock,
    )
    task = asyncio.create_task(policy.run(call))
    await clock.run_until_idle()

    assert await task == "ok"
    assert starts == [0.0, 6.0]  # timed out at t=5, retried after a 1 s backoff
    assert clock.pending_sleepers == 0


asyncio.run(test_hanging_attempt_is_retried())
```

With pytest and pytest-asyncio, the same function runs as an async test without the last line.

## Tips

- **Use one clock everywhere in a test.** Pass the same `FakeClock` to the policy and to
  `deadline()`; mixing clocks raises `ClockMismatch`.
- **Read breakers on the same clock.** `breaker.state()` and `breaker.is_available()` read the
  breaker's own clock. If the breaker got its clock from a policy, pass `now=clock.monotonic()`
  or ask the policy (`policy.is_available()`).
- **Seed the randomness.** Jittered backoff takes an `rng`. Use
  `Exponential(rng=random.Random(42))`, or `Constant(...)`, to get the same delays on every run.
- **Drive periodic code with `advance`.** `run_until_idle` is for code that eventually stops
  sleeping. For a loop that sleeps forever, call `advance` with the span you want to observe.
- **Only time-based waiting is faked.** Code that waits on real I/O or threads is not driven by
  the fake clock. The Redis idempotency store expires keys on the Redis server, in real time;
  test idempotent code against a `MemoryStore(clock=clock)` (see
  [idempotency](idempotency.md#testing)). The same goes for the Redis lease store: use a
  `MemoryLeaseStore(clock=clock)` (see [session supervision](supervision.md#testing)).
- **Heartbeats keep sleeping.** An idempotent call renews its lock, and a supervised session
  its lease, while it runs, so `run_until_idle` returns only after the call or session
  finishes. That is usually what you want.
- **Deep chains of awaits.** After waking each sleeper, the fake clock yields to the event loop a
  few times (`settle_steps`, default 20) so woken tasks can run and schedule their next sleep. If
  a woken task needs more event-loop turns than that before it sleeps again, raise
  `settle_steps`.
