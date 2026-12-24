# Timeouts and deadlines

stayline has two kinds of time limit, and keeps them apart on purpose:

| | Limits | Error when it fires |
|---|---|---|
| `Timeout(seconds)` | one attempt | `OperationTimeout` |
| `deadline(seconds)` | everything the caller does inside the block, retries included | `DeadlineExceeded` |

Both errors subclass the built-in `TimeoutError`, so `except TimeoutError` catches either. They
do not subclass each other, so you can tell them apart when it matters: a per-attempt timeout
says something about the dependency, while an exhausted deadline is about the caller's own
budget.

## Timeout

`Timeout` limits a single call. It measures time on the injectable clock (the real clock by
default) and runs the call in the current task, so context variables work as usual.

```python
import asyncio

from stayline.core import FakeClock, OperationTimeout
from stayline.timeout import Timeout


async def main() -> None:
    clock = FakeClock()

    async def slow() -> str:
        await clock.sleep(60)
        return "done"

    task = asyncio.create_task(Timeout(5, clock=clock).run(slow))
    await clock.run_until_idle()
    try:
        await task
    except OperationTimeout:
        print(f"timed out at t={clock.monotonic()}")  # timed out at t=5.0


asyncio.run(main())
```

Things to know:

- **Outside cancellation is never turned into a timeout.** If something else cancels the task
  (shutdown, a caller giving up), `CancelledError` propagates unchanged, even if the timeout
  fired at the same moment.
- **A call that ignores the timeout keeps its result.** The timeout cancels the call. If the
  call catches that `CancelledError` and returns anyway, its result is returned and
  `OperationTimeout` is not raised, as with `asyncio.timeout`. A supervised session treats a
  body that does this the same way: it ends as `completed`, without `SessionStale`.
- **The guarded call must be async.** A sync function raises `NotAwaitable` (a `TypeError`).
  It has already run once by then, so wrap blocking code in `asyncio.to_thread` up front.
- **`Timeout(math.inf)`** sets no limit of its own, so only the deadline applies.

### Lost cancellations on Python 3.11

Before Python 3.12, `asyncio.wait_for` can drop a cancellation that arrives just as the call it
wraps finishes: it returns the result, and the task carries on as if nobody had cancelled it.
Client libraries that use `wait_for` inherit this. redis-py 8, for example, uses it for every
command it sends, because it sets a socket timeout by default.

- **stayline's own background loops are protected.** The reaper's loop, the supervisor's lease
  heartbeat and the idempotency heartbeat notice a cancellation that a store client dropped,
  and stop anyway.
- **Code you await directly is not.** If your task is cancelled while it awaits such a client,
  the cancellation can still be lost, inside a stayline policy or outside one. For the same
  reason, a timeout that fires at that exact moment returns the call's result. Python 3.12 and
  later do not have this problem.

## Deadline

A deadline is an absolute point in time stored in a context variable. Policies run inside the
block read it and limit each attempt to the time that remains. Tasks created inside the block
inherit it.

```python
import asyncio

from stayline.core import DeadlineExceeded, FakeClock, deadline
from stayline.timeout import Timeout


async def main() -> None:
    clock = FakeClock()

    async def slow() -> str:
        await clock.sleep(60)
        return "done"

    async with deadline(3, clock=clock):
        task = asyncio.create_task(Timeout(5, clock=clock).run(slow))
        await clock.run_until_idle()

    try:
        await task
    except DeadlineExceeded:
        print(f"deadline hit at t={clock.monotonic()}")  # deadline hit at t=3.0


asyncio.run(main())
```

The rules:

- **A deadline only shrinks.** A nested `deadline()` that ends later than the enclosing one
  has no effect; one that ends sooner replaces it until its block exits.
- **It never cancels the block by itself.** It is a value that policies read. Code that does
  not go through a policy is not limited by it.
- **Every policy enforces it**, even one without a `Timeout`. The effective limit of an attempt
  is `min(timeout, time remaining)`. When both would fire at the same moment, it counts as the
  deadline.
- **An exhausted deadline fails fast.** If no time is left when a policy starts an attempt, it
  raises `DeadlineExceeded` without calling the function.
- **Retries respect it.** Retry does not sleep a backoff that would leave no time for another
  attempt; it gives up and re-raises the last error instead.
- **Waiting counts too.** Waiting for a [bulkhead](bulkhead.md) slot stops at the deadline. A
  [fallback chain](fallback.md) stops before trying another target once the deadline has passed,
  and limits a target without a policy to the time that remains.
- **It is not the dependency's fault.** `DeadlineExceeded` is never retried, never counted by a
  circuit breaker, and never moves a fallback chain on to the next target.
- **Zero or negative budgets** count as already expired, which is convenient when a remaining
  budget is passed down from an upstream caller.

## One clock per call tree

Deadlines, timeouts and retries in one call tree must use the same clock. Mixing a `FakeClock`
deadline with a policy on the real clock would compare unrelated time scales, so stayline raises
`ClockMismatch` instead. All `RealClock` instances count as the same clock.
