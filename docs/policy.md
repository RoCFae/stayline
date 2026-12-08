# Policies, pipelines and telemetry

## Policy

`Policy` is the main entry point. It combines the resilience layers you pass in a fixed order,
outermost first:

```text
retry → circuit breaker → bulkhead → timeout → your function
```

- Retry is outermost, so every attempt passes through the breaker and is counted there.
- An open [breaker](breaker.md) fails fast with `BreakerOpen`, which is never retried.
- The [bulkhead](bulkhead.md) sits inside retry, so a slot is held only while an attempt runs,
  not during backoff sleeps.
- The timeout is innermost, so it limits the call itself.

Every attempt is also limited to the time left on the current
[deadline](timeouts-and-deadlines.md), even without a `Timeout`. Leave out any layer you do not
need.

```python
import asyncio

from stayline import Policy
from stayline.core import FakeClock
from stayline.retry import Constant, Retry
from stayline.telemetry import Event
from stayline.timeout import Timeout


async def main() -> None:
    clock = FakeClock()
    calls = 0

    async def call_vendor(payload: str) -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            await clock.sleep(60)  # the first attempt hangs
        return f"handled {payload}"

    def log(event: Event) -> None:
        print(f"t={event.at:<4} attempt {event.attempt}: {type(event).__name__}")

    policy = Policy(
        timeout=Timeout(seconds=2),
        retry=Retry(attempts=3, backoff=Constant(1.0)),
        name="vendor",
        listener=log,
        clock=clock,
    )
    task = asyncio.create_task(policy.run(call_vendor, "order-1"))
    await clock.run_until_idle()
    print(await task)


asyncio.run(main())
```

Output:

```text
t=0.0  attempt 1: AttemptStarted
t=2.0  attempt 1: TimeoutFired
t=2.0  attempt 1: AttemptFailed
t=2.0  attempt 1: RetryScheduled
t=3.0  attempt 2: AttemptStarted
t=3.0  attempt 2: AttemptSucceeded
handled order-1
```

`policy.run(fn, *args, **kwargs)` is fully typed: it takes the same arguments as `fn` and
returns what `fn` returns. Only async functions are accepted. For a blocking client library,
wrap the call: `await policy.run(asyncio.to_thread, blocking_call, arg)`.

## Clocks

Every part of a policy uses one clock. Give it to the policy (`Policy(clock=...)`) and leave the
parts without one; they use the policy's clock. Parts configured with different clocks raise
`ClockMismatch` when the policy is created. The default is the real clock.

## A custom order: Pipeline

`Policy` covers the common case. When you need a different order, build a `Pipeline` with the
layers listed outermost first. For example, a timeout outside retry limits all attempts and
backoff sleeps together:

```python
from stayline.core import Pipeline
from stayline.retry import Retry
from stayline.timeout import Timeout

total_limit = Pipeline([Timeout(10), Retry(attempts=5)], name="vendor")
```

`policy.is_available()` tells you whether a call made now would get past the policy's circuit
breaker (always `True` without one). A fallback chain uses it to skip targets.

Prefer a [deadline](timeouts-and-deadlines.md) for an overall budget: it also reaches nested
calls and tells you which limit fired.

## Telemetry events

Policies report what they do as immutable events (frozen dataclasses in `stayline.telemetry`)
passed to the `listener`. There is no global event bus. Every event has `policy_name`, `attempt`
(1-based, or 0 when not tied to an attempt) and `at` (the clock's monotonic time).

| Event | When | Extra fields |
|---|---|---|
| `AttemptStarted` | an attempt begins | |
| `AttemptSucceeded` | an attempt returned | `duration` |
| `AttemptFailed` | an attempt raised (including a timeout or a cancellation) | `error`, `duration` |
| `TimeoutFired` | a time limit cut an attempt short | `limit`, `cause` (`"timeout"` or `"deadline"`) |
| `RetryScheduled` | retry will try again | `delay`, `error` |
| `RetryDenied` | retry wanted to try again but was not allowed | `reason` (`"budget"` or `"deadline"`), `error` |
| `RetriesExhausted` | all attempts were used | `error` (`None` if the last result was rejected) |
| `BreakerStateChanged` | a circuit breaker changed state | `old`, `new` (`"closed"`, `"open"` or `"half_open"`) |

A rejection by an open breaker or a full bulkhead shows up as `AttemptFailed` with
`error=BreakerOpen` or `error=BulkheadFull`. A [fallback chain](fallback.md) reports its own
events (`TargetSkipped`, `TargetFailed`, `TargetSucceeded`) with the chain's name as
`policy_name`, the target's name as `target` and `attempt=0`.

A listener must not be able to break the call it observes. If it raises an `Exception`, the
error is logged on the `stayline` logger (with its traceback) and the call continues. The
library attaches only a `NullHandler` to that logger, so configure logging in your application
to see these messages.
