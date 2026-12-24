# Circuit breaker

When a dependency is failing, calling it anyway wastes time, holds resources and adds load to
something that is already struggling. A `CircuitBreaker` notices a high failure rate, stops
calling the dependency for a while, and then lets a few trial calls through to see whether it
has recovered.

```python
import asyncio

from stayline.breaker import CircuitBreaker
from stayline.core import BreakerOpen, FakeClock


async def main() -> None:
    clock = FakeClock()
    breaker = CircuitBreaker(
        failure_rate=0.5, window=30, min_calls=4, open_for=10, half_open_max_calls=1, clock=clock
    )
    healthy = False

    async def call_vendor() -> str:
        if not healthy:
            raise ConnectionError("connection refused")
        return "ok"

    for _ in range(4):
        try:
            await breaker.run(call_vendor)
        except ConnectionError:
            pass
    print(breaker.state())  # open

    try:
        await breaker.run(call_vendor)
    except BreakerOpen:
        print("rejected without calling the vendor")

    await clock.advance(10)
    print(breaker.state())  # half_open

    healthy = True
    print(await breaker.run(call_vendor))  # ok
    print(breaker.state())  # closed


asyncio.run(main())
```

## States

| State | Calls | Moves on when |
|---|---|---|
| **closed** | go through; outcomes are counted in a sliding window | the window holds at least `min_calls` calls and the failure share reaches `failure_rate` → **open** |
| **open** | rejected at once with `BreakerOpen`, without calling | `open_for` seconds have passed and a call arrives → **half-open** |
| **half-open** | up to `half_open_max_calls` trial calls go through; others get `BreakerOpen` | every trial succeeded → **closed** (with an empty window); any trial failed → **open** for another `open_for` |

Defaults: `failure_rate=0.5`, `window=30` seconds, `min_calls=20`, `open_for=10` seconds,
`half_open_max_calls=3`.

The window is time-based: outcomes older than `window` seconds stop counting. It is split into
time buckets, so memory stays constant however much traffic flows through.

## What counts as a failure

| Outcome | Counted as |
|---|---|
| an error matching `failure_on` (default: `TimeoutError`, including `OperationTimeout`, and `ConnectionError`) | failure |
| a result for which `failure_if_result` returns `True` | failure (the result is still returned) |
| any other error, or a returned result | success: the dependency answered |
| `BreakerOpen`, `BulkheadFull`, `DeadlineExceeded`, cancellation | not counted at all |

The last row matters: a caller running out of time, or stayline rejecting a call itself, says
nothing about the dependency's health, so it neither trips the breaker nor dilutes the failure
rate.

A slow call let through in one state that finishes after the breaker has moved on is ignored,
so it cannot affect the new state. A half-open trial that ends without being counted (cancelled,
or out of deadline) frees its slot for another trial.

## Using it

Inside a `Policy`, the breaker sits inside retry, so every attempt is counted, and an open
breaker stops the retries at once (`BreakerOpen` is never retried):

```python
from stayline import Policy
from stayline.breaker import CircuitBreaker
from stayline.retry import Retry
from stayline.timeout import Timeout

vendor_breaker = CircuitBreaker(failure_rate=0.5, window=30, min_calls=20, open_for=10)

policy = Policy(timeout=Timeout(8), retry=Retry(attempts=3), breaker=vendor_breaker)
```

One breaker protects one dependency. If several policies call the same dependency, give them the
same `CircuitBreaker` instance so they share its view of the dependency's health.

- `breaker.state()` returns `"closed"`, `"open"` or `"half_open"`. An open breaker whose
  `open_for` has passed already reads as `"half_open"`.
- `breaker.is_available()` tells you whether a call made now would be let through. `Policy`
  exposes the same as `policy.is_available()`, and a [fallback chain](fallback.md) uses it to
  skip targets.
- Both read the breaker's own clock. A breaker without a clock of its own, used inside a policy,
  takes the policy's clock; pass `now=` to read it on that clock, or ask the policy.
- `breaker.reset()` closes the breaker and forgets the window.

Every transition (closed → open, open → half-open, half-open → closed, half-open → open) is
reported as a `BreakerStateChanged` event through the policy's listener. The open → half-open
event is reported when the first call after `open_for` arrives. To count or alert on outages, use
closed → open only: a long outage goes through half-open many times. The
[simulator](simulator.md#s10-a-vendor-that-keeps-failing-and-coming-back) shows the difference, and
what the trial calls cost.

A breaker is meant to be used from one event loop, not from several threads.
