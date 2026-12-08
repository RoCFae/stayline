# Bulkhead

A slow dependency can tie up every connection, task or worker a service has, until calls to
healthy dependencies start failing too. A `Bulkhead` caps how many calls to one dependency run
at the same time, so the damage stays contained.

```python
import asyncio

from stayline.bulkhead import Bulkhead
from stayline.core import FakeClock


async def main() -> None:
    clock = FakeClock()
    bulkhead = Bulkhead(2, max_wait=5, clock=clock)

    async def call_vendor(n: int) -> str:
        await clock.sleep(3)
        return f"call {n} done at t={clock.monotonic()}"

    calls = [asyncio.create_task(bulkhead.run(call_vendor, n)) for n in range(4)]
    await clock.run_until_idle()
    for call in calls:
        print(await call)


asyncio.run(main())
```

Output:

```text
call 0 done at t=3.0
call 1 done at t=3.0
call 2 done at t=6.0
call 3 done at t=6.0
```

Two calls run at once. The other two wait their turn, get the slots as they free up at t=3,
and finish at t=6.

## When every slot is taken

| Setting | Behavior |
|---|---|
| `max_wait=0` (default) | the call is rejected at once with `BulkheadFull`, without running |
| `max_wait=5` | the call waits up to 5 seconds for a slot, first come first served; then `BulkheadFull` |
| `max_wait=math.inf` | the call waits as long as the deadline allows |
| `max_queue=10` | at most 10 calls wait at once; the next one gets `BulkheadFull` at once |

Waiting never goes past the current [deadline](timeouts-and-deadlines.md): if the deadline runs
out first, the call gets `DeadlineExceeded` instead. A call whose deadline has already passed is
not queued at all.

`bulkhead.active` and `bulkhead.waiting` report how many calls hold a slot and how many are
waiting.

## Using it

Inside a `Policy`, the bulkhead sits inside retry and the breaker:

```text
retry → circuit breaker → bulkhead → timeout → your function
```

so a slot is held only while an attempt runs, not while retry sleeps between attempts.
`BulkheadFull` is never retried and is not counted by the circuit breaker: it is stayline
protecting your service, not a sign that the dependency is unhealthy.

To cap the combined concurrency of several policies (for example, every operation against one
service), give them the same `Bulkhead` instance.

```python
from stayline import Policy
from stayline.bulkhead import Bulkhead
from stayline.timeout import Timeout

vendor_slots = Bulkhead(50, max_wait=0.5)

search = Policy(timeout=Timeout(2), bulkhead=vendor_slots)
lookup = Policy(timeout=Timeout(2), bulkhead=vendor_slots)
```

A rejected call is reported as `AttemptFailed` with `error=BulkheadFull`. A bulkhead is meant to
be used from one event loop, not from several threads.
