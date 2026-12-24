# Retry, backoff and the retry budget

`Retry` calls an async function again after a transient failure, waiting a backoff delay on the
injectable clock between attempts.

```python
import asyncio

from stayline.core import FakeClock
from stayline.retry import Constant, Retry


async def main() -> None:
    clock = FakeClock()
    calls: list[float] = []

    async def flaky() -> str:
        calls.append(clock.monotonic())
        if len(calls) < 3:
            raise ConnectionError("connection reset")
        return "ok"

    policy = Retry(attempts=3, backoff=Constant(0.5), clock=clock)
    task = asyncio.create_task(policy.run(flaky))
    await clock.run_until_idle()
    print(await task, calls)  # ok [0.0, 0.5, 1.0]


asyncio.run(main())
```

## How many attempts

`attempts` counts every call, including the first: `Retry(attempts=3)` makes at most three
calls. When retry gives up it re-raises the last attempt's error unchanged. It never wraps
errors in a retry-specific exception.

## What gets retried

By default, `TimeoutError` (which includes `OperationTimeout`) and `ConnectionError`. Change it
with `retry_on`, which accepts an exception type, a tuple of types or a predicate:

```python
from stayline.retry import Retry

Retry(retry_on=(TimeoutError, ConnectionError, PermissionError))
Retry(retry_on=lambda error: getattr(error, "status", None) in {502, 503, 504})
```

`OSError` as a whole is not retried by default, because it includes permanent errors such as
`FileNotFoundError`.

Some errors are **never** retried, whatever `retry_on` says:

- `DeadlineExceeded`: the caller's budget is spent; trying again cannot help.
- `NotAwaitable`: a programming error (a sync function was passed in).
- `BreakerOpen` and `BulkheadFull`: stayline itself refused the call to protect the dependency
  or your service; retrying at once would only be refused again.
- `CancelledError` and anything else that is not an `Exception`: they always propagate at once.

A result can count as a failure too. With `retry_if_result`, a result for which the predicate
returns `True` is retried. If the last attempt's result is still rejected, that result is
returned (and a `RetriesExhausted` event is reported); no exception is raised.

## Backoff and jitter

Two strategies are built in. Both take an optional `rng` (a `random.Random`) so runs can be
seeded and repeated exactly.

| Strategy | Delays |
|---|---|
| `Exponential(base=0.2, multiplier=2.0, cap=30.0, jitter="full")` | `base`, then multiplied by `multiplier` each retry, never above `cap` |
| `Constant(delay, jitter="none")` | the same delay every time |

Jitter spreads retries from many clients apart, so they do not hit a recovering service in
synchronized waves:

| `jitter` | Delay used |
|---|---|
| `"none"` | exactly the computed delay |
| `"full"` | uniformly random between 0 and the delay (the default for `Exponential`) |
| `"equal"` | half the delay plus a random amount up to the other half |
| `"decorrelated"` | random between `base` and three times the previous delay, capped (`Exponential` only) |

```python
import random

from stayline.retry import Exponential

delays = Exponential(base=0.5, cap=4.0, jitter="none").delays()
print([next(delays) for _ in range(5)])  # [0.5, 1.0, 2.0, 4.0, 4.0]

seeded = Exponential(jitter="full", rng=random.Random(7))
first, second = seeded.delays(), seeded.delays()  # each call starts a new retry sequence
assert 0.0 <= next(first) <= 0.2
```

## Server hints

If the dependency tells you how long to wait (a retry-after value, for example), pass
`delay_hint`. It receives the error, or the rejected result, and returns a delay in seconds or
`None`. Retry waits the larger of the hint and the backoff delay.

```python
from stayline.retry import Retry


class RateLimited(ConnectionError):
    """Example error type carrying a server-provided wait."""

    retry_after = 2.0


policy = Retry(delay_hint=lambda outcome: getattr(outcome, "retry_after", None))
```

## The retry budget

Retries multiply load. When a dependency struggles and every client retries several times, a
partial outage can turn into a full one (a retry storm). A `RetryBudget` caps the extra load:

- every call earns `ratio` tokens (default `0.1`, so retries for 10% of calls);
- every retry spends one token;
- a reserve of `min_retries_per_second * window` retries (default 10 per 10 seconds) keeps
  low-traffic callers able to retry;
- tokens earned and spent expire after `window` seconds (default 10).

When the budget is empty, retry stops and re-raises the last error, reporting a `RetryDenied`
event with `reason="budget"`.

Each `Retry` gets its own budget by default. Pass one `RetryBudget` to several `Retry`
instances to cap their combined retries, or `budget=None` to turn the budget off:

```python
from stayline.retry import Retry, RetryBudget

shared = RetryBudget(ratio=0.2, min_retries_per_second=2.0)
search = Retry(budget=shared)
lookup = Retry(budget=shared)
no_budget = Retry(budget=None)
```

A budget is meant to be used from one event loop, not from several threads.

### Choosing a ratio

The ratio is a trade-off between protecting the dependency and rescuing requests:

- **Use a low ratio, such as the default `0.1`, when the dependency can be overloaded.** When
  every call is failing for lack of capacity, retries add load and rescue no one.
- **Use a high ratio, up to about `1.0`, when failures are independent per request** and the
  dependency has capacity to spare, for example when one replica of several is slow. A retry then
  has a good chance of succeeding, and a low ratio would refuse retries that would have worked.
  Expect the load to grow: a ratio of `1.0` allows up to about twice the normal traffic.

If you don't know which failure to expect, keep the default. The [simulator](simulator.md) shows
both sides: with half the calls slow, the default budget gives a lower success rate than no
stayline at all (S1), and with an overloaded vendor it sends about a third of the calls that
naive retries send (S3).

## Order of checks

After a failed attempt, retry decides in this order, and stops at the first "no":

1. Is the error retryable (or the result rejected)?
2. Are attempts left? If not: `RetriesExhausted`.
3. Would the next delay leave time before the deadline? If not: `RetryDenied(reason="deadline")`.
   No budget token is spent.
4. Does the budget allow it? If not: `RetryDenied(reason="budget")`.
5. Otherwise: `RetryScheduled`, sleep, try again.
