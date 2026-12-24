# stayline

Async-first resilience for Python code that calls unreliable dependencies.

stayline wraps calls to services that are slow, flaky or briefly down in composable policies:
per-attempt timeouts, an overall deadline, retries with backoff, jitter and a retry budget,
circuit breakers, bulkheads and fallback chains. Its idempotency helpers turn at-least-once
delivery into effectively-once effects, and session supervision detects dead streams and dead
workers in long-lived sessions. Everything time-dependent runs on an injectable clock, so the
behavior is deterministic in tests.

> **Status: pre-alpha.** Timeouts, deadlines, retry, circuit breakers, bulkheads, fallback
> chains, the policy pipeline, idempotency and session supervision (watchdog, leases with
> memory and Redis stores, reaper, per-leg recovery, reconnect policy and drop attribution) are
> available, with a [simulator](docs/simulator.md) that puts them through ten failure scenarios.
> The API may change before the first release.

## Highlights

- **Async-first.** Built on `asyncio`, fully typed (`mypy --strict`), Python 3.11+.
- **No runtime dependencies.** The core uses only the standard library. Redis support is an
  optional extra.
- **Timeouts that know who fired.** `OperationTimeout` when the per-attempt limit fires,
  `DeadlineExceeded` when the caller's overall budget runs out. Both are `TimeoutError`s.
  Cancellation from outside is never mistaken for a timeout.
- **Retries that do not make outages worse.** Exponential backoff with jitter, a token-bucket
  retry budget that caps retry traffic, and no backoff that would overrun the deadline.
- **Failing dependencies are contained.** A circuit breaker stops calling a dependency that keeps
  failing and probes it carefully before trusting it again. A bulkhead caps concurrent calls so
  one slow dependency cannot use up everything. A fallback chain moves to the next provider and
  skips the ones whose breaker is open.
- **Duplicates handled honestly.** `@idempotent` runs an operation once per key and replays its
  result to duplicate deliveries, across processes with the Redis store. The docs state exactly
  what that guarantees: effectively-once effects, not exactly-once, and the cases where an
  effect can still repeat.
- **Dead streams and dead workers noticed.** A watchdog notices a leg of a streaming session
  that goes quiet without a close frame. The leg can be reconnected while the session goes on,
  or the session ends with a report of what was observed, such as which leg went quiet first.
  Leases show which worker owns each session, and a reaper checks a dead worker's sessions
  against your source of truth before cleaning them up.
- **Deterministic tests.** `FakeClock` turns a minute of timeouts and backoff into milliseconds
  of test time, with no real sleeping.
- **Telemetry as data.** Every attempt, retry decision, fired timeout, breaker state change and
  fallback step is reported as a typed event to a listener you provide.

## Quick start

stayline is not on PyPI yet. To try it, clone the repository and run `uv sync`.

```python
import asyncio

from stayline import Policy
from stayline.breaker import CircuitBreaker
from stayline.bulkhead import Bulkhead
from stayline.core import deadline
from stayline.retry import Exponential, Retry
from stayline.timeout import Timeout


async def call_vendor(payload: str) -> str:
    await asyncio.sleep(0.01)  # stands in for a network call
    return f"handled {payload}"


policy = Policy(
    timeout=Timeout(seconds=8),  # per attempt
    retry=Retry(attempts=3, backoff=Exponential(base=0.2)),
    breaker=CircuitBreaker(failure_rate=0.5, window=30, min_calls=20, open_for=10),
    bulkhead=Bulkhead(max_concurrent=50),
    name="vendor",
)


async def main() -> None:
    async with deadline(20):  # overall budget for everything inside
        print(await policy.run(call_vendor, "order-1"))


asyncio.run(main())
```

Each attempt is limited to 8 seconds and to whatever is left of the 20-second deadline.
Timeouts and connection errors are retried up to three calls in total, with jittered
exponential backoff, while the retry budget allows it. If half of the recent calls fail, the
breaker opens and calls fail fast for 10 seconds; at most 50 calls run at once.

## What it does under failure

The repository includes a fault-injecting simulator. It runs the same seeded traffic through a
failure with and without a policy, in virtual time. These are its results, with what each one costs
or depends on:

| Failure | Baseline | With stayline | The catch |
|---|---|---|---|
| **S1** Half a vendor's calls 10x slower | 88.1% succeed | 98.0% with a tuned retry budget | 1.90x the calls to the vendor; with the default budget only 79.5% succeed |
| **S2** Main vendor down for 60 s | 50.1% succeed | 100.0% with a fallback chain | needs a second vendor that stays up |
| **S3** Overloaded vendor, clients retrying | 3.10 calls per request | 1.13 calls per request | saves load, not requests: 64.3% succeed without it, 64.2% with it |
| **S4** One webhook in five delivered twice | 225 duplicate effects | 0 duplicate effects | the sender must reuse the event's ID |
| **S5** Worker dies mid-operation, 64 times | not compared | 0 duplicates if it dies before the effect, 64 if after | only the downstream system can prevent the second kind |
| **S6** Streams stop without a close frame | noticed after 540.1 s | noticed after 4.6 s | the limit must be longer than a healthy pause |
| **S7** Model connection half-open mid-call | 64.9% of calls completed, with the watchdog alone | 97.3% with recovery | the caller waits 6.0 s in silence |
| **S8** Workers killed while holding call slots | 8340 zombie-seconds in 6 minutes | 850 zombie-seconds | the calls are still lost; only their slots come back |
| **S9** Callers still on the line after their worker died | 29 live calls ended by assuming they are over | 0 ended when the reaper asks the provider | 5 ended if 5% of the provider's checks wrongly say "over"; slots freed 23.8 s after the call |
| **S10** Vendor failing for 40 s, back for 20 s, 4 times | 12 breaker trips when it closes without checking | 4 trips with trial calls, one per outage | hardly more answers: 37.8% succeed without trial calls, 38.9% with them |

They are models, not benchmarks, and many of the numbers follow from the chosen settings. [The
simulator](docs/simulator.md) explains each one. Run them yourself from a clone with
`uv run python -m sim`.

## Documentation

- [Timeouts and deadlines](docs/timeouts-and-deadlines.md)
- [Retry, backoff and the retry budget](docs/retry.md)
- [Circuit breaker](docs/breaker.md)
- [Bulkhead](docs/bulkhead.md)
- [Fallback chain](docs/fallback.md)
- [Policies, pipelines and telemetry](docs/policy.md)
- [Idempotency](docs/idempotency.md)
- [Session supervision](docs/supervision.md)
- [Testing with the fake clock](docs/testing.md)
- [The simulator: failures, with and without stayline](docs/simulator.md)

## Development

The project uses [uv](https://docs.astral.sh/uv/).

```sh
uv sync                                   # create the environment
uv run pytest                             # tests (including docstring and docs examples)
uv run ruff check . && uv run ruff format .
uv run mypy src
```

The Redis tests need a Redis 7 server at `REDIS_URL` (default `redis://localhost:6379/0`). Start
a throwaway one with `docker run --rm -p 6379:6379 redis:7`. Without it those tests are skipped,
with the reason in the test summary. CI sets `REQUIRE_REDIS=1`, which turns the skip into a
failure.

## License

MIT. See [LICENSE](LICENSE).
