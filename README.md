# stayline

Async-first resilience for Python code that calls unreliable dependencies.

stayline wraps calls to services that are slow, flaky or briefly down in composable policies:
per-attempt timeouts, an overall deadline, and retries with backoff, jitter and a retry budget.
Everything time-dependent runs on an injectable clock, so the behavior is deterministic in tests.

> **Status: pre-alpha.** Timeouts, deadlines, retry and the policy pipeline are available.
> Circuit breakers, bulkheads, fallback chains, idempotency helpers, session supervision and a
> fault-injecting simulator are planned. The API may change before the first release.

## Highlights

- **Async-first.** Built on `asyncio`, fully typed (`mypy --strict`), Python 3.11+.
- **No runtime dependencies.** The core uses only the standard library.
- **Timeouts that know who fired.** `OperationTimeout` when the per-attempt limit fires,
  `DeadlineExceeded` when the caller's overall budget runs out. Both are `TimeoutError`s.
  Cancellation from outside is never mistaken for a timeout.
- **Retries that do not make outages worse.** Exponential backoff with jitter, a token-bucket
  retry budget that caps retry traffic, and no backoff that would overrun the deadline.
- **Deterministic tests.** `FakeClock` turns a minute of timeouts and backoff into milliseconds
  of test time, with no real sleeping.
- **Telemetry as data.** Every attempt, retry decision and fired timeout is reported as a typed
  event to a listener you provide.

## Quick start

stayline is not on PyPI yet. To try it, clone the repository and run `uv sync`.

```python
import asyncio

from stayline import Policy
from stayline.core import deadline
from stayline.retry import Exponential, Retry
from stayline.timeout import Timeout


async def call_vendor(payload: str) -> str:
    await asyncio.sleep(0.01)  # stands in for a network call
    return f"handled {payload}"


policy = Policy(
    timeout=Timeout(seconds=8),  # per attempt
    retry=Retry(attempts=3, backoff=Exponential(base=0.2)),
    name="vendor",
)


async def main() -> None:
    async with deadline(20):  # overall budget for everything inside
        print(await policy.run(call_vendor, "order-1"))


asyncio.run(main())
```

Each attempt is limited to 8 seconds and to whatever is left of the 20-second deadline.
Timeouts and connection errors are retried up to three calls in total, with jittered
exponential backoff, while the retry budget allows it.

## Documentation

- [Timeouts and deadlines](docs/timeouts-and-deadlines.md)
- [Retry, backoff and the retry budget](docs/retry.md)
- [Policies, pipelines and telemetry](docs/policy.md)
- [Testing with the fake clock](docs/testing.md)

## Development

The project uses [uv](https://docs.astral.sh/uv/).

```sh
uv sync                                   # create the environment
uv run pytest                             # tests (including docstring and docs examples)
uv run ruff check . && uv run ruff format .
uv run mypy src
```

## License

MIT. See [LICENSE](LICENSE).
