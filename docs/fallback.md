# Fallback chain

When interchangeable dependencies can do the same job (two providers of the same service, a
primary and a replica), a `FallbackChain` tries them in order of preference and returns the first
answer.

```python
import asyncio

from stayline import Policy
from stayline.breaker import CircuitBreaker
from stayline.core import FakeClock
from stayline.fallback import FallbackChain, Target
from stayline.telemetry import Event
from stayline.timeout import Timeout


async def main() -> None:
    clock = FakeClock()

    async def primary(text: str) -> str:
        raise ConnectionError("primary is down")

    async def secondary(text: str) -> str:
        return f"secondary handled {text!r}"

    def log(event: Event) -> None:
        print(type(event).__name__, getattr(event, "target", ""))

    chain = FallbackChain(
        [
            Target(
                "primary",
                primary,
                Policy(
                    timeout=Timeout(2),
                    breaker=CircuitBreaker(min_calls=1, open_for=30),
                    clock=clock,
                ),
            ),
            Target("secondary", secondary, Policy(timeout=Timeout(2), clock=clock)),
        ],
        name="transcription",
        listener=log,
        clock=clock,
    )
    print(await chain.run("hello"))
    print(await chain.run("again"))  # the primary's breaker is now open, so it is skipped


asyncio.run(main())
```

Output:

```text
TargetFailed primary
TargetSucceeded secondary
secondary handled 'hello'
TargetSkipped primary
TargetSucceeded secondary
secondary handled 'again'
```

## How the chain decides

For each target, in order:

1. If the current deadline has passed, stop with `DeadlineExceeded`.
2. If the target's policy is not available (its circuit breaker is open), skip it.
3. Call it with the chain's arguments, through its policy if it has one.
4. If it answers, return the answer.
5. If it fails with an error matching `fall_through_on`, move on to the next target. Any other
   error is raised at once: a validation error, for example, would fail on every target.

`fall_through_on` defaults to `DEFAULT_FALL_THROUGH`: `TimeoutError` (including
`OperationTimeout`), `ConnectionError`, `BreakerOpen` and `BulkheadFull`. It is a tuple of
exception types, so extend it with `DEFAULT_FALL_THROUGH + (MyError,)`, or pass any exception
type, tuple or predicate.

Two errors never move the chain on, whatever `fall_through_on` says:

- `DeadlineExceeded`: the caller's budget is spent, and the next target would have no time
  either.
- `NotAwaitable`: a target is not an async function. That is a programming error, and falling
  through would hide it.

## When every target fails

```python
import asyncio

from stayline.core import FallbackExhausted
from stayline.fallback import FallbackChain, Target


async def down(text: str) -> str:
    raise ConnectionError(f"{text}: connection refused")


async def main() -> None:
    chain = FallbackChain([Target("a", down), Target("b", down)])
    try:
        await chain.run("hello")
    except FallbackExhausted as error:
        print(list(error.errors))  # ['a', 'b']
        print(error.skipped)  # ()


asyncio.run(main())
```

`FallbackExhausted.errors` maps each target that was tried to its error, in chain order.
`FallbackExhausted.skipped` lists the targets skipped because their breaker was open. The message
lists every target and what happened to it.

## Time limits

Give each target a `Policy` with a timeout, so one hanging dependency cannot hold up the whole
chain. A target without a policy is still limited to the time left on the current
[deadline](timeouts-and-deadlines.md), like every call stayline makes; without a deadline,
nothing limits it.

The chain's `clock` is used for event timestamps and for that deadline guard, and must be the
same clock as the deadline's.

## Events

The chain reports to its own `listener`, with its `name` as `policy_name`, the target's name as
`target`, and `attempt=0`:

| Event | When |
|---|---|
| `TargetSkipped` | a target was skipped because its breaker was open |
| `TargetFailed` | a target failed with an error that moves the chain on (`error` holds it) |
| `TargetSucceeded` | a target returned the chain's answer |

Each target's policy reports its own events (attempts, retries, timeouts, breaker changes) to its
own listener. Pass the same listener to the chain and the policies to get one stream.
