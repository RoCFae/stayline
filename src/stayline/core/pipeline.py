"""The policy pipeline: resilience layers composed around one async call.

A :class:`Pipeline` holds layers in an explicit order, outermost first. Running it builds a
chain in which every layer wraps the layers inside it, and the innermost link calls the user's
function. A :class:`RunContext` (clock, listener, policy name, attempt number) flows down the
chain so every layer reports events the same way.

The innermost link always enforces the current deadline on each attempt, so a pipeline with no
``Timeout`` layer still never runs past the caller's deadline.
"""

import dataclasses
from collections.abc import Awaitable, Callable, Sequence
from typing import ParamSpec, Protocol, TypeVar

from stayline.core._limit import Cause, ensure_awaitable, run_with_limit
from stayline.core.clock import Clock, RealClock
from stayline.core.errors import ClockMismatch
from stayline.telemetry.events import (
    AttemptFailed,
    AttemptStarted,
    AttemptSucceeded,
    Event,
    TimeoutFired,
)
from stayline.telemetry.listener import Listener, emit

__all__ = ["Layer", "Pipeline", "RunContext", "run_attempt", "timeout_reporter"]

P = ParamSpec("P")
T = TypeVar("T")


@dataclasses.dataclass(frozen=True, slots=True)
class RunContext:
    """What every layer of one pipeline run shares.

    Attributes:
        clock: The pipeline's clock. Every layer measures and sleeps on it.
        listener: Receives telemetry events, or ``None``.
        policy_name: Reported in every event.
        attempt: The current 1-based attempt number, or 0 outside any attempt.
    """

    clock: Clock
    listener: Listener | None = None
    policy_name: str = ""
    attempt: int = 0

    def emit(self, event: Event) -> None:
        """Deliver ``event`` to the listener, isolating the run from listener failures."""
        emit(self.listener, event)

    def for_attempt(self, attempt: int) -> "RunContext":
        """Return a copy of this context for the given attempt number."""
        return dataclasses.replace(self, attempt=attempt)


class Layer(Protocol):
    """A resilience layer that a :class:`Pipeline` can compose.

    Attributes:
        clock: The clock the layer was configured with, or ``None`` to use the pipeline's.
        drives_attempts: ``True`` for a layer that makes attempts itself (retry) and therefore
            reports the per-attempt events. Without such a layer the pipeline reports the run as
            a single attempt.
    """

    clock: Clock | None
    drives_attempts: bool

    async def apply(self, call: Callable[[RunContext], Awaitable[T]], ctx: RunContext) -> T:
        """Run ``call`` (the rest of the chain) with this layer's behavior around it."""
        ...


async def run_attempt(call: Callable[[RunContext], Awaitable[T]], ctx: RunContext) -> T:
    """Make one attempt, reporting ``AttemptStarted`` and then its success or failure.

    Args:
        call: The rest of the chain.
        ctx: The context for this attempt; ``ctx.attempt`` is reported in the events.
    """
    start = ctx.clock.monotonic()
    ctx.emit(AttemptStarted(policy_name=ctx.policy_name, attempt=ctx.attempt, at=start))
    try:
        result = await ensure_awaitable(call(ctx))
    except BaseException as error:
        now = ctx.clock.monotonic()
        ctx.emit(
            AttemptFailed(
                policy_name=ctx.policy_name,
                attempt=ctx.attempt,
                at=now,
                error=error,
                duration=now - start,
            )
        )
        raise
    now = ctx.clock.monotonic()
    ctx.emit(
        AttemptSucceeded(
            policy_name=ctx.policy_name, attempt=ctx.attempt, at=now, duration=now - start
        )
    )
    return result


def timeout_reporter(ctx: RunContext) -> Callable[[float, Cause], None]:
    """Return a callback that reports a fired time limit as a ``TimeoutFired`` event."""

    def report(limit: float, cause: Cause) -> None:
        ctx.emit(
            TimeoutFired(
                policy_name=ctx.policy_name,
                attempt=ctx.attempt,
                at=ctx.clock.monotonic(),
                limit=limit,
                cause=cause,
            )
        )

    return report


class Pipeline:
    """Compose resilience layers around an async call, in an explicit order.

    ``layers`` are listed outermost first. Most code should use ``stayline.Policy``, which
    builds a pipeline in the recommended order; use ``Pipeline`` directly only when you need a
    different order, for example a ``Timeout`` outside ``Retry`` to limit all attempts
    together.

    Example:
        >>> import asyncio
        >>> from stayline.core import FakeClock
        >>> from stayline.retry import Constant, Retry
        >>> from stayline.timeout import Timeout
        >>> async def demo() -> str:
        ...     clock = FakeClock()
        ...     async def fetch(item: str) -> str:
        ...         return f"got {item}"
        ...     pipeline = Pipeline(
        ...         [Timeout(10), Retry(attempts=2, backoff=Constant(1.0))],  # total limit
        ...         name="vendor",
        ...         clock=clock,
        ...     )
        ...     return await pipeline.run(fetch, "a")
        >>> asyncio.run(demo())
        'got a'

    Args:
        layers: The layers, outermost first.
        name: Reported as ``policy_name`` in every event.
        listener: Receives every event from every layer.
        clock: The clock for every layer. Defaults to the clock the layers were configured
            with, or ``RealClock`` when none was.

    Raises:
        ClockMismatch: If layers were configured with different clocks, or with a clock other
            than ``clock``.
    """

    def __init__(
        self,
        layers: Sequence[Layer] = (),
        *,
        name: str = "policy",
        listener: Listener | None = None,
        clock: Clock | None = None,
    ) -> None:
        self.layers: tuple[Layer, ...] = tuple(layers)
        self.name = name
        self.listener = listener
        self.clock: Clock = _resolve_clock(clock, self.layers)
        self._layers_drive_attempts = any(layer.drives_attempts for layer in self.layers)

    def __repr__(self) -> str:
        return f"{type(self).__name__}({list(self.layers)!r}, name={self.name!r})"

    async def run(self, fn: Callable[P, Awaitable[T]], *args: P.args, **kwargs: P.kwargs) -> T:
        """Call ``await fn(*args, **kwargs)`` through every layer.

        Raises:
            DeadlineExceeded: If the current deadline runs out.
            NotAwaitable: If ``fn`` is not an async callable (never retried).
            ClockMismatch: If the current deadline uses a different clock.
        """

        async def call_fn(ctx: RunContext) -> T:
            return await run_with_limit(
                lambda: fn(*args, **kwargs),
                attempt_limit=None,
                clock=ctx.clock,
                on_fired=timeout_reporter(ctx),
            )

        chain: Callable[[RunContext], Awaitable[T]] = call_fn
        for layer in reversed(self.layers):
            chain = _wrap(layer, chain)

        ctx = RunContext(clock=self.clock, listener=self.listener, policy_name=self.name)
        if self._layers_drive_attempts:
            return await chain(ctx)
        return await run_attempt(chain, ctx.for_attempt(1))


def _wrap(
    layer: Layer, inner: Callable[[RunContext], Awaitable[T]]
) -> Callable[[RunContext], Awaitable[T]]:
    def call(ctx: RunContext) -> Awaitable[T]:
        return layer.apply(inner, ctx)

    return call


def _resolve_clock(clock: Clock | None, layers: Sequence[Layer]) -> Clock:
    configured = [layer.clock for layer in layers if layer.clock is not None]
    resolved = clock if clock is not None else (configured[0] if configured else RealClock())
    if any(layer_clock != resolved for layer_clock in configured):
        raise ClockMismatch("every layer of a pipeline must use the pipeline's clock")
    return resolved
