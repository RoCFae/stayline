"""Fallback chain: try an ordered list of interchangeable dependencies until one answers."""

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Generic, ParamSpec, TypeVar

from stayline.core._limit import run_with_limit
from stayline.core._match import ErrorMatcher, matches
from stayline.core.clock import Clock, RealClock
from stayline.core.deadline import current_deadline
from stayline.core.errors import (
    BreakerOpen,
    BulkheadFull,
    DeadlineExceeded,
    FallbackExhausted,
    NotAwaitable,
)
from stayline.policy import Policy
from stayline.telemetry.events import TargetFailed, TargetSkipped, TargetSucceeded
from stayline.telemetry.listener import Listener, emit

__all__ = ["FallbackChain", "Target"]

P = ParamSpec("P")
T = TypeVar("T")

DEFAULT_FALL_THROUGH: tuple[type[BaseException], ...] = (
    TimeoutError,  # includes OperationTimeout
    ConnectionError,
    BreakerOpen,
    BulkheadFull,
)

# Never move on after these, whatever ``fall_through_on`` says: the caller's budget is spent,
# or the target is not async (a programming error that every target would likely repeat).
_NEVER_FALL_THROUGH: tuple[type[BaseException], ...] = (DeadlineExceeded, NotAwaitable)


@dataclass(frozen=True)
class Target(Generic[P, T]):
    """One dependency in a fallback chain.

    Attributes:
        name: Unique name within the chain, used in errors and events.
        fn: The async function to call. Every target in a chain takes the same arguments.
        policy: Optional policy the call runs through (timeouts, retries, breaker, bulkhead).
            A target whose policy's breaker is open is skipped.
    """

    name: str
    fn: Callable[P, Awaitable[T]]
    policy: Policy | None = None


class FallbackChain(Generic[P, T]):
    """Call targets in order and return the first answer.

    Each target is called with the same arguments, through its own policy if it has one. A
    target whose breaker is open is skipped without being called. When a target fails with an
    error matching ``fall_through_on``, the chain moves on to the next one; any other error is
    raised at once, because a validation error, for example, would fail on every target.
    ``DeadlineExceeded`` always stops the chain, and so does a deadline that runs out between
    targets. If every target fails or is skipped, :class:`FallbackExhausted` is raised.

    A target without a policy is still limited to the time left on the current deadline, like
    every call stayline makes. Without a deadline nothing limits it, so give targets a policy
    with a timeout: then one hanging dependency cannot hold up the whole chain.

    Example:
        >>> import asyncio
        >>> async def primary(text: str) -> str:
        ...     raise ConnectionError("primary is down")
        >>> async def secondary(text: str) -> str:
        ...     return f"secondary transcribed {text!r}"
        >>> chain = FallbackChain([Target("primary", primary), Target("secondary", secondary)])
        >>> asyncio.run(chain.run("hello"))
        "secondary transcribed 'hello'"

    Args:
        targets: The targets in order of preference, as ``Target`` objects or
            ``(name, fn, policy)`` tuples.
        name: Reported as ``policy_name`` in the chain's events.
        fall_through_on: Errors that move the chain to the next target. Defaults to
            ``TimeoutError`` (including ``OperationTimeout``), ``ConnectionError``,
            ``BreakerOpen`` and ``BulkheadFull``.
        listener: Receives ``TargetSkipped``, ``TargetFailed`` and ``TargetSucceeded``. Each
            target's policy reports its own events to its own listener.
        clock: The clock for the events' ``at`` field and for enforcing the deadline on targets
            without a policy. It must be the same clock as the current deadline's, if any.
            Defaults to ``RealClock``.

    Raises:
        ValueError: If there are no targets, or two targets share a name.
    """

    def __init__(
        self,
        targets: Sequence[Target[P, T] | tuple[str, Callable[P, Awaitable[T]], Policy | None]],
        *,
        name: str = "fallback",
        fall_through_on: ErrorMatcher = DEFAULT_FALL_THROUGH,
        listener: Listener | None = None,
        clock: Clock | None = None,
    ) -> None:
        resolved = tuple(t if isinstance(t, Target) else Target(*t) for t in targets)
        if not resolved:
            raise ValueError("a fallback chain needs at least one target")
        names = [t.name for t in resolved]
        if len(set(names)) != len(names):
            raise ValueError(f"target names must be unique, got {names}")
        self.targets: tuple[Target[P, T], ...] = resolved
        self.name = name
        self.fall_through_on = fall_through_on
        self.listener = listener
        self.clock: Clock = clock if clock is not None else RealClock()

    def __repr__(self) -> str:
        return f"FallbackChain({[t.name for t in self.targets]!r}, name={self.name!r})"

    async def run(self, *args: P.args, **kwargs: P.kwargs) -> T:
        """Call the targets in order with these arguments and return the first answer.

        Raises:
            FallbackExhausted: If every target failed or was skipped.
            DeadlineExceeded: If the current deadline ran out.
        """
        errors: dict[str, BaseException] = {}
        skipped: list[str] = []
        for target in self.targets:
            current = current_deadline()
            if current is not None and current.expired():
                raise DeadlineExceeded(
                    f"the deadline ran out before fallback target {target.name!r}"
                )
            if target.policy is not None and not target.policy.is_available():
                skipped.append(target.name)
                self._emit_skipped(target.name)
                continue
            try:
                if target.policy is not None:
                    result = await target.policy.run(target.fn, *args, **kwargs)
                else:
                    result = await self._guarded(target, *args, **kwargs)
            except Exception as error:
                if isinstance(error, _NEVER_FALL_THROUGH) or not matches(
                    error, self.fall_through_on
                ):
                    raise
                errors[target.name] = error
                emit(
                    self.listener,
                    TargetFailed(
                        policy_name=self.name,
                        attempt=0,
                        at=self.clock.monotonic(),
                        target=target.name,
                        error=error,
                    ),
                )
                continue
            emit(
                self.listener,
                TargetSucceeded(
                    policy_name=self.name, attempt=0, at=self.clock.monotonic(), target=target.name
                ),
            )
            return result
        raise FallbackExhausted(
            _summary(self.targets, errors), errors=errors, skipped=tuple(skipped)
        )

    async def _guarded(self, target: Target[P, T], *args: P.args, **kwargs: P.kwargs) -> T:
        """Call a target that has no policy, limited only by the current deadline."""
        return await run_with_limit(
            lambda: target.fn(*args, **kwargs), attempt_limit=None, clock=self.clock
        )

    def _emit_skipped(self, target: str) -> None:
        emit(
            self.listener,
            TargetSkipped(
                policy_name=self.name, attempt=0, at=self.clock.monotonic(), target=target
            ),
        )


def _summary(targets: Sequence[Target[P, T]], errors: dict[str, BaseException]) -> str:
    parts = []
    for target in targets:
        error = errors.get(target.name)
        if error is None:
            parts.append(f"{target.name}: skipped (breaker open)")
        else:
            parts.append(f"{target.name}: {type(error).__name__}({str(error)!r})")
    return "every fallback target failed: " + "; ".join(parts)
