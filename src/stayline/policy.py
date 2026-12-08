"""``Policy``: the recommended way to protect a call to an unreliable dependency."""

from stayline.breaker.breaker import CircuitBreaker
from stayline.bulkhead.bulkhead import Bulkhead
from stayline.core.clock import Clock
from stayline.core.pipeline import Layer, Pipeline
from stayline.retry.retry import Retry
from stayline.telemetry.listener import Listener
from stayline.timeout.timeout import Timeout

__all__ = ["Policy"]


class Policy(Pipeline):
    """Resilience policies composed in a fixed, recommended order.

    The order, outermost first, is::

        retry → circuit breaker → bulkhead → timeout → your function

    - Retry is outermost, so every attempt passes through the breaker and is counted there; a
      breaker outside retry would only see the final outcome and trip late.
    - An open breaker fails fast with ``BreakerOpen``, which is never retried.
    - The bulkhead sits inside retry, so a slot is held only while an attempt runs, not during
      backoff sleeps.
    - The timeout is innermost, so it limits the call itself.

    Every attempt is also limited to the time left on the current deadline, even without a
    ``timeout``, and retry never sleeps a backoff that would use up the deadline. Use
    :class:`stayline.core.Pipeline` directly for a different order.

    Example:
        >>> import asyncio
        >>> from stayline.breaker import CircuitBreaker
        >>> from stayline.bulkhead import Bulkhead
        >>> from stayline.core import FakeClock, deadline
        >>> from stayline.retry import Constant, Retry
        >>> from stayline.timeout import Timeout
        >>> async def demo() -> str:
        ...     clock = FakeClock()
        ...     calls = 0
        ...     async def call_vendor(payload: str) -> str:
        ...         nonlocal calls
        ...         calls += 1
        ...         if calls == 1:
        ...             await clock.sleep(60)  # the first attempt hangs
        ...         return f"handled {payload}"
        ...     policy = Policy(
        ...         timeout=Timeout(seconds=8),
        ...         retry=Retry(attempts=3, backoff=Constant(0.5)),
        ...         breaker=CircuitBreaker(failure_rate=0.5, window=30, min_calls=20),
        ...         bulkhead=Bulkhead(max_concurrent=50),
        ...         name="vendor",
        ...         clock=clock,
        ...     )
        ...     async with deadline(30, clock=clock):
        ...         task = asyncio.create_task(policy.run(call_vendor, "order-1"))
        ...         await clock.run_until_idle()
        ...         return await task
        >>> asyncio.run(demo())
        'handled order-1'

    Args:
        timeout: Per-attempt time limit, or ``None``.
        retry: Retry policy, or ``None`` for a single attempt.
        breaker: Circuit breaker, or ``None``. Share one instance between policies that call
            the same dependency.
        bulkhead: Concurrency limit, or ``None``. Share one instance to cap the combined
            concurrency of several policies.
        name: Reported as ``policy_name`` in every telemetry event.
        listener: Receives every telemetry event. Errors it raises are logged and ignored.
        clock: The clock for every part of the policy. Defaults to the clock the parts were
            configured with, or ``RealClock``.

    Raises:
        ClockMismatch: If the parts were configured with different clocks.
    """

    def __init__(
        self,
        *,
        timeout: Timeout | None = None,
        retry: Retry | None = None,
        breaker: CircuitBreaker | None = None,
        bulkhead: Bulkhead | None = None,
        name: str = "policy",
        listener: Listener | None = None,
        clock: Clock | None = None,
    ) -> None:
        ordered: list[Layer | None] = [retry, breaker, bulkhead, timeout]
        layers = [layer for layer in ordered if layer is not None]
        super().__init__(layers, name=name, listener=listener, clock=clock)
        self.timeout = timeout
        self.retry = retry
        self.breaker = breaker
        self.bulkhead = bulkhead

    def is_available(self) -> bool:
        """Return whether a call made now would get past the circuit breaker.

        ``True`` when the policy has no breaker. A fallback chain uses this to skip targets
        whose breaker is open.
        """
        if self.breaker is None:
            return True
        return self.breaker.is_available(self.clock.monotonic())
