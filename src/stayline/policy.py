"""``Policy``: the recommended way to protect a call to an unreliable dependency."""

from stayline.core.clock import Clock
from stayline.core.pipeline import Layer, Pipeline
from stayline.retry.retry import Retry
from stayline.telemetry.listener import Listener
from stayline.timeout.timeout import Timeout

__all__ = ["Policy"]


class Policy(Pipeline):
    """Resilience policies composed in a fixed, recommended order.

    The order, outermost first, is retry, then timeout, then the call. Retry is outermost so
    every attempt gets its own timeout; the timeout is innermost so it limits the call itself.
    (Later releases slot a circuit breaker and a bulkhead between them.) Use
    :class:`stayline.core.Pipeline` directly for a different order.

    Every attempt is also limited to the time left on the current deadline, even without a
    ``timeout``, and retry never sleeps a backoff that would use up the deadline.

    Example:
        >>> import asyncio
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
        name: str = "policy",
        listener: Listener | None = None,
        clock: Clock | None = None,
    ) -> None:
        layers: list[Layer] = []
        if retry is not None:
            layers.append(retry)
        if timeout is not None:
            layers.append(timeout)
        super().__init__(layers, name=name, listener=listener, clock=clock)
        self.timeout = timeout
        self.retry = retry

    def is_available(self) -> bool:
        """Return whether the policy would currently attempt a call.

        Always ``True`` for now: only a circuit breaker can make a policy unavailable, and
        breakers are not part of this policy yet.
        """
        return True
