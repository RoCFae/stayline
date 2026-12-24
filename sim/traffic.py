"""Requests from many independent callers, each with limited patience, and how they fared."""

import math
from collections.abc import Awaitable, Callable, Mapping
from typing import TypeAlias

from sim.faults import Brownout
from sim.load import open_loop
from sim.scenario import Context
from sim.vendor import FakeVendor
from stayline.core import BreakerOpen, FallbackExhausted, deadline
from stayline.timeout import Timeout

__all__ = ["Call", "serve", "serve_through_brownout"]

Call: TypeAlias = Callable[[], Awaitable[str]]
"""One call, to the vendor or to whatever wraps it."""


async def serve(
    context: Context,
    call: Callable[[], Awaitable[object]],
    *,
    rate: float,
    duration: float,
    patience: float,
) -> Mapping[str, float]:
    """Send ``rate`` requests per second for ``duration`` seconds, each running ``call()``.

    Every caller gives up after ``patience`` seconds, whatever the arm does, so the arms are
    compared under the same limit. It is a stayline deadline, so policies inside can see it.

    Records ``requests``, ``ok`` and ``failed``, and as ``latency`` how long each caller waited
    for its outcome, failures included: a caller who waited 5 seconds for an error still waited.

    Returns:
        ``success_rate``, and ``p50``, ``p90`` and ``p99`` of the callers' waits in seconds.
    """
    recorder, clock = context.recorder, context.clock
    patient = Timeout(math.inf, clock=clock)  # no limit of its own: applies the deadline

    async def handle(i: int) -> None:
        recorder.count("requests")
        started = clock.monotonic()
        try:
            async with deadline(patience, clock=clock):
                await patient.run(call)
        except (TimeoutError, ConnectionError, BreakerOpen, FallbackExhausted):
            recorder.count("failed")
        else:
            recorder.count("ok")
        recorder.observe("latency", clock.monotonic() - started)

    requests = await open_loop(
        clock, context.rng("arrivals"), rate=rate, duration=duration, handle=handle
    )
    waits = recorder.summaries()["latency"]
    return {
        "success_rate": recorder.total("ok") / requests,
        "p50": waits.p50,
        "p90": waits.p90,
        "p99": waits.p99,
    }


async def serve_through_brownout(
    context: Context,
    vendor: FakeVendor,
    wrap: Callable[[Call], Call],
    *,
    brownout: Brownout,
    rate: float,
    duration: float,
    patience: float,
) -> Mapping[str, float]:
    """Like :func:`serve` for requests to ``vendor``, and measure how much load each one causes.

    ``wrap`` takes the function that calls the vendor and returns what a request runs, such as a
    retry loop around it.

    Returns:
        What :func:`serve` returns, and ``amplification``: vendor calls per request, over the
        requests that arrive during ``brownout``. 1 means no retries; 2 is twice the load.
    """
    clock, recorder = context.clock, context.recorder

    async def call() -> str:
        during = brownout.covers(clock.monotonic())
        if during:
            recorder.count("brownout.requests")

        async def counted() -> str:
            if during:
                recorder.count("brownout.calls")
            return await vendor.call()

        return await wrap(counted)()

    metrics = await serve(context, call, rate=rate, duration=duration, patience=patience)
    amplification = recorder.total("brownout.calls") / recorder.total("brownout.requests")
    return {**metrics, "amplification": amplification}
