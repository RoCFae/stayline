"""S6: some calls' streams stop without a close frame, and nothing raises an error.

The connection looks open, so code that waits for the next frame waits until something else ends
the call. Here that is a maximum call length of 10 minutes, or a watchdog.

``stale_after`` is a trade-off: it must be longer than the longest pause of a healthy stream. Here
healthy pauses last up to 4 s and the limit is 5 s, so no healthy call is cut. That follows from
the settings, and a real network needs its own.
"""

from collections.abc import Awaitable, Callable, Mapping
from typing import TypeAlias

from sim.load import open_loop
from sim.scenario import Arm, Context, Scenario
from sim.stream import FakeStream, StreamEnded
from stayline.core import SessionStale
from stayline.supervision import SessionSupervisor
from stayline.timeout import Timeout

__all__ = ["MAX_CALL", "S6", "STALE_AFTER"]

MAX_CALL = 600.0
"""Every arm ends a call after this many seconds."""

STALE_AFTER = 5.0
"""The watchdog's limit, in seconds."""

SILENT = 0.2
"""The share of calls whose stream goes silent."""

Handle: TypeAlias = Callable[[str, FakeStream], Awaitable[None]]
"""Handles one call until its stream ends."""


async def _no_watchdog(context: Context) -> Mapping[str, float]:
    async def handle(call_id: str, stream: FakeStream) -> None:
        while True:
            await stream.receive()

    return await _take_calls(context, handle)


async def _watchdog(context: Context) -> Mapping[str, float]:
    supervisor = SessionSupervisor(clock=context.clock, listener=context.recorder.listener)

    async def handle(call_id: str, stream: FakeStream) -> None:
        async with supervisor.session(call_id, legs={"caller": STALE_AFTER}) as session:
            while True:
                await stream.receive()
                session.beat("caller")

    return await _take_calls(context, handle)


async def _take_calls(context: Context, handle: Handle) -> Mapping[str, float]:
    clock, recorder, calls = context.clock, context.recorder, context.rng("calls")
    max_length = Timeout(MAX_CALL, clock=clock)
    open_calls = 0

    async def take(i: int) -> None:
        nonlocal open_calls
        lasts = calls.uniform(60, 180)
        goes_silent = calls.random() < SILENT
        silent_after = lasts * calls.uniform(0.1, 0.9)
        stream = FakeStream(
            clock,
            context.rng(f"stream.{i}"),
            lasts=lasts,
            silent_after=silent_after if goes_silent else None,
        )
        recorder.count("requests")
        if goes_silent:
            recorder.count("silent")
        open_calls += 1
        recorder.level("open_calls", open_calls)
        try:
            await max_length.run(handle, f"call-{i}", stream)
        except StreamEnded:
            recorder.count("ok")
        except (SessionStale, TimeoutError):
            recorder.count("failed")
            if goes_silent:
                recorder.observe("detection", clock.monotonic() - stream.silent_at)
            else:
                recorder.count("healthy_cut")
        open_calls -= 1
        recorder.level("open_calls", open_calls)

    started = await open_loop(clock, context.rng("arrivals"), rate=0.5, duration=150, handle=take)
    detection = recorder.summaries()["detection"]
    return {
        "calls": started,
        "silent_calls": recorder.total("silent"),
        "detected_p50": detection.p50,
        "detected_max": detection.max,
        "healthy_calls_cut": recorder.total("healthy_cut"),
    }


S6 = Scenario(
    id="S6",
    title="Streams that stop without a close frame: one call in five",
    compares="a maximum call length vs a watchdog",
    key_metrics=("calls", "silent_calls", "detected_p50", "detected_max", "healthy_calls_cut"),
    arms=(
        Arm("before", "only a 10-minute maximum call length", _no_watchdog),
        Arm("after", "the same, and a watchdog with a 5 s limit", _watchdog),
    ),
)
