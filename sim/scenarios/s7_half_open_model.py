"""S7: the speech model's connection goes half-open while the caller is still on the line.

Both arms use stayline's watchdog, which notices that the model has gone quiet. They differ in
what happens next: end the call, or replace the model's connection and carry on. Recovery is not
free or certain. The caller waits in silence until the new connection answers, the new connection
knows nothing of the conversation so far, and one connection attempt in three is refused, so a few
recoveries fail.
"""

import asyncio
from collections.abc import Mapping

from sim.load import open_loop
from sim.scenario import Arm, Context, Scenario
from sim.stream import FakeStream, StreamEnded
from stayline.core import SessionStale
from stayline.retry import Exponential
from stayline.supervision import ReconnectPolicy, SessionSupervisor

__all__ = ["RECOVERY", "S7", "STALE_AFTER", "WATCHDOG_ONLY"]

WATCHDOG_ONLY = "watchdog only"
"""The arm that ends the call when the model goes quiet."""

RECOVERY = "watchdog and recovery"
"""The arm that reconnects the model and keeps the call."""

STALE_AFTER = 5.0
"""The watchdog's limit for both legs, in seconds."""

HALF_OPEN = 0.4
"""The share of calls whose model connection goes half-open."""

REFUSED = 1 / 3
"""The share of connection attempts the model's endpoint refuses."""

CONNECT_TIME = 0.3
"""Seconds one connection attempt takes."""


class ModelLink:
    """What the call reads the model through, so the connection behind it can be replaced."""

    def __init__(self, stream: FakeStream) -> None:
        self._stream = stream
        self._replaced = asyncio.Event()

    async def receive(self) -> None:
        """Wait for the next frame, from whichever connection is the current one."""
        while True:
            try:
                return await self._stream.receive()
            except ConnectionResetError:
                await self._replaced.wait()

    def tear_down(self) -> None:
        """Close the dead connection. Readers wait until :meth:`replace`."""
        self._replaced.clear()
        self._stream.tear_down()

    def replace(self, stream: FakeStream) -> None:
        """Carry on with a new connection."""
        self._stream = stream
        self._replaced.set()


async def _watchdog_only(context: Context) -> Mapping[str, float]:
    return await _take_calls(context, recovers=False)


async def _recovery(context: Context) -> Mapping[str, float]:
    metrics = await _take_calls(context, recovers=True)
    silence = context.recorder.summaries()["silence"]
    return {**metrics, "silence_p50": silence.p50, "silence_max": silence.max}


async def _take_calls(context: Context, *, recovers: bool) -> Mapping[str, float]:
    clock, recorder, calls = context.clock, context.recorder, context.rng("calls")
    supervisor = SessionSupervisor(clock=clock, listener=recorder.listener)

    async def talk(call_id: str, caller: FakeStream, model: FakeStream) -> None:
        """Run one call until the caller hangs up, which raises ``StreamEnded``."""
        link, silent_at = ModelLink(model), model.silent_at
        network = context.rng(f"reconnect.{call_id}")
        reconnect = ReconnectPolicy(
            backoff=Exponential(0.3, rng=network), listener=recorder.listener, clock=clock
        )

        async def connect() -> FakeStream:
            await clock.sleep(CONNECT_TIME)
            if network.random() < REFUSED:
                raise ConnectionRefusedError("the model's endpoint refused the connection")
            return FakeStream(clock, network)

        async def recover() -> None:
            link.tear_down()
            link.replace(await reconnect.run(connect))

        async def listen_to_model() -> None:
            waiting = True
            while True:
                await link.receive()
                session.beat("model")
                if waiting and clock.monotonic() > silent_at:
                    recorder.observe("silence", clock.monotonic() - silent_at)
                    waiting = False

        async with supervisor.session(
            call_id,
            legs={"caller": STALE_AFTER, "model": STALE_AFTER},
            recover={"model": recover} if recovers else None,
        ) as session:
            listening = asyncio.create_task(listen_to_model())
            try:
                while True:
                    await caller.receive()
                    session.beat("caller")
            finally:
                listening.cancel()

    async def take(i: int) -> None:
        lasts = calls.uniform(60, 120)
        half_open = calls.random() < HALF_OPEN
        silent_after = lasts * calls.uniform(0.1, 0.7)  # well before the caller hangs up
        caller = FakeStream(clock, context.rng(f"caller.{i}"), lasts=lasts)
        model = FakeStream(
            clock, context.rng(f"model.{i}"), silent_after=silent_after if half_open else None
        )
        recorder.count("requests")
        if half_open:
            recorder.count("half_open")
        try:
            await talk(f"call-{i}", caller, model)
        except StreamEnded:
            recorder.count("ok")
            if half_open:
                recorder.count("recovered")
        except SessionStale:
            recorder.count("failed")
            if not half_open:
                recorder.count("healthy_cut")

    started = await open_loop(clock, context.rng("arrivals"), rate=0.5, duration=150, handle=take)
    return {
        "calls": started,
        "half_open": recorder.total("half_open"),
        "recovered": recorder.total("recovered"),
        "completed_rate": recorder.total("ok") / started,
        "healthy_calls_cut": recorder.total("healthy_cut"),
    }


S7 = Scenario(
    id="S7",
    title="The model's connection goes half-open mid-call: two calls in five",
    compares="ending the call vs recovering the leg",
    key_metrics=(
        "calls",
        "half_open",
        "recovered",
        "completed_rate",
        "silence_p50",
        "silence_max",
    ),
    arms=(
        Arm(WATCHDOG_ONLY, "a quiet model ends the call", _watchdog_only),
        Arm(RECOVERY, "a quiet model is reconnected, in up to 3 attempts", _recovery),
    ),
)
