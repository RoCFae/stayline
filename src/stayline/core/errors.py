"""Exception types raised by stayline.

Every error stayline raises on purpose derives from :class:`StaylineError`, so callers can
catch the whole family with one ``except`` clause. Errors that mean "too slow" also derive from
the built-in :class:`TimeoutError`, so ``except TimeoutError`` keeps working.

Error classes take a plain message and add no constructor arguments, so they pickle cleanly
across process boundaries.
"""

__all__ = [
    "ClockMismatch",
    "DeadlineExceeded",
    "FakeClockNotIdle",
    "NotAwaitable",
    "OperationTimeout",
    "StaylineError",
]


class StaylineError(Exception):
    """Base class for every error raised by stayline."""


class OperationTimeout(StaylineError, TimeoutError):
    """A single attempt ran longer than its per-attempt ``Timeout``.

    Raised only when the attempt's own timeout fired first. If the caller's deadline was what
    cut the attempt short, :class:`DeadlineExceeded` is raised instead.
    """


class DeadlineExceeded(StaylineError, TimeoutError):
    """The caller's overall deadline ran out.

    A deadline reflects the caller's budget, not the dependency's health, so retry never
    retries this error and the circuit breaker does not count it as a failure by default.
    """


class ClockMismatch(StaylineError, ValueError):
    """Two time-dependent pieces in one call tree use different clocks.

    Deadlines and policies in the same call tree must share one clock. Mixing, for example, a
    ``FakeClock`` deadline with a ``RealClock`` policy would compare unrelated time scales.
    """


class NotAwaitable(StaylineError, TypeError):
    """A policy was given a function that did not return an awaitable.

    Policies only run async callables. Wrap blocking code with ``asyncio.to_thread`` first.
    Note that by the time this is raised the function has already run once, because only its
    return value reveals that it is not async. This error is never retried.
    """


class FakeClockNotIdle(StaylineError):
    """``FakeClock.run_until_idle`` hit its step limit while sleepers were still pending.

    This usually means some task sleeps in a loop forever (a heartbeat or a ticker). Drive such
    code with ``FakeClock.advance`` instead, or cancel the looping task first.
    """
