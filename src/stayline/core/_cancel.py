"""Notice a cancellation that third-party code received but did not pass on.

Before Python 3.12, ``asyncio.wait_for`` drops a cancellation that arrives just as the call it
wraps finishes: it returns the call's result instead of raising ``CancelledError``. Libraries
that use it, such as redis-py around every command, can therefore swallow a cancellation. A
background loop that is stopped by cancelling it then keeps running, and whoever waits for it
to stop waits forever.

The task still counts the request, though: ``Task.cancelling()`` went up and nothing brought it
back down. A loop takes a baseline when it starts and calls :func:`raise_if_cancel_lost` after
each call into other code and at the top of every iteration. The check is relative to the
baseline, so a loop that starts inside a task already being cancelled does not trip it.
"""

import asyncio

__all__ = ["cancel_baseline", "raise_if_cancel_lost"]


def cancel_baseline() -> int:
    """Return how many cancellations the current task has pending, to compare against later."""
    task = asyncio.current_task()
    return task.cancelling() if task is not None else 0


def raise_if_cancel_lost(baseline: int) -> None:
    """Raise ``CancelledError`` if the current task was cancelled since ``baseline`` was taken.

    Call it where a cancellation would otherwise have surfaced: after awaiting code that may
    have swallowed one, and at the top of a loop iteration.
    """
    task = asyncio.current_task()
    if task is not None and task.cancelling() > baseline:
        raise asyncio.CancelledError
