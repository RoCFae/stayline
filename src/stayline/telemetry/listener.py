"""The listener hook that receives telemetry events.

There is no global event bus: a listener is passed explicitly to the policy that should report
to it. A listener must never be able to break the call it observes, so :func:`emit` swallows
ordinary exceptions from it and reports them on the ``stayline`` logger.
"""

import logging
from collections.abc import Callable
from typing import TypeAlias

from stayline.telemetry.events import Event

__all__ = ["Listener", "emit"]

Listener: TypeAlias = Callable[[Event], None]
"""A callable that receives every event a policy emits."""

_log = logging.getLogger(__name__)


def emit(listener: Listener | None, event: Event) -> None:
    """Deliver ``event`` to ``listener``, isolating the caller from listener failures.

    An ``Exception`` raised by the listener is logged with its traceback and otherwise
    ignored. ``BaseException`` subclasses that are not ``Exception`` (such as
    ``KeyboardInterrupt`` or ``asyncio.CancelledError``) still propagate.

    Example:
        >>> from stayline.telemetry import AttemptStarted
        >>> seen = []
        >>> emit(seen.append, AttemptStarted(policy_name="vendor", attempt=1, at=0.0))
        >>> [type(e).__name__ for e in seen]
        ['AttemptStarted']

    Args:
        listener: The listener, or ``None`` to drop the event.
        event: The event to deliver.
    """
    if listener is None:
        return
    try:
        listener(event)
    except Exception:
        _log.exception("telemetry listener raised while handling %s", type(event).__name__)
