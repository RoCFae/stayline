"""Async-first resilience for calls to unreliable dependencies and long-lived sessions.

The main entry point, :class:`Policy`, is exported here. The building blocks are exported from
the subpackages: ``stayline.core``, ``stayline.timeout``, ``stayline.retry``,
``stayline.breaker``, ``stayline.bulkhead``, ``stayline.fallback``, ``stayline.idempotency``,
``stayline.supervision``, ``stayline.telemetry`` and ``stayline.adapters``.

Diagnostics about stayline's own failures (such as a telemetry listener that raises) go to the
``stayline`` stdlib logger. Like any library, it only attaches a ``NullHandler``; configure
logging in your application to see them.
"""

import logging

from stayline.policy import Policy

logging.getLogger(__name__).addHandler(logging.NullHandler())

__all__ = ["Policy"]
