"""Session supervision: watchdogs, leases, reaper, reconnect and drop attribution.

``RedisLeaseStore`` needs the optional ``redis`` extra. It is imported only when first used, so
the rest of this package works without redis-py installed.
"""

from typing import TYPE_CHECKING

from stayline.supervision.lease import AcquireResult, LeaseStore, SessionRecord
from stayline.supervision.memory_lease import MemoryLeaseStore
from stayline.supervision.reaper import (
    DeadSession,
    OnDead,
    OnOrphaned,
    Reaper,
    ReapSummary,
    Reconcile,
    Verdict,
)
from stayline.supervision.reconnect import ReconnectPolicy
from stayline.supervision.supervisor import OnStale, Recover, Session, SessionSupervisor
from stayline.supervision.watchdog import Watchdog
from stayline.telemetry.reports import CloseInfo, DropReport

if TYPE_CHECKING:
    from stayline.supervision.redis_lease import RedisLeaseStore

__all__ = [
    "AcquireResult",
    "CloseInfo",
    "DeadSession",
    "DropReport",
    "LeaseStore",
    "MemoryLeaseStore",
    "OnDead",
    "OnOrphaned",
    "OnStale",
    "ReapSummary",
    "Reaper",
    "Reconcile",
    "ReconnectPolicy",
    "Recover",
    "RedisLeaseStore",
    "Session",
    "SessionRecord",
    "SessionSupervisor",
    "Verdict",
    "Watchdog",
]


def __getattr__(name: str) -> object:
    """Import ``RedisLeaseStore`` on first use, with a clear message if redis-py is missing."""
    if name == "RedisLeaseStore":
        try:
            from stayline.supervision.redis_lease import RedisLeaseStore
        except ModuleNotFoundError as error:
            if error.name is None or error.name.split(".")[0] != "redis":
                raise
            raise ModuleNotFoundError(
                'RedisLeaseStore needs redis-py: install it with pip install "stayline[redis]"',
                name=error.name,
            ) from error
        return RedisLeaseStore
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
