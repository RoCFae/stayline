"""Session supervision: watchdogs, leases, reaper, reconnect and drop attribution.

``RedisLeaseStore`` needs the optional ``redis`` extra. It is imported only when first used, so
the rest of this package works without redis-py installed.
"""

from typing import TYPE_CHECKING

from stayline.supervision.lease import AcquireResult, LeaseStore, SessionRecord
from stayline.supervision.memory_lease import MemoryLeaseStore
from stayline.supervision.report import DropReport
from stayline.supervision.supervisor import OnStale, Session, SessionSupervisor
from stayline.supervision.watchdog import Watchdog

if TYPE_CHECKING:
    from stayline.supervision.redis_lease import RedisLeaseStore

__all__ = [
    "AcquireResult",
    "DropReport",
    "LeaseStore",
    "MemoryLeaseStore",
    "OnStale",
    "RedisLeaseStore",
    "Session",
    "SessionRecord",
    "SessionSupervisor",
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
