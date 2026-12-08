"""Idempotency stores, keys and fingerprints for effectively-once effects.

``RedisStore`` needs the optional ``redis`` extra. It is imported only when first used, so the
rest of this package works without redis-py installed.
"""

from typing import TYPE_CHECKING

from stayline.idempotency.codec import Codec, JsonCodec, PassThrough
from stayline.idempotency.decorator import ReplayFailures, idempotent
from stayline.idempotency.fingerprint import default_fingerprint
from stayline.idempotency.memory import MemoryStore
from stayline.idempotency.store import FailureInfo, IdempotencyRecord, IdempotencyStore, RecordState

if TYPE_CHECKING:
    from stayline.idempotency.redis_store import RedisStore

__all__ = [
    "Codec",
    "FailureInfo",
    "IdempotencyRecord",
    "IdempotencyStore",
    "JsonCodec",
    "MemoryStore",
    "PassThrough",
    "RecordState",
    "RedisStore",
    "ReplayFailures",
    "default_fingerprint",
    "idempotent",
]


def __getattr__(name: str) -> object:
    """Import ``RedisStore`` on first use, with a clear message if redis-py is missing."""
    if name == "RedisStore":
        try:
            from stayline.idempotency.redis_store import RedisStore
        except ModuleNotFoundError as error:
            if error.name is None or error.name.split(".")[0] != "redis":
                raise
            raise ModuleNotFoundError(
                'RedisStore needs redis-py: install it with pip install "stayline[redis]"',
                name=error.name,
            ) from error
        return RedisStore
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
