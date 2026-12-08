"""The idempotency store protocol and the record it keeps for each key."""

from dataclasses import dataclass
from typing import Literal, Protocol, TypeAlias

__all__ = ["FailureInfo", "IdempotencyRecord", "IdempotencyStore", "RecordState"]

RecordState: TypeAlias = Literal["in_progress", "completed", "failed"]
"""Where an idempotent operation stands for one key."""


@dataclass(frozen=True, slots=True)
class FailureInfo:
    """A stored failure: enough to replay it, not the exception object itself.

    Attributes:
        error_type: The exception's class name.
        message: The exception's message.
    """

    error_type: str
    message: str


@dataclass(frozen=True, slots=True)
class IdempotencyRecord:
    """What a store knows about one idempotency key.

    Attributes:
        key: The idempotency key.
        state: ``"in_progress"`` while a call holds the lock, ``"completed"`` once its result is
            stored, ``"failed"`` once its failure is stored for replay.
        fingerprint: The fingerprint of the payload the key was first used with.
        result: The encoded result, when completed.
        failure: The stored failure, when failed.
        replayable: ``False`` for a completed operation whose result could not be encoded:
            the key stays blocked, but there is no result to replay.
    """

    key: str
    state: RecordState
    fingerprint: str
    result: object = None
    failure: FailureInfo | None = None
    replayable: bool = True


class IdempotencyStore(Protocol):
    """Where idempotency records live, with an expiring lock per key.

    Every operation that changes a record is atomic and checks ``token``, a random value that
    identifies the call holding the lock. A call whose lock has expired, and possibly been taken
    over by another call, can therefore never overwrite the other call's record.

    Times are in seconds. How expiry is measured is up to the store: the memory store uses its
    clock; a server-backed store uses the server's own expiry.

    A store that keeps results outside the process sets a ``needs_serialized_results = True``
    attribute; ``@idempotent`` then refuses a codec whose ``serialized`` flag is ``False``.
    """

    async def acquire(
        self, key: str, *, fingerprint: str, token: str, lock_ttl: float
    ) -> IdempotencyRecord | None:
        """Lock ``key`` for ``token`` if it is free (unknown, or its lock or record expired).

        Returns:
            ``None`` if the lock was acquired, otherwise the existing record, unchanged. The
            caller compares its fingerprint and state.
        """
        ...

    async def get(self, key: str) -> IdempotencyRecord | None:
        """Return the live record for ``key``, or ``None``."""
        ...

    async def renew(self, key: str, *, token: str, lock_ttl: float) -> bool:
        """Extend the lock to ``lock_ttl`` from now. ``False`` if ``token`` no longer holds it."""
        ...

    async def complete(
        self,
        key: str,
        *,
        token: str,
        result: object,
        result_ttl: float,
        replayable: bool = True,
    ) -> bool:
        """Store the encoded result and keep it for ``result_ttl``.

        With ``replayable=False`` the key is marked completed without a usable result (the
        result could not be encoded), so it is not run again until it expires.

        Returns:
            ``False``, storing nothing, if ``token`` no longer holds the lock.
        """
        ...

    async def fail(self, key: str, *, token: str, failure: FailureInfo, failure_ttl: float) -> bool:
        """Store a failure for replay and keep it for ``failure_ttl``.

        Returns:
            ``False``, storing nothing, if ``token`` no longer holds the lock.
        """
        ...

    async def release(self, key: str, *, token: str) -> bool:
        """Delete the in-progress record so the key can be used again.

        Returns:
            ``False`` if ``token`` no longer holds the lock.
        """
        ...
