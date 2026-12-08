"""Payload fingerprints: detect a reused idempotency key with a different payload."""

import hashlib
import json

from stayline.core.errors import NotSerializable
from stayline.idempotency.codec import to_plain

__all__ = ["default_fingerprint"]


def default_fingerprint(*args: object, **kwargs: object) -> str:
    """Return the SHA-256 hex digest of the canonical JSON of the call's arguments.

    Canonical means sorted keys and no extra whitespace, so the same arguments always give the
    same fingerprint, whatever the order of keyword arguments or dict keys. Positional and
    keyword arguments are kept apart. Besides JSON's own types it accepts dataclasses,
    ``Enum``, ``UUID``, ``datetime``, ``date`` and ``Decimal``.

    Example:
        >>> first = default_fingerprint(order="o-1", amount=10)
        >>> first == default_fingerprint(amount=10, order="o-1")
        True

    Raises:
        NotSerializable: If an argument is not one of the supported types. Pass a custom
            ``fingerprint=`` function to ``@idempotent`` in that case.
    """
    try:
        canonical = json.dumps(
            {"args": args, "kwargs": kwargs},
            default=to_plain,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        )
    except (TypeError, ValueError) as error:
        raise NotSerializable(
            f"cannot fingerprint the arguments ({error}); pass fingerprint=... to @idempotent "
            "with a function that returns a stable string for them"
        ) from error
    return hashlib.sha256(canonical.encode("ascii")).hexdigest()
