"""Codecs: how idempotent results are turned into stored data and back.

The default :class:`JsonCodec` stores results as UTF-8 JSON. It returns **plain data**: a
dataclass comes back as a dict, a tuple as a list, a ``datetime`` as an ISO 8601 string. Pass a
``decode=`` hook to ``@idempotent``, or a custom :class:`Codec`, to rebuild typed results.
Pickle is never used by default, because unpickling stored data can run arbitrary code.
"""

import dataclasses
import enum
import json
import uuid
from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from stayline.core.errors import NotSerializable

__all__ = ["Codec", "JsonCodec", "PassThrough"]


@dataclasses.dataclass(frozen=True)
class Codec:
    """Turns results into stored data and back, from two functions.

    Example:
        >>> import json
        >>> codec = Codec(encode=lambda v: json.dumps(v).encode(), decode=json.loads)
        >>> codec.decode(codec.encode({"status": "paid"}))
        {'status': 'paid'}

    Attributes:
        encode: Turns a result into the stored form. Stores shared between processes (Redis)
            need ``bytes``.
        decode: Turns the stored form back into a result.
        serialized: ``True`` if ``encode`` produces data that can leave the process (``bytes``).
            ``@idempotent`` refuses a codec that does not, paired with a store that needs it.
    """

    encode: Callable[[Any], object]
    decode: Callable[[Any], Any]
    serialized: bool = True


class JsonCodec(Codec):
    """Store results as compact UTF-8 JSON, returning plain data when replayed.

    Besides JSON's own types it accepts dataclasses (as dicts), ``Enum`` (its value), ``UUID``,
    ``datetime`` and ``date`` (ISO 8601 strings) and ``Decimal`` (a string, to keep its exact
    digits). Anything else raises :class:`NotSerializable`.

    Example:
        >>> codec = JsonCodec()
        >>> codec.decode(codec.encode({"order": "o-1", "items": (1, 2)}))
        {'order': 'o-1', 'items': [1, 2]}
    """

    def __init__(self) -> None:
        super().__init__(encode=_json_encode, decode=_json_decode)


class PassThrough(Codec):
    """Keep result objects exactly as they are, without encoding.

    Only for stores in the same process, such as the memory store; ``@idempotent`` rejects it
    with a store shared between processes (Redis). It hides the serialization differences such
    a store would expose, so prefer the default codec in tests.
    """

    def __init__(self) -> None:
        super().__init__(encode=_identity, decode=_identity, serialized=False)


def to_plain(value: object) -> object:
    """Convert the extra supported types to JSON-native values (a ``json`` default hook)."""
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return dataclasses.asdict(value)
    if isinstance(value, enum.Enum):
        return value.value
    if isinstance(value, uuid.UUID | Decimal):
        return str(value)
    if isinstance(value, datetime | date):
        return value.isoformat()
    raise TypeError(f"{type(value).__name__} is not supported")


def _json_encode(value: object) -> bytes:
    try:
        text = json.dumps(value, default=to_plain, separators=(",", ":"), ensure_ascii=False)
    except (TypeError, ValueError) as error:
        raise NotSerializable(
            f"cannot store the result as JSON ({error}); return plain data, or pass "
            "codec=Codec(encode=..., decode=...) to @idempotent"
        ) from error
    return text.encode("utf-8")


def _json_decode(data: object) -> object:
    if not isinstance(data, bytes | str):
        raise NotSerializable(f"JsonCodec expects stored bytes, got {type(data).__name__}")
    return json.loads(data)


def _identity(value: object) -> object:
    return value
