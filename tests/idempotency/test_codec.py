import dataclasses
import enum
import json
import uuid
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from stayline.core import NotSerializable
from stayline.idempotency import Codec, JsonCodec, PassThrough, default_fingerprint


class Color(enum.Enum):
    RED = "red"


@dataclasses.dataclass
class Order:
    order_id: str
    amount: Decimal
    placed: datetime


ORDER = Order("o-1", Decimal("9.90"), datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC))


# --- JsonCodec -----------------------------------------------------------------------


@pytest.mark.parametrize(
    "value",
    [None, True, 3, 2.5, "text", ["a", 1], {"a": {"b": [1, 2]}}],
    ids=["none", "bool", "int", "float", "str", "list", "dict"],
)
def test_json_codec_round_trips_plain_data(value: Any) -> None:
    codec = JsonCodec()
    encoded = codec.encode(value)
    assert isinstance(encoded, bytes)
    assert codec.decode(encoded) == value


def test_json_codec_returns_plain_data_for_richer_types() -> None:
    codec = JsonCodec()
    decoded = codec.decode(
        codec.encode({"order": ORDER, "color": Color.RED, "id": uuid.UUID(int=1)})
    )
    assert decoded == {
        "order": {"order_id": "o-1", "amount": "9.90", "placed": "2026-01-02T03:04:05+00:00"},
        "color": "red",
        "id": "00000000-0000-0000-0000-000000000001",
    }


def test_json_codec_turns_tuples_into_lists() -> None:
    codec = JsonCodec()
    assert codec.decode(codec.encode((1, 2))) == [1, 2]


@pytest.mark.parametrize("value", [object(), {1, 2}, b"bytes"], ids=["object", "set", "bytes"])
def test_json_codec_rejects_unsupported_values(value: Any) -> None:
    with pytest.raises(NotSerializable, match="codec="):
        JsonCodec().encode(value)


def test_not_serializable_is_a_type_error() -> None:
    assert issubclass(NotSerializable, TypeError)


# --- PassThrough and custom codecs -------------------------------------------------------


def test_pass_through_keeps_the_object() -> None:
    codec = PassThrough()
    value = object()
    assert codec.decode(codec.encode(value)) is value


def test_a_codec_can_be_built_from_two_functions() -> None:
    codec = Codec(
        encode=lambda order: json.dumps({"id": order.order_id}).encode(),
        decode=lambda data: json.loads(data)["id"],
    )
    assert codec.decode(codec.encode(ORDER)) == "o-1"


# --- fingerprint -------------------------------------------------------------------------


def test_fingerprint_is_a_sha256_hex_digest() -> None:
    digest = default_fingerprint("a", 1)
    assert len(digest) == 64
    assert int(digest, 16) >= 0


def test_fingerprint_is_stable_and_order_independent_for_mappings() -> None:
    assert default_fingerprint({"a": 1, "b": 2}) == default_fingerprint({"b": 2, "a": 1})
    assert default_fingerprint(x=1, y=2) == default_fingerprint(y=2, x=1)


def test_fingerprint_tells_values_apart() -> None:
    assert default_fingerprint(1) != default_fingerprint(2)
    assert default_fingerprint(1) != default_fingerprint("1")
    assert default_fingerprint(True) != default_fingerprint(1)
    assert default_fingerprint(1) != default_fingerprint(x=1)  # positional vs keyword


def test_fingerprint_supports_the_documented_types() -> None:
    digest = default_fingerprint(
        ORDER, Color.RED, uuid.UUID(int=1), date(2026, 1, 2), Decimal("1.0"), items=[1, (2, 3)]
    )
    assert digest == default_fingerprint(
        ORDER, Color.RED, uuid.UUID(int=1), date(2026, 1, 2), Decimal("1.0"), items=[1, (2, 3)]
    )
    assert default_fingerprint(Decimal("1.0")) != default_fingerprint(Decimal("1.00"))


@pytest.mark.parametrize("value", [object(), {1, 2}, b"bytes"], ids=["object", "set", "bytes"])
def test_fingerprint_rejects_unsupported_values(value: Any) -> None:
    with pytest.raises(NotSerializable, match="fingerprint="):
        default_fingerprint(value)


json_values = st.recursive(
    st.none() | st.booleans() | st.integers() | st.text(max_size=5),
    lambda children: (
        st.lists(children, max_size=4) | st.dictionaries(st.text(max_size=5), children, max_size=4)
    ),
    max_leaves=20,
)


@given(st.dictionaries(st.text(max_size=5), json_values, max_size=6))
def test_fingerprint_ignores_dict_insertion_order(mapping: dict[str, Any]) -> None:
    reversed_mapping = dict(reversed(list(mapping.items())))
    assert default_fingerprint(mapping) == default_fingerprint(reversed_mapping)
