from __future__ import annotations

import hashlib
import json
import math
from datetime import date, datetime, time, timezone
from decimal import ROUND_HALF_EVEN, Decimal
from enum import Enum
from functools import lru_cache
from typing import Any, Iterable

import orjson
from pydantic import BaseModel


class HistoricalRangeCanonicalJSONError(ValueError):
    """Phase 1R canonical serializer rejected a non-deterministic value."""


_JSON_SCALAR_TYPES = {str, int, bool, type(None)}


def _is_plain_json_tree(value: Any) -> bool:
    """Recognize values already in the canonical JSON representation."""
    kind = type(value)
    if kind in _JSON_SCALAR_TYPES:
        return True
    if kind is dict:
        if set(map(type, value)) - {str}:
            return False
        children = value.values()
    elif kind is list or kind is tuple:
        children = value
    else:
        return False
    child_types = set(map(type, children))
    if child_types <= _JSON_SCALAR_TYPES:
        return True
    if child_types - _JSON_SCALAR_TYPES - {dict, list, tuple}:
        return False
    return all(_is_plain_json_tree(child) for child in children if type(child) not in _JSON_SCALAR_TYPES)


@lru_cache(maxsize=512)
def _decimal_scale_for_key(key: str | None) -> int:
    normalized = (key or "").lower()
    if "price" in normalized or normalized.endswith("_px"):
        return 6
    return 12


def _format_decimal(value: Decimal, *, key: str | None) -> str:
    if not value.is_finite():
        raise HistoricalRangeCanonicalJSONError("NaN and infinity are not allowed in canonical payloads")
    quantum = _PRICE_QUANTUM if _decimal_scale_for_key(key) == 6 else _VALUE_QUANTUM
    quantized = value.quantize(quantum, rounding=ROUND_HALF_EVEN)
    if quantized == 0:
        quantized = Decimal(0)
    return format(quantized, "f")


_PRICE_QUANTUM = Decimal("0.000001")
_VALUE_QUANTUM = Decimal("0.000000000001")


def canonicalize(value: Any, *, key: str | None = None) -> Any:
    return _normalize(value, key=key, sorted_mappings=True)


def normalize_json_tree(value: Any) -> Any:
    """Normalize canonical scalar values; leave key ordering to the JSON encoder."""
    return _normalize(value, key=None, sorted_mappings=False)


def normalize_json_value(value: Any, *, key: str | None) -> Any:
    return _normalize(value, key=key, sorted_mappings=False)


def _normalize(value: Any, *, key: str | None, sorted_mappings: bool) -> Any:
    kind = type(value)
    # Almost every field in committed audit JSON is already a JSON primitive.
    # Avoid expensive ABC/Pydantic checks for those values.
    if kind in (str, int, bool) or value is None:
        return value
    if kind is dict:
        items = sorted(value.items(), key=lambda item: str(item[0])) if sorted_mappings else value.items()
        return {str(k): v if type(v) in (str, int, bool) or v is None
                else _normalize(v, key=str(k), sorted_mappings=sorted_mappings) for k, v in items}
    if kind is list or kind is tuple:
        return [item if type(item) in (str, int, bool) or item is None
                else _normalize(item, key=key, sorted_mappings=sorted_mappings) for item in value]
    if kind is Decimal:
        return _format_decimal(value, key=key)
    if kind is datetime:
        normalized = value.astimezone(timezone.utc) if value.tzinfo is not None else value
        return normalized.isoformat(timespec="microseconds")
    if kind in (date, time):
        return value.isoformat()
    if isinstance(value, BaseModel):
        return _normalize(value.model_dump(mode="python", exclude_none=False),
                          key=key, sorted_mappings=sorted_mappings)
    if isinstance(value, Enum):
        return _normalize(value.value, key=key, sorted_mappings=sorted_mappings)
    if isinstance(value, Decimal):
        return _format_decimal(value, key=key)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise HistoricalRangeCanonicalJSONError("NaN and infinity are not allowed in canonical payloads")
        return _format_decimal(Decimal(str(value)), key=key)
    if isinstance(value, datetime):
        normalized = value.astimezone(timezone.utc) if value.tzinfo is not None else value
        return normalized.isoformat(timespec="microseconds")
    if isinstance(value, (date, time)):
        return value.isoformat()
    if isinstance(value, dict):
        items = sorted(value.items(), key=lambda item: str(item[0])) if sorted_mappings else value.items()
        return {str(k): v if type(v) in (str, int, bool) or v is None
                else _normalize(v, key=str(k), sorted_mappings=sorted_mappings) for k, v in items}
    if isinstance(value, (list, tuple)):
        return [item if type(item) in (str, int, bool) or item is None
                else _normalize(item, key=key, sorted_mappings=sorted_mappings) for item in value]
    if isinstance(value, set):
        normalized = [_normalize(item, key=key, sorted_mappings=sorted_mappings) for item in value]
        return sorted(normalized, key=canonical_json_text)
    if isinstance(value, (str, int, bool)):
        return value
    raise HistoricalRangeCanonicalJSONError(f"unsupported canonical payload type: {type(value).__name__}")


def canonical_json_bytes(payload: Any) -> bytes:
    # A verified artifact's JSON primitives have already been normalized.
    # Reuse that tree only when every key and leaf meets the same contract.
    normalized = payload if _is_plain_json_tree(payload) else _normalize(payload, key=None, sorted_mappings=False)
    try:
        # All decimals/floats have already been normalized by the historical
        # contract. orjson only encodes and sorts the same primitives.
        return orjson.dumps(normalized, option=orjson.OPT_SORT_KEYS)
    except TypeError:
        # Python's historical contract permits integers beyond the uint64
        # encoder domain. Keep its exact behavior for those values.
        return json.dumps(normalized, ensure_ascii=False, sort_keys=True,
                          separators=(",", ":"), allow_nan=False).encode("utf-8")


def canonical_json_text(payload: Any) -> str:
    return canonical_json_bytes(payload).decode("utf-8")


def canonical_json_sha256(payload: Any) -> str:
    return hashlib.sha256(canonical_json_bytes(payload)).hexdigest()


def canonical_sequence_sha256(values: Iterable[Any]) -> str:
    """Exactly the canonical JSON array SHA, without allocating the array."""
    digest = hashlib.sha256(b"[")
    separator = b""
    for value in values:
        digest.update(separator)
        digest.update(canonical_json_bytes(value))
        separator = b","
    digest.update(b"]")
    return digest.hexdigest()
