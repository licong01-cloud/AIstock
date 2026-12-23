"""Lightweight, range-local source identities and exact market path evidence."""
from __future__ import annotations

from dataclasses import dataclass, field
from functools import lru_cache
from datetime import date, datetime, timezone
from bisect import bisect_left, bisect_right
from hashlib import sha256
from decimal import Decimal
from typing import ClassVar

from backend.services.advisory_phase1.source_revision import (
    AvailabilityRequirement, SOURCE_REVISION_SET_SCHEMA_VERSION, SourceRevisionKind,
)
from backend.services.historical_storage_core.fast_canonical import normalize_json_tree
from .models import require_sha256
from .outcome_fast_contract import primitive_bytes, primitive_hash


def _json_timestamp(ts):
    return ts.isoformat().replace("+00:00", "Z")


@dataclass(frozen=True, slots=True)
class CompactSourceBinding:
    source_role: str
    source_member_key: str
    partition_content_hash: str
    payload: dict = field(init=False, repr=False, compare=False, hash=False)

    def __post_init__(self):
        object.__setattr__(self, "payload", {"source_role":self.source_role,"source_member_key":self.source_member_key,
                                            "partition_content_hash":self.partition_content_hash})

    def model_dump(self, *, mode="json"):
        return dict(self.payload)


@dataclass(frozen=True, slots=True)
class CompactSourceMember:
    source_role: str
    member_key: str
    partition_content_hash: str
    available_at_min: datetime


@dataclass(frozen=True, slots=True)
class CompactSourceRevisionSet:
    source_revision_set_id: str
    source_revision_set_hash: str
    label_as_of_ts: datetime
    members: tuple[CompactSourceMember, ...]
    research_only: bool = True


@dataclass(frozen=True, slots=True)
class CompactSourceBundle:
    source_revision_set: CompactSourceRevisionSet
    price_source: CompactSourceBinding
    adjustment_source: CompactSourceBinding
    tradability_source: CompactSourceBinding
    member_inputs: tuple = field(repr=False, compare=False)
    query_registry_hash: str = field(repr=False, compare=False)
    benchmark_source: CompactSourceBinding | None = None


def compact_source_bundle(*, member_inputs, query_registry_hash, label_as_of_ts):
    """Derive the same frozen research members supplied to the native builder."""
    if label_as_of_ts.tzinfo is None or label_as_of_ts.utcoffset() is None:
        raise ValueError("source revision requires timezone-aware label-as-of")
    label_as_of_ts = label_as_of_ts.astimezone(timezone.utc)
    label_json = label_as_of_ts.isoformat(timespec="microseconds")
    require_sha256(query_registry_hash, field_name="query_registry_hash")
    members, by_role = [], {}
    if not member_inputs:
        raise ValueError("frozen source member inputs are empty")
    partition = normalize_json_tree(member_inputs[0]["partition_key"])
    partition_hash = primitive_hash(partition)
    for values in member_inputs:
        if (values.get("availability_event") is not None or values["availability_requirement"] is not AvailabilityRequirement.LABEL_AS_OF
                or values["revision_kind"] is not SourceRevisionKind.PARTITION_CONTENT_HASH
                or not values["research_only"] or values["business_min_date"] > values["business_max_date"]
                or values["available_at_min"] != label_as_of_ts or values["available_at_max"] != label_as_of_ts
                or values["row_count"] < 0):
            raise ValueError("compact source member differs from the frozen retrospective contract")
        if values["partition_key"] != member_inputs[0]["partition_key"] or partition_hash != values["bound_parameter_hash"]:
            raise ValueError("source partition parameters differ from their exact hash")
        content = dict(values, partition_key=partition, partition_key_hash=partition_hash,
                       availability_event_hash=None, revision_kind=values["revision_kind"].value,
                       availability_requirement=values["availability_requirement"].value,
                       business_min_date=values["business_min_date"].isoformat(), business_max_date=values["business_max_date"].isoformat(),
                       available_at_min=label_json, available_at_max=label_json, reason_codes=list(values["reason_codes"]))
        content.pop("availability_event", None)
        key = primitive_hash({name: content[name] for name in ("source_role", "dataset_name", "query_template_hash",
            "bound_parameter_hash", "partition_key_hash", "availability_requirement")})
        role = values["source_role"]
        member = CompactSourceMember(role, key, require_sha256(values["partition_content_hash"], field_name="partition_content_hash"), label_as_of_ts)
        if role in by_role:
            raise ValueError("duplicate frozen source role")
        by_role[role] = CompactSourceBinding(role, key, member.partition_content_hash)
        members.append((member, content))
    if set(by_role) not in ({"PRICE_PATH", "ADJUSTMENT_PATH", "TRADABILITY_PATH"},
                            {"PRICE_PATH", "ADJUSTMENT_PATH", "TRADABILITY_PATH", "BENCHMARK"}):
        raise ValueError("frozen outcome source roles are incomplete")
    members.sort(key=lambda item: item[0].member_key)
    if len({member.member_key for member, _ in members}) != len(members):
        raise ValueError("duplicate frozen source member identity")
    digest = primitive_hash({"schema_version": SOURCE_REVISION_SET_SCHEMA_VERSION,
        "query_registry_hash": query_registry_hash, "requested_source_cutoff": label_json,
        "label_as_of_ts": label_json, "research_only": True, "members": [content for _, content in members]})
    source_set = CompactSourceRevisionSet("srs_" + digest[:20], digest, label_as_of_ts, tuple(member for member, _ in members))
    return CompactSourceBundle(source_set, by_role["PRICE_PATH"], by_role["ADJUSTMENT_PATH"],
                               by_role["TRADABILITY_PATH"], tuple(member_inputs), query_registry_hash,
                               by_role.get("BENCHMARK"))


@dataclass(frozen=True, slots=True)
class CompactSymbolPathRequest:
    symbol: str
    start_trade_date: date
    end_trade_date: date
    label_as_of_trade_date: date
    source_available_at: datetime
    price_source: CompactSourceBinding
    adjustment_source: CompactSourceBinding
    tradability_source: CompactSourceBinding
    expected_source_revision_set_hash: str
    request_hash: str = field(init=False)
    model_fields: ClassVar[tuple[str, ...]] = ("symbol", "start_trade_date", "end_trade_date", "label_as_of_trade_date",
        "source_available_at", "price_source", "adjustment_source", "tradability_source", "expected_source_revision_set_hash")

    def __post_init__(self):
        symbol = self.symbol.strip().upper()
        if not symbol or len(symbol) > 32 or not self.start_trade_date <= self.end_trade_date <= self.label_as_of_trade_date:
            raise ValueError("invalid frozen symbol path range")
        if self.source_available_at.tzinfo is None or self.source_available_at.utcoffset() is None:
            raise ValueError("source_available_at must be timezone-aware")
        require_sha256(self.expected_source_revision_set_hash, field_name="expected_source_revision_set_hash")
        object.__setattr__(self, "symbol", symbol)
        object.__setattr__(self, "request_hash", primitive_hash(self.model_dump(mode="json")))

    def model_dump(self, *, mode="json"):
        data = {name: getattr(self, name) for name in self.model_fields}
        for name in ("price_source", "adjustment_source", "tradability_source"):
            data[name] = data[name].model_dump(mode=mode)
        if mode == "json":
            for name in ("start_trade_date", "end_trade_date", "label_as_of_trade_date"):
                data[name] = data[name].isoformat()
            data["source_available_at"] = _json_timestamp(data["source_available_at"])
        return data


@lru_cache(maxsize=8192)
def _normalized_bar_base(trade_date, open_li, high_li, low_li, close_li, adj_factor,
                         entry_executable, sell_executable, source_available_at):
    prices = (open_li, high_li, low_li, close_li)
    if any(value is not None and (not value.is_finite() or value <= 0) for value in (*prices,adj_factor)):
        raise ValueError("historical bar contains non-finite or non-positive price/adjustment")
    if all(value is not None for value in prices) and (high_li < max(open_li,close_li) or low_li > min(open_li,close_li)):
        raise ValueError("daily OHLC values are inconsistent")
    if source_available_at.utcoffset() is None:
        raise ValueError("historical bar must have an explicit source availability timezone")
    return normalize_json_tree(dict(trade_date=trade_date, open_li=open_li, high_li=high_li, low_li=low_li, close_li=close_li,
        adj_factor=adj_factor, entry_executable=entry_executable, sell_executable=sell_executable, source_available_at=source_available_at))


@dataclass(frozen=True, slots=True)
class CompactDailyBar:
    trade_date: date
    open_li: Decimal | None
    high_li: Decimal | None
    low_li: Decimal | None
    close_li: Decimal | None
    adj_factor: Decimal | None
    entry_executable: bool
    sell_executable: bool
    source_available_at: datetime
    price_source: CompactSourceBinding
    adjustment_source: CompactSourceBinding
    tradability_source: CompactSourceBinding
    source_hash: str
    payload: dict

    @classmethod
    def create(cls, **values):
        base_names = ("trade_date","open_li","high_li","low_li","close_li","adj_factor","entry_executable","sell_executable","source_available_at")
        base = _normalized_bar_base(*(values[name] for name in base_names))
        payload = dict(base, **{name:values[name].payload for name in ("price_source","adjustment_source","tradability_source")})
        digest = primitive_hash(payload)
        payload["source_hash"] = digest
        return cls(**values, source_hash=digest, payload=payload)

    def normalized(self, raw_li):
        if raw_li is None or self.adj_factor is None:
            return None
        return raw_li / Decimal("1000") * self.adj_factor

    def model_dump(self, *, mode="python"):
        if mode == "python":
            return self.payload
        result = dict(self.payload)
        for name in ("open_li", "high_li", "low_li", "close_li", "adj_factor"):
            value = getattr(self, name)
            result[name] = str(value) if value is not None else None
        result["source_available_at"] = _json_timestamp(self.source_available_at)
        return result


@dataclass(frozen=True, slots=True)
class CompactPricePath:
    symbol: str
    bars: tuple[CompactDailyBar, ...]
    by_date: dict
    payload: dict

    @classmethod
    def create(cls, symbol, bars):
        dates = tuple(bar.trade_date for bar in bars)
        if not dates or dates != tuple(sorted(set(dates))):
            raise ValueError("price path bars must be unique and sorted by trade date")
        return cls(symbol, bars, dict(zip(dates, bars, strict=True)), {"symbol":symbol,"bars":[bar.payload for bar in bars]})

    def bar_for(self, trade_date):
        return self.by_date.get(trade_date)

    def model_dump(self, *, mode="python"):
        return self.payload if mode == "python" else {"symbol": self.symbol, "bars": [bar.model_dump(mode="json") for bar in self.bars]}


@dataclass(frozen=True, slots=True)
class CompactPathReceipt:
    request_hash: str
    source_revision_set_hash: str
    price_path: CompactPricePath
    missing_trade_dates: tuple[date, ...]
    row_count: int

    @property
    def content_hash(self):
        return primitive_hash({"request_hash": self.request_hash, "source_revision_set_hash": self.source_revision_set_hash,
            "price_path": self.price_path.model_dump(mode="json"), "missing_trade_dates": [day.isoformat() for day in self.missing_trade_dates],
            "row_count": self.row_count})


@dataclass(frozen=True, slots=True)
class CompactMarketHashIndex:
    """Canonical source-row bytes indexed by date for exact overlapping windows."""

    dates: tuple[date, ...]
    # Each role stores concatenated canonical JSON entries separated by commas,
    # with byte offsets into that immutable buffer.
    roles: dict[str, tuple[bytes, tuple[int, ...]]]

    @classmethod
    def create(cls, path, columns):
        groups = {
            "PRICE_PATH": ("trade_date", "open_li", "high_li", "low_li", "close_li"),
            "ADJUSTMENT_PATH": ("trade_date", "adj_factor", "adjustment_present"),
            "TRADABILITY_PATH": ("trade_date", "suspended", "up_limit", "down_limit", "limit_present"),
        }
        buffers = {role: bytearray() for role in groups}
        offsets = {role: [] for role in groups}
        for row in path.rows:
            values = normalize_json_tree(dict(zip(columns, row, strict=True)))
            for role, names in groups.items():
                buffer = buffers[role]
                if buffer:
                    buffer.extend(b",")
                offsets[role].append(len(buffer))
                buffer.extend(primitive_bytes({key: values[key] for key in names}))
        return cls(path.dates, {role: (bytes(buffer), tuple((*offsets[role],len(buffer)+1))) for role,buffer in buffers.items()})

    def hashes(self, start, end):
        first, last = bisect_left(self.dates, start), bisect_right(self.dates, end)
        result = {}
        for role, (buffer, offsets) in self.roles.items():
            digest = sha256(b"[")
            if first < last:
                digest.update(memoryview(buffer)[offsets[first]:offsets[last]-1])
            digest.update(b"]")
            result[role] = digest.hexdigest()
        return result
