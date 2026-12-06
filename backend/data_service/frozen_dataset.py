"""Consumer-owned, read-only views of a frozen market-file release.

No SQL, network, training, business results or cross-consumer caches live here.
Only locators are translated between Windows and WSL; content identities stay
unchanged. A missing value remains missing, including an entirely empty day.
"""
from __future__ import annotations

from collections import OrderedDict
import base64
from copy import deepcopy
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
import hashlib
import json
import math
import os
from pathlib import Path
import re
from threading import RLock
import zlib
from typing import Any, Iterable

import numpy as np
import pandas as pd


SCHEMA = "frozen_market_dataset_files_v1"
H5_FILES = ("daily_pv", "daily_basic", "moneyflow", "bak_basic", "cyq_perf", "margin_detail", "sector_data")


class FrozenDatasetError(ValueError):
    def __init__(self, message: str, *, reason_code="FROZEN_DATASET_INVALID", **context):
        super().__init__(message)
        self.reason_code = reason_code
        self.context = {"reason_code": reason_code, **context}


def _read_bin_range(path: Path, size: int, calendar_length: int, start: int, stop: int) -> tuple[int, bytes]:
    with path.open("rb") as stream:
        header = stream.read(4)
        if len(header) != 4:
            raise FrozenDatasetError("truncated float32 bin")
        offset = float(np.frombuffer(header, dtype="<f4")[0])
        if not math.isfinite(offset) or offset < 0 or offset != int(offset):
            raise FrozenDatasetError("invalid bin calendar offset")
        offset, length = int(offset), size // 4 - 1
        if offset + length > calendar_length:
            raise FrozenDatasetError("bin exceeds frozen calendar")
        first, last = max(start, offset), min(stop, offset + length)
        if first >= last:
            return first, b""
        stream.seek(4 * (1 + first - offset))
        content = stream.read(4 * (last - first))
        if len(content) != 4 * (last - first):
            raise FrozenDatasetError("truncated day slice")
        return first, content


class FrozenMinuteBlock:
    """Lazy, bounded buffer of exact frozen bin bytes for one LocalSIM execution block."""

    def __init__(self, *, binding_hash: str, days: tuple[date, ...], max_bytes: int = 128 * 1024**2) -> None:
        if not days or tuple(sorted(set(days))) != days or max_bytes < 0:
            raise ValueError("invalid frozen minute block")
        self.binding_hash, self.days, self.max_bytes = binding_hash, days, max_bytes
        self._entries: OrderedDict[Path, tuple[tuple[int, int], int, bytes]] = OrderedDict()
        self._calendar: tuple[Path, tuple[int, int], pd.DatetimeIndex] | None = None
        self._lock = RLock()
        self.retained_bytes = self.physical_reads = self.hits = self.physical_bytes = 0

    def calendar(self, dataset: FrozenDataset) -> pd.DatetimeIndex:
        with self._lock:
            if self._calendar is None:
                path = dataset.file("minute_calendar")
                before = dataset._verified[path]
                values = pd.DatetimeIndex(pd.to_datetime(path.read_text(encoding="utf-8-sig").splitlines()))
                self._calendar = path, before, values
            path, before, values = self._calendar
        if stamp(path) != before:
            raise FrozenDatasetError("frozen minute calendar changed during block")
        dataset._verified[path] = before
        return values

    def read(self, path: Path, before: tuple[int, int], calendar: pd.DatetimeIndex,
             start: int, stop: int) -> tuple[int, bytes, int]:
        with self._lock:
            entry = self._entries.get(path)
            if entry is not None:
                if entry[0] != before:
                    raise FrozenDatasetError("minute bin changed during block")
                self.hits += 1
                self._entries.move_to_end(path)
                _, first, content = entry
                physical_bytes = 0
            else:
                first_index = int(calendar.searchsorted(pd.Timestamp(self.days[0])))
                last_index = int(calendar.searchsorted(pd.Timestamp(self.days[-1]) + pd.Timedelta(days=1)))
                first, content = _read_bin_range(path, before[0], len(calendar), first_index, last_index)
                physical_bytes = len(content) + 4
                self.physical_bytes += physical_bytes
                self.physical_reads += 1
                cost = max(64, len(content))
                if cost <= self.max_bytes:
                    while self._entries and self.retained_bytes + cost > self.max_bytes:
                        _, (_, _, old) = self._entries.popitem(last=False)
                        self.retained_bytes -= max(64, len(old))
                    self._entries[path] = (before, first, content)
                    self.retained_bytes += cost
        left, right = max(start, first), min(stop, first + len(content) // 4)
        return left, content[4 * (left - first):4 * (right - first)] if left < right else b"", physical_bytes


def digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                    separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def stamp(path: Path) -> tuple[int, int]:
    stat = path.stat()
    return stat.st_size, stat.st_mtime_ns


def file_sha256(path: Path) -> str:
    result = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(4 * 1024**2), b""):
            result.update(block)
    return result.hexdigest()


def inside(root: Path, relative: str) -> Path:
    if Path(relative).is_absolute() or "\\" in relative or ":" in relative:
        raise FrozenDatasetError("dataset component must use a relative POSIX locator")
    try:
        path = (root / relative).resolve(strict=True)
    except OSError as exc:
        raise FrozenDatasetError("frozen dataset component is unavailable", reason_code="FROZEN_DATASET_COMPONENT_MISSING",
                                 component=relative) from exc
    if not path.is_relative_to(root.resolve(strict=True)) or not path.is_file():
        raise FrozenDatasetError("dataset file escapes frozen root")
    return path


def content_pin(root: Path, relative: str, *, expected: str | None = None) -> dict[str, Any]:
    path = inside(root, relative)
    before = stamp(path)
    observed = file_sha256(path)
    if before != stamp(path) or (expected is not None and observed != expected):
        raise FrozenDatasetError("dataset content differs while freezing", path=relative)
    return {"path": relative, "sha256": observed, "size": before[0],
            "pin_authority": "PRODUCER_MANIFEST" if expected else "CONSUMER_OBSERVED_CONTENT"}


def _bin_lease(root, files):
    """Freeze cheap file-generation guards; read slices separately carry byte hashes.

    This is explicitly a stat lease, not a producer content manifest. It avoids
    hashing/copying a multi-GB minute tree for each replay registration.
    """
    rows = []
    for role, frequency, fields in (
        ("day_meta_export", "day", {"close", "factor", "prev_close", "up_limit_price", "down_limit_price"}),
        ("minute_meta_export", "1min", {"open", "high", "low", "close", "volume", "amount", "factor"}),
    ):
        features = inside(root, files[role]["path"]).parent / "features"
        with os.scandir(features) as directories:
            for directory in directories:
                if not directory.is_dir():
                    continue
                with os.scandir(directory.path) as entries:
                    for entry in entries:
                        if entry.name not in {f"{field}.{frequency}.bin" for field in fields}:
                            continue
                        path = inside(root, Path(entry.path).relative_to(root).as_posix())
                        rows.append([path.relative_to(root).as_posix(), *stamp(path)])
    raw = json.dumps(sorted(rows), separators=(",", ":")).encode()
    return {"schema_version": "consumer_bin_stat_lease_v1", "entry_count": len(rows),
            "sha256": hashlib.sha256(raw).hexdigest(), "zlib_base64": base64.b64encode(zlib.compress(raw)).decode()}


def read_h5_window(path: Path, *, start: date, end: date, columns: list[str],
                   members: Iterable[str] | None = None) -> pd.DataFrame:
    """Bounded date/column scan; symbols filtered in bounded chunks, no full H5 load."""
    if start > end:
        raise FrozenDatasetError("reversed H5 input window")
    low, high = start.isoformat(), end.isoformat()
    wanted = None if members is None else set(members)
    frames = []
    before = stamp(path)
    with pd.HDFStore(path, mode="r") as store:
        for part in store.select("data", where=f"(datetime >= '{low}') & (datetime <= '{high}')",
                                 columns=columns, chunksize=100_000):
            if wanted is not None:
                part = part.loc[part.index.get_level_values("instrument").isin(wanted)]
            if not part.empty:
                frames.append(part)
        if not frames:
            # Keep the table's index and dtypes when this partition has no rows.
            # HDF column declarations can include the persisted index levels.
            frames.append(store.select("data", start=0, stop=0, columns=columns))
    if before != stamp(path):
        raise FrozenDatasetError("H5 changed during bounded read")
    frame = pd.concat(frames).sort_index()
    if frame.index.names != ["datetime", "instrument"]:
        frame = frame.reorder_levels(["datetime", "instrument"]).sort_index()
    if frame.index.has_duplicates:
        raise FrozenDatasetError("duplicate stock/date keys in file input")
    return frame


def raw_price_li(adjusted: Any, factor: Decimal) -> Decimal | None:
    """Recover the exporter's integer-li price once, with its declared float tolerance."""
    if adjusted is None or not math.isfinite(float(adjusted)):
        return None
    if not factor.is_finite() or factor <= 0:
        raise FrozenDatasetError("invalid file adjustment factor")
    raw = Decimal(str(adjusted)) / factor
    nearest = (raw * 1000).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    if abs(raw - nearest / 1000) > max(Decimal("0.00001"), abs(raw) * Decimal("0.0000002")):
        raise FrozenDatasetError("raw price cannot be restored at declared li precision")
    return nearest


def frozen_component_pins(profile: dict, manifest: dict) -> dict:
    """Resolve formal v4 consumer paths, retaining the v3 alias contract."""
    components = manifest.get("components", {})
    if profile.get("schema_version") != "aistock_active_dataset_profile_v4":
        return components
    try:
        declarations = profile["components"]
        sector = declarations["sector_context_pins"]
        sector_root = sector["component_root"]
        paths = {
            "day_calendar": "components/daily_bin_candidate/calendars/day.txt",
            "day_meta_export": "components/daily_bin_candidate/meta_export.json",
            "day_selection_universe": "components/daily_bin_candidate/instruments/stock_universe.txt",
            "factor_meta": "components/factor_h5_static_candidate_v2/meta.json",
            "minute_calendar": "components/minute_bin_candidate/calendars/1min.txt",
            "minute_meta_export": "components/minute_bin_candidate/meta_export.json",
            "minute_provider_catalog": "components/minute_bin_candidate/instruments/all.txt",
            "suspend_data": "components/suspend_d_daily_candidate_v2/suspend_d.parquet",
            "suspend_meta": "components/suspend_d_daily_candidate_v2/meta.json",
            "sector_membership_spans": f"{sector_root}/{sector['membership_file']}",
            "sector_code_map": f"{sector_root}/{sector['code_map_file']}",
        }
        paths.update({name: f"components/factor_h5_static_candidate_v2/{name}.h5" for name in H5_FILES})
        wanted = set(paths.values())
        by_path = {}
        for entry in components.values():
            if not isinstance(entry, dict) or entry.get("path") not in wanted:
                continue
            path = entry["path"]
            if path in by_path and entry != by_path[path]:
                raise FrozenDatasetError("conflicting monthly component pins", component=path)
            by_path[path] = entry
        result = {key: deepcopy(by_path[path]) for key, path in paths.items()}
        pit = manifest["st_pit_manifest"]
        if manifest["cutoff_trade_date"] != profile["cutoff"] or pit["cutoff_trade_date"] != profile["cutoff"]:
            raise FrozenDatasetError("monthly PIT cutoff differs from profile")
        selection = pit["selection_universe"]
        if any(result["day_selection_universe"][key] != selection[key] for key in ("sha256", "size")):
            raise FrozenDatasetError("monthly selection universe differs from PIT manifest")
        for key in ("day_pins", "minute_pins"):
            if any(declarations[key][field] != pit[field] for field in ("universe_key", "rule_version")):
                raise FrozenDatasetError("monthly consumer policy differs from PIT manifest", component=key)
        for role, expected in (
            ("day_calendar", declarations["day_pins"]["calendar_sha256"]),
            ("day_meta_export", declarations["day_pins"]["meta_export_sha256"]),
            ("minute_calendar", declarations["minute_pins"]["calendar_sha256"]),
            ("minute_meta_export", declarations["minute_pins"]["meta_export_sha256"]),
            ("minute_provider_catalog", declarations["minute_pins"]["instruments_sha256"]),
            ("factor_meta", declarations["factor_meta_sha256"]),
            ("suspend_data", declarations["suspend_pins"]["parquet_sha256"]),
            ("suspend_meta", declarations["suspend_pins"]["metadata_sha256"]),
            ("sector_membership_spans", sector["membership_sha256"]),
            ("sector_code_map", sector["code_map_sha256"]),
        ):
            if result[role]["sha256"] != expected:
                raise FrozenDatasetError("monthly component differs from profile pin", component=role)
        result["sector_membership_spans"].update(start=sector["membership_start"], end=sector["membership_end"])
    except (KeyError, TypeError) as exc:
        raise FrozenDatasetError("monthly producer component identity is incomplete") from exc
    return result


def freeze_dataset_binding(profile_path: Path | str | None = None) -> dict[str, Any]:
    """Resolve active input once at command registration, never during exact retry."""
    value = profile_path or os.getenv("AISTOCK_ACTIVE_DATASET_PROFILE_PATH")
    if not value:
        raise FrozenDatasetError("active dataset profile is not configured")
    path = Path(value)
    if not path.is_absolute():
        raise FrozenDatasetError("active dataset profile locator must be absolute")
    payload = path.read_bytes()
    profile = json.loads(payload.decode("utf-8-sig"))
    if profile.get("schema_version") not in {"aistock_active_dataset_profile_v3", "aistock_active_dataset_profile_v4"}:
        raise FrozenDatasetError("unsupported active dataset profile schema")
    root = Path(profile["controller_paths"]["candidate_root"]).resolve(strict=True)
    manifest_pin = content_pin(root, "qe_dataset_manifest.json", expected=profile["components"]["dataset_manifest_file_sha256"])
    manifest = json.loads(inside(root, manifest_pin["path"]).read_text(encoding="utf-8-sig"))
    if manifest.get("release_id") != profile.get("release_id"):
        raise FrozenDatasetError("profile/manifest release mismatch")
    declarations = frozen_component_pins(profile, manifest)
    required = ("day_calendar", "day_meta_export", "day_selection_universe", "factor_meta", "suspend_data",
                "sector_membership_spans", "sector_code_map", "minute_calendar", "minute_meta_export", "minute_provider_catalog")
    files = {"manifest": manifest_pin}
    for key in required:
        declared = declarations.get(key)
        if not declared:
            raise FrozenDatasetError("required file component is absent", component=key)
        files[key] = content_pin(root, declared["path"], expected=declared["sha256"])
    factor_root = Path(files["factor_meta"]["path"]).parent
    # Some legacy repaired releases lack producer pins for every H5. Record
    # actual consumer-observed bytes, never mislabel a stale inventory as proof.
    for name in H5_FILES:
        expected = declarations[name]["sha256"] if profile["schema_version"] == "aistock_active_dataset_profile_v4" else None
        files[name] = content_pin(root, (factor_root / (name + ".h5")).as_posix(), expected=expected)
    body = {"schema_version": SCHEMA, "profile": profile, "profile_sha256": hashlib.sha256(payload).hexdigest(),
            "files": files, "bin_stat_lease": _bin_lease(root, files)}
    if path.read_bytes() != payload:
        raise FrozenDatasetError("active profile changed during registration")
    return {**body, "binding_hash": digest(body)}


def extend_static_projection_binding(binding: dict[str, Any], *, root_override: str | Path | None = None) -> dict[str, Any]:
    """Bind the producer's existing projection without re-resolving active data.

    The original binding, profile, H5 pins and bin lease remain unchanged. Old
    bindings keep their existing contract; this returns a distinct input digest.
    """
    body = deepcopy({k: v for k, v in binding.items() if k != "binding_hash"})
    if body.get("schema_version") != SCHEMA or digest(body) != binding.get("binding_hash"):
        raise FrozenDatasetError("frozen file binding digest mismatch")
    root = Path(root_override or body["profile"]["controller_paths"]["candidate_root"]).resolve(strict=True)
    manifest_pin = body["files"]["manifest"]
    content_pin(root, manifest_pin["path"], expected=manifest_pin["sha256"])
    manifest = json.loads(inside(root, manifest_pin["path"]).read_text(encoding="utf-8-sig"))
    relative = (Path(body["files"]["factor_meta"]["path"]).parent / "static_factors.parquet").as_posix()
    matches = [v for v in manifest.get("components", {}).values()
               if isinstance(v, dict) and v.get("path") == relative]
    hashes = {v.get("sha256") for v in matches}
    if len(hashes) != 1:
        raise FrozenDatasetError("static projection producer pin is absent or conflicting")
    expected = next(iter(hashes))
    if not isinstance(expected, str) or len(expected) != 64:
        raise FrozenDatasetError("static projection producer pin is invalid")
    pin = content_pin(root, relative, expected=expected)
    old = body["files"].get("static_factors")
    if old is not None and old != pin:
        raise FrozenDatasetError("static projection differs from the existing frozen pin")
    body["files"]["static_factors"] = pin
    return {**body, "binding_hash": digest(body)}


def extend_corporate_action_binding(
    binding: dict[str, Any], *, root_override: str | Path | None = None, allow_unpublished: bool = False,
) -> dict[str, Any]:
    """Pin the share-distribution asset from the same official monthly registry."""
    from backend.services.trading_core.corporate_action_source import ASSET_ID, SCHEMA as DISTRIBUTION_SCHEMA

    body = deepcopy({key: value for key, value in binding.items() if key != "binding_hash"})
    if body.get("schema_version") != SCHEMA or digest(body) != binding.get("binding_hash"):
        raise FrozenDatasetError("frozen file binding digest mismatch")
    root = Path(root_override or body["profile"]["controller_paths"]["candidate_root"]).resolve(strict=True)
    components = body["profile"]["components"]
    registry_sha = components.get("derived_asset_registry_sha256")
    if not registry_sha:
        if allow_unpublished:
            return binding
        raise FrozenDatasetError("monthly derived asset registry pin is absent", component=ASSET_ID)
    registry_pin = content_pin(root, "derived/derived_asset_registry.json", expected=registry_sha)
    registry = json.loads(inside(root, registry_pin["path"]).read_bytes())
    if (registry.get("schema_version") != "aistock_dataset_derived_asset_registry_v1"
            or registry.get("source_dataset_manifest_sha256") != components.get("dataset_manifest_sha256")):
        raise FrozenDatasetError("monthly derived asset registry has a different identity", component=ASSET_ID)
    rows = [item for item in registry["assets"] if item.get("asset_id") == ASSET_ID]
    if not rows and allow_unpublished:
        return binding
    if len(rows) != 1 or rows[0].get("schema_version") != DISTRIBUTION_SCHEMA:
        raise FrozenDatasetError("official corporate distribution asset is absent or ambiguous", component=ASSET_ID)
    asset = rows[0]
    relative = Path(asset["path"])
    if relative.is_absolute() or ".." in relative.parts:
        raise FrozenDatasetError("corporate distribution asset path escapes the registry", component=ASSET_ID)
    pin = content_pin(root, (Path("derived") / relative).as_posix(), expected=asset["sha256"])
    if pin["size"] != asset["size"] or body["files"].get(ASSET_ID, pin) != pin:
        raise FrozenDatasetError("corporate distribution asset differs from its declaration", component=ASSET_ID)
    body["files"][ASSET_ID] = pin
    return {**body, "binding_hash": digest(body)}


class FrozenDataset:
    """One consumer/run's file validation and bounded raw-read cache."""

    def __init__(self, binding: dict[str, Any], *, consumer_scope: str, run_id: str,
                 root_override: str | Path | None = None, minute_block: FrozenMinuteBlock | None = None):
        if consumer_scope not in {"ADVISORY", "LOCALSIM"} or not run_id:
            raise FrozenDatasetError("explicit consumer/run required")
        self.binding = deepcopy(binding)
        body = {k: v for k, v in self.binding.items() if k != "binding_hash"}
        if body.get("schema_version") != SCHEMA or digest(body) != binding.get("binding_hash"):
            raise FrozenDatasetError("frozen file binding digest mismatch")
        self.consumer_scope, self.run_id = consumer_scope, run_id
        self.identity = binding["binding_hash"]
        if minute_block is not None and (consumer_scope != "LOCALSIM" or minute_block.binding_hash != self.identity):
            raise FrozenDatasetError("minute block has a different frozen source")
        self._minute_block = minute_block
        self.root = Path(root_override or body["profile"]["controller_paths"]["candidate_root"]).resolve(strict=True)
        self._verified: dict[Path, tuple[int, int]] = {}
        self._bin_stamps: OrderedDict[Path, tuple[int, int]] = OrderedDict()
        self.read_receipts: list[dict[str, Any]] = []
        self.bytes_read = 0
        lease = body["bin_stat_lease"]
        decoder = zlib.decompressobj()
        raw = decoder.decompress(base64.b64decode(lease["zlib_base64"], validate=True), 64 * 1024**2)
        if not decoder.eof or decoder.unused_data or hashlib.sha256(raw).hexdigest() != lease["sha256"]:
            raise FrozenDatasetError("invalid frozen bin stat lease")
        rows = json.loads(raw)
        self._bin_lease = {row[0]: tuple(row[1:]) for row in rows}
        if lease["schema_version"] != "consumer_bin_stat_lease_v1" or len(rows) != len(self._bin_lease) or len(rows) != lease["entry_count"]:
            raise FrozenDatasetError("invalid frozen bin stat inventory")
        manifest = self.file("manifest")
        if json.loads(manifest.read_text(encoding="utf-8-sig")).get("release_id") != body["profile"]["release_id"]:
            raise FrozenDatasetError("resolved locator has a different dataset release")
        self.calendar = tuple(date.fromisoformat(v) for v in self.file("day_calendar").read_text(encoding="utf-8-sig").splitlines())
        if not self.calendar or tuple(sorted(set(self.calendar))) != self.calendar:
            raise FrozenDatasetError("daily file calendar is not strictly ordered")
        self._day_positions = {day: i for i, day in enumerate(self.calendar)}
        self._pool = tuple(tuple(line.split()) for line in self.file("day_selection_universe").read_text(encoding="utf-8-sig").splitlines() if line.strip())
        if any(len(row) != 3 for row in self._pool):
            raise FrozenDatasetError("invalid PIT membership interval")
        meta = json.loads(self.file("day_meta_export").read_text(encoding="utf-8-sig"))
        self.universe_key = meta["universe_key"]
        self.rule_version = meta["rule_version"]
        self.factor_meta = json.loads(self.file("factor_meta").read_text(encoding="utf-8-sig"))
        if self.factor_meta.get("schema_version") != "qe_direct_factor_h5_static_v2":
            raise FrozenDatasetError("unsupported factor file schema")
        self._minute_calendar: pd.DatetimeIndex | None = None
        self._day_model_pins: dict[str, dict] | None = None
        self._day_model_window: tuple[int, int] | None = None
        self._day_model_slices: dict[Path, tuple[int, np.ndarray]] = {}
        self._day_model_budget = self._day_model_bytes = self.day_model_cache_hits = 0

    def file(self, key: str) -> Path:
        pin = self.binding["files"].get(key)
        if pin is None:
            raise FrozenDatasetError("frozen file component missing", component=key)
        path = inside(self.root, pin["path"])
        before = stamp(path)
        if path not in self._verified:
            if file_sha256(path) != pin["sha256"] or before != stamp(path):
                raise FrozenDatasetError("frozen content hash differs", component=key)
            self._verified[path] = before
        elif self._verified[path] != before:
            raise FrozenDatasetError("frozen file changed after validation", component=key)
        return path

    def assert_unchanged(self):
        for path, before in (*self._verified.items(), *self._bin_stamps.items()):
            if stamp(path) != before:
                raise FrozenDatasetError("frozen file changed during operation", path=str(path))

    def require_day(self, day: date):
        if day not in self._day_positions:
            raise FrozenDatasetError("date outside frozen calendar", reason_code="FROZEN_DATASET_DATE_UNCOVERED", trade_date=day.isoformat())

    def members(self, day: date, *, universe_key: str | None = None) -> list[str]:
        self.require_day(day)
        if universe_key is not None and universe_key != self.universe_key:
            raise FrozenDatasetError("native universe differs from frozen file authority")
        result = sorted({symbol.upper() for symbol, start, end in self._pool if start <= day.isoformat() <= end})
        if not result:
            raise FrozenDatasetError("frozen PIT universe is empty", trade_date=day.isoformat())
        self.assert_unchanged()
        return result

    def spans(self, symbols: list[str], day: date, universe_key: str, *, rule_version=None):
        self.members(day, universe_key=universe_key)
        if rule_version is not None and rule_version != self.rule_version:
            raise FrozenDatasetError("native PIT rule differs from frozen file authority")
        wanted = set(symbols)
        return [(s.upper(), date.fromisoformat(a), date.fromisoformat(b), None, None, self.rule_version,
                 {"file_binding_hash": self.identity}) for s, a, b in self._pool
                if s.upper() in wanted and a <= day.isoformat() <= b]

    def h5(self, name: str, members: list[str] | None, start: date, end: date, columns: list[str]) -> pd.DataFrame:
        if start < date.fromisoformat(self.factor_meta["start"]) or end > date.fromisoformat(self.factor_meta["end"]):
            raise FrozenDatasetError("H5 request exceeds frozen factor coverage", start=str(start), end=str(end))
        frame = read_h5_window(self.file(name), start=start, end=end, members=members, columns=columns)
        self.assert_unchanged()
        self.read_receipts.append({"component": name, "start": str(start), "end": str(end), "row_count": len(frame),
                                   "file_sha256": self.binding["files"][name]["sha256"]})
        return frame

    def static_factors(self, members: list[str] | None, start: date, end: date,
                       *, columns: list[str] | None = None) -> pd.DataFrame:
        """Read the exact frozen projection, including its original NA/schema."""
        if start < date.fromisoformat(self.factor_meta["start"]) or end > date.fromisoformat(self.factor_meta["end"]):
            raise FrozenDatasetError("static projection request exceeds frozen coverage")
        path = self.file("static_factors")
        filters = [("datetime", ">=", pd.Timestamp(start)), ("datetime", "<=", pd.Timestamp(end))]
        if members is not None:
            filters.append(("instrument", "in", list(members)))
        frame = pd.read_parquet(path, filters=filters, columns=columns)
        if not isinstance(frame.index, pd.MultiIndex) or set(frame.index.names) != {"datetime", "instrument"}:
            raise FrozenDatasetError("invalid frozen static projection index")
        frame = frame.reorder_levels(["datetime", "instrument"]).sort_index()
        if frame.index.has_duplicates:
            raise FrozenDatasetError("duplicate stock/date keys in static projection")
        self.assert_unchanged()
        self.read_receipts.append({"component": "static_factors", "start": str(start), "end": str(end),
                                   "row_count": len(frame), "file_sha256": self.binding["files"]["static_factors"]["sha256"]})
        return frame

    def prepare_daily_model_window(self, start: date, end: date, *, max_bytes: int) -> None:
        self.require_day(start)
        self.require_day(end)
        self._day_model_window = self._day_positions[start], self._day_positions[end] + 1
        self._day_model_slices.clear()
        self._day_model_bytes = 0
        self._day_model_budget = max_bytes

    def _model_bin_pins(self, fields: tuple[str, ...]) -> str:
        prefix = (self.file("day_meta_export").parent.relative_to(self.root) / "features").as_posix() + "/"
        if self._day_model_pins is None:
            manifest = json.loads(self.file("manifest").read_text(encoding="utf-8-sig"))
            pins = {}
            for entry in manifest.get("components", {}).values():
                if not isinstance(entry, dict):
                    continue
                relative = entry.get("path", "")
                if (not isinstance(relative, str) or not relative.startswith(prefix)
                        or Path(relative).name not in {field + ".day.bin" for field in fields}):
                    continue
                if relative in pins and pins[relative] != entry:
                    raise FrozenDatasetError("conflicting daily model producer pins", component=relative)
                pins[relative] = entry
            self._day_model_pins = pins
        return prefix

    def verify_qlib_daily_features(self, members: set[str]) -> None:
        """Verify Qlib's OHLCV input files before handing the tree to the native provider."""
        fields = ("open", "high", "low", "close", "volume")
        prefix = self._model_bin_pins(fields)
        for symbol in sorted(members):
            self._symbol(symbol)
            for field in fields:
                relative = prefix + symbol.lower() + "/" + field + ".day.bin"
                pin = self._day_model_pins.get(relative)
                if pin is None:
                    raise FrozenDatasetError("daily model producer pin missing", component=relative)
                path = inside(self.root, relative)
                before = stamp(path)
                previous = self._verified.get(path)
                if previous is None:
                    if file_sha256(path) != pin.get("sha256") or stamp(path) != before:
                        raise FrozenDatasetError("daily model content hash differs", component=relative)
                    self._verified[path] = before
                elif previous != before:
                    raise FrozenDatasetError("daily model file changed after validation", component=relative)

    def daily_model_history(self, members: list[str], start: date, end: date) -> pd.DataFrame:
        """Read original Qlib OHLCV bytes, independently of the factor H5 view."""
        self.require_day(start)
        self.require_day(end)
        if start > end:
            raise FrozenDatasetError("invalid model price window")
        fields = ("open", "high", "low", "close", "volume")
        prefix = self._model_bin_pins(fields)
        first, last = self._day_positions[start], self._day_positions[end]
        dates = pd.DatetimeIndex(self.calendar[first:last + 1])
        frames, observed = [], []
        for symbol in sorted(set(members)):
            self._symbol(symbol)
            directory = (self.root / prefix / symbol.lower()).resolve(strict=True)
            if not directory.is_relative_to(self.root) or not directory.is_dir():
                raise FrozenDatasetError("daily model directory escapes frozen root")
            columns = {}
            for field in fields:
                relative = prefix + symbol.lower() + "/" + field + ".day.bin"
                pin = self._day_model_pins.get(relative)
                if pin is None:
                    raise FrozenDatasetError("daily model producer pin missing", component=relative)
                path = directory / (field + ".day.bin")
                if path.is_symlink():
                    path = inside(self.root, relative)
                before = stamp(path)
                window = self._day_model_window
                cacheable = window is not None and window[0] <= first <= last < window[1]
                cached = self._day_model_slices.get(path) if cacheable else None
                if cached is not None and self._verified.get(path) == before:
                    offset, source = cached
                    self.day_model_cache_hits += 1
                else:
                    payload = path.read_bytes()
                    if hashlib.sha256(payload).hexdigest() != pin.get("sha256") or before != stamp(path):
                        raise FrozenDatasetError("daily model content hash differs", component=relative)
                    if path in self._verified and self._verified[path] != before:
                        raise FrozenDatasetError("daily model file changed after validation", component=relative)
                    if len(payload) < 4 or len(payload) % 4:
                        raise FrozenDatasetError("truncated daily model bin", component=relative)
                    raw = np.frombuffer(payload, dtype="<f4")
                    header = float(raw[0])
                    if (not math.isfinite(header) or header < 0 or header != int(header)
                            or int(header) + len(raw) - 1 > len(self.calendar)):
                        raise FrozenDatasetError("invalid daily model calendar offset", component=relative)
                    offset, source = int(header), raw[1:]
                    self._verified[path] = before
                    self.bytes_read += len(payload)
                    if cacheable:
                        left, right = max(offset, window[0]), min(offset + len(source), window[1])
                        retained = source[left - offset:right - offset] if left < right else source[:0]
                        cost = retained.nbytes + 256
                        if self._day_model_bytes + cost <= self._day_model_budget:
                            self._day_model_slices[path] = left, retained.copy()
                            self._day_model_bytes += cost
                values = np.full(len(dates), np.nan, dtype="float32")
                low, high = max(first, offset), min(last + 1, offset + len(source))
                if low < high:
                    values[low - first:high - first] = source[low - offset:high - offset]
                columns[field] = values
                observed.append((relative, pin["sha256"]))
            index = pd.MultiIndex.from_product([dates, [symbol]], names=["datetime", "instrument"])
            frames.append(pd.DataFrame(columns, index=index))
        frame = pd.concat(frames).sort_index() if frames else pd.DataFrame(
            columns=fields, index=pd.MultiIndex.from_arrays([pd.DatetimeIndex([]), []], names=["datetime", "instrument"]))
        self.assert_unchanged()
        self.read_receipts.append({"component": "day_model_bins", "start": str(start), "end": str(end),
                                   "row_count": len(frame), "producer_manifest_sha256": self.binding["files"]["manifest"]["sha256"],
                                   "file_pins_sha256": digest(observed), "verified_file_count": len(observed)})
        return frame

    def filter_model_history(self, frame: pd.DataFrame) -> pd.DataFrame:
        """Apply original per-date instrument spans before fitted processors."""
        dates = frame.index.get_level_values("datetime").to_numpy()
        groups = frame.groupby(level="instrument", sort=False).indices
        keep = np.zeros(len(frame), dtype=bool)
        for symbol, first, last in self._pool:
            positions = groups.get(symbol.upper())
            if positions is not None:
                selected_dates = dates[positions]
                keep[positions] |= ((selected_dates >= np.datetime64(first))
                                    & (selected_dates <= np.datetime64(last)))
        result = frame.loc[keep].copy()
        self.assert_unchanged()
        self.read_receipts.append({"component": "day_selection_universe", "read_purpose": "original_model_history",
                                   "input_rows": len(frame), "row_count": len(result),
                                   "mask_sha256": hashlib.sha256(keep.tobytes()).hexdigest(),
                                   "file_sha256": self.binding["files"]["day_selection_universe"]["sha256"]})
        return result

    def suspension_rows(self, symbols: list[str], start: date, end: date):
        if start > end or start < self.calendar[0] or end > self.calendar[-1]:
            raise FrozenDatasetError("suspension request exceeds frozen calendar coverage")
        frame = pd.read_parquet(self.file("suspend_data"), columns=["ts_code", "trade_date", "suspend_type", "suspend_timing"],
                                filters=[("trade_date", ">=", pd.Timestamp(start)), ("trade_date", "<=", pd.Timestamp(end)),
                                         ("ts_code", "in", symbols)])
        self.assert_unchanged()
        return [(str(r.ts_code), pd.Timestamp(r.trade_date).date(), str(r.suspend_type),
                 None if pd.isna(r.suspend_timing) else str(r.suspend_timing)) for r in frame.itertuples(index=False)]

    @staticmethod
    def _symbol(symbol: str):
        if not re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", symbol):
            raise FrozenDatasetError("invalid file instrument", symbol=symbol)

    def bin_slice(self, symbol: str, field: str, day: date, *, minute=False) -> tuple[pd.DatetimeIndex, np.ndarray]:
        self._symbol(symbol)
        self.require_day(day)
        if not re.fullmatch(r"[a-z_]+", field):
            raise FrozenDatasetError("invalid file field")
        if minute:
            if self._minute_calendar is None:
                self._minute_calendar = (
                    self._minute_block.calendar(self) if self._minute_block is not None else
                    pd.DatetimeIndex(pd.to_datetime(self.file("minute_calendar").read_text(encoding="utf-8-sig").splitlines()))
                )
                if self._minute_calendar.has_duplicates or not self._minute_calendar.is_monotonic_increasing:
                    raise FrozenDatasetError("invalid frozen minute calendar")
            calendar = self._minute_calendar
            start = pd.Timestamp(day)
            first, last = int(calendar.searchsorted(start)), int(calendar.searchsorted(start + pd.Timedelta(days=1)))
            indices = np.arange(first, last)
            root = self.file("minute_meta_export").parent
            frequency = "1min"
        else:
            calendar = pd.DatetimeIndex(self.calendar)
            indices = np.asarray([self._day_positions[day]])
            root = self.file("day_meta_export").parent
            frequency = "day"
        if not len(indices) or len(indices) > 300:
            raise FrozenDatasetError("requested day has no bounded file calendar slice", trade_date=str(day))
        relative = (root.relative_to(self.root) / "features" / symbol.lower() / f"{field}.{frequency}.bin").as_posix()
        candidate = self.root / relative
        if not candidate.is_file():
            raise FrozenDatasetError("required bin file missing", reason_code="FROZEN_DATASET_FIELD_MISSING", symbol=symbol, field=field)
        path = inside(self.root, relative)
        before = stamp(path)
        if self._bin_lease.get(relative) != before:
            raise FrozenDatasetError("bin differs from frozen generation", reason_code="FROZEN_DATASET_BIN_GENERATION_CHANGED",
                                     symbol=symbol, field=field, trade_date=str(day))
        if path in self._bin_stamps and self._bin_stamps[path] != before:
            raise FrozenDatasetError("bin changed after first use")
        if before[0] < 4 or before[0] % 4:
            raise FrozenDatasetError("truncated float32 bin")
        result = np.full(len(indices), np.nan)
        start, stop = int(indices[0]), int(indices[-1]) + 1
        if minute and self._minute_block is not None and day in self._minute_block.days:
            first, content, read_bytes = self._minute_block.read(path, before, calendar, start, stop)
        else:
            first, content = _read_bin_range(path, before[0], len(calendar), start, stop)
            read_bytes = len(content) + 4
        if content:
            result[first - start:first - start + len(content) // 4] = np.frombuffer(content, dtype="<f4")
        if stamp(path) != before:
            raise FrozenDatasetError("bin changed during read")
        self._bin_stamps[path] = before
        self.bytes_read += read_bytes
        self.read_receipts.append({"component": frequency, "symbol": symbol, "field": field, "trade_date": str(day),
                                   "slice_sha256": hashlib.sha256(content).hexdigest(), "observed_values": int(np.isfinite(result).sum())})
        # Metadata only; do not retain all full bin arrays for a history replay.
        if len(self._bin_stamps) > 100_000 or len(self.read_receipts) > 100_000:
            raise FrozenDatasetError("file input observation budget exceeded")
        return calendar[indices], result

    def daily_value(self, symbol: str, field: str, day: date) -> float | None:
        _, values = self.bin_slice(symbol, field, day)
        value = float(values[0])
        return value if math.isfinite(value) else None

    def calendar_rows(self, start: date, end: date):
        if start < self.calendar[0] or end > self.calendar[-1]:
            raise FrozenDatasetError("calendar reference gap is outside frozen coverage")
        days = set(self.calendar)
        return [(start + timedelta(days=i), start + timedelta(days=i) in days) for i in range((end-start).days+1)]

    def raw_daily_close_li(self, symbol: str, day: date):
        close = self.daily_value(symbol, "close", day)
        if close is None:
            return None
        factor = self.daily_value(symbol, "factor", day)
        if factor is None:
            raise FrozenDatasetError("observed daily close lacks its adjustment factor", symbol=symbol, trade_date=str(day))
        return raw_price_li(close, Decimal(str(factor)))

    def reference_rows(self, role: str, *parameters):
        """Rows for the existing reference algorithm, never another valuation rule."""
        if role == "current_close":
            day, symbols = parameters
            return [(symbol, value) for symbol in symbols if (value := self.raw_daily_close_li(symbol, day)) is not None]
        if role == "suspensions":
            return self.suspension_rows(*parameters)
        if role == "calendar":
            return self.calendar_rows(*parameters)
        if role == "previous_close":
            day, symbols = parameters
            end = day - timedelta(days=1)
            start = date.fromisoformat(self.factor_meta["start"])
            frame = self.h5("daily_pv", symbols, start, end, ["close", "factor"])
            result = []
            for symbol, group in frame.groupby(level="instrument", sort=False):
                observed = group.loc[group["close"].notna()]
                if not observed.empty:
                    row = observed.iloc[-1]
                    value = raw_price_li(row["close"], Decimal(str(row["factor"])))
                    result.append((symbol, observed.index[-1][0].date(), value))
            return result
        raise FrozenDatasetError("unsupported reference row contract", role=role)

    def raw_minute_rows(self, symbol: str, day: date) -> list[dict[str, Any]]:
        fields = ("open", "high", "low", "close", "volume", "amount", "factor")
        arrays = {}
        slots = None
        for field in fields:
            times, values = self.bin_slice(symbol, field, day, minute=True)
            if slots is not None and not times.equals(slots):
                raise FrozenDatasetError("minute fields have different calendars")
            slots, arrays[field] = times, values
        prices = np.column_stack([arrays[name] for name in fields[:4]])
        absent = np.isnan(prices).all(axis=1)
        invalid = ~absent & ~np.isfinite(prices).all(axis=1)
        if invalid.any():
            raise FrozenDatasetError("observed minute has partial OHLC", symbol=symbol, trade_date=str(day))
        rows = []
        for index in np.flatnonzero(~absent):
            factor = Decimal(str(float(arrays["factor"][index])))
            if not factor.is_finite() or factor <= 0:
                raise FrozenDatasetError("observed minute lacks an authoritative factor")
            row = {name: float(raw_price_li(float(arrays[name][index]), factor) / 1000) for name in fields[:4]}
            volume = float(arrays["volume"][index]) * float(factor) / 100
            amount = float(arrays["amount"][index])
            if not all(math.isfinite(value) and value >= 0 for value in (volume, amount)):
                raise FrozenDatasetError("observed minute lacks valid activity units")
            rows.append({"time": slots[index].to_pydatetime(), **row, "volume": volume, "amount": amount})
        self.assert_unchanged()
        if not rows:
            raise FrozenDatasetError("historical files returned no minute bars", reason_code="FROZEN_DATASET_MINUTE_MISSING",
                                     source="DATASET_FILES", symbol=symbol, trade_date=str(day))
        return rows

    def close(self):
        self._day_model_slices.clear()
        self._day_model_window = None
        self._day_model_bytes = 0
        self._verified.clear()
        self._bin_stamps.clear()
        self.read_receipts.clear()
        self._minute_calendar = None
