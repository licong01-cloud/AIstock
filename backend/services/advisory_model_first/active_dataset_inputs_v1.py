"""Advisory inputs follow the shared publication; an operation keeps one identity."""
from dataclasses import dataclass
from datetime import date
import hashlib
import json
import os
from pathlib import Path
from threading import RLock

import pandas as pd

from backend.data_service.frozen_dataset import inside
from backend.services.dataset_release.shared_sector_context import (
    validate_membership_frame, validate_release_sw_l2_code_map,
)
from backend.services.quantevolver.qe_active_dataset_profile import (
    load_active_qe_profile, resolve_active_dataset_node_binding,
)
from backend.services.strategy_package.runtime_variant import canonical_json_sha256 as sha
from .errors import AdvisoryModelFirstError

PROFILE_ENV = "AISTOCK_ACTIVE_DATASET_PROFILE_PATH"
_LOCK = RLock()
_CACHED = None


def _invalid(message):
    raise AdvisoryModelFirstError(message, reason_code="ADVISORY_ACTIVE_DATASET_INPUT_INVALID")


def _profile_path():
    value = os.getenv(PROFILE_ENV, "").strip()
    if not value or not Path(value).is_absolute():
        _invalid("the shared active dataset publication is not configured")
    return Path(value)


def _read(path, expected=None):
    if path.is_symlink() or path.stat().st_size > 32 * 1024**2:
        _invalid("published input metadata is linked or exceeds its bounded size")
    body = path.read_bytes()
    digest = hashlib.sha256(body).hexdigest()
    if expected is not None and digest != expected:
        _invalid("published input content differs from its producer pin")
    return body, digest


@dataclass(frozen=True)
class ActiveDatasetInputsV1:
    profile: object
    code_map_payload: dict
    code_map: dict
    membership: object
    history: tuple
    pins: tuple
    receipt: dict
    manifest_stamp: tuple

    @property
    def identity(self):
        return sha(self.receipt)

    def verify_unchanged(self):
        if _profile_path() != self.profile.profile_path:
            _invalid("the global dataset publication locator changed during consumption")
        _read(self.profile.profile_path, self.profile.profile_sha256)
        manifest = self.profile.controller_candidate_root / "qe_dataset_manifest.json"
        if _stamp(manifest) != self.manifest_stamp:
            _invalid("the verified global manifest changed after publication binding")
        for path, digest, _size in self.pins:
            _read(path, digest)
        _read(self.profile.profile_path, self.profile.profile_sha256)

    def classification(self, symbol, day):
        """Dated membership never fabricates a historical first-publication clock."""
        frame = self.membership
        rows = frame.loc[frame.instrument.eq(symbol) & frame.start_date.le(day) & frame.end_date.ge(day)]
        if rows.empty:
            return None, None, "classification_authority_unavailable"
        if len(rows) != 1:
            _invalid("published company classification has conflicting effective intervals")
        identity = int(rows.iloc[0].l2_code_id)
        code = next((code for code, value in self.code_map.items() if value == identity), None)
        if code is None:
            _invalid("published classification uses an undeclared industry code")
        matches = []
        for row in self.history:
            if row["canonical_symbol"] != symbol or row["published_l2_code"] != code:
                continue
            start = date.fromisoformat(row["effective_from"])
            end = date.fromisoformat(row["effective_to"]) if row.get("effective_to") else date.max
            if not start <= day <= end or row.get("taxonomy_version") != "SW2021":
                continue
            clock = row.get("known_from")
            if not clock or row.get("knowledge_time_quality") == "FIRST_PUBLICATION_UNVERIFIED":
                continue
            known = date.fromisoformat(clock)
            if known <= day:
                matches.append(known)
        if not matches:
            return None, None, "classification_knowledge_time_unverified"
        if len(set(matches)) != 1:
            _invalid("published classification has conflicting historical knowledge clocks")
        return code, matches[0], None


def _stamp(path):
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def load_active_dataset_inputs_v1():
    """No per-module locator or legacy-path fallback; refresh on global publication."""
    global _CACHED
    path = _profile_path()
    _body, digest = _read(path)
    with _LOCK:
        if (_CACHED is not None and _CACHED.profile.profile_path == path
                and _CACHED.profile.profile_sha256 == digest):
            _CACHED.verify_unchanged()
            return _CACHED
        profile = load_active_qe_profile()
        if profile is None or profile.profile_path != path or profile.profile_sha256 != digest:
            _invalid("global dataset publication changed while resolving its shared contract")
        root = profile.controller_candidate_root
        manifest_path = inside(root, "qe_dataset_manifest.json")
        # The shared loader verifies the (potentially large) release manifest.
        # Consume its public sector pins, never parse another copy per operation.
        manifest_stamp = _stamp(manifest_path)
        sector = profile.raw["components"]["sector_context_pins"]
        component = Path(sector["component_root"])
        pins = []

        def declared(relative, expected=None):
            if not isinstance(expected, str) or len(expected) != 64:
                _invalid("global industry metadata has no published content pin")
            file = inside(root, relative)
            body, content_hash = _read(file, expected)
            pins.append((file, content_hash, len(body)))
            return body

        map_path = (component / sector["code_map_file"]).as_posix()
        member_path = (component / sector["membership_file"]).as_posix()
        map_body = declared(map_path, sector["code_map_sha256"])
        code_map_payload = json.loads(map_body)
        mapping = validate_release_sw_l2_code_map(code_map_payload)
        declared(member_path, sector["membership_sha256"])
        members = pd.read_parquet(inside(root, member_path))
        validate_membership_frame(members, id_to_code=mapping.id_to_code)
        members = members.copy()
        for key in ("start_date", "end_date"):
            members[key] = pd.to_datetime(members[key]).dt.date
        component_receipt = json.loads(declared((component / sector["receipt_file"]).as_posix(), sector["receipt_sha256"]))
        history_pin = component_receipt["industry_history"]
        history_path = (component / history_pin["path"]).as_posix()
        history = json.loads(declared(history_path, history_pin["sha256"]))
        receipt = dict(schema_version="advisory_active_dataset_inputs_v1", release_id=profile.release_id,
                       generation=profile.generation, cutoff=profile.cutoff.isoformat(),
                       profile_sha256=digest, dataset_manifest_sha256=profile.raw["components"]["dataset_manifest_sha256"],
                       component_hashes={str(file.relative_to(root)).replace("\\", "/"): value
                                         for file, value, _size in pins},
                       classification_knowledge_time_inferred=False)
        loaded = ActiveDatasetInputsV1(profile, code_map_payload, dict(mapping.code_to_id), members,
                                       tuple(history["effective_intervals"]), tuple(pins), receipt, manifest_stamp)
        loaded.verify_unchanged()
        _CACHED = loaded
        return loaded


def freeze_global_minute_source_v1(*, node_id="wsl2-5080"):
    """New minute research requests use a published node binding, never a local default."""
    inputs = load_active_dataset_inputs_v1()
    node = resolve_active_dataset_node_binding(node_id=node_id)
    if (node is None or node.get("profile_sha256") != inputs.profile.profile_sha256
            or node.get("release_id") != inputs.profile.release_id or not node.get("qlib_minute_path")):
        _invalid("global minute node resolution changed publication or omitted the provider")
    inputs.verify_unchanged()
    return dict(provider_uri=node["qlib_minute_path"],
                snapshot_id=inputs.profile.release_id,
                dataset_binding=dict(inputs.receipt, minute_provider_uri=node["qlib_minute_path"], node_id=node_id,
                                     minute_pins=dict(inputs.profile.raw["components"]["minute_pins"])))
