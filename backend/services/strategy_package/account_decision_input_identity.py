"""Compare consumed role inputs without treating audit re-certification as data.

This is an identity proof, not an input-readiness certification. Unknown
validation states stay unknown; the shared source/readiness checks still run.
Legacy receipts only support their original exact revision comparison.
"""
from datetime import date

from backend.services.trading_core.errors import DataUnavailableError
from .runtime_variant import canonical_json_sha256

SCHEMA = "account_role_database_input_identity_v1"
KEY = "database_input_identity"
_FIELDS = ("dataset", "trade_date", "data_revision", "validation_status", "scope_version", "rule_version")
_DIGESTS = ("source_routes_sha256", "market_sha256", "static_sha256", "universe_window_sha256")


def _unavailable(message):
    raise DataUnavailableError(message, context={"reason_code": "ACCOUNT_ROLE_INPUT_IDENTITY_MISMATCH"})


def _hash(value):
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def build_database_input_identity(*, capture, routes_sha256, market_sha256, static_sha256, members):
    if not isinstance(capture, dict) or capture.get("partition_refs") is None:
        _unavailable("Role database capture lacks partition version evidence")
    pins = capture["partition_refs"]
    if not isinstance(pins, list) or any(not isinstance(p, dict) or not isinstance(p.get("dataset"), str)
                                         or not isinstance(p.get("trade_date"), str) for p in pins):
        _unavailable("Role database capture has malformed partition identities")
    versions = [{k: p.get(k) for k in _FIELDS} for p in pins]
    versions.sort(key=lambda p: (p["dataset"], p["trade_date"]))
    identity = {
        "schema_version": SCHEMA, "capture_start": capture.get("start"), "capture_end": capture.get("end"),
        "source_routes_sha256": routes_sha256, "market_sha256": market_sha256, "static_sha256": static_sha256,
        "universe_window_sha256": canonical_json_sha256(
            [(str(day), sorted(codes)) for day, codes in sorted(members.items())]),
        "partition_versions": versions,
    }
    _validate(identity)
    return identity


def _validate(identity):
    expected = {"schema_version", "capture_start", "capture_end", "partition_versions", *_DIGESTS}
    if not isinstance(identity, dict) or set(identity) != expected or identity.get("schema_version") != SCHEMA:
        _unavailable("Role database input proof has an unsupported shape")
    if not all(_hash(identity[k]) for k in _DIGESTS):
        _unavailable("Role database input proof lacks consumed-input hashes")
    try:
        start, end = (date.fromisoformat(identity[k]) for k in ("capture_start", "capture_end"))
    except (TypeError, ValueError):
        _unavailable("Role database input proof lacks a valid capture interval")
    if start > end:
        _unavailable("Role database input proof has a reversed capture interval")
    pins = identity["partition_versions"]
    if not isinstance(pins, list) or not pins:
        _unavailable("Role database input proof has no partition evidence")
    seen = []
    for pin in pins:
        if not isinstance(pin, dict) or set(pin) != set(_FIELDS):
            _unavailable("Role database partition proof is incomplete")
        if not isinstance(pin["dataset"], str) or not pin["dataset"].strip():
            _unavailable("Role database partition lacks its dataset identity")
        try:
            day = date.fromisoformat(pin["trade_date"])
        except (TypeError, ValueError):
            _unavailable("Role database partition lacks its dated identity")
        if not start <= day <= end or type(pin["data_revision"]) is not int or pin["data_revision"] < 0:
            _unavailable("Role database partition version is unknown or outside its capture")
        seen.append((pin["dataset"], pin["trade_date"]))
    if seen != sorted(set(seen)):
        _unavailable("Role database partition proof contains duplicate or unordered identities")


def verify_role_input_identity(before, after):
    if before.get("source") != after.get("source"):
        _unavailable("Role phases changed their source")
    if before.get("source") != "DATABASE":
        return
    left, right = before.get(KEY), after.get(KEY)
    if KEY not in before and KEY not in after:
        if not _hash(before.get("database_revision")) or before["database_revision"] != after.get("database_revision"):
            _unavailable("Legacy role receipts cannot prove equal database revisions")
        return
    for receipt, identity in ((before, left), (after, right)):
        _validate(identity)
        if any(identity[k] != receipt.get(k) for k in _DIGESTS[:3]):
            _unavailable("Role input proof differs from its enclosing consumed-input receipt")
    if left != right:
        _unavailable("Role phases consumed different dated data, PIT membership or partition versions")
