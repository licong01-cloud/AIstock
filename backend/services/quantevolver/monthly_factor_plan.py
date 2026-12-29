"""Pure validation of resolved monthly factor inputs."""
import base64
import zlib
import os
import hashlib
import json
from datetime import date


def resolve_monthly_plan(node_id, params, *, read_verified_pit=None):
    """Read the active profile once, including when activation races the preview."""
    from ..dataset_release.active_task_binding import freeze_active_dataset_task_binding
    from .qe_active_dataset_profile import (
        _calendar_dates,
        load_active_qe_profile,
        resolve_active_dataset_consumer_binding,
    )

    profile = load_active_qe_profile()
    if profile is None:
        raise ValueError("active profile unavailable")
    envelope = freeze_active_dataset_task_binding(
        consumer_id="factor_research",
        node_id=node_id,
        resolver=lambda **scope: resolve_active_dataset_consumer_binding(profile=profile, **scope),
    )
    if not read_verified_pit:
        from .qe_active_dataset_profile import validate_controller_snapshot
        validate_controller_snapshot(profile)
    calendar = list(_calendar_dates(profile))
    if not calendar or calendar != sorted(set(calendar)):
        raise ValueError("empty or non-monotone calendar")
    end = profile.defaults["backtest_end"]
    if date.fromisoformat(end) not in calendar:
        raise ValueError("backtest_end absent from release calendar")
    if read_verified_pit:
        pit = read_verified_pit(envelope["binding"])
    else:
        pit = freeze_authority(profile)
        pit["calendar"] = [day.isoformat() for day in calendar]
        pit["calendar_digest"] = digest(pit["calendar"])
        pit["profile_sha256"] = envelope["profile_sha256"]
        pit.update(paths(envelope))
        if profile.cutoff.isoformat() != envelope["cutoff"]:
            raise ValueError("release cutoff differs from consumer binding")

    snapshot = dict(
        release_id=envelope["release_id"],
        manifest_sha256=envelope["dataset_manifest_sha256"],
        pit_version=pit["pit_version"],
        universe_key=pit["universe_key"],
        rule_digest=pit["rule_digest"],
        calendar_start=calendar[0].isoformat(),
        calendar_end=calendar[-1].isoformat(),
        backtest_end=end,
        start_date=profile.defaults["train_start"],
    )
    snapshot.update({key: pit[key] for key in EXTRA if key in pit})
    return {**monthly_plan(snapshot, params), "dataset_binding": envelope,
            **{key: pit[key] for key in ("calendar", "snapshot", "manifest") if key in pit}}


def monthly_plan(snapshot, params):
    identity = {}
    for key in ("release_id", "manifest_sha256", "pit_version", "universe_key",
                "rule_digest", "calendar_start", "calendar_end", "backtest_end", "start_date"):
        value = snapshot.get(key)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(key)
        identity[key] = value
    identity.update({key: snapshot[key] for key in EXTRA if key in snapshot})
    first, start, end, last = (
        date.fromisoformat(identity[key]) for key in
        ("calendar_start", "start_date", "backtest_end", "calendar_end")
    )
    if not first <= start <= end <= last:
        raise ValueError("outside release calendar")
    if identity["universe_key"].lower().startswith("filtered_pool_"):
        raise ValueError("static pool")
    identity["execution"] = "TWAP"
    encoded = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()
    identity["binding_digest"] = hashlib.sha256(encoded).hexdigest()
    identity["source"] = "factor_research"
    for key in ("target_end", "end_date", "as_of_date", "data_date", "window_backtest_end"):
        identity[key] = identity["backtest_end"]
    identity["window_train_start"] = identity["start_date"]
    for key in ("dataset_binding", "monthly_binding", "pool", "pool_key", "stock_pool", "universe",
                "dataset_profile_path", "stock_universe", "legacy_pool", "pool_id", "universe_mode",
                "instruments", "universe_filter", "dataset_override", "dataset_root"):
        if key in params:
            raise ValueError(f"unauthorized override: {key}")
    for key in ("execution_mode", "execution_method", "trade_price"):
        if params.get(key) not in (None, "TWAP"):
            raise ValueError(f"execution must use TWAP: {key}")
    if any(key.lower().endswith("_pool") or key.lower().startswith("filtered_pool_") for key in params):
        raise ValueError("static pool override")
    for key, expected in identity.items():
        if key in params and params[key] is not None and params[key] != expected:
            if key == "binding_digest":
                from .factor_identity import BindingConflict
                raise BindingConflict("legacy_binding_mismatch", reason="refresh preview: binding_digest")
            raise ValueError(f"refresh preview: {key}")
    return identity


def cache_delta(plan, definitions, records, moneyflow):
    groups = {key: [] for key in ("disabled", "constant", "immature", "missing", "failed", "ready")}
    for factor_id, definition in definitions.items():
        state = definition["state"]
        if state in ("disabled", "constant", "immature"):
            groups[state].append(factor_id)
            continue
        if state != "enabled":
            raise ValueError(state)
        record = records.get(factor_id, {})
        if (not definition.get("digest") or not moneyflow
                or record.get("binding_digest") != plan["binding_digest"]
                or record.get("moneyflow") != moneyflow
                or record.get("definition_digest") != definition["digest"]):
            groups["missing"].append(factor_id)
        elif record.get("status") != "SUCCESS":
            groups["failed"].append(factor_id)
        else:
            groups["ready"].append(factor_id)
    return groups

EXTRA = ("pit_digest", "profile_sha256", "calendar_digest", "factor_data_dir",
         "qlib_bin_path", "formal_digest", "authority_generation")


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def paths(envelope):
    from ..dataset_release.active_task_binding import frozen_dataset_environment

    env = frozen_dataset_environment(envelope)
    return dict(factor_data_dir=env["RDAGENT_FACTOR_DATA_WSL"], qlib_bin_path=env["QE_QLIB_DATA_PATH"])


def freeze_authority(profile):
    from ...db.pg_pool import get_conn
    from ..canonical_equity_pit import CanonicalPitAuthorityResolver, require_dataset_runtime_pit_policy
    from ..dataset_release.cas_store import canonical_json_bytes
    from ..dataset_release.pit import (
        DATASET_CANDIDATE_MANIFEST_SCHEMA, build_dataset_pit_binding, freeze_pit_snapshot,
    )

    resolver = CanonicalPitAuthorityResolver()
    authority = resolver.resolve_live_binding()
    policy = require_dataset_runtime_pit_policy(profile.raw, authority)
    start = date.fromisoformat(profile.defaults["train_start"])
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT ts_code, eligible_start, eligible_end, entry_reason, exit_reason
            FROM market.stock_universe_pit_spans
            WHERE universe_key = %s AND eligible_start <= %s AND eligible_end >= %s
              AND rule_version = %s
            ORDER BY ts_code, eligible_start
        """, (authority.universe_key, profile.cutoff, start, authority.rule_version))
        rows = cur.fetchall()
    if isinstance(rows, list) and rows and hasattr(rows[0], "keys"):
        rows = [dict(row) for row in rows]
    if not rows or resolver.resolve_live_binding() != authority:
        raise ValueError("PIT unavailable or activation changed")
    snapshot = freeze_pit_snapshot(
        rows, universe_key=authority.universe_key, rule_version=authority.rule_version,
        scope_start=start, cutoff=profile.cutoff, state_identity=authority.authority_id,
        source_fingerprint_sha256=authority.state_source_digest,
        parameter_hash=authority.rule_parameters_digest,
        state_start=authority.coverage_start, state_end=authority.coverage_end,
    )
    binding = build_dataset_pit_binding(snapshot, release_id=profile.release_id,
                                        rolling_cutoff_spans_sha256=snapshot.spans_sha256)
    manifest = dict(schema_version=DATASET_CANDIDATE_MANIFEST_SCHEMA, scope="full",
                    release_id=profile.release_id, cutoff=profile.cutoff.isoformat(),
                    artifact_root=profile.raw["components"]["dataset_manifest_sha256"],
                    pit_binding=binding.as_dict())
    return dict(pit_version=authority.rule_version, universe_key=authority.universe_key,
                rule_digest=authority.rule_parameters_digest, pit_digest=snapshot.spans_sha256,
                authority_generation=policy["activation_generation"], manifest=manifest,
                formal_digest=hashlib.sha256(canonical_json_bytes(manifest)).hexdigest(),
                snapshot=base64.b64encode(zlib.compress(snapshot.canonical_bytes())).decode())


def require_preview(options):
    if not options.get("binding_digest") or not options.get("release_id"):
        raise ValueError("refresh preview: binding_digest and release_id required")


def current_plan(options):
    node = options.get("node_id") or os.getenv("AISTOCK_DEFAULT_GPU_NODE_ID", "wsl2-5080")
    return resolve_monthly_plan(node, options)


def preview(plan):
    return {k: v for k, v in plan.items() if k not in ("dataset_binding", "snapshot", "manifest", "calendar")}


def frozen_job_identity(summary):
    keys = ("release_id", "manifest_sha256", "binding_digest", "target_end", "end_date",
            "as_of_date", "data_date", "universe_key", "pit_version", "backtest_end",
            "cache_generation", "catalog_digest", "matrix_batch", "execution_binding_digest",
            "cache_binding_digest", "publication_binding_digest", "published_generation", "publication")
    return {key: summary[key] for key in keys if key in summary}


def verify_worker(payload):
    from ..canonical_pit_dataset_consumer import FormalDatasetUsage
    from ..dataset_release.active_task_binding import require_monthly_task_envelope
    from .factor_universe_mask_service import FactorUniverseMaskService

    plan = payload["monthly_binding"]
    if not set(EXTRA).issubset(plan):
        raise ValueError("incomplete frozen release")
    envelope = require_monthly_task_envelope(payload, node_id=plan["dataset_binding"]["node_id"])
    if (envelope["release_id"] != plan["release_id"]
            or envelope["dataset_manifest_sha256"] != plan["manifest_sha256"]
            or envelope["profile_sha256"] != plan["profile_sha256"]
            or envelope["cutoff"] != plan["manifest"]["cutoff"]
            or plan["manifest"]["release_id"] != plan["release_id"]
            or plan["manifest"]["artifact_root"] != plan["manifest_sha256"]
            or paths(envelope) != {k: plan[k] for k in paths(envelope)}
            or plan["calendar_digest"] != digest(plan["calendar"])
            or plan["backtest_end"] not in plan["calendar"]):
        raise ValueError("frozen dataset mismatch")
    from ..canonical_equity_pit import CANONICAL_PIT_UNIVERSE_KEY, canonical_rule_parameters_digest

    if (plan["universe_key"] != CANONICAL_PIT_UNIVERSE_KEY
            or plan["rule_digest"] != canonical_rule_parameters_digest()
            or plan["pit_version"] != plan["manifest"]["pit_binding"]["rule_version"]):
        raise ValueError("PIT authority mismatch")
    if (plan["calendar"][0] != plan["calendar_start"] or plan["calendar"][-1] != plan["calendar_end"]
            or sorted(set(plan["calendar"])) != plan["calendar"]):
        raise ValueError("worker calendar differs from release bounds")
    expected = monthly_plan(plan, preview(plan))
    for key, value in expected.items():
        if payload.get(key) != value or plan.get(key) != value:
            raise ValueError(f"worker binding mismatch: {key}")
    mask = FactorUniverseMaskService.from_formal_release(
        release_manifest=plan["manifest"], expected_manifest_digest=plan["formal_digest"],
        usage_mode=FormalDatasetUsage.TRAINING,
        frozen_snapshot=json.loads(zlib.decompress(base64.b64decode(plan["snapshot"]))),
    )
    if mask.frozen_spans_digest != plan["pit_digest"]:
        raise ValueError("PIT digest mismatch")
    return mask


def publication_address(bound, *, matrix_batch=None, current=False):
    """The execution namespace and cache namespace need not be the same."""
    plan = bound["monthly_binding"]
    source = bound.get("source_cache") or {}
    owner = source.get("source_binding_digest") or plan.get("binding_digest")
    address = dict(execution_binding_digest=plan.get("binding_digest"), cache_binding_digest=owner,
                   binding_digest=owner, publication_binding_digest=owner)
    if matrix_batch or current:
        ref = dict(binding_digest=owner, cache_generation=bound["cache_generation"])
        if matrix_batch:
            ref.update(matrix_batch=str(matrix_batch), catalog_digest=bound["catalog_digest"])
        address.update(ref, publication=ref)
    return address


def terminal_publication(result, *, matrix=False):
    fields = ("binding_digest", "cache_generation") + (("catalog_digest", "matrix_batch") if matrix else ())
    ref = {key: result[key] for key in fields if result.get(key)}
    if len(ref) != len(fields):
        return {}
    address = dict(ref, publication_binding_digest=ref["binding_digest"],
                   cache_binding_digest=ref["binding_digest"], publication=ref)
    if result.get("published_generation"):
        address["published_generation"] = result["published_generation"]
    if result.get("execution_binding_digest"):
        address["execution_binding_digest"] = result["execution_binding_digest"]
    return address
