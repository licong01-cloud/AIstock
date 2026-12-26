"""Close-sync and cleanup plans. Resolve shared hooks on the invoking CLI module."""
from __future__ import annotations

from pathlib import Path
from typing import Any

import sys

workflow = sys.modules["scripts.aistock_issue_workflow"]


def _close_sync_bug_snapshot(
    *,
    bug_id: str,
    source_pr_url: str,
    merge_commit: str | None,
    issue_json: str | None = None,
) -> dict[str, Any] | None:
    candidates: list[dict[str, Any]] = []
    seen: set[str] = set()

    def add_candidate(record: dict[str, Any], path_label: str, source: str, root: Path | None = None) -> None:
        key = f"{source}:{path_label}"
        if key in seen:
            return
        seen.add(key)
        candidates.append({"record": record, "path": path_label, "source": source, "root": str(root) if root else None})

    if issue_json:
        path = Path(issue_json)
        if path.exists():
            try:
                add_candidate(workflow._load_json(path), str(path), "issue_json", path.parent)
            except workflow.WorkflowError:
                pass

    try:
        record, path = workflow.find_bug_record(bug_id=bug_id)
        add_candidate(record, workflow._repo_rel(path, workflow.REPO_ROOT), "current_worktree", workflow.REPO_ROOT)
    except workflow.WorkflowError:
        pass

    canonical = workflow._canonical_root()
    if canonical.exists():
        found = workflow._find_bug_record_in_root(canonical, bug_id)
        if found:
            record, path = found
            add_candidate(record, workflow._repo_rel(path, canonical), "canonical_root", canonical)

    local_match: dict[str, Any] | None = None
    for candidate in candidates:
        if workflow._bug_record_matches_close_sync(
            candidate["record"],
            source_pr_url=source_pr_url,
            merge_commit=merge_commit,
            allow_source_pr_direct_close=bool(candidate["record"].get("closed_in_source_pr")),
        ):
            local_match = candidate
            break

    ref_root = canonical if canonical.exists() else workflow.REPO_ROOT
    fetch = workflow._fetch_origin_main_for_close_sync(ref_root)
    found_in_ref = workflow._find_bug_record_in_git_ref(bug_id, ref="origin/main", cwd=ref_root)
    if found_in_ref:
        record, path_label = found_in_ref
        if workflow._bug_record_matches_close_sync(
            record,
            source_pr_url=source_pr_url,
            merge_commit=merge_commit,
            allow_source_pr_direct_close=True,
        ):
            return {
                "record": record,
                "path": path_label,
                "source": "origin_main_ref",
                "root": str(ref_root),
                "fetch": fetch,
            }
    return local_match


def _close_sync_is_complete(
    *,
    bug_id: str,
    source_pr_url: str,
    merge_commit: str | None,
    issue_json: str | None = None,
) -> dict[str, Any] | None:
    """Return a completed close-sync marker when BUG JSON already reflects this source PR."""
    snapshot = workflow._close_sync_bug_snapshot(
        bug_id=bug_id,
        source_pr_url=source_pr_url,
        merge_commit=merge_commit,
        issue_json=issue_json,
    )
    if not snapshot:
        return None
    record = snapshot["record"]
    status = str(record.get("status") or "").strip().lower()
    record_commit = str(record.get("fix_commit") or "").strip()
    expected_commit = str(merge_commit or "").strip()

    marker = {
        "workflow_gate": "already_close_synced",
        "bug_id": bug_id,
        "registry_root": str(snapshot.get("root") or workflow.REPO_ROOT),
        "source_bug_json": snapshot["path"],
        "updated_bug_json": snapshot["path"],
        "merged_pr": source_pr_url,
        "merge_commit": record_commit or expected_commit or None,
        "current_status": status,
        "snapshot_source": snapshot["source"],
        "production_gates": {
            "production_backend_dependency_gate": record.get("production_backend_dependency_gate"),
            "production_ddl_gate": record.get("production_ddl_gate"),
            "production_frontend_dependency_gate": record.get("production_frontend_dependency_gate"),
        },
        "reason": "bug_json_already_fixed_for_source_pr",
    }
    if snapshot.get("fetch"):
        marker["origin_main_fetch"] = snapshot["fetch"]
    stale = workflow._stale_pr_check_for_bug(bug_id)
    source_pr_number = workflow._pr_number_from_url(source_pr_url)
    merged_close_sync_prs = []
    open_close_sync_prs = []
    for item in stale.get("merged_prs") or []:
        if workflow._looks_like_close_sync_pr_for_source(
            item,
            source_pr_number=source_pr_number,
            source_pr_url=source_pr_url,
        ):
            merged_close_sync_prs.append(item)
    for item in stale.get("open_prs") or []:
        if workflow._looks_like_close_sync_pr_for_source(
            item,
            source_pr_number=source_pr_number,
            source_pr_url=source_pr_url,
        ):
            open_close_sync_prs.append(item)
    marker["stale_pr_check"] = stale
    marker["merged_close_sync_prs"] = merged_close_sync_prs
    marker["open_close_sync_prs"] = open_close_sync_prs
    if merged_close_sync_prs:
        marker["close_sync_pr"] = merged_close_sync_prs[0]
    if open_close_sync_prs:
        marker["open_close_sync_pr"] = open_close_sync_prs[0]
    return marker


def _looks_like_close_sync_pr_for_source(
    item: dict[str, Any],
    *,
    source_pr_number: int | None,
    source_pr_url: str,
) -> bool:
    number = int(item.get("number") or 0)
    title = str(item.get("title") or "").lower()
    body = str(item.get("body") or "")
    if source_pr_number and number == source_pr_number:
        return False
    if "close-sync" not in title and "close sync" not in title:
        return False
    if source_pr_url and source_pr_url in body:
        return True
    if source_pr_number and workflow.re.search(rf"(?:#|/pull/){source_pr_number}\b", body):
        return True
    # Older PR list payloads and tests may not include body. The title and BUG search still identify the retry target.
    return not body.strip()


def _close_sync_pr_in_progress_marker(
    *,
    bug_id: str,
    source_pr_url: str,
    merge_commit: str | None,
) -> dict[str, Any] | None:
    """Return an existing close-sync PR marker even before BUG JSON reaches origin/main."""
    stale = workflow._stale_pr_check_for_bug(bug_id)
    if stale.get("status") == "unavailable":
        raise workflow.WorkflowError(
            "cannot verify whether a close-sync PR already exists; refusing duplicate creation: "
            + str(stale.get("error") or "GitHub PR state unavailable")
        )
    source_pr_number = workflow._pr_number_from_url(source_pr_url)
    open_close_sync_prs = [
        item
        for item in stale.get("open_prs") or []
        if workflow._looks_like_close_sync_pr_for_source(
            item,
            source_pr_number=source_pr_number,
            source_pr_url=source_pr_url,
        )
    ]
    if not open_close_sync_prs:
        return None
    pr = open_close_sync_prs[0]
    return {
        "workflow_gate": "close_sync_pr_open",
        "bug_id": bug_id,
        "registry_root": str(workflow.REPO_ROOT),
        "source_bug_json": None,
        "updated_bug_json": None,
        "merged_pr": source_pr_url,
        "merge_commit": merge_commit,
        "current_status": "unknown",
        "snapshot_source": "open_close_sync_pr",
        "reason": "existing_open_close_sync_pr_for_source",
        "stale_pr_check": stale,
        "open_close_sync_prs": open_close_sync_prs,
        "open_close_sync_pr": pr,
    }


def _close_sync_commit_already_merged(close_sync: dict[str, Any]) -> dict[str, Any]:
    pr = close_sync.get("close_sync_pr") or {}
    pr_url = str(pr.get("url") or "").strip()
    return {
        "workflow_gate": "already_merged",
        "reason": "close_sync_already_persisted",
        "branch": pr.get("headRefName"),
        "pr_url": pr_url or None,
        "commit": close_sync.get("merge_commit"),
    }


def _close_sync_commit_existing_open_pr(close_sync: dict[str, Any]) -> dict[str, Any]:
    pr = close_sync.get("open_close_sync_pr") or {}
    pr_url = str(pr.get("url") or "").strip()
    return {
        "workflow_gate": "pr_opened",
        "reason": "existing_open_close_sync_pr",
        "branch": pr.get("headRefName"),
        "pr_url": pr_url or None,
        "commit": close_sync.get("merge_commit"),
    }


def _close_sync_commit_needs_persistence(close_sync: dict[str, Any]) -> dict[str, Any]:
    return {
        "workflow_gate": "blocked",
        "reason": "close_sync_bug_json_fixed_but_not_persisted_to_origin_main",
        "blocking": [
            "BUG JSON is already fixed in the current close-sync snapshot, but no merged or open close-sync PR was found."
        ],
        "commit": close_sync.get("merge_commit"),
    }


def _merge_close_sync_pr_if_ready(
    *,
    bug_id: str,
    close_sync_commit: dict[str, Any],
    auto_merge: bool,
) -> dict[str, Any]:
    pr_url = str(close_sync_commit.get("pr_url") or "").strip()
    if not pr_url:
        return {
            "workflow_gate": "skipped",
            "reason": "missing_close_sync_pr_url",
            "auto_merge": auto_merge,
        }
    if not auto_merge:
        return {
            "workflow_gate": "ready_for_merge",
            "auto_merge": False,
            "pr_url": pr_url,
            "next_command": f"gh pr merge {pr_url} --squash",
        }
    try:
        # Metadata-only CI is normally short: poll early without extending the
        # existing total wait budget or weakening exact-HEAD required checks.
        result = workflow._merge_pr_if_ready_for_bug(
            bug_id,
            pr_url,
            required_check_attempts=16,
            required_check_delay_seconds=30,
            adaptive_required_checks=True,
        )
    except workflow.WorkflowError as exc:
        return {
            "workflow_gate": "blocked",
            "auto_merge": True,
            "pr_url": pr_url,
            "blocking": [str(exc)],
            "next_command": (
                f"python scripts/aistock_issue_workflow.py watch-ci --bug-id {bug_id} "
                f"--pr-url {pr_url} --attempts 16 --delay-seconds 30"
            ),
        }
    return {
        "workflow_gate": "merged",
        "auto_merge": True,
        "pr_url": pr_url,
        "merge": result,
        "merge_commit": workflow._merge_commit_from_pr_check(result.get("verified")) if isinstance(result, dict) else None,
    }


def _path_differs_from_canonical_root(path: Path) -> bool:
    canonical = workflow._canonical_root()
    try:
        return path.resolve() != canonical.resolve()
    except OSError:
        return path != canonical


def _close_sync_worktree_for_cleanup(
    *,
    branch: str,
    close_sync_commit: dict[str, Any],
) -> str | None:
    root_text = str(close_sync_commit.get("root") or "").strip()
    if root_text:
        root_path = Path(root_text)
        if workflow._path_differs_from_canonical_root(root_path):
            return str(root_path)
    discovered = workflow._registered_worktree_for_branch(branch, cwd=workflow._canonical_root()) if branch else None
    if discovered and workflow._path_differs_from_canonical_root(discovered):
        return str(discovered)
    return None


def _build_close_sync_cleanup_after_merge_plan(
    *,
    bug_id: str,
    close_sync_commit: dict[str, Any],
    close_sync_pr_merge: dict[str, Any],
    cleanup: bool,
    apply: bool,
    sync_root: bool = False,
    verified_pr_check: dict[str, Any] | None = None,
    preflight_fetch: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    if not cleanup or close_sync_pr_merge.get("workflow_gate") not in {"merged", "already_merged"}:
        return None
    branch = str(close_sync_commit.get("branch") or "").strip()
    worktree = workflow._close_sync_worktree_for_cleanup(
        branch=branch,
        close_sync_commit=close_sync_commit,
    )
    if not branch or not worktree:
        return None
    return workflow.build_cleanup_after_merge_plan(
        branch=branch,
        bug_id=bug_id,
        worktree=worktree,
        pr_url=close_sync_commit.get("pr_url") or close_sync_pr_merge.get("pr_url"),
        apply=bool(apply and close_sync_pr_merge.get("auto_merge")),
        sync_root=sync_root,
        verified_pr_check=verified_pr_check,
        preflight_fetch=preflight_fetch,
    )


def _cleanup_root_sync_deferred_payload(
    plan: dict[str, Any] | None,
    *,
    phase: str,
) -> dict[str, Any] | None:
    if not plan or plan.get("workflow_gate") != "blocked":
        return None
    blocking = [str(item) for item in plan.get("blocking") or [] if str(item).strip()]
    if not blocking or any("canonical root is dirty and not synced to origin/main" not in item for item in blocking):
        return None
    root = str(plan.get("canonical_root") or workflow._canonical_root())
    return {
        "schema_version": "aistock_merge_finalizer_root_sync_deferred_v1",
        "workflow_gate": "deferred",
        "phase": phase,
        "reason": "canonical_root_dirty_not_synced_to_origin_main",
        "blocking": blocking,
        "canonical_root": root,
        "root_dirty_files": plan.get("root_dirty_files") or [],
        "unrelated_root_dirty_files": plan.get("unrelated_root_dirty_files") or [],
        "origin_equivalent_dirty_files": plan.get("origin_equivalent_dirty_files") or [],
        "root_git": plan.get("root_git") or {},
        "next_actions": ["resolve_or_commit_unrelated_root_dirty_files", "fast_forward_canonical_root_main"],
        "next_commands": [
            f'git -C "{root}" fetch origin --prune',
            f'git -C "{root}" merge --ff-only origin/main',
        ],
    }


def _build_cleanup_after_merge_plan_with_root_sync_deferral(
    *,
    phase: str,
    branch: str,
    bug_id: str,
    worktree: str | None,
    pr_url: str | None,
    apply: bool,
    sync_root: bool,
    source_merge_receipt: dict[str, Any] | None = None,
    source_receipt_path: str | None = None,
    verified_pr_check: dict[str, Any] | None = None,
    preflight_fetch: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    cleanup_kwargs: dict[str, Any] = {
        "branch": branch,
        "bug_id": bug_id,
        "worktree": worktree,
        "pr_url": pr_url,
        "apply": apply,
        "sync_root": sync_root,
        "verified_pr_check": verified_pr_check,
        "preflight_fetch": preflight_fetch,
    }
    if source_merge_receipt is not None:
        cleanup_kwargs["source_merge_receipt"] = source_merge_receipt
    if source_receipt_path:
        cleanup_kwargs["source_receipt_path"] = source_receipt_path
    try:
        plan = workflow.build_cleanup_after_merge_plan(**cleanup_kwargs)
    except workflow.CleanupBlockedError as exc:
        if not (apply and sync_root and "canonical root is dirty and not synced to origin/main" in str(exc)):
            raise
        plan = exc.payload
    deferred = workflow._cleanup_root_sync_deferred_payload(plan, phase=phase) if sync_root else None
    if not deferred:
        return plan, None
    retry_kwargs = dict(cleanup_kwargs)
    retry_kwargs["sync_root"] = False
    retry_kwargs["preflight_fetch"] = plan.get("pre_cleanup_fetch")
    retry_kwargs["verified_pr_check"] = (plan.get("merge_verification") or {}).get("pr_check") or verified_pr_check
    retry = workflow.build_cleanup_after_merge_plan(**retry_kwargs)
    retry.setdefault("warnings", []).append(
        "canonical root sync deferred; cleanup retried without --sync-root to avoid blocking safe aftercare"
    )
    deferred["retry_without_root_sync"] = {
        "workflow_gate": retry.get("workflow_gate"),
        "branch": retry.get("branch"),
        "worktree": retry.get("worktree"),
        "sync_root": retry.get("sync_root"),
        "blocking": retry.get("blocking") or [],
    }
    return retry, deferred


def _build_close_sync_cleanup_after_merge_plan_with_root_sync_deferral(
    *,
    bug_id: str,
    close_sync_commit: dict[str, Any],
    close_sync_pr_merge: dict[str, Any],
    cleanup: bool,
    apply: bool,
    sync_root: bool = False,
    verified_pr_check: dict[str, Any] | None = None,
    preflight_fetch: dict[str, Any] | None = None,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    try:
        plan = workflow._build_close_sync_cleanup_after_merge_plan(
            bug_id=bug_id,
            close_sync_commit=close_sync_commit,
            close_sync_pr_merge=close_sync_pr_merge,
            cleanup=cleanup,
            apply=apply,
            sync_root=sync_root,
            verified_pr_check=verified_pr_check,
            preflight_fetch=preflight_fetch,
        )
    except workflow.CleanupBlockedError as exc:
        if not (apply and sync_root and "canonical root is dirty and not synced to origin/main" in str(exc)):
            raise
        plan = exc.payload
    deferred = workflow._cleanup_root_sync_deferred_payload(plan, phase="close_sync_cleanup") if sync_root else None
    if not deferred:
        return plan, None
    retry = workflow._build_close_sync_cleanup_after_merge_plan(
        bug_id=bug_id,
        close_sync_commit=close_sync_commit,
        close_sync_pr_merge=close_sync_pr_merge,
        cleanup=cleanup,
        apply=apply,
        sync_root=False,
        verified_pr_check=(plan.get("merge_verification") or {}).get("pr_check") or verified_pr_check,
        preflight_fetch=plan.get("pre_cleanup_fetch"),
    )
    if retry:
        retry.setdefault("warnings", []).append(
            "canonical root sync deferred; close-sync cleanup retried without --sync-root"
        )
        deferred["retry_without_root_sync"] = {
            "workflow_gate": retry.get("workflow_gate"),
            "branch": retry.get("branch"),
            "worktree": retry.get("worktree"),
            "sync_root": retry.get("sync_root"),
            "blocking": retry.get("blocking") or [],
        }
    return retry, deferred


def _pending_restart_ledger_path(root: Path | None = None) -> Path:
    base = root if root is not None else (workflow._canonical_root() if workflow._canonical_root().exists() else workflow.REPO_ROOT)
    return base / workflow.WORKFLOW_ROOT / "pending_restart_verify.json"


def _load_pending_restart_ledger(root: Path | None = None) -> dict[str, Any]:
    path = workflow._pending_restart_ledger_path(root)
    if not path.exists():
        return {"schema_version": "aistock_pending_restart_verify_ledger_v1", "updated_at": None, "entries": {}}
    try:
        data = workflow._load_json(path)
    except workflow.WorkflowError:
        return {"schema_version": "aistock_pending_restart_verify_ledger_v1", "updated_at": None, "entries": {}}
    entries = data.get("entries") if isinstance(data.get("entries"), dict) else {}
    return {
        "schema_version": "aistock_pending_restart_verify_ledger_v1",
        "updated_at": data.get("updated_at"),
        "entries": dict(entries),
    }


def _record_pending_restart_verify_entry(
    *,
    bug_id: str,
    source_pr_url: str | None,
    merge_commit: str | None,
    target_id: str | None,
    operator_runbook_ref: str | None,
    validation_evidence: list[str],
    production_gates: dict[str, str],
    root: Path | None = None,
) -> dict[str, Any]:
    canonical_bug_id = bug_id.strip().upper()
    path = workflow._pending_restart_ledger_path(root)
    ledger = workflow._load_pending_restart_ledger(root)
    entry = {
        "bug_id": canonical_bug_id,
        "status": "pending_restart_verify",
        "source_pr_url": source_pr_url,
        "merge_commit": merge_commit,
        "target_id": target_id,
        "operator_runbook_ref": operator_runbook_ref,
        "validation_evidence": list(validation_evidence),
        "production_gates": dict(production_gates),
        "recorded_at": workflow._utc_now(),
    }
    ledger["entries"][canonical_bug_id] = entry
    ledger["updated_at"] = workflow._utc_now()
    workflow._write_json(path, ledger)
    return {"path": str(path), "entry": entry, "pending_count": len(ledger["entries"])}


def _remove_pending_restart_verify_entries(
    bug_ids: list[str],
    *,
    root: Path | None = None,
) -> dict[str, Any]:
    path = workflow._pending_restart_ledger_path(root)
    ledger = workflow._load_pending_restart_ledger(root)
    removed: list[str] = []
    for raw in bug_ids:
        key = str(raw).strip().upper()
        if key in ledger["entries"]:
            ledger["entries"].pop(key, None)
            removed.append(key)
    ledger["updated_at"] = workflow._utc_now()
    workflow._write_json(path, ledger)
    return {"path": str(path), "removed": removed, "remaining_count": len(ledger["entries"])}


def _parse_bug_receipt_mappings(values: list[str] | None) -> dict[str, str]:
    mappings: dict[str, str] = {}
    for raw in values or []:
        bug_text, separator, receipt_text = str(raw).partition("=")
        bug_id = bug_text.strip().upper()
        receipt_path = receipt_text.strip()
        if not separator or not workflow.re.fullmatch(r"BUG-\d+", bug_id) or not receipt_path:
            raise workflow.WorkflowError(f"invalid --receipt mapping {raw!r}; expected BUG-NNN=<path-to-post-restart-verify.json>")
        mappings[bug_id] = receipt_path
    return mappings


def _validate_post_restart_receipt(
    post_restart_receipt: str | None,
    *,
    canonical_bug_id: str,
    runtime_contract: dict[str, Any],
    merge_commit: str | None,
    root: Path | None = None,
) -> tuple[dict[str, Any] | None, Path | None, list[str]]:
    base_root = root or workflow.REPO_ROOT
    if not post_restart_receipt:
        return None, None, []
    receipt_path = Path(post_restart_receipt)
    if not receipt_path.is_absolute():
        receipt_path = base_root / receipt_path
    runtime_receipt_errors: list[str] = []
    if not receipt_path.exists():
        return None, receipt_path, [f"post-restart receipt not found: {receipt_path}"]
    runtime_receipt = workflow._load_json(receipt_path)
    if runtime_receipt.get("schema_version") != workflow.RUNTIME_VERIFY_RECEIPT_SCHEMA:
        runtime_receipt_errors.append("post-restart receipt schema mismatch")
    if str(runtime_receipt.get("bug_id") or "").upper() != canonical_bug_id:
        runtime_receipt_errors.append("post-restart receipt BUG id mismatch")
    if runtime_receipt.get("target_id") != runtime_contract.get("target_id"):
        runtime_receipt_errors.append("post-restart receipt target mismatch")
    if runtime_receipt.get("post_restart_effective_gate") != "passed":
        runtime_receipt_errors.append("post-restart receipt gate is not passed")
    if runtime_receipt.get("runtime_identity_match") is not True:
        runtime_receipt_errors.append("post-restart receipt runtime identity did not match")
    if runtime_receipt.get("mode") != "read_only":
        runtime_receipt_errors.append("post-restart receipt mode is not read_only")
    if runtime_receipt.get("tracked_files_written") is not False:
        runtime_receipt_errors.append("post-restart receipt must not include tracked writes")
    if not str(runtime_receipt.get("expected_identity") or "").strip():
        runtime_receipt_errors.append("post-restart receipt expected identity is missing")
    if merge_commit and str(runtime_receipt.get("expected_identity") or "").strip() != str(merge_commit).strip():
        runtime_receipt_errors.append("post-restart receipt expected identity does not match merge commit")
    receipt_expected_identity = str(runtime_receipt.get("expected_identity") or "").strip()
    if receipt_expected_identity:
        runtime_receipt_errors.extend(
            workflow._runtime_identity_proof_errors(
                runtime_receipt,
                expected_identity=receipt_expected_identity,
                root=base_root,
            )
        )
    proof_observed_identity = (
        str((runtime_receipt.get("runtime_identity_proof") or {}).get("observed_identity") or "").strip()
        if isinstance(runtime_receipt.get("runtime_identity_proof"), dict)
        else ""
    )
    if str(runtime_receipt.get("observed_identity") or "").strip() != proof_observed_identity:
        runtime_receipt_errors.append("post-restart receipt observed identity does not match identity proof")
    if runtime_receipt.get("process_control_performed") is not False:
        runtime_receipt_errors.append("post-restart receipt must not include process control")
    if runtime_receipt.get("blocking"):
        runtime_receipt_errors.append("post-restart receipt contains blocking findings")
    if runtime_receipt.get("contract_digest") != workflow._runtime_contract_digest(runtime_contract):
        runtime_receipt_errors.append("post-restart receipt runtime contract digest mismatch")
    if runtime_receipt.get("catalog_sha256") != workflow._runtime_catalog_sha256(root=base_root):
        runtime_receipt_errors.append("post-restart receipt runtime catalog digest mismatch")
    receipt_probes = runtime_receipt.get("probes") if isinstance(runtime_receipt.get("probes"), list) else []
    required_probe_names = ["health_ref", "identity_ref", "business_smoke_ref"]
    contract_database_ref = (((runtime_contract.get("target") or {}).get("probes") or {}).get("database_readback_ref"))
    if contract_database_ref and str(contract_database_ref).lower() != "not_required":
        required_probe_names.append("database_readback_ref")
    observed_probe_names = [str(item.get("name")) for item in receipt_probes if isinstance(item, dict)]
    if sorted(observed_probe_names) != sorted(required_probe_names):
        runtime_receipt_errors.append(
            "post-restart receipt probe set mismatch: "
            f"expected={required_probe_names} observed={observed_probe_names}"
        )
    for probe in receipt_probes:
        if not isinstance(probe, dict):
            runtime_receipt_errors.append("post-restart receipt contains an invalid probe entry")
            continue
        if probe.get("status") != "passed" or not str(probe.get("response_sha256") or "").strip():
            runtime_receipt_errors.append(f"post-restart receipt probe is incomplete or failed: {probe.get('name')}")
        if "response_preview" in probe or "_response_body" in probe:
            runtime_receipt_errors.append(f"post-restart receipt probe leaks response content: {probe.get('name')}")
    smoke_probe = next(
        (
            probe
            for probe in receipt_probes
            if isinstance(probe, dict) and probe.get("name") == "business_smoke_ref"
        ),
        None,
    )
    if smoke_probe is not None:
        semantic = smoke_probe.get("semantic")
        if not isinstance(semantic, dict) or semantic.get("schema_version") != workflow.BUSINESS_SMOKE_SEMANTIC_SCHEMA:
            runtime_receipt_errors.append(
                "post-restart receipt business-smoke semantic verdict is missing or has an unknown schema"
            )
        else:
            if semantic.get("verdict") != "passed":
                runtime_receipt_errors.append(
                    "post-restart receipt business-smoke semantic verdict is not passed: "
                    f"{semantic.get('reason')}"
                )
            if str(semantic.get("response_sha256") or "") != str(smoke_probe.get("response_sha256") or ""):
                runtime_receipt_errors.append(
                    "post-restart receipt business-smoke semantic digest does not match probe evidence"
                )
    current_expectation = runtime_contract.get("expected_terminal_outcome")
    receipt_expectation = runtime_receipt.get("expected_terminal_outcome")
    if current_expectation is None:
        if receipt_expectation is not None:
            runtime_receipt_errors.append(
                "post-restart receipt carries an expected terminal outcome but the current "
                "runtime contract declares none"
            )
        if runtime_receipt.get("expected_terminal_outcome_digest"):
            runtime_receipt_errors.append(
                "post-restart receipt carries an expected terminal outcome digest but the "
                "current runtime contract declares none"
            )
    else:
        if receipt_expectation != current_expectation:
            runtime_receipt_errors.append(
                "post-restart receipt expected terminal outcome does not match the current "
                "runtime contract declaration"
            )
        if str(runtime_receipt.get("expected_terminal_outcome_digest") or "") != str(
            workflow._expectation_outcome_digest(current_expectation) or ""
        ):
            runtime_receipt_errors.append(
                "post-restart receipt expected terminal outcome digest mismatch"
            )
    smoke_semantic = smoke_probe.get("semantic") if isinstance(smoke_probe, dict) else None
    top_level_semantic = runtime_receipt.get("business_smoke_semantic")
    if top_level_semantic != smoke_semantic and (
        top_level_semantic is not None
        or runtime_receipt.get("post_restart_effective_gate") == "passed"
    ):
        runtime_receipt_errors.append(
            "post-restart receipt top-level business-smoke semantic does not match probe evidence"
        )
    if isinstance(smoke_semantic, dict):
        semantic_expectation = smoke_semantic.get("expectation")
        if current_expectation is None:
            if semantic_expectation is not None:
                runtime_receipt_errors.append(
                    "post-restart receipt semantic verdict carries an expectation the current "
                    "runtime contract does not declare"
                )
            if smoke_semantic.get("expectation_digest"):
                runtime_receipt_errors.append(
                    "post-restart receipt semantic verdict carries an expectation digest the "
                    "current runtime contract does not declare"
                )
        else:
            if semantic_expectation != current_expectation:
                runtime_receipt_errors.append(
                    "post-restart receipt semantic verdict expectation does not match the current "
                    "runtime contract declaration"
                )
            if str(smoke_semantic.get("expectation_digest") or "") != str(
                workflow._expectation_outcome_digest(current_expectation) or ""
            ):
                runtime_receipt_errors.append(
                    "post-restart receipt semantic verdict expectation digest does not match the "
                    "current runtime contract declaration"
                )
    if runtime_receipt.get("probe_evidence_digest") != workflow._probe_evidence_digest(receipt_probes):
        runtime_receipt_errors.append("post-restart receipt probe evidence digest mismatch")
    return runtime_receipt, receipt_path, runtime_receipt_errors


def build_merge_finalizer_plan(
    *,
    bug_id: str | list[str],
    source_pr_url: str,
    source_branch: str | None,
    source_worktree: str | None,
    validation_evidence: list[str],
    issue_json: str | None = None,
    allow_missing_linkage: bool = False,
    production_gates: dict[str, str] | None = None,
    sync_root: bool = True,
    merge_close_sync_pr: bool = False,
    legacy_close_sync_pr: bool = False,
    cleanup: bool = False,
    apply: bool = False,
    source_pr_check: dict[str, Any] | None = None,
) -> dict[str, Any]:
    canonical_bug_ids = workflow.flow._unique_strings(
        [str(item).strip().upper() for item in workflow.flow._as_list(bug_id) if str(item).strip()]
    )
    if not canonical_bug_ids:
        raise workflow.WorkflowError("merge-finalizer requires at least one --bug-id")
    canonical_bug_id = canonical_bug_ids[0]
    batch_mode = len(canonical_bug_ids) > 1
    evidence = [item for item in validation_evidence if item.strip()]
    blocking: list[str] = []
    warnings: list[str] = []
    if apply and not evidence:
        blocking.append("validation evidence is required before merge finalizer apply")
    if cleanup and not source_branch:
        blocking.append("--cleanup requires --source-branch")
    if cleanup and not source_worktree:
        warnings.append("--source-worktree is missing; cleanup can delete branches but cannot remove the task worktree")
    source_cleanup_deferred = bool(cleanup and apply and source_worktree and workflow._cwd_is_inside(source_worktree))
    cleanup_cwd_relocation = None
    root_sync_deferrals: list[dict[str, Any]] = []
    if cleanup and apply:
        cleanup_cwd_relocation = workflow._relocate_cwd_before_cleanup(source_worktree)
        if cleanup_cwd_relocation and not cleanup_cwd_relocation.get("relocated"):
            blocking.append(cleanup_cwd_relocation.get("error") or "failed to relocate cwd before cleanup")

    payload: dict[str, Any] = {
        "schema_version": "aistock_issue_workflow_merge_finalizer_v1",
        "generated_at": workflow._utc_now(),
        "bug_id": canonical_bug_id,
        "bug_ids": canonical_bug_ids,
        "batch_mode": batch_mode,
        "source_pr_url": source_pr_url,
        "source_branch": source_branch,
        "source_worktree": source_worktree,
        "merge_close_sync_pr": merge_close_sync_pr,
        "legacy_close_sync_pr": legacy_close_sync_pr,
        "cleanup_requested": cleanup,
        "sync_root": sync_root,
        "dry_run": not apply,
        "blocking": blocking,
        "warnings": warnings,
        "production_gates": production_gates or workflow._production_gates_payload(),
        "cleanup_cwd_relocation": cleanup_cwd_relocation,
        "source_cleanup_deferred": source_cleanup_deferred,
    }
    if blocking:
        payload["workflow_gate"] = "blocked"
        return payload
    if not apply:
        payload["workflow_gate"] = "ready_for_apply"
        command_parts = [
            "python scripts/aistock_issue_workflow.py merge-finalizer",
            *(f"--bug-id {item}" for item in canonical_bug_ids),
            f"--source-pr-url {workflow._shell_quote(source_pr_url)}",
        ]
        if issue_json:
            command_parts.append(f"--issue-json {workflow._shell_quote(issue_json)}")
        if source_branch:
            command_parts.append(f"--source-branch {workflow._shell_quote(source_branch)}")
        if source_worktree:
            command_parts.append(f"--source-worktree {workflow._shell_quote(source_worktree)}")
        for item in evidence or ["<command> -> passed"]:
            command_parts.append(f"--validation-evidence {workflow._shell_quote(item)}")
        if allow_missing_linkage:
            command_parts.append("--allow-missing-linkage")
        if sync_root:
            command_parts.append("--sync-root")
        if merge_close_sync_pr:
            command_parts.append("--merge-close-sync-pr")
        if legacy_close_sync_pr:
            command_parts.append("--legacy-close-sync-pr")
        if cleanup:
            command_parts.append("--cleanup")
        for key, flag in (
            ("production_ddl_gate", "--production-ddl-gate"),
            ("production_frontend_dependency_gate", "--production-frontend-dependency-gate"),
            ("production_backend_dependency_gate", "--production-backend-dependency-gate"),
        ):
            command_parts.append(f"{flag} {workflow._shell_quote(str(payload['production_gates'].get(key) or 'noop'))}")
        command_parts.append("--apply")
        payload["next_command"] = " ".join(command_parts)
        return payload

    source_pr_check = source_pr_check or workflow._verify_pr_merged(source_pr_url)
    merge_commit = workflow._merge_commit_from_pr_check(source_pr_check)
    client_publish = workflow._publish_changed_clients_after_merge(
        merge_commit=merge_commit,
        sync_root=sync_root,
        apply=True,
    )
    payload["client_publish"] = client_publish
    if client_publish.get("workflow_gate") == "blocked":
        payload["workflow_gate"] = "blocked"
        payload["blocking"] = workflow.flow._unique_strings(client_publish.get("blocking") or [])
        payload["next_actions"] = ["restore_canonical_client_authority_then_resume_merge_finalizer"]
        return payload
    if batch_mode:
        incomplete_bug_ids: list[str] = []
        complete_markers: list[dict[str, Any]] = []
        for item in canonical_bug_ids:
            marker = workflow._close_sync_is_complete(
                bug_id=item,
                source_pr_url=source_pr_url,
                merge_commit=merge_commit,
                issue_json=issue_json if item == canonical_bug_id else None,
            )
            if not marker:
                marker = workflow._close_sync_pr_in_progress_marker(
                    bug_id=item,
                    source_pr_url=source_pr_url,
                    merge_commit=merge_commit,
                )
            if marker and (marker.get("close_sync_pr") or marker.get("snapshot_source") == "origin_main_ref"):
                complete_markers.append(marker)
            elif marker and marker.get("open_close_sync_pr"):
                complete_markers.append(marker)
            else:
                incomplete_bug_ids.append(item)
        if not incomplete_bug_ids and complete_markers:
            close_sync = dict(complete_markers[0])
            close_sync["bug_ids"] = canonical_bug_ids
            if close_sync.get("open_close_sync_pr"):
                close_sync_commit = workflow._close_sync_commit_existing_open_pr(close_sync)
                close_sync_pr_merge = workflow._merge_close_sync_pr_if_ready(
                    bug_id=canonical_bug_id,
                    close_sync_commit=close_sync_commit,
                    auto_merge=merge_close_sync_pr,
                )
            elif close_sync.get("close_sync_pr"):
                close_sync_commit = workflow._close_sync_commit_already_merged(close_sync)
                close_sync_pr_merge = {
                    "workflow_gate": "already_merged",
                    "auto_merge": merge_close_sync_pr,
                    "pr_url": close_sync_commit.get("pr_url"),
                    "reason": "batch_close_sync_pr_or_bug_json_already_persisted",
                }
            else:
                close_sync_commit = {
                    "workflow_gate": "noop",
                    "reason": "bugs_already_closed_in_source_pr",
                    "branch": None,
                    "pr_url": None,
                    "commit": close_sync.get("merge_commit"),
                    "worktree_created": False,
                    "pr_created": False,
                }
                close_sync_pr_merge = {
                    "workflow_gate": "noop",
                    "auto_merge": False,
                    "pr_url": None,
                    "reason": "bugs_already_closed_in_source_pr",
                }
        elif legacy_close_sync_pr:
            close_sync = workflow.build_close_sync_batch_plan(
                bug_ids=canonical_bug_ids,
                pr_url=source_pr_url,
                apply=True,
                allow_missing_linkage=allow_missing_linkage,
                validation_evidence=evidence,
                merge_commit=merge_commit,
                production_gates=production_gates or workflow._production_gates_payload(),
                create_registry_worktree=True,
                source_pr_check=source_pr_check,
            )
            close_sync = workflow._persist_source_merge_receipt_for_close_sync(
                close_sync,
                source_pr_check=source_pr_check,
                merge_commit=merge_commit,
                validation_evidence=evidence,
                production_gates=production_gates or workflow._production_gates_payload(),
            )
            close_sync_commit = workflow._maybe_commit_and_pr_close_sync(
                bug_id=canonical_bug_id,
                close_sync=close_sync,
                validation_evidence=evidence,
            )
            close_sync_pr_merge = workflow._merge_close_sync_pr_if_ready(
                bug_id=canonical_bug_id,
                close_sync_commit=close_sync_commit,
                auto_merge=merge_close_sync_pr,
            )
        else:
            close_sync = workflow.build_close_sync_batch_plan(
                bug_ids=canonical_bug_ids,
                pr_url=source_pr_url,
                apply=True,
                allow_missing_linkage=allow_missing_linkage,
                validation_evidence=evidence,
                merge_commit=merge_commit,
                production_gates=production_gates or workflow._production_gates_payload(),
                create_registry_worktree=False,
                persist_bug_json=False,
                source_pr_check=source_pr_check,
            )
            close_sync = workflow._persist_source_merge_receipt_for_close_sync(
                close_sync,
                source_pr_check=source_pr_check,
                merge_commit=merge_commit,
                validation_evidence=evidence,
                production_gates=production_gates or workflow._production_gates_payload(),
            )
            close_sync_commit = {
                "workflow_gate": "direct_synced",
                "mode": "no_close_sync_pr",
                "branch": None,
                "pr_url": None,
                "commit": merge_commit,
                "worktree_created": False,
                "pr_created": False,
                "reason": "standalone_close_sync_pr_retired",
            }
            close_sync_pr_merge = {
                "workflow_gate": "noop",
                "auto_merge": False,
                "pr_url": None,
                "reason": "standalone_close_sync_pr_retired_direct_sync",
            }
    else:
        close_sync = workflow._close_sync_is_complete(
            bug_id=canonical_bug_id,
            source_pr_url=source_pr_url,
            merge_commit=merge_commit,
            issue_json=issue_json,
        )
        if not close_sync:
            close_sync = workflow._close_sync_pr_in_progress_marker(
                bug_id=canonical_bug_id,
                source_pr_url=source_pr_url,
                merge_commit=merge_commit,
            )
        if close_sync:
            if close_sync.get("close_sync_pr"):
                close_sync_commit = workflow._close_sync_commit_already_merged(close_sync)
                close_sync_pr_merge = {
                    "workflow_gate": "already_merged",
                    "auto_merge": merge_close_sync_pr,
                    "pr_url": close_sync_commit.get("pr_url"),
                    "reason": "close_sync_pr_or_bug_json_already_persisted",
                }
            elif close_sync.get("snapshot_source") == "origin_main_ref":
                close_sync_commit = {
                    "workflow_gate": "noop",
                    "reason": "bug_already_closed_in_source_pr",
                    "branch": None,
                    "pr_url": None,
                    "commit": close_sync.get("merge_commit"),
                    "worktree_created": False,
                    "pr_created": False,
                }
                close_sync_pr_merge = {
                    "workflow_gate": "noop",
                    "auto_merge": False,
                    "pr_url": None,
                    "reason": "bug_already_closed_in_source_pr",
                }
            elif close_sync.get("open_close_sync_pr"):
                close_sync_commit = workflow._close_sync_commit_existing_open_pr(close_sync)
                close_sync_pr_merge = workflow._merge_close_sync_pr_if_ready(
                    bug_id=canonical_bug_id,
                    close_sync_commit=close_sync_commit,
                    auto_merge=merge_close_sync_pr,
                )
            else:
                close_sync_commit = workflow._close_sync_commit_needs_persistence(close_sync)
                close_sync_pr_merge = {
                    "workflow_gate": "blocked",
                    "auto_merge": merge_close_sync_pr,
                    "blocking": close_sync_commit.get("blocking") or [],
                    "reason": close_sync_commit.get("reason"),
                }
        elif legacy_close_sync_pr:
            close_sync = workflow.build_close_sync_plan(
                bug_id=canonical_bug_id,
                issue_json=issue_json,
                pr_url=source_pr_url,
                apply=True,
                allow_missing_linkage=allow_missing_linkage,
                validation_evidence=evidence,
                merge_commit=merge_commit,
                production_gates=production_gates or workflow._production_gates_payload(),
                create_registry_worktree=True,
                source_pr_check=source_pr_check,
            )
            close_sync = workflow._persist_source_merge_receipt_for_close_sync(
                close_sync,
                source_pr_check=source_pr_check,
                merge_commit=merge_commit,
                validation_evidence=evidence,
                production_gates=production_gates or workflow._production_gates_payload(),
            )
            if close_sync.get("workflow_gate") == "fixed_source_pending_user_restart":
                close_sync_commit = workflow._maybe_commit_and_pr_close_sync(
                    bug_id=canonical_bug_id,
                    close_sync=close_sync,
                    validation_evidence=evidence,
                )
                close_sync_pr_merge = {
                    "workflow_gate": "ready_for_merge" if close_sync_commit.get("pr_url") else "skipped",
                    "auto_merge": False,
                    "pr_url": close_sync_commit.get("pr_url"),
                    "reason": "runtime verification receipt is pending; keep source receipt close-sync PR open",
                }
            else:
                close_sync_commit = workflow._maybe_commit_and_pr_close_sync(
                    bug_id=canonical_bug_id,
                    close_sync=close_sync,
                    validation_evidence=evidence,
                )
                close_sync_pr_merge = workflow._merge_close_sync_pr_if_ready(
                    bug_id=canonical_bug_id,
                    close_sync_commit=close_sync_commit,
                    auto_merge=merge_close_sync_pr,
                )
        else:
            close_sync = workflow.build_close_sync_plan(
                bug_id=canonical_bug_id,
                issue_json=issue_json,
                pr_url=source_pr_url,
                apply=True,
                allow_missing_linkage=allow_missing_linkage,
                validation_evidence=evidence,
                merge_commit=merge_commit,
                production_gates=production_gates or workflow._production_gates_payload(),
                create_registry_worktree=False,
                persist_bug_json=False,
                source_pr_check=source_pr_check,
            )
            close_sync = workflow._persist_source_merge_receipt_for_close_sync(
                close_sync,
                source_pr_check=source_pr_check,
                merge_commit=merge_commit,
                validation_evidence=evidence,
                production_gates=production_gates or workflow._production_gates_payload(),
            )
            if close_sync.get("workflow_gate") == "fixed_source_pending_user_restart":
                close_sync_commit = {
                    "workflow_gate": "pending_restart_verify",
                    "mode": "no_close_sync_pr",
                    "branch": None,
                    "pr_url": None,
                    "commit": merge_commit,
                    "worktree_created": False,
                    "pr_created": False,
                    "reason": "runtime_restart_pending_recorded_for_batch_post_restart_closure",
                }
                close_sync_pr_merge = {
                    "workflow_gate": "skipped",
                    "auto_merge": False,
                    "pr_url": None,
                    "reason": "runtime_restart_pending_no_standalone_close_sync_pr",
                }
            else:
                close_sync_commit = {
                    "workflow_gate": "direct_synced",
                    "mode": "no_close_sync_pr",
                    "branch": None,
                    "pr_url": None,
                    "commit": merge_commit,
                    "worktree_created": False,
                    "pr_created": False,
                    "reason": "standalone_close_sync_pr_retired",
                }
                close_sync_pr_merge = {
                    "workflow_gate": "noop",
                    "auto_merge": False,
                    "pr_url": None,
                    "reason": "standalone_close_sync_pr_retired_direct_sync",
                }

    if close_sync.get("close_sync_pr") or close_sync.get("snapshot_source") == "origin_main_ref":
        completed_record, _ = workflow.find_bug_record(bug_id=canonical_bug_id, issue_json=issue_json)
        completed_status = str(completed_record.get("status") or "")
        if completed_status != "fixed_source_pending_user_restart":
            issue_number = completed_record.get("github_issue_number")
            compensation = (
                workflow._sync_closed_issue_status_labels(issue_number, require_closed=True)
                if issue_number
                else {"ok": False, "reason": "missing github_issue_number"}
            )
            close_sync["github_issue_compensation"] = workflow._pick(
                compensation,
                "ok",
                "skipped",
                "attempts",
                "verified",
                "reason",
            )
            if not compensation.get("ok"):
                payload["workflow_gate"] = "blocked"
                payload["blocking"] = ["merged close-sync GitHub Issue state/labels are not aligned"]
                payload["close_sync"] = close_sync
                return payload

    source_merge_receipt = workflow._source_merge_receipt_from_close_sync(
        close_sync,
        bug_id=canonical_bug_id,
    )
    source_receipt_path = (
        workflow._source_merge_receipt_path_from_close_sync(close_sync, bug_id=canonical_bug_id)
        if source_merge_receipt
        else None
    )
    cleanup_plan = None
    if cleanup and source_branch:
        if source_cleanup_deferred:
            deferred_cleanup_kwargs: dict[str, Any] = {
                "branch": source_branch,
                "bug_id": canonical_bug_id,
                "worktree": source_worktree,
                "pr_url": source_pr_url,
                "sync_root": sync_root,
            }
            if source_receipt_path:
                deferred_cleanup_kwargs["source_receipt_path"] = source_receipt_path
            cleanup_plan = workflow._deferred_cleanup_from_safe_cwd_plan(
                **deferred_cleanup_kwargs,
            )
        else:
            cleanup_kwargs: dict[str, Any] = {
                "phase": "source_cleanup",
                "branch": source_branch,
                "bug_id": canonical_bug_id,
                "worktree": source_worktree,
                "pr_url": source_pr_url,
                "apply": apply,
                "sync_root": sync_root,
                "verified_pr_check": source_pr_check,
            }
            if source_merge_receipt:
                cleanup_kwargs["source_merge_receipt"] = source_merge_receipt
            if source_receipt_path:
                cleanup_kwargs["source_receipt_path"] = source_receipt_path
            cleanup_plan, cleanup_root_sync_deferred = workflow._build_cleanup_after_merge_plan_with_root_sync_deferral(
                **cleanup_kwargs,
            )
            if cleanup_root_sync_deferred:
                root_sync_deferrals.append(cleanup_root_sync_deferred)
    cleanup_fetch_candidate = (cleanup_plan or {}).get("pre_cleanup_fetch")
    shared_cleanup_fetch = (
        cleanup_fetch_candidate
        if isinstance(cleanup_fetch_candidate, dict) and cleanup_fetch_candidate.get("status") == "fetched"
        else None
    )
    close_sync_cleanup_sync_root = bool(
        sync_root
        and close_sync_pr_merge.get("workflow_gate") in {"merged", "already_merged"}
        and (
            cleanup_plan is None
            or cleanup_plan.get("workflow_gate") != "cleanup_done"
            or not cleanup_plan.get("sync_root")
        )
    )
    close_sync_merge_result = close_sync_pr_merge.get("merge") or {}
    close_sync_verified_pr_check = (
        close_sync_pr_merge.get("verified")
        or (close_sync_merge_result.get("verified") if isinstance(close_sync_merge_result, dict) else None)
    )
    close_sync_cleanup_plan, close_sync_root_sync_deferred = workflow._build_close_sync_cleanup_after_merge_plan_with_root_sync_deferral(
        bug_id=canonical_bug_id,
        close_sync_commit=close_sync_commit,
        close_sync_pr_merge=close_sync_pr_merge,
        cleanup=cleanup,
        apply=apply,
        sync_root=close_sync_cleanup_sync_root,
        verified_pr_check=close_sync_verified_pr_check,
        preflight_fetch=shared_cleanup_fetch,
    )
    if close_sync_root_sync_deferred:
        root_sync_deferrals.append(close_sync_root_sync_deferred)
    state_root = (
        workflow._canonical_root()
        if (cleanup_plan or {}).get("workflow_gate") == "cleanup_done" and not workflow.REPO_ROOT.exists()
        else workflow.REPO_ROOT
    )
    try:
        postmortem = (
            workflow.build_postmortem_plan(bug_id=canonical_bug_id, worktree=str(state_root))
            if state_root != workflow.REPO_ROOT else workflow.build_postmortem_plan(bug_id=canonical_bug_id)
        )
    except workflow.WorkflowError as exc:
        postmortem = {
            "schema_version": "aistock_issue_workflow_postmortem_v1",
            "workflow_gate": "skipped",
            "reason": str(exc),
        }
    final_blocking = []
    if close_sync_commit.get("workflow_gate") == "blocked":
        final_blocking.extend(close_sync_commit.get("blocking") or [])
    if close_sync_pr_merge.get("workflow_gate") == "blocked":
        final_blocking.extend(close_sync_pr_merge.get("blocking") or [])
    if cleanup_plan and cleanup_plan.get("workflow_gate") == "blocked":
        final_blocking.extend(cleanup_plan.get("blocking") or [])
    if close_sync_cleanup_plan and close_sync_cleanup_plan.get("workflow_gate") == "blocked":
        final_blocking.extend(close_sync_cleanup_plan.get("blocking") or [])

    cleanup_complete = bool(cleanup_plan and cleanup_plan.get("workflow_gate") == "cleanup_done")
    close_sync_persisted = close_sync_pr_merge.get("workflow_gate") in {"merged", "already_merged", "noop", "direct_synced"}
    runtime_pending = close_sync.get("workflow_gate") == "fixed_source_pending_user_restart"
    close_sync_cleanup_complete = (
        close_sync_cleanup_plan is None or close_sync_cleanup_plan.get("workflow_gate") == "cleanup_done"
    )
    close_sync_worktrees_created = int(
        bool((close_sync.get("registry_worktree_plan") or {}).get("created"))
        or bool(close_sync_commit.get("worktree_created"))
    )
    close_sync_prs_created = int(
        bool(close_sync_commit.get("workflow_gate") == "pr_opened" and close_sync_commit.get("pr_url"))
    )

    payload.update(
        {
            "workflow_gate": "blocked" if final_blocking else (
                "fixed_source_pending_user_restart"
                if runtime_pending
                else (
                    "complete" if cleanup_complete and close_sync_persisted and close_sync_cleanup_complete else "close_sync_persisted"
                )
            ),
            "blocking": final_blocking,
            "close_sync_worktrees_created": close_sync_worktrees_created,
            "close_sync_prs_created": close_sync_prs_created,
            "source_pr_check": source_pr_check,
            "source_merge_commit": merge_commit,
            "source_merge_receipt": source_merge_receipt,
            "source_receipt_path": source_receipt_path,
            "close_sync": close_sync,
            "close_sync_commit": close_sync_commit,
            "close_sync_pr_merge": close_sync_pr_merge,
            "cleanup": cleanup_plan,
            "close_sync_cleanup": close_sync_cleanup_plan,
            "postmortem": postmortem,
            "next_actions": [],
            "next_commands": [],
        }
    )
    if root_sync_deferrals:
        root_sync_deferred = {
            "schema_version": "aistock_merge_finalizer_root_sync_deferred_v1",
            "workflow_gate": "deferred",
            "reason": "canonical_root_dirty_not_synced_to_origin_main",
            "phases": root_sync_deferrals,
            "canonical_root": root_sync_deferrals[0].get("canonical_root"),
            "root_dirty_files": root_sync_deferrals[0].get("root_dirty_files") or [],
            "unrelated_root_dirty_files": root_sync_deferrals[0].get("unrelated_root_dirty_files") or [],
            "next_actions": root_sync_deferrals[0].get("next_actions") or [],
            "next_commands": root_sync_deferrals[0].get("next_commands") or [],
        }
        payload["root_sync_deferred"] = root_sync_deferred
        payload["warnings"].append(
            "canonical root sync was deferred because unrelated dirty files made fast-forward unsafe"
        )
    if close_sync_pr_merge.get("workflow_gate") == "ready_for_merge":
        payload["next_actions"].append("merge_close_sync_pr_after_checks_are_green")
    if runtime_pending:
        payload["next_actions"].extend(
            [
                "user_restart_catalog_target",
                "run_post_restart_verify",
                "rerun_close_sync_with_post_restart_receipt" if legacy_close_sync_pr else "run_close_post_restart_batch",
            ]
        )
    if cleanup_plan is None and source_branch:
        payload["next_actions"].append("run_cleanup_after_merge")
    if cleanup_plan and cleanup_plan.get("workflow_gate") == "ready_for_cleanup":
        payload["next_actions"].append("rerun_cleanup_after_merge_with_apply")
        if cleanup_plan.get("next_command"):
            payload["next_commands"].append(cleanup_plan["next_command"])
    if close_sync_cleanup_plan and close_sync_cleanup_plan.get("workflow_gate") == "ready_for_cleanup":
        payload["next_actions"].append("rerun_close_sync_cleanup_after_merge_with_apply")
        if close_sync_cleanup_plan.get("next_command"):
            payload["next_commands"].append(close_sync_cleanup_plan["next_command"])
    if root_sync_deferrals:
        payload["next_actions"].append("sync_root_after_unrelated_dirty_files_are_resolved")
        payload["next_commands"].extend(payload["root_sync_deferred"].get("next_commands") or [])
    durable_state = (
        "blocked"
        if payload["workflow_gate"] == "blocked"
        else (
            "complete"
            if payload["workflow_gate"] == "complete"
            else (
                "fixed_source_pending_user_restart"
                if runtime_pending
                else ("close_synced" if close_sync_persisted else "merged")
            )
        )
    )
    for state_bug_id in canonical_bug_ids:
        workflow._write_state(
            state_bug_id,
            state=durable_state,
            root=state_root,
            pr_url=source_pr_url,
            commit=merge_commit,
            close_sync=close_sync,
            close_sync_commit=close_sync_commit,
            close_sync_pr_merge=close_sync_pr_merge,
            cleanup_plan=cleanup_plan,
            close_sync_cleanup_plan=close_sync_cleanup_plan,
            postmortem=postmortem if state_bug_id == canonical_bug_id else None,
            next_actions=payload["next_actions"],
        )
    return payload


def build_run_plan(
    *,
    bug_id: str,
    mode: str,
    issue_json: str | None,
    changed_files: list[str],
    create_worktree: bool,
    dry_run: bool,
    validation_evidence: list[str],
    task_slug: str | None,
    allow_missing_linkage: bool,
    allow_closed: bool,
    base: str,
    head: str,
    push: bool = False,
    create_pr: bool = False,
    watch_ci: bool = False,
    pr_title: str | None = None,
    force_new_worktree: bool = False,
    force_reason: str | None = None,
    pr_url: str | None = None,
    merge: bool = False,
    sync_root: bool = False,
    merge_close_sync_pr: bool = False,
    legacy_close_sync_pr: bool = False,
    cleanup: bool = False,
    branch: str | None = None,
    worktree: str | None = None,
    production_gates: dict[str, str] | None = None,
) -> dict[str, Any]:
    canonical_bug_id = bug_id.strip().upper()
    if (cleanup or merge_close_sync_pr) and mode != "merge":
        raise workflow.WorkflowError("aftercare apply flags require run --mode merge")
    if mode in {"plan", "fix"}:
        if not issue_json:
            active_registry_record = workflow._find_bug_record_from_active_registry(canonical_bug_id)
            if active_registry_record:
                _, active_registry_issue_path = active_registry_record
                issue_json = str(active_registry_issue_path)
        active_decision = workflow._active_worktree_decision(
            bug_id=canonical_bug_id,
            create_worktree=create_worktree,
            force_new_worktree=force_new_worktree,
            force_reason=force_reason,
        )
        if active_decision["workflow_gate"] in {"resume", "blocked"}:
            event_root = Path(str((active_decision.get("active_workflows") or [{}])[0].get("root") or workflow.REPO_ROOT))
            workflow._append_event(
                canonical_bug_id,
                event="active_worktree_decision",
                state="blocked" if active_decision["workflow_gate"] == "blocked" else "context_ready",
                result=str(active_decision["decision"]),
                evidence=active_decision,
                root=event_root,
            )
            return {
                "schema_version": "aistock_issue_workflow_run_v1",
                "generated_at": workflow._utc_now(),
                "bug_id": canonical_bug_id,
                "mode": mode,
                "workflow_gate": active_decision["workflow_gate"],
                "active_decision": active_decision,
                "blocking": active_decision["blocking"],
                "warnings": active_decision["warnings"],
                "next_command": active_decision["next_command"],
            }
        start = workflow.build_start_plan(
            bug_id=canonical_bug_id,
            issue_json=issue_json,
            changed_files=changed_files,
            create_worktree=create_worktree,
            dry_run=dry_run,
            task_slug=task_slug,
            allow_missing_linkage=allow_missing_linkage,
            allow_closed=allow_closed,
            active_decision=active_decision,
        )
        gate = "ready_for_fix" if mode == "fix" else "planned"
        return {
            "schema_version": "aistock_issue_workflow_run_v1",
            "generated_at": workflow._utc_now(),
            "bug_id": start["bug_id"],
            "mode": mode,
            "workflow_gate": gate,
            "start": start,
            "next_command": f"python scripts/aistock_issue_workflow.py resume --bug-id {start['bug_id']}",
        }
    if mode == "pr":
        if push or create_pr:
            workflow._assert_task_source_restrictions(canonical_bug_id, "pr", issue_json)
        finish = workflow.build_finish_plan(
            bug_id=canonical_bug_id,
            issue_json=issue_json,
            changed_files=changed_files or None,
            base=base,
            head=head,
            validation_evidence=validation_evidence,
            plan_only=not validation_evidence,
            allow_missing_evidence=False,
            persist_pr_body=True,
        )
        state_name = "validation_passed" if finish.get("validation_evidence") else "validation_planned"
        workflow._write_state(
            canonical_bug_id,
            state=state_name,
            pr_body_path=finish.get("pr_body_path"),
            production_gates=finish.get("production_gates"),
            next_actions=["create_pr_from_pr_body", "watch_ci_before_merge"] if finish.get("validation_evidence") else ["run_required_validation"],
        )
        pr_automation = workflow._maybe_create_pr(
            bug_id=canonical_bug_id,
            finish=finish,
            push=push,
            create_pr=create_pr,
            watch_ci=watch_ci,
            pr_title=pr_title,
        )
        return {
            "schema_version": "aistock_issue_workflow_run_v1",
            "generated_at": workflow._utc_now(),
            "bug_id": canonical_bug_id,
            "mode": mode,
            "workflow_gate": "ready_for_pr" if finish.get("validation_evidence") else "validation_required",
            "finish": finish,
            "pr_automation": pr_automation,
            "next_command": f"gh pr create --body-file {finish.get('pr_body_path')} --fill"
            if finish.get("validation_evidence")
            else f"python scripts/aistock_issue_workflow.py finish --bug-id {canonical_bug_id} --validation-evidence \"<command> -> passed\"",
        }
    if mode == "merge":
        workflow._assert_task_source_restrictions(canonical_bug_id, "merge", issue_json)
        if not pr_url:
            raise workflow.WorkflowError("run --mode merge requires --pr-url")
        if not merge:
            return {
                "schema_version": "aistock_issue_workflow_run_v1",
                "generated_at": workflow._utc_now(),
                "bug_id": canonical_bug_id,
                "mode": mode,
                "workflow_gate": "merge_requires_explicit_flag",
                "next_command": f"python scripts/aistock_issue_workflow.py run --bug-id {canonical_bug_id} --mode merge --pr-url {pr_url} --merge",
            }
        merge_evidence = workflow.flow._unique_strings(
            [str(item).strip() for item in validation_evidence if str(item).strip()]
        )
        if not merge_evidence:
            durable_state = workflow._load_state(canonical_bug_id, workflow.REPO_ROOT) or {}
            durable_errors = workflow.flow._as_list(durable_state.get("validation_evidence_errors"))
            if not durable_errors:
                merge_evidence = workflow.flow._unique_strings(
                    [
                        str(item).strip()
                        for item in workflow.flow._as_list(durable_state.get("validation_evidence"))
                        if str(item).strip()
                    ]
                )
        if not merge_evidence:
            raise workflow.WorkflowError(
                "run --mode merge requires validated evidence before source merge; "
                "rerun finish or pass --validation-evidence"
            )
        merge_result = workflow._merge_pr_if_ready_for_bug(canonical_bug_id, pr_url)
        finalizer = workflow.build_merge_finalizer_plan(
            bug_id=canonical_bug_id,
            source_pr_url=pr_url,
            source_branch=branch,
            source_worktree=worktree,
            validation_evidence=merge_evidence,
            issue_json=issue_json,
            allow_missing_linkage=allow_missing_linkage,
            production_gates=production_gates or workflow._production_gates_payload(),
            sync_root=sync_root,
            merge_close_sync_pr=merge_close_sync_pr,
            legacy_close_sync_pr=legacy_close_sync_pr,
            cleanup=cleanup,
            apply=True,
            source_pr_check=merge_result.get("verified") if isinstance(merge_result, dict) else None,
        )
        finalizer_gate = str(finalizer.get("workflow_gate") or "blocked")
        finalizer_blocked = finalizer_gate == "blocked"
        close_sync_merge_gate = str(
            (finalizer.get("close_sync_pr_merge") or {}).get("workflow_gate") or ""
        )
        close_sync_is_merged = close_sync_merge_gate in {"merged", "already_merged", "noop", "direct_synced"}
        if finalizer_blocked:
            wrapper_gate = "merged_aftercare_blocked"
            wrapper_state = "merged"
        elif finalizer_gate == "fixed_source_pending_user_restart":
            wrapper_gate = "merged_runtime_verification_pending"
            wrapper_state = "fixed_source_pending_user_restart"
        elif close_sync_is_merged:
            wrapper_gate = "merged_close_synced"
            wrapper_state = "close_synced"
        else:
            wrapper_gate = "merged_close_sync_pr_opened"
            wrapper_state = "merged"
        next_actions = workflow.flow._unique_strings(workflow.flow._as_list(finalizer.get("next_actions")))
        workflow._write_state(
            canonical_bug_id,
            state=wrapper_state,
            root=(
                workflow._canonical_root()
                if (finalizer.get("cleanup") or {}).get("workflow_gate") == "cleanup_done" and not workflow.REPO_ROOT.exists()
                else workflow.REPO_ROOT
            ),
            pr_url=pr_url,
            commit=finalizer.get("source_merge_commit"),
            merge=merge_result,
            finalizer=finalizer,
            close_sync=finalizer.get("close_sync"),
            close_sync_commit=finalizer.get("close_sync_commit"),
            cleanup_plan=finalizer.get("cleanup"),
            next_actions=next_actions,
        )
        return {
            "schema_version": "aistock_issue_workflow_run_v1",
            "generated_at": workflow._utc_now(),
            "bug_id": canonical_bug_id,
            "mode": mode,
            "workflow_gate": wrapper_gate,
            "blocking": workflow.flow._as_list(finalizer.get("blocking")) if finalizer_blocked else [],
            "merge": merge_result,
            "finalizer": finalizer,
            "close_sync": finalizer.get("close_sync"),
            "close_sync_commit": finalizer.get("close_sync_commit"),
            "cleanup": finalizer.get("cleanup"),
            "next_actions": next_actions,
        }
    raise workflow.WorkflowError(f"Unsupported run mode for Phase 1: {mode}")


def build_close_sync_plan(
    *,
    bug_id: str | None,
    issue_json: str | None,
    pr_url: str | None,
    apply: bool,
    allow_missing_linkage: bool,
    validation_evidence: list[str] | None = None,
    merge_commit: str | None = None,
    production_gates: dict[str, str] | None = None,
    skip_github_check: bool = False,
    create_registry_worktree: bool = False,
    allow_current_worktree: bool = False,
    post_restart_receipt: str | None = None,
    persist_bug_json: bool = True,
    source_pr_check: dict[str, Any] | None = None,
) -> dict[str, Any]:
    record, source_path = workflow.find_bug_record(bug_id=bug_id, issue_json=issue_json)
    canonical_bug_id = str(record.get("bug_id") or bug_id or source_path.stem).upper()
    missing_linkage = workflow._require_github_linkage(record, allow_missing=allow_missing_linkage)
    status = str(record.get("status") or "").strip()
    if status not in workflow.flow.VALID_BUG_STATUSES:
        raise workflow.WorkflowError(f"{canonical_bug_id} has invalid status for close/sync: {status!r}")
    evidence = [item for item in validation_evidence or [] if item.strip()]
    gates = production_gates or workflow._production_gates_payload()
    runtime_changed_files = (
        workflow._merged_commit_changed_files(merge_commit)
        if merge_commit
        else workflow.resolve_record_runtime_changed_files(record)
    )
    runtime_contract = workflow.build_runtime_contract(
        record=record,
        changed_files=runtime_changed_files,
        fresh_process_evidence=workflow.flow._as_list((record.get("runtime_contract") or {}).get("fresh_process_evidence"))
        if isinstance(record.get("runtime_contract"), dict)
        else [],
    )
    runtime_contract_errors = list(runtime_contract.get("blocking") or [])
    if apply and runtime_contract_errors:
        raise workflow.WorkflowError("runtime contract blocks close-sync: " + "; ".join(runtime_contract_errors))
    runtime_receipt, runtime_receipt_path, runtime_receipt_errors = workflow._validate_post_restart_receipt(
        post_restart_receipt,
        canonical_bug_id=canonical_bug_id,
        runtime_contract=runtime_contract,
        merge_commit=merge_commit,
        root=workflow.REPO_ROOT,
    )
    runtime_gate_passed = bool(
        not runtime_contract_errors
        and (
            not runtime_contract.get("backend_restart_required")
            or (runtime_receipt and not runtime_receipt_errors)
        )
    )
    registry_worktree_plan = workflow._maybe_create_close_sync_worktree(
        bug_id=canonical_bug_id,
        create=create_registry_worktree,
        dry_run=not apply,
        issue_json=source_path,
        source_pr_url=pr_url,
        merge_commit=merge_commit,
    )
    close_sync_root = Path(registry_worktree_plan["worktree"]) if create_registry_worktree else workflow.REPO_ROOT
    if create_registry_worktree and apply:
        target_source = workflow._issue_json_path_for_worktree(source_path, close_sync_root)
        if not target_source.exists():
            raise workflow.WorkflowError(f"BUG JSON does not exist in close-sync worktree: {target_source}")
        record = workflow._load_json(target_source)
        source_path = target_source
    recoverable_dirty_record = (
        (registry_worktree_plan.get("git") or {}).get("recoverable_dirty_record")
        if registry_worktree_plan.get("recoverable_dirty_bug_json")
        else None
    )
    apply_guard = (
        {"blocking": [], "warnings": [], "skipped": True, "reason": "direct_sync_without_registry_file_write"}
        if apply and not persist_bug_json and not create_registry_worktree
        else (
            workflow._validate_close_sync_apply_target(
                close_sync_root,
                recoverable_dirty_record=recoverable_dirty_record,
            )
            if apply
            else None
        )
    )
    if apply_guard and apply_guard["blocking"] and not allow_current_worktree:
        raise workflow.WorkflowError("; ".join(apply_guard["blocking"]))
    output_dir = close_sync_root / workflow.WORKFLOW_ROOT / canonical_bug_id
    workflow_gate = "ready_for_apply" if pr_url and evidence else ("missing_validation_evidence" if pr_url else "missing_pr_url")
    if runtime_contract_errors:
        workflow_gate = "blocked_runtime_contract"
    elif pr_url and evidence and runtime_contract.get("backend_restart_required") and not runtime_gate_passed:
        workflow_gate = "fixed_source_pending_user_restart"
    payload = {
        "schema_version": "aistock_issue_workflow_close_sync_v1",
        "generated_at": workflow._utc_now(),
        "bug_id": canonical_bug_id,
        "source_bug_json": workflow._repo_rel(source_path, close_sync_root),
        "registry_root": str(close_sync_root),
        "registry_worktree_plan": registry_worktree_plan,
        "apply_guard": apply_guard,
        "current_status": status,
        "github_issue_number": record.get("github_issue_number"),
        "github_issue_url": record.get("github_issue_url"),
        "missing_github_linkage": missing_linkage,
        "merged_pr": pr_url,
        "merge_commit": merge_commit,
        "runtime_changed_files": runtime_changed_files,
        "runtime_changed_files_source": "merge_commit" if merge_commit else (
            "file_scope_contract.changed_files"
            if workflow._record_has_file_scope_changed_files(record)
            else "allowed_write_scope"
        ),
        "validation_evidence": evidence,
        "production_gates": gates,
        "backend_restart": {
            "required": runtime_contract.get("backend_restart_required"),
            "owner": "user",
            "target_id": runtime_contract.get("target_id"),
            "operator_runbook_ref": runtime_contract.get("operator_runbook_ref"),
        },
        "post_restart_effective_gate": "passed" if runtime_gate_passed else "pending_user_restart",
        "runtime_identity_match": (
            True
            if runtime_gate_passed and runtime_contract.get("backend_restart_required")
            else ("pending" if runtime_contract.get("backend_restart_required") else "not_required")
        ),
        "post_restart_receipt": post_restart_receipt,
        "post_restart_receipt_errors": runtime_receipt_errors,
        "runtime_contract_errors": runtime_contract_errors,
        "runtime_contract": runtime_contract,
        "dry_run": not apply,
        "workflow_gate": workflow_gate,
        "required_checks": [
            "closure_requirements_completed",
            "validation_evidence_attached",
            "BUG_JSON_and_GitHub_issue_status_aligned",
            "production_gates_reported",
            "post_restart_runtime_identity_and_smoke_verified_when_backend_restart_required",
        ],
        "next_agent_steps": [
            "verify_closure_requirements_item_by_item",
            "run_close_sync_apply_from_clean_registry_worktree",
            "sync_github_issue_status_with_gh_or_mcp",
            "record_final_production_gates",
        ],
    }
    workflow._write_json(output_dir / "close-sync-plan.json", payload)
    if apply:
        if not pr_url:
            raise workflow.WorkflowError("close-sync --apply requires --pr-url")
        if not evidence:
            raise workflow.WorkflowError("close-sync --apply requires at least one --validation-evidence")
        started = workflow.time.monotonic()
        pr_check = source_pr_check or workflow._verify_pr_merged(pr_url, skip_github_check=skip_github_check)
        verified_merge_commit = workflow._merge_commit_from_pr_check(pr_check)
        if merge_commit and verified_merge_commit and merge_commit != verified_merge_commit:
            raise workflow.WorkflowError("close-sync merge commit differs from the verified source PR")
        merge_commit = merge_commit or verified_merge_commit
        closed_at = workflow._closed_at_from_pr_check(pr_check)
        if (
            runtime_contract.get("backend_restart_required")
            and runtime_receipt
            and str(runtime_receipt.get("expected_identity") or "").strip() != str(merge_commit or "").strip()
        ):
            runtime_receipt_errors.append("post-restart receipt expected identity does not match verified PR merge commit")
            runtime_gate_passed = False
            payload["post_restart_effective_gate"] = "pending_user_restart"
            payload["runtime_identity_match"] = False
            payload["post_restart_receipt_errors"] = workflow.flow._unique_strings(runtime_receipt_errors)
        updated = dict(record)
        runtime_pending = bool(runtime_contract.get("backend_restart_required") and not runtime_gate_passed)
        source_fixed_at = record.get("fixed_at") or closed_at or workflow._utc_now()
        issue_closed_at = (
            None
            if runtime_pending
            else (workflow._utc_now() if runtime_contract.get("backend_restart_required") else closed_at)
        )
        already_fixed_for_source = (
            str(record.get("status") or "").strip().lower() in {"fixed", "verified"}
            and str(record.get("pr_url") or "").strip() == str(pr_url or "").strip()
            and (
                not merge_commit
                or str(record.get("fix_commit") or "").strip() == str(merge_commit).strip()
            )
        )
        durable_validation_evidence = (
            workflow.flow._as_list(record.get("validation_evidence"))
            if already_fixed_for_source
            else workflow.flow._unique_strings([*workflow.flow._as_list(record.get("validation_evidence")), *evidence])
        )
        updated.update(
            {
                "status": "fixed_source_pending_user_restart" if runtime_pending else (
                    "verified" if runtime_contract.get("backend_restart_required") else "fixed"
                ),
                "closed_at": issue_closed_at,
                "fixed_at": source_fixed_at,
                "fix_commit": merge_commit,
                "pr_url": pr_url,
                "validation_evidence": durable_validation_evidence,
                **gates,
            }
        )
        updated_runtime = dict(updated.get("runtime_contract") or {})
        updated_runtime.update(
            {
                "backend_restart_owner": "user",
                "post_restart_effective_gate": "pending_user_restart" if runtime_pending else (
                    "passed" if runtime_contract.get("backend_restart_required") else "not_required"
                ),
                "runtime_identity_match": "pending" if runtime_pending else (
                    True if runtime_contract.get("backend_restart_required") else "not_required"
                ),
                "post_restart_receipt_ref": post_restart_receipt,
            }
        )
        if (
            runtime_contract.get("backend_restart_required")
            and not runtime_pending
            and runtime_receipt
            and runtime_receipt_path
        ):
            updated_runtime["post_restart_receipt_summary"] = workflow._post_restart_receipt_summary(
                runtime_receipt_path,
                runtime_receipt,
            )
        updated["runtime_contract"] = updated_runtime
        if merge_commit:
            updated["file_scope_contract"] = workflow._actual_file_scope_contract(
                record, workflow._merged_commit_changed_files(merge_commit),
            )
        if persist_bug_json:
            workflow._write_json(source_path, updated)
        pending_restart_ledger: dict[str, Any] | None = None
        if runtime_pending:
            pending_restart_ledger = workflow._record_pending_restart_verify_entry(
                bug_id=canonical_bug_id,
                source_pr_url=pr_url,
                merge_commit=merge_commit,
                target_id=runtime_contract.get("target_id"),
                operator_runbook_ref=runtime_contract.get("operator_runbook_ref"),
                validation_evidence=durable_validation_evidence,
                production_gates=gates,
            )
        evidence_payload = {
            **payload,
            "workflow_gate": "fixed_source_pending_user_restart" if runtime_pending else "close_synced",
            "dry_run": False,
            "persist_bug_json": persist_bug_json,
            "pr_check": pr_check,
            "merge_commit": merge_commit,
            "updated_bug_json": workflow._repo_rel(source_path, close_sync_root) if persist_bug_json else None,
            "pending_restart_verify": runtime_pending,
            "pending_restart_ledger": pending_restart_ledger,
        }
        github_sync = (
            workflow._sync_github_issue_runtime_pending(updated, evidence_payload, root=close_sync_root)
            if runtime_pending
            else workflow._sync_github_issue_after_close(updated, evidence_payload, root=close_sync_root)
        )
        evidence_payload["github_issue_sync"] = github_sync
        workflow._write_json(output_dir / "close-sync-evidence.json", evidence_payload)
        if not runtime_pending and github_sync.get("status") != "synced":
            raise workflow.WorkflowError(
                "close-sync GitHub Issue state/label synchronization is incomplete; "
                f"status={github_sync.get('status') or 'unknown'}"
            )
        timing = workflow._workflow_timing_summary(canonical_bug_id, root=close_sync_root)
        workflow._write_state(
            canonical_bug_id,
            state="fixed_source_pending_user_restart" if runtime_pending else "close_synced",
            root=close_sync_root,
            pr_url=pr_url,
            commit=merge_commit,
            validation_evidence=evidence,
            production_gates=gates,
            github_issue_sync=github_sync,
            timing_summary=timing,
            post_restart_effective_gate=updated_runtime["post_restart_effective_gate"],
            runtime_identity_match=updated_runtime["runtime_identity_match"],
            next_actions=(
                ["user_restart_catalog_target", "run_post_restart_verify", "rerun_close_sync_with_receipt", "source_cleanup_independent"]
                if runtime_pending
                else ["sync_local_main", "cleanup_after_merge"]
            ),
        )
        workflow._append_event(
            canonical_bug_id,
            event="close_sync_apply" if not runtime_pending else "source_fixed_runtime_pending",
            state="close_synced" if not runtime_pending else "fixed_source_pending_user_restart",
            root=close_sync_root,
            duration_seconds=workflow.time.monotonic() - started,
            evidence={
                "pr_url": pr_url,
                "merge_commit": merge_commit,
                "github_issue_sync_status": github_sync.get("status"),
            },
        )
        evidence_payload["timing_summary"] = workflow._workflow_timing_summary(canonical_bug_id, root=close_sync_root)
        return evidence_payload
    return payload


def build_close_sync_batch_plan(
    *,
    bug_ids: list[str],
    pr_url: str | None,
    apply: bool,
    allow_missing_linkage: bool,
    validation_evidence: list[str] | None = None,
    merge_commit: str | None = None,
    production_gates: dict[str, str] | None = None,
    skip_github_check: bool = False,
    create_registry_worktree: bool = False,
    allow_current_worktree: bool = False,
    persist_bug_json: bool = True,
    source_pr_check: dict[str, Any] | None = None,
) -> dict[str, Any]:
    canonical_bug_ids = workflow.flow._unique_strings([item.strip().upper() for item in bug_ids if item.strip()])
    if not canonical_bug_ids:
        raise workflow.WorkflowError("close-sync-batch requires at least one --bug-id")
    evidence = [item for item in validation_evidence or [] if item.strip()]
    gates = production_gates or workflow._production_gates_payload()
    records: list[dict[str, Any]] = []
    source_paths: list[Path] = []
    for item in canonical_bug_ids:
        record, source_path = workflow.find_bug_record(bug_id=item, issue_json=None)
        missing = workflow._require_github_linkage(record, allow_missing=allow_missing_linkage)
        status = str(record.get("status") or "").strip()
        if status not in workflow.flow.VALID_BUG_STATUSES:
            raise workflow.WorkflowError(f"{item} has invalid status for close/sync: {status!r}")
        records.append({"bug_id": item, "record": record, "source_path": source_path, "missing_github_linkage": missing})
        source_paths.append(source_path)
    runtime_contracts = {
        row["bug_id"]: workflow.build_runtime_contract(
            record=row["record"],
            changed_files=workflow.resolve_record_runtime_changed_files(row["record"]),
            root=workflow.REPO_ROOT,
            fresh_process_evidence=workflow.flow._as_list((row["record"].get("runtime_contract") or {}).get("fresh_process_evidence"))
            if isinstance(row["record"].get("runtime_contract"), dict)
            else [],
        )
        for row in records
    }
    runtime_contract_errors = {
        bug_id: list(contract.get("blocking") or [])
        for bug_id, contract in runtime_contracts.items()
        if contract.get("blocking")
    }
    if runtime_contract_errors:
        detail = "; ".join(
            f"{bug_id}: {', '.join(errors)}"
            for bug_id, errors in sorted(runtime_contract_errors.items())
        )
        raise workflow.WorkflowError("runtime contracts block close-sync-batch: " + detail)
    runtime_batch_bug_ids = [
        bug_id for bug_id, contract in runtime_contracts.items() if contract.get("backend_restart_required")
    ]
    if runtime_batch_bug_ids:
        raise workflow.WorkflowError(
            "close-sync-batch cannot close runtime BUGs; use per-issue post-restart receipts: "
            + ", ".join(runtime_batch_bug_ids)
        )
    compatibility = workflow._close_sync_batch_compatibility(
        [row["record"] for row in records],
        runtime_contracts,
        requested_production_gates=gates,
        pr_url=pr_url,
    )
    if compatibility["blocking"]:
        raise workflow.WorkflowError("close-sync-batch compatibility blocked: " + "; ".join(compatibility["blocking"]))
    registry_worktree_plan = workflow._maybe_create_close_sync_batch_worktree(
        bug_ids=canonical_bug_ids,
        create=create_registry_worktree,
        dry_run=not apply,
    )
    close_sync_root = Path(registry_worktree_plan["worktree"]) if create_registry_worktree else workflow.REPO_ROOT
    target_pairs: list[tuple[str, dict[str, Any], Path, list[str]]] = []
    if create_registry_worktree and apply:
        for item, record, source_path in [(row["bug_id"], row["record"], row["source_path"]) for row in records]:
            rel_source = source_path.resolve().relative_to(workflow.REPO_ROOT.resolve())
            target_source = close_sync_root / rel_source
            if not target_source.exists():
                raise workflow.WorkflowError(f"BUG JSON does not exist in close-sync batch worktree: {target_source}")
            target_record = workflow._load_json(target_source)
            target_pairs.append((item, target_record, target_source, []))
    else:
        target_pairs = [
            (row["bug_id"], row["record"], row["source_path"], row["missing_github_linkage"])
            for row in records
        ]
    apply_guard = (
        {"blocking": [], "warnings": [], "skipped": True, "reason": "direct_sync_without_registry_file_write"}
        if apply and not persist_bug_json and not create_registry_worktree
        else (workflow._validate_close_sync_apply_target(close_sync_root) if apply else None)
    )
    if apply_guard and apply_guard["blocking"] and not allow_current_worktree:
        raise workflow.WorkflowError("; ".join(apply_guard["blocking"]))
    batch_id = "-".join(canonical_bug_ids)
    output_dir = close_sync_root / workflow.WORKFLOW_ROOT / batch_id
    workflow_gate = "ready_for_apply" if pr_url and evidence else ("missing_validation_evidence" if pr_url else "missing_pr_url")
    payload: dict[str, Any] = {
        "schema_version": "aistock_issue_workflow_close_sync_batch_v1",
        "generated_at": workflow._utc_now(),
        "batch_id": batch_id,
        "bug_ids": canonical_bug_ids,
        "source_bug_jsons": [workflow._repo_rel(path, close_sync_root) for path in source_paths],
        "registry_root": str(close_sync_root),
        "registry_worktree_plan": registry_worktree_plan,
        "apply_guard": apply_guard,
        "merged_pr": pr_url,
        "merge_commit": merge_commit,
        "validation_evidence": evidence,
        "production_gates": gates,
        "compatibility": compatibility,
        "dry_run": not apply,
        "workflow_gate": workflow_gate,
        "per_issue": [
            {
                "bug_id": item,
                "github_issue_number": record.get("github_issue_number"),
                "github_issue_url": record.get("github_issue_url"),
                "source_bug_json": workflow._repo_rel(path, close_sync_root),
                "missing_github_linkage": missing,
                "source_pr_url": str(record.get("pr_url") or "") or None,
                "source_fix_commit": str(record.get("fix_commit") or "") or None,
                "runtime_contract": runtime_contracts.get(item),
                "compatibility_key": compatibility["compatibility_key"],
            }
            for item, record, path, missing in target_pairs
        ],
        "next_agent_steps": [
            "verify_shared_source_pr_covers_each_bug",
            "run_close_sync_batch_apply_from_clean_registry_worktree",
            "sync_each_github_issue_status",
            "persist_one_close_sync_pr_for_the_batch",
        ],
    }
    workflow._write_json(output_dir / "close-sync-batch-plan.json", payload)
    if not apply:
        return payload
    if not pr_url:
        raise workflow.WorkflowError("close-sync-batch --apply requires --pr-url")
    if not evidence:
        raise workflow.WorkflowError("close-sync-batch --apply requires at least one --validation-evidence")
    started = workflow.time.monotonic()
    pr_check = source_pr_check or workflow._verify_pr_merged(pr_url, skip_github_check=skip_github_check)
    merge_commit = merge_commit or workflow._merge_commit_from_pr_check(pr_check)
    closed_at = workflow._closed_at_from_pr_check(pr_check)
    updated_paths: list[str] = []
    github_syncs: dict[str, Any] = {}
    for item, record, source_path, _missing in target_pairs:
        updated = dict(record)
        already_fixed_for_source = (
            str(record.get("status") or "").strip().lower() in {"fixed", "verified"}
            and str(record.get("pr_url") or "").strip() == str(pr_url or "").strip()
            and (
                not merge_commit
                or str(record.get("fix_commit") or "").strip() == str(merge_commit).strip()
            )
        )
        durable_validation_evidence = (
            workflow.flow._as_list(record.get("validation_evidence"))
            if already_fixed_for_source
            else workflow.flow._unique_strings([*workflow.flow._as_list(record.get("validation_evidence")), *evidence])
        )
        updated.update(
            {
                "status": "fixed",
                "closed_at": closed_at,
                "fixed_at": record.get("fixed_at") or closed_at or workflow._utc_now(),
                "fix_commit": merge_commit,
                "pr_url": pr_url,
                "validation_evidence": durable_validation_evidence,
                **gates,
            }
        )
        if persist_bug_json:
            workflow._write_json(source_path, updated)
            updated_paths.append(workflow._repo_rel(source_path, close_sync_root))
        issue_evidence = {
            **payload,
            "workflow_gate": "close_synced",
            "bug_id": item,
            "merge_commit": merge_commit,
            "updated_bug_json": workflow._repo_rel(source_path, close_sync_root),
            "per_issue_compatibility_key": compatibility["compatibility_key"],
        }
        github_syncs[item] = workflow._sync_github_issue_after_close(updated, issue_evidence, root=close_sync_root)
        workflow._write_state(
            item,
            state="close_synced",
            root=close_sync_root,
            pr_url=pr_url,
            commit=merge_commit,
            validation_evidence=evidence,
            production_gates=gates,
            github_issue_sync=github_syncs[item],
            next_actions=["persist_batch_close_sync_pr", "sync_local_main", "cleanup_after_merge"],
        )
        workflow._append_event(
            item,
            event="close_sync_batch_apply",
            state="close_synced",
            root=close_sync_root,
            duration_seconds=0.0,
            evidence={"batch_id": batch_id, "pr_url": pr_url, "merge_commit": merge_commit},
        )
    evidence_payload = {
        **payload,
        "workflow_gate": "close_synced",
        "dry_run": False,
        "pr_check": pr_check,
        "merge_commit": merge_commit,
        "updated_bug_jsons": updated_paths,
        "github_issue_sync": github_syncs,
        "duration_seconds": round(workflow.time.monotonic() - started, 3),
    }
    workflow._write_json(output_dir / "close-sync-batch-evidence.json", evidence_payload)
    return evidence_payload


def build_close_sync_aggregate_plan(
    *,
    bug_ids: list[str],
    apply: bool,
    source_pr_urls: dict[str, str] | None = None,
    skip_github_check: bool = False,
    create_registry_worktree: bool = False,
    allow_current_worktree: bool = False,
) -> dict[str, Any]:
    """Close independently merged, non-runtime BUGs in one metadata-only PR.

    Unlike close-sync-batch, this mode never projects one source PR identity or
    one validation receipt onto every BUG. Source identities may come from the
    record or explicit per-BUG mappings. Missing BUG JSON evidence may be
    satisfied only by a commit-bound durable receipt in that BUG's merged
    source PR. Every source PR is verified before any BUG JSON is changed.
    """
    canonical_bug_ids = workflow.flow._unique_strings([item.strip().upper() for item in bug_ids if item.strip()])
    if len(canonical_bug_ids) < 2:
        raise workflow.WorkflowError("close-sync-aggregate requires at least two unique --bug-id values")
    requested_source_prs = {
        str(key).strip().upper(): str(value).strip().rstrip("/")
        for key, value in (source_pr_urls or {}).items()
    }
    unknown_mappings = sorted(set(requested_source_prs) - set(canonical_bug_ids))
    if unknown_mappings:
        raise workflow.WorkflowError(
            "close-sync-aggregate received --source-pr mappings for unselected BUGs: "
            + workflow._delimited_text(unknown_mappings, ", ")
        )

    records: list[dict[str, Any]] = []
    for item in canonical_bug_ids:
        record, source_path = workflow.find_bug_record(bug_id=item, issue_json=None)
        missing = workflow._require_github_linkage(record, allow_missing=False)
        status = str(record.get("status") or "").strip()
        if status not in workflow.flow.VALID_BUG_STATUSES:
            raise workflow.WorkflowError(f"{item} has invalid status for close/sync: {status!r}")
        recorded_pr_url = str(record.get("pr_url") or "").strip().rstrip("/")
        mapped_pr_url = requested_source_prs.get(item, "")
        if recorded_pr_url and mapped_pr_url and recorded_pr_url != mapped_pr_url:
            raise workflow.WorkflowError(
                f"close-sync-aggregate source PR mismatch for {item}: "
                f"recorded={recorded_pr_url} requested={mapped_pr_url}"
            )
        source_pr_url = mapped_pr_url or recorded_pr_url
        if not source_pr_url:
            raise workflow.WorkflowError(
                f"close-sync-aggregate requires a source PR for {item}; "
                f"pass --source-pr {item}=https://github.com/{workflow.GITHUB_REPO}/pull/NNN"
            )
        durable_evidence = workflow.flow._unique_strings(workflow.flow._as_list(record.get("validation_evidence")))
        records.append(
            {
                "bug_id": item,
                "record": record,
                "source_path": source_path,
                "missing_github_linkage": missing,
                "source_pr_url": source_pr_url,
                "validation_evidence": durable_evidence,
                "validation_receipt_profile": None,
                "source_record_fingerprint": workflow._short_hash(record, length=16),
            }
        )

    selected_source_pr_urls = [row["source_pr_url"] for row in records]
    if len(set(selected_source_pr_urls)) != len(selected_source_pr_urls):
        raise workflow.WorkflowError(
            "close-sync-aggregate requires independent source PRs; shared source PR records belong in close-sync-batch"
        )

    runtime_contracts = {
        row["bug_id"]: workflow.build_runtime_contract(
            record=row["record"],
            changed_files=workflow.resolve_record_runtime_changed_files(row["record"]),
            root=workflow.REPO_ROOT,
            fresh_process_evidence=workflow.flow._as_list((row["record"].get("runtime_contract") or {}).get("fresh_process_evidence"))
            if isinstance(row["record"].get("runtime_contract"), dict)
            else [],
        )
        for row in records
    }
    runtime_contract_errors = {
        bug_id: list(contract.get("blocking") or [])
        for bug_id, contract in runtime_contracts.items()
        if contract.get("blocking")
    }
    if runtime_contract_errors:
        detail = workflow._delimited_text(
            (
                f"{bug_id}: {workflow._delimited_text(errors, ', ')}"
                for bug_id, errors in sorted(runtime_contract_errors.items())
            ),
            "; ",
        )
        raise workflow.WorkflowError("runtime contracts block close-sync-aggregate: " + detail)
    runtime_pending = sorted(
        bug_id for bug_id, contract in runtime_contracts.items() if contract.get("backend_restart_required")
    )
    if runtime_pending:
        raise workflow.WorkflowError(
            "close-sync-aggregate excludes runtime/restart-pending BUGs; complete them individually: "
            + workflow._delimited_text(runtime_pending, ", ")
        )

    for row in records:
        if row["validation_evidence"]:
            continue
        receipt_profile = workflow._merged_pr_validation_receipt_profile(row["source_pr_url"])
        if not receipt_profile.get("durable_receipt_present"):
            raise workflow.WorkflowError(
                f"close-sync-aggregate requires durable validation evidence for {row['bug_id']}; "
                f"source PR receipt status={receipt_profile.get('status') or 'unknown'} "
                f"error={receipt_profile.get('error') or 'none'}"
            )
        row["validation_receipt_profile"] = receipt_profile
        row["validation_evidence"] = [
            "source PR durable validation receipt: "
            f"pr={row['source_pr_url']} head={receipt_profile.get('head_oid')} "
            f"receipt_commit={receipt_profile.get('receipt_commit')} status=passed"
        ]

    apply_guard = (
        workflow._validate_close_sync_apply_target(workflow.REPO_ROOT)
        if apply and not create_registry_worktree
        else None
    )
    if apply_guard and apply_guard["blocking"] and not allow_current_worktree:
        raise workflow.WorkflowError(workflow._delimited_text(apply_guard["blocking"], "; "))

    verified_sources: dict[str, dict[str, Any]] = {}
    if apply:
        for row in records:
            receipt_profile = row.get("validation_receipt_profile") or {}
            if receipt_profile.get("durable_receipt_present") and receipt_profile.get("merge_commit"):
                pr_check = {
                    "checked": True,
                    "merged": True,
                    "source": "commit_bound_validation_receipt",
                    "pr": {
                        "mergeCommit": {"oid": receipt_profile["merge_commit"]},
                        "mergedAt": receipt_profile.get("merged_at"),
                        "url": row["source_pr_url"],
                    },
                }
            else:
                pr_check = workflow._verify_pr_merged(row["source_pr_url"], skip_github_check=skip_github_check)
            source_merge_commit = workflow._merge_commit_from_pr_check(pr_check)
            if not source_merge_commit:
                raise workflow.WorkflowError(f"cannot resolve merged commit for {row['bug_id']} source PR")
            verified_sources[row["bug_id"]] = {
                "pr_check": pr_check,
                "source_merge_commit": source_merge_commit,
                "closed_at": workflow._closed_at_from_pr_check(pr_check),
            }

    registry_worktree_plan = workflow._maybe_create_close_sync_aggregate_worktree(
        bug_ids=canonical_bug_ids,
        create=create_registry_worktree,
        dry_run=not apply,
    )
    close_sync_root = (
        Path(registry_worktree_plan["worktree"])
        if create_registry_worktree and apply
        else workflow.REPO_ROOT
    )
    target_rows: list[dict[str, Any]] = []
    if create_registry_worktree and apply:
        for row in records:
            rel_source = row["source_path"].resolve().relative_to(workflow.REPO_ROOT.resolve())
            target_source = close_sync_root / rel_source
            if not target_source.exists():
                raise workflow.WorkflowError(f"BUG JSON does not exist in close-sync aggregate worktree: {target_source}")
            target_record = workflow._load_json(target_source)
            if (
                str(target_record.get("bug_id") or "").strip().upper() != row["bug_id"]
                or workflow._short_hash(target_record, length=16) != row["source_record_fingerprint"]
            ):
                raise workflow.WorkflowError(
                    f"{row['bug_id']} changed while the aggregate worktree was created; rebuild the plan from current main"
                )
            target_rows.append(
                {
                    **row,
                    "record": target_record,
                    "source_path": target_source,
                }
            )
    else:
        target_rows = records

    selected_source_pr_urls = [row["source_pr_url"] for row in target_rows]

    if apply and create_registry_worktree:
        apply_guard = workflow._validate_close_sync_apply_target(close_sync_root)
    if apply_guard and apply_guard["blocking"] and not allow_current_worktree:
        raise workflow.WorkflowError(workflow._delimited_text(apply_guard["blocking"], "; "))

    aggregate_id = workflow._delimited_text(canonical_bug_ids, "-")
    aggregate_key = f"close-sync-aggregate:{workflow._short_hash([(row['bug_id'], row['source_pr_url']) for row in target_rows], length=12)}"
    output_dir = close_sync_root / workflow.WORKFLOW_ROOT / aggregate_id
    per_issue = [
        {
            "bug_id": row["bug_id"],
            "github_issue_number": row["record"].get("github_issue_number"),
            "github_issue_url": row["record"].get("github_issue_url"),
            "source_bug_json": workflow._repo_rel(row["source_path"], close_sync_root),
            "missing_github_linkage": row["missing_github_linkage"],
            "source_pr_url": row["source_pr_url"],
            "source_merge_commit": str(row["record"].get("fix_commit") or "") or None,
            "validation_evidence": row["validation_evidence"],
            "validation_receipt_profile": row.get("validation_receipt_profile"),
            "runtime_contract": runtime_contracts[row["bug_id"]],
        }
        for row in target_rows
    ]
    payload: dict[str, Any] = {
        "schema_version": "aistock_issue_workflow_close_sync_aggregate_v1",
        "generated_at": workflow._utc_now(),
        "aggregate_id": aggregate_id,
        "aggregate_key": aggregate_key,
        "bug_ids": canonical_bug_ids,
        "source_bug_jsons": [row["source_bug_json"] for row in per_issue],
        "source_prs": selected_source_pr_urls,
        "registry_root": str(close_sync_root),
        "registry_worktree_plan": registry_worktree_plan,
        "apply_guard": apply_guard,
        "merged_pr": None,
        "merge_commit": None,
        "validation_evidence": [],
        "production_gates": {},
        "per_issue": per_issue,
        "dry_run": not apply,
        "workflow_gate": "ready_for_apply",
        "next_agent_steps": [
            "verify_each_source_pr_and_receipt_independently",
            "run_close_sync_aggregate_apply_from_clean_registry_worktree",
            "sync_each_github_issue_status",
            "persist_one_metadata_only_close_sync_pr",
        ],
    }
    workflow._write_json(output_dir / "close-sync-aggregate-plan.json", payload)
    if not apply:
        return payload

    started = workflow.time.monotonic()
    verified_rows = [
        {**row, **verified_sources[row["bug_id"]]}
        for row in target_rows
    ]

    updated_paths: list[str] = []
    github_syncs: dict[str, Any] = {}
    verified_per_issue: list[dict[str, Any]] = []
    for row in verified_rows:
        item = row["bug_id"]
        record = row["record"]
        closed_at = row["closed_at"]
        updated = dict(record)
        updated.update(
            {
                "status": "fixed",
                "closed_at": closed_at,
                "fixed_at": record.get("fixed_at") or closed_at or workflow._utc_now(),
                "fix_commit": row["source_merge_commit"],
                "pr_url": row["source_pr_url"],
                "validation_evidence": row["validation_evidence"],
            }
        )
        workflow._write_json(row["source_path"], updated)
        updated_path = workflow._repo_rel(row["source_path"], close_sync_root)
        updated_paths.append(updated_path)
        per_issue_gates = {
            key: str(updated.get(key) or "noop") for key in workflow._CLOSE_SYNC_PRODUCTION_GATE_KEYS
        }
        issue_evidence = {
            "schema_version": payload["schema_version"],
            "workflow_gate": "close_synced",
            "aggregate_id": aggregate_id,
            "aggregate_key": aggregate_key,
            "bug_id": item,
            "merged_pr": row["source_pr_url"],
            "merge_commit": row["source_merge_commit"],
            "source_pr_url": row["source_pr_url"],
            "source_merge_commit": row["source_merge_commit"],
            "validation_evidence": row["validation_evidence"],
            "production_gates": per_issue_gates,
            "updated_bug_json": updated_path,
        }
        github_syncs[item] = workflow._sync_github_issue_after_close(updated, issue_evidence, root=close_sync_root)
        if github_syncs[item].get("status") != "synced":
            raise workflow.WorkflowError(
                f"close-sync-aggregate GitHub Issue synchronization is incomplete for {item}: "
                f"status={github_syncs[item].get('status') or 'unknown'}"
            )
        workflow._write_state(
            item,
            state="close_synced",
            root=close_sync_root,
            pr_url=row["source_pr_url"],
            commit=row["source_merge_commit"],
            validation_evidence=row["validation_evidence"],
            production_gates=per_issue_gates,
            github_issue_sync=github_syncs[item],
            next_actions=["persist_aggregate_close_sync_pr", "sync_local_main", "cleanup_after_merge"],
        )
        workflow._append_event(
            item,
            event="close_sync_aggregate_apply",
            state="close_synced",
            root=close_sync_root,
            duration_seconds=0.0,
            evidence={
                "aggregate_id": aggregate_id,
                "source_pr_url": row["source_pr_url"],
                "source_merge_commit": row["source_merge_commit"],
            },
        )
        verified_per_issue.append(
            {
                **next(value for value in per_issue if value["bug_id"] == item),
                "source_merge_commit": row["source_merge_commit"],
                "pr_check": row["pr_check"],
            }
        )

    evidence_payload = {
        **payload,
        "workflow_gate": "close_synced",
        "dry_run": False,
        "per_issue": verified_per_issue,
        "updated_bug_jsons": updated_paths,
        "github_issue_sync": github_syncs,
        "duration_seconds": round(workflow.time.monotonic() - started, 3),
    }
    workflow._write_json(output_dir / "close-sync-aggregate-evidence.json", evidence_payload)
    return evidence_payload


def build_post_restart_batch_closure_plan(
    *,
    bug_ids: list[str] | None = None,
    receipt_paths: dict[str, str] | None = None,
    apply: bool = False,
    create_registry_worktree: bool = False,
    allow_current_worktree: bool = False,
) -> dict[str, Any]:
    """Batch-close runtime-restart BUGs after user restart and verified post-restart receipts without per-bug close-sync PRs."""
    ledger = workflow._load_pending_restart_ledger()
    ledger_entries = ledger.get("entries") or {}
    requested_ids = workflow.flow._unique_strings([str(item).strip().upper() for item in (bug_ids or []) if str(item).strip()])
    if not requested_ids:
        requested_ids = sorted(
            key
            for key, entry in ledger_entries.items()
            if isinstance(entry, dict) and entry.get("status") == "pending_restart_verify"
        )
    if not requested_ids:
        return {
            "schema_version": "aistock_post_restart_batch_closure_v1",
            "generated_at": workflow._utc_now(),
            "bug_ids": [],
            "dry_run": not apply,
            "workflow_gate": "noop",
            "closed_bug_ids": [],
            "close_sync_worktrees_created": 0,
            "close_sync_prs_created": 0,
            "blocking": [],
            "per_issue": [],
            "ledger_path": str(workflow._pending_restart_ledger_path()),
            "ledger_remaining_count": len(ledger_entries),
        }

    normalized_receipts = {
        str(key).strip().upper(): str(value).strip()
        for key, value in (receipt_paths or {}).items()
        if str(key).strip() and str(value).strip()
    }
    blocking: list[str] = []
    per_issue: list[dict[str, Any]] = []
    prepared_rows: list[dict[str, Any]] = []
    for item in requested_ids:
        entry = ledger_entries.get(item) if isinstance(ledger_entries.get(item), dict) else {}
        record, source_path = workflow.find_bug_record(bug_id=item, issue_json=None)
        source_pr_url = str(entry.get("source_pr_url") or record.get("pr_url") or "").strip() or None
        merge_commit = str(entry.get("merge_commit") or record.get("fix_commit") or "").strip() or None
        runtime_changed_files = (
            workflow._merged_commit_changed_files(merge_commit)
            if merge_commit
            else workflow.resolve_record_runtime_changed_files(record)
        )
        runtime_contract = workflow.build_runtime_contract(
            record=record,
            changed_files=runtime_changed_files,
            root=workflow.REPO_ROOT,
            fresh_process_evidence=workflow.flow._as_list((record.get("runtime_contract") or {}).get("fresh_process_evidence"))
            if isinstance(record.get("runtime_contract"), dict)
            else [],
        )
        default_receipt = workflow.REPO_ROOT / workflow.WORKFLOW_ROOT / item / "post-restart-verify.json"
        receipt_ref = normalized_receipts.get(item) or (str(default_receipt) if default_receipt.exists() else None)
        item_errors: list[str] = list(runtime_contract.get("blocking") or [])
        if not source_pr_url:
            item_errors.append(f"{item}: missing source_pr_url in pending_restart_verify ledger or BUG JSON")
        if not merge_commit:
            item_errors.append(f"{item}: missing merge_commit in pending_restart_verify ledger or BUG JSON")
        if not receipt_ref:
            item_errors.append(f"{item}: missing post-restart-verify receipt")
            receipt_obj, receipt_path_obj, receipt_errors = None, None, []
        else:
            receipt_obj, receipt_path_obj, receipt_errors = workflow._validate_post_restart_receipt(
                receipt_ref,
                canonical_bug_id=item,
                runtime_contract=runtime_contract,
                merge_commit=merge_commit,
                root=workflow.REPO_ROOT,
            )
            item_errors.extend(f"{item}: {err}" for err in receipt_errors)
        item_errors = workflow.flow._unique_strings(item_errors)
        blocking.extend(item_errors)
        row = {
            "bug_id": item,
            "record": record,
            "source_path": source_path,
            "entry": entry,
            "source_pr_url": source_pr_url,
            "merge_commit": merge_commit,
            "runtime_contract": runtime_contract,
            "receipt_ref": receipt_ref,
            "receipt": receipt_obj,
            "receipt_path": receipt_path_obj,
            "errors": item_errors,
            "ready": not item_errors,
        }
        prepared_rows.append(row)
        per_issue.append(
            {
                "bug_id": item,
                "source_bug_json": workflow._repo_rel(source_path, workflow.REPO_ROOT),
                "source_pr_url": source_pr_url,
                "merge_commit": merge_commit,
                "target_id": runtime_contract.get("target_id"),
                "receipt_ref": receipt_ref,
                "ready": not item_errors,
                "errors": item_errors,
            }
        )

    payload: dict[str, Any] = {
        "schema_version": "aistock_post_restart_batch_closure_v1",
        "generated_at": workflow._utc_now(),
        "bug_ids": requested_ids,
        "dry_run": not apply,
        "create_registry_worktree": create_registry_worktree,
        "per_issue": per_issue,
        "blocking": workflow.flow._unique_strings(blocking),
        "close_sync_worktrees_created": 0,
        "close_sync_prs_created": 0,
        "ledger_path": str(workflow._pending_restart_ledger_path()),
        "workflow_gate": "blocked" if blocking else "ready_for_apply",
    }
    if not apply or blocking:
        return payload

    registry_worktree_plan: dict[str, Any] | None = None
    close_sync_root = workflow.REPO_ROOT
    if create_registry_worktree:
        registry_worktree_plan = workflow._maybe_create_close_sync_aggregate_worktree(
            bug_ids=requested_ids,
            create=True,
            dry_run=False,
        )
        close_sync_root = Path(registry_worktree_plan["worktree"])
        apply_guard = workflow._validate_close_sync_apply_target(close_sync_root)
        if apply_guard["blocking"] and not allow_current_worktree:
            raise workflow.WorkflowError(workflow._delimited_text(apply_guard["blocking"], "; "))
        payload["registry_root"] = str(close_sync_root)
        payload["registry_worktree_plan"] = registry_worktree_plan
        payload["close_sync_worktrees_created"] = int(bool(registry_worktree_plan.get("created")))

    closed_ids: list[str] = []
    updated_paths: list[str] = []
    github_syncs: dict[str, Any] = {}
    for row in prepared_rows:
        item = row["bug_id"]
        record = dict(row["record"])
        entry = row["entry"]
        gates = dict(entry.get("production_gates") or workflow._production_gates_payload())
        evidence = workflow.flow._unique_strings(
            [*workflow.flow._as_list(record.get("validation_evidence")), *workflow.flow._as_list(entry.get("validation_evidence"))]
        )
        now_ts = workflow._utc_now()
        updated_runtime = dict(record.get("runtime_contract") or {})
        updated_runtime.update(
            {
                "backend_restart_owner": "user",
                "post_restart_effective_gate": "passed",
                "runtime_identity_match": True,
                "post_restart_receipt_ref": row["receipt_ref"],
            }
        )
        if row["receipt"] and row["receipt_path"]:
            updated_runtime["post_restart_receipt_summary"] = workflow._post_restart_receipt_summary(
                row["receipt_path"],
                row["receipt"],
            )
        updated = {
            **record,
            "status": "verified",
            "closed_at": now_ts,
            "fixed_at": record.get("fixed_at") or now_ts,
            "fix_commit": row["merge_commit"],
            "pr_url": row["source_pr_url"],
            "validation_evidence": evidence,
            "runtime_contract": updated_runtime,
            **gates,
        }
        updated_rel: str | None = None
        if create_registry_worktree:
            target_source = workflow._issue_json_path_for_worktree(row["source_path"], close_sync_root)
            if not target_source.exists():
                raise workflow.WorkflowError(f"BUG JSON does not exist in post-restart batch worktree: {target_source}")
            workflow._write_json(target_source, updated)
            updated_rel = workflow._repo_rel(target_source, close_sync_root)
            updated_paths.append(updated_rel)
        issue_evidence = {
            "schema_version": payload["schema_version"],
            "workflow_gate": "close_synced",
            "bug_id": item,
            "merged_pr": row["source_pr_url"],
            "merge_commit": row["merge_commit"],
            "validation_evidence": evidence,
            "production_gates": gates,
            "updated_bug_json": updated_rel,
        }
        github_sync = workflow._sync_github_issue_after_close(updated, issue_evidence, root=close_sync_root)
        github_syncs[item] = github_sync
        if github_sync.get("status") not in {"synced", "skipped_missing_issue_number"}:
            raise workflow.WorkflowError(
                f"close-post-restart-batch GitHub Issue sync incomplete for {item}: "
                f"status={github_sync.get('status') or 'unknown'}"
            )
        workflow._write_state(
            item,
            state="close_synced",
            root=close_sync_root,
            pr_url=row["source_pr_url"],
            commit=row["merge_commit"],
            validation_evidence=evidence,
            production_gates=gates,
            github_issue_sync=github_sync,
            post_restart_effective_gate="passed",
            runtime_identity_match=True,
            next_actions=["batch_post_restart_closure_complete"],
        )
        workflow._append_event(
            item,
            event="post_restart_batch_closed",
            state="close_synced",
            root=close_sync_root,
            duration_seconds=0.0,
            evidence={
                "source_pr_url": row["source_pr_url"],
                "merge_commit": row["merge_commit"],
                "post_restart_receipt": row["receipt_ref"],
            },
        )
        closed_ids.append(item)

    ledger_update = workflow._remove_pending_restart_verify_entries(closed_ids)
    payload.update(
        {
            "dry_run": False,
            "workflow_gate": "close_synced",
            "closed_bug_ids": closed_ids,
            "updated_bug_jsons": updated_paths,
            "github_issue_sync": github_syncs,
            "ledger_update": ledger_update,
            "ledger_remaining_count": ledger_update.get("remaining_count", 0),
        }
    )
    return payload


def build_cleanup_after_merge_plan(
    *,
    branch: str,
    bug_id: str | None = None,
    worktree: str | None = None,
    pr_url: str | None = None,
    apply: bool = False,
    sync_root: bool = False,
    canonical_root: str | None = None,
    source_merge_receipt: dict[str, Any] | None = None,
    source_receipt_path: str | None = None,
    verified_pr_check: dict[str, Any] | None = None,
    preflight_fetch: dict[str, Any] | None = None,
    supersession: dict[str, Any] | None = None,
) -> dict[str, Any]:
    root = Path(canonical_root) if canonical_root else workflow._canonical_root()
    branch_bug_match = workflow.BUG_ID_RE.search(branch)
    evidence_bug_id = bug_id or (branch_bug_match.group(0).upper() if branch_bug_match else None)
    pre_cleanup_fetch = workflow._cleanup_preflight_fetch_for_plan(
        root,
        apply=apply,
        cached=preflight_fetch,
    )
    current_branch = workflow._git(["branch", "--show-current"], cwd=root, check=False)
    local_branches = set(
        workflow._git(["for-each-ref", "--format=%(refname:short)", "refs/heads"], cwd=root, check=False).splitlines()
    )
    remote_ref_result = workflow._run_read_command_with_retry(
        ["git", "ls-remote", "--heads", "origin", branch],
        cwd=root,
        timeout=60,
        attempts=2 if apply else 1,
    )
    remote_ref = str(remote_ref_result.get("stdout") or "") if remote_ref_result.get("ok") else ""
    merged_refs = set(workflow._git(["branch", "--format=%(refname:short)", "--merged", "origin/main"], cwd=root, check=False).splitlines())
    merged = branch in merged_refs
    merge_verification = workflow._cleanup_merge_verification(
        branch,
        pr_url,
        merged,
        cwd=root,
        verified_pr_check=verified_pr_check,
    )
    supersession_verification: dict[str, Any] | None = None
    if supersession is not None:
        supersession_verification = workflow._cleanup_supersession_verification(
            branch=branch,
            bug_id=evidence_bug_id,
            expected_head=str(supersession.get("expected_head") or ""),
            mode=str(supersession.get("mode") or ""),
            authority_ref=str(supersession.get("authority_ref") or ""),
            reason=str(supersession.get("reason") or ""),
            replacement_pr_url=(
                str(supersession.get("replacement_pr_url"))
                if supersession.get("replacement_pr_url")
                else None
            ),
            supersession_comment_url=(
                str(supersession.get("supersession_comment_url"))
                if supersession.get("supersession_comment_url")
                else None
            ),
            remote_ref=remote_ref,
            root=root,
            worktree=worktree,
            disposal_manifest=supersession.get("disposal_manifest"),
            disposal_manifest_sha256=supersession.get("disposal_manifest_sha256"),
        )
        if supersession_verification.get("verified"):
            merge_verification = {
                "method": f"superseded_{supersession_verification.get('mode')}",
                "verified": True,
                "squash_merge_verified": False,
                "tree_equivalent_to_origin_main": (
                    supersession_verification.get("mode") == "patch_equivalent"
                ),
                "tree_equivalence_ref": branch,
                "pr_check": None,
                "path_equivalence": supersession_verification.get("authority"),
                "merge_commit_path_equivalence": None,
                "origin_path_equivalence": None,
            }
    squash_merge_verified = bool(merge_verification["squash_merge_verified"])
    pr_check = merge_verification["pr_check"]
    tree_equivalent = bool(merge_verification["tree_equivalent_to_origin_main"])
    merge_verified = bool(merge_verification["verified"])
    explicit_worktree_path = Path(worktree) if worktree else None
    registered_worktree_path = (
        None
        if explicit_worktree_path and explicit_worktree_path.exists()
        else workflow._registered_worktree_for_branch(branch, cwd=root)
    )
    worktree_path = explicit_worktree_path or registered_worktree_path
    worktree_clean = True
    worktree_registered = False
    worktree_exists = bool(worktree_path and worktree_path.exists())
    worktree_empty = False
    worktree_is_current_cwd = False
    worktree_orphan_profile: dict[str, Any] | None = None
    worktree_ignored_artifacts: dict[str, Any] | None = None
    worktree_process_references: dict[str, Any] | None = None
    merged_pr_receipt_profile: dict[str, Any] | None = None
    protected_receipt_paths = workflow._cleanup_protected_receipt_paths(evidence_bug_id)
    evidence_finalization = workflow._cleanup_evidence_finalization(evidence_bug_id)
    loaded_source_receipt = source_merge_receipt
    explicit_record_finalization: dict[str, Any] | None = None
    if loaded_source_receipt is None and source_receipt_path:
        requested_receipt_path = Path(source_receipt_path)
        receipt_candidates: list[tuple[Path, bool]] = []
        relative_receipt_path: Path | None = None
        if requested_receipt_path.is_absolute():
            receipt_candidates.append((requested_receipt_path, True))
        elif ".." not in requested_receipt_path.parts:
            relative_receipt_path = requested_receipt_path
            if worktree_path:
                receipt_candidates.append((worktree_path / requested_receipt_path, True))
            receipt_candidates.append((root / requested_receipt_path, True))
        seen_receipt_paths: set[str] = set()
        for receipt_path, tracked_candidate in receipt_candidates:
            try:
                resolved_receipt_path = receipt_path.resolve()
            except OSError:
                continue
            receipt_key = workflow.os.path.normcase(str(resolved_receipt_path))
            if receipt_key in seen_receipt_paths or not resolved_receipt_path.is_file():
                continue
            seen_receipt_paths.add(receipt_key)
            with workflow.contextlib.suppress(OSError, UnicodeError, workflow.json.JSONDecodeError, workflow.WorkflowError):
                candidate = workflow._load_json(resolved_receipt_path)
                trusted_roots = [base.resolve() for base in (root, worktree_path) if base]
                trusted_bug_record = False
                for trusted_root in trusted_roots:
                    if resolved_receipt_path == trusted_root or trusted_root not in resolved_receipt_path.parents:
                        continue
                    tracked_relative_path = resolved_receipt_path.relative_to(trusted_root).as_posix()
                    tracked_bug_path = workflow._git(
                        ["ls-files", "--error-unmatch", "--", tracked_relative_path],
                        cwd=trusted_root,
                        check=False,
                    ).strip()
                    if tracked_candidate and tracked_bug_path == tracked_relative_path:
                        trusted_bug_record = True
                        break
                if trusted_bug_record and candidate.get("bug_id"):
                    candidate_finalization = workflow._cleanup_evidence_finalization_from_record(
                        candidate,
                        source=workflow._repo_rel(resolved_receipt_path, worktree_path or root),
                        expected_bug_id=evidence_bug_id,
                    )
                    if candidate_finalization.get("durable_receipt_present"):
                        explicit_record_finalization = {
                            **candidate_finalization,
                            "evidence_source": "explicit_tracked_bug_record",
                        }
                loaded_source_receipt = candidate.get("source_merge_receipt") or candidate
                if explicit_record_finalization or candidate.get("source_merge_receipt"):
                    break
        if relative_receipt_path and explicit_record_finalization is None:
            origin_record = workflow._run_command(
                ["git", "show", f"origin/main:{relative_receipt_path.as_posix()}"],
                cwd=root,
                timeout=30,
            )
            if origin_record.get("ok"):
                with workflow.contextlib.suppress(workflow.json.JSONDecodeError, TypeError, workflow.WorkflowError):
                    candidate = workflow.json.loads(str(origin_record.get("stdout") or ""))
                    if isinstance(candidate, dict) and candidate.get("bug_id"):
                        candidate_finalization = workflow._cleanup_evidence_finalization_from_record(
                            candidate,
                            source=f"origin/main:{relative_receipt_path.as_posix()}",
                            expected_bug_id=evidence_bug_id,
                        )
                        if candidate_finalization.get("durable_receipt_present"):
                            explicit_record_finalization = {
                                **candidate_finalization,
                                "evidence_source": "origin_main_bug_record",
                            }
                    if isinstance(candidate, dict) and candidate.get("source_merge_receipt"):
                        loaded_source_receipt = candidate["source_merge_receipt"]
                    elif loaded_source_receipt is None and isinstance(candidate, dict):
                        loaded_source_receipt = candidate
    if explicit_record_finalization:
        evidence_finalization = explicit_record_finalization
    if worktree_path and worktree_path.exists():
        try:
            current_cwd = Path.cwd().resolve()
            resolved_worktree = worktree_path.resolve()
            worktree_is_current_cwd = current_cwd == resolved_worktree or resolved_worktree in current_cwd.parents
        except OSError:
            worktree_is_current_cwd = False
        try:
            worktree_empty = not any(worktree_path.iterdir())
        except OSError:
            worktree_empty = False
        status_result = workflow._run_command(["git", "status", "--porcelain=v1"], cwd=worktree_path)
        worktree_branch = workflow._git(["branch", "--show-current"], cwd=worktree_path, check=False) if status_result.get("ok") else ""
        worktree_registered = workflow._path_is_registered_worktree(worktree_path, cwd=root) or (
            bool(status_result.get("ok")) and worktree_branch == branch
        )
        worktree_clean = bool(status_result.get("ok")) and status_result.get("stdout") == ""
        if not worktree_registered:
            worktree_orphan_profile = workflow._orphan_worktree_dir_profile(worktree_path)
        elif worktree_clean:
            worktree_ignored_artifacts = workflow._worktree_ignored_artifact_profile(
                worktree_path,
                canonical_root=root,
                protected_paths=protected_receipt_paths,
            )
            worktree_process_references = (
                workflow._worktree_active_process_profile(worktree_path)
                if apply
                else {
                    "schema_version": "aistock_worktree_process_reference_v1",
                    "target": str(worktree_path),
                    "scan_status": "deferred_until_apply",
                    "reference_count": 0,
                    "references": [],
                }
            )
    already_absent_profile = {
        "local_branch_absent": branch not in local_branches,
        "remote_branch_absent": bool(remote_ref_result.get("ok") and not remote_ref.strip()),
        "registered_worktree_absent": registered_worktree_path is None and not worktree_exists,
        "worktree_path_absent": not worktree_exists,
        "pr_identity_verified": bool(
            pr_url
            and workflow._cleanup_verified_pr_check_matches_target(
                pr_check,
                pr_url=pr_url,
                branch=branch,
            )
        ),
        "merge_commit_in_origin_main": False,
    }
    absent_merge_commit = workflow._merge_commit_from_pr_check(pr_check)
    already_absent_profile["merge_commit_in_origin_main"] = bool(
        absent_merge_commit
        and workflow._git_commit_is_ancestor(absent_merge_commit, "origin/main", root=root)
    )
    already_absent_verified = bool(
        not merge_verified
        and all(already_absent_profile.values())
    )
    merge_verification["already_absent_profile"] = already_absent_profile
    if already_absent_verified:
        merge_verification.update(
            {
                "method": "merged_pr_source_four_state_already_absent",
                "verified": True,
                "squash_merge_verified": True,
                "tree_equivalent_to_origin_main": False,
                "tree_equivalence_ref": workflow._pr_head_oid_from_pr_check(pr_check),
                "tree_equivalence_target": absent_merge_commit,
            }
        )
        merge_verified = True
        squash_merge_verified = True
        tree_equivalent = False
    if (
        worktree_ignored_artifacts
        and worktree_ignored_artifacts.get("transient_count")
        and not evidence_finalization.get("durable_receipt_present")
        and loaded_source_receipt is not None
    ):
        source_receipt_profile = workflow._source_merge_receipt_profile(
            loaded_source_receipt,
            bug_id=evidence_bug_id,
            source_pr_url=pr_url,
            merge_commit=workflow._merge_commit_from_pr_check(pr_check),
        )
        if source_receipt_profile.get("durable_receipt_present"):
            evidence_finalization = {
                **evidence_finalization,
                "status": "finalized_source_merge_receipt",
                "durable_receipt_present": True,
                "source_merge_receipt_present": True,
                "source_merge_receipt_id": source_receipt_profile.get("receipt_id"),
                "runtime_verification": source_receipt_profile.get("runtime_verification"),
            }
    if (
        worktree_ignored_artifacts
        and worktree_ignored_artifacts.get("transient_count")
        and not evidence_finalization.get("durable_receipt_present")
        and pr_url
    ):
        merged_pr_receipt_profile = workflow._merged_pr_validation_receipt_profile(pr_url)
        if merged_pr_receipt_profile.get("durable_receipt_present"):
            evidence_finalization = {
                **evidence_finalization,
                "status": "finalized_merged_pr_receipt",
                "durable_receipt_present": True,
                "merged_pr_receipt_present": True,
                "pr_url": merged_pr_receipt_profile.get("pr_url") or pr_url,
            }
    root_git = workflow._git_snapshot(root) if root.exists() else {"ok": False, "error": "canonical root missing"}
    root_dirty_files = workflow._dirty_files(root) if root.exists() else []
    origin_equivalent_dirty_files = workflow._origin_equivalent_dirty_files(root, root_dirty_files) if root_dirty_files else []
    unrelated_root_dirty_files = sorted(set(root_dirty_files) - set(origin_equivalent_dirty_files))
    root_sync_safe_with_dirty = workflow._root_sync_safe_with_dirty(root_git)
    blocking: list[str] = []
    warnings: list[str] = []
    if pre_cleanup_fetch.get("status") == "failed":
        result = pre_cleanup_fetch.get("result") if isinstance(pre_cleanup_fetch.get("result"), dict) else {}
        detail = result.get("stderr") or result.get("stdout") or "unknown error"
        blocking.append(f"failed to refresh origin/main before cleanup: {detail}")
    if not remote_ref_result.get("ok"):
        detail = remote_ref_result.get("stderr") or remote_ref_result.get("stdout") or "unknown error"
        blocking.append(f"failed to inspect remote branch before cleanup: {detail}")
    if branch == current_branch and apply:
        blocking.append("refusing to cleanup the currently checked-out branch")
    if not merge_verified:
        blocking.append(f"branch is not merged into origin/main: {branch}")
    if supersession_verification and supersession_verification.get("blocking"):
        blocking.extend(
            f"superseded cleanup: {item}"
            for item in supersession_verification.get("blocking") or []
        )
    if worktree_path and worktree_exists and worktree_is_current_cwd and apply and not root.exists():
        blocking.append(f"refusing to remove the current working directory because canonical root is unavailable: {worktree_path}")
    if (
        worktree_path
        and worktree_exists
        and not worktree_registered
        and not worktree_empty
        and not (worktree_orphan_profile or {}).get("safe_reparse_or_empty_only")
    ):
        blocking.append(f"worktree path exists but is not a registered git worktree: {worktree_path}")
    if worktree_path and worktree_registered and not worktree_clean:
        blocking.append(f"worktree is dirty: {worktree_path}")
    if worktree_ignored_artifacts and worktree_ignored_artifacts.get("scan_status") != "complete":
        blocking.append(
            "ignored artifact scan failed: "
            f"{worktree_ignored_artifacts.get('error') or worktree_path}"
        )
    if worktree_ignored_artifacts and worktree_ignored_artifacts.get("protected_count"):
        blocking.append(
            "worktree contains a durable receipt that has not been finalized: "
            f"{worktree_ignored_artifacts.get('protected_samples') or []}"
        )
    if worktree_ignored_artifacts and worktree_ignored_artifacts.get("unknown_count"):
        blocking.append(
            "worktree contains unknown ignored artifacts: "
            f"{worktree_ignored_artifacts.get('unknown_samples') or []}"
        )
    if (
        worktree_ignored_artifacts
        and worktree_ignored_artifacts.get("transient_count")
        and not evidence_finalization.get("durable_receipt_present")
        and not (supersession_verification or {}).get("verified")
    ):
        blocking.append(
            "transient evidence cannot be purged before compact durable receipt finalization: "
            f"{evidence_finalization.get('status')}"
        )
    if worktree_process_references and worktree_process_references.get("scan_status") in {"failed", "unavailable", "unsupported"}:
        blocking.append(
            "active-process reference scan failed: "
            f"{worktree_process_references.get('error') or worktree_process_references.get('scan_status')}"
        )
    if worktree_process_references and worktree_process_references.get("reference_count"):
        blocking.append(
            "worktree is referenced by active processes: "
            f"{worktree_process_references.get('references') or []}"
        )
    if sync_root:
        if not root.exists():
            blocking.append(f"canonical root missing: {root}")
        elif root_git.get("branch") != "main":
            blocking.append(f"canonical root is not on main: {root_git.get('branch')}")
        elif root_git.get("dirty") and origin_equivalent_dirty_files and not unrelated_root_dirty_files:
            warnings.append("canonical root has only origin/main-equivalent dirty file(s); cleanup apply can restore them safely")
        elif root_git.get("dirty") and root_sync_safe_with_dirty:
            if unrelated_root_dirty_files:
                warnings.append(
                    "canonical root has unrelated dirty file(s); sync is already at origin/main and cleanup will ignore them"
                )
            if origin_equivalent_dirty_files:
                warnings.append("canonical root has origin/main-equivalent dirty file(s); cleanup apply can restore them safely")
        elif root_git.get("dirty"):
            blocking.append(f"canonical root is dirty and not synced to origin/main: {root}")
    actions = []
    if sync_root:
        actions.append({"action": "sync_root_main", "root": str(root), "safe": not any("canonical root" in item for item in blocking)})
    if worktree_path and worktree_exists and worktree_registered:
        if worktree_is_current_cwd:
            actions.append({"action": "relocate_current_cwd", "root": str(root), "safe": root.exists()})
        if worktree_ignored_artifacts and worktree_ignored_artifacts.get("transient_count"):
            actions.append(
                {
                    "action": "purge_transient_worktree_artifacts",
                    "worktree": str(worktree_path),
                    "manifest_sha256": worktree_ignored_artifacts.get("manifest_sha256"),
                    "ignored_count": worktree_ignored_artifacts.get("ignored_count"),
                    "root_count": worktree_ignored_artifacts.get("transient_root_count"),
                    "safe": not blocking,
                }
            )
        actions.append({"action": "remove_worktree", "worktree": str(worktree_path), "safe": merge_verified and worktree_clean})
    elif worktree_path and worktree_exists and (worktree_empty or (worktree_orphan_profile or {}).get("safe_reparse_or_empty_only")):
        if worktree_is_current_cwd:
            actions.append({"action": "relocate_current_cwd", "root": str(root), "safe": root.exists()})
        actions.append({
            "action": "remove_orphan_worktree_dir",
            "worktree": str(worktree_path),
            "safe": merge_verified and bool((worktree_orphan_profile or {"safe_reparse_or_empty_only": worktree_empty}).get("safe_reparse_or_empty_only")),
        })
    if branch in local_branches:
        actions.append({"action": "delete_local_branch", "branch": branch, "safe": merge_verified})
    if remote_ref:
        actions.append({"action": "delete_remote_branch", "branch": branch, "safe": merge_verified})
    payload = {
        "schema_version": "aistock_issue_workflow_cleanup_v1",
        "generated_at": workflow._utc_now(),
        "branch": branch,
        "worktree": str(worktree_path) if worktree_path else None,
        "canonical_root": str(root),
        "sync_root": sync_root,
        "merged_into_origin_main": merged,
        "merge_verification": merge_verification,
        "supersession_verification": supersession_verification,
        "squash_merge_verified": squash_merge_verified,
        "tree_equivalent_to_origin_main": tree_equivalent,
        "pr_check": pr_check,
        "worktree_clean": worktree_clean,
        "worktree_exists": worktree_exists,
        "worktree_registered": worktree_registered,
        "worktree_empty": worktree_empty,
        "worktree_orphan_profile": worktree_orphan_profile,
        "worktree_ignored_artifacts": worktree_ignored_artifacts,
        "worktree_process_references": worktree_process_references,
        "evidence_finalization": evidence_finalization,
        "merged_pr_receipt_profile": merged_pr_receipt_profile,
        "evidence_bug_id": evidence_bug_id,
        "worktree_is_current_cwd": worktree_is_current_cwd,
        "pre_cleanup_fetch": pre_cleanup_fetch,
        "remote_ref_check": remote_ref_result,
        "root_git": root_git,
        "root_dirty_files": root_dirty_files,
        "origin_equivalent_dirty_files": origin_equivalent_dirty_files,
        "unrelated_root_dirty_files": unrelated_root_dirty_files,
        "root_sync_safe_with_dirty": root_sync_safe_with_dirty,
        "blocking": blocking,
        "warnings": warnings,
        "actions": actions,
        "dry_run": not apply,
        "workflow_gate": "ready_for_cleanup" if not blocking else "blocked",
    }
    if bug_id:
        payload["registry_intake_cleanup"] = workflow.build_registry_intake_cleanup_plan(
            bug_id=bug_id,
            apply=False,
            canonical_root=str(root),
        )
    output_dir = workflow.REPO_ROOT / workflow.WORKFLOW_ROOT / "cleanup"
    workflow._write_json(output_dir / f"{workflow._slug(branch)}-cleanup-plan.json", payload)
    if apply:
        if blocking:
            raise workflow.CleanupBlockedError(payload)
        started = workflow.time.monotonic()
        applied: list[dict[str, Any]] = []
        if pre_cleanup_fetch.get("status") == "fetched":
            applied.append(
                {
                    "command": (
                        "reuse prior git fetch origin --prune receipt"
                        if pre_cleanup_fetch.get("reused")
                        else pre_cleanup_fetch.get("command") or "git fetch origin --prune"
                    ),
                    "phase": (
                        "pre_cleanup_verification_reused"
                        if pre_cleanup_fetch.get("reused")
                        else "pre_cleanup_verification"
                    ),
                    "result": pre_cleanup_fetch.get("result"),
                }
            )
        if sync_root:
            if pre_cleanup_fetch.get("status") != "fetched":
                applied.append({"command": "git fetch origin --prune", "result": workflow._execute_checked(["git", "fetch", "origin", "--prune"], cwd=root, timeout=120)})
            if origin_equivalent_dirty_files and not unrelated_root_dirty_files:
                applied.append(
                    {
                        "command": "git restore origin/main-equivalent dirty file(s)",
                        "result": workflow._execute_checked(
                            ["git", "restore", "--source=origin/main", "--", *origin_equivalent_dirty_files],
                            cwd=root,
                            timeout=120,
                        ),
                    }
                )
            if root_sync_safe_with_dirty:
                applied.append(
                    {
                        "command": "skip git merge --ff-only origin/main; canonical root already synced and dirty files are unrelated",
                        "result": {"ok": True, "stdout": "", "stderr": "", "returncode": 0},
                    }
                )
            else:
                applied.append({"command": "git merge --ff-only origin/main", "result": workflow._execute_checked(["git", "merge", "--ff-only", "origin/main"], cwd=root, timeout=120)})
            payload["git_object_mirror"] = workflow._refresh_ci_git_mirror_after_root_sync(root)
            if payload["git_object_mirror"].get("warning"):
                payload.setdefault("warnings", []).append(payload["git_object_mirror"]["warning"])
        if supersession_verification:
            if supersession_verification.get("mode") == "reviewed_disposal":
                refreshed = workflow._cleanup_supersession_verification(
                    branch=branch, bug_id=evidence_bug_id, worktree=worktree,
                    remote_ref=remote_ref, root=root, **supersession,
                )
                if (not refreshed.get("verified")
                        or refreshed.get("authority_digest") != supersession_verification.get("authority_digest")):
                    raise workflow.WorkflowError("reviewed disposal identity/evidence changed before deletion")
            payload["superseded_cleanup_receipt"] = workflow._persist_superseded_cleanup_receipt(
                supersession_verification,
                status="authorized_pre_cleanup",
            )
            payload["evidence_finalization"] = {
                **evidence_finalization,
                "status": "finalized_superseded_cleanup_receipt",
                "durable_receipt_present": True,
                "superseded_cleanup_receipt": payload["superseded_cleanup_receipt"],
            }
        if worktree_path and worktree_path.exists() and worktree_is_current_cwd:
            workflow.os.chdir(root)
            applied.append(
                {
                    "command": f"chdir {root} before removing current worktree",
                    "result": {"ok": True, "stdout": "", "stderr": "", "returncode": 0},
                }
            )
        if (
            worktree_path
            and worktree_path.exists()
            and worktree_registered
            and worktree_ignored_artifacts
            and worktree_ignored_artifacts.get("transient_count")
        ):
            applied.append(
                {
                    "command": f"purge finalized transient artifacts from {worktree_path}",
                    "result": workflow._purge_worktree_transient_artifacts(
                        worktree_path,
                        canonical_root=root,
                        expected_profile=worktree_ignored_artifacts,
                        protected_paths=protected_receipt_paths,
                    ),
                }
            )
        if worktree_path and worktree_path.exists() and worktree_registered:
            if supersession_verification and supersession_verification.get("mode") == "reviewed_disposal":
                if workflow._git(["rev-parse", "HEAD"], cwd=worktree_path, check=False).strip() != supersession_verification["expected_head"]:
                    raise workflow.WorkflowError("reviewed disposal worktree HEAD changed before removal")
            applied.append({"command": f"git worktree remove {worktree_path}", "result": workflow._remove_worktree_with_reparse_fallback(root=root, worktree_path=worktree_path)})
        elif worktree_path and worktree_path.exists() and (worktree_empty or (worktree_orphan_profile or {}).get("safe_reparse_or_empty_only")):
            removed = workflow._remove_reparse_or_empty_tree(worktree_path)
            applied.append(
                {
                    "command": f"remove orphan worktree dir {worktree_path}",
                    "result": removed,
                }
            )
            if removed.get("deferred"):
                payload.setdefault("warnings", []).append(
                    f"deferred empty worktree directory cleanup: {worktree_path}"
                )
                payload["deferred_cleanup"] = {
                    "schema_version": "aistock_issue_workflow_deferred_cleanup_v1",
                    "worktree": str(worktree_path),
                    "reason": removed.get("deferred_reason"),
                    "safe_to_retry": True,
                    "profile": removed.get("profile"),
                }
        if branch in local_branches:
            if supersession_verification and supersession_verification.get("mode") == "reviewed_disposal":
                expected = supersession_verification["expected_head"]
                command = ["git", "update-ref", "-d", f"refs/heads/{branch}", expected]
                applied.append({"command": " ".join(command), "result": workflow._execute_checked(command, cwd=root, timeout=120)})
            else:
                delete_flag = "-d" if merged else "-D"
                applied.append({"command": f"git branch {delete_flag} {branch}", "result": workflow._execute_checked(["git", "branch", delete_flag, branch], cwd=root, timeout=120)})
        if remote_ref:
            applied.append(
                {
                    "command": f"git push origin --delete --force-with-lease {branch}",
                    "result": workflow._delete_remote_branch_with_lease(
                        root=root,
                        branch=branch,
                        expected_remote_ref=remote_ref,
                    ),
                }
            )
        cleanup_verification = workflow._cleanup_post_removal_verification(
            root=root,
            worktree_path=worktree_path,
            branch=branch,
        )
        payload["cleanup_verification"] = cleanup_verification
        if not cleanup_verification.get("all_clear"):
            payload["applied"] = applied
            deferred_only = bool(
                payload.get("deferred_cleanup")
                and cleanup_verification.get("registration_absent")
                and cleanup_verification.get("local_branch_absent")
                and cleanup_verification.get("remote_branch_absent")
            )
            payload["workflow_gate"] = "cleanup_deferred" if deferred_only else "cleanup_incomplete"
            payload["dry_run"] = False
            workflow._write_json(output_dir / f"{workflow._slug(branch)}-cleanup-evidence.json", payload)
            if deferred_only:
                return payload
            raise workflow.WorkflowError(f"post-cleanup verification failed: {cleanup_verification}")
        if supersession_verification:
            payload["superseded_cleanup_receipt"] = workflow._persist_superseded_cleanup_receipt(
                supersession_verification,
                status="cleanup_done",
                cleanup_verification=cleanup_verification,
            )
        if bug_id:
            registry_cleanup = workflow.build_registry_intake_cleanup_plan(
                bug_id=bug_id,
                apply=True,
                canonical_root=str(root),
            )
            payload["registry_intake_cleanup"] = registry_cleanup
            if registry_cleanup.get("warnings"):
                payload["warnings"].extend(registry_cleanup.get("warnings") or [])
            try:
                with workflow._GlobalBugIdAllocatorLock(timeout=30.0):
                    removed_reservation = workflow.compact_terminal_reservation(
                        workflow._bug_id_reservation_root(),
                        bug_id,
                        min_age_seconds=0,
                    )
                payload["reservation_cleanup"] = {
                    "status": "removed" if removed_reservation else "already_absent_or_non_terminal",
                    "path": removed_reservation,
                    "inventory_scanned": False,
                }
            except (workflow.BugIdLockError, workflow.WorkflowError) as exc:
                payload["reservation_cleanup"] = {"status": "deferred", "error": str(exc)}
                payload["warnings"].append(f"terminal BUG reservation cleanup deferred: {exc}")
        payload["applied"] = applied
        payload["workflow_gate"] = "cleanup_done"
        payload["dry_run"] = False
        payload["duration_seconds"] = round(workflow.time.monotonic() - started, 3)
        workflow._write_json(output_dir / f"{workflow._slug(branch)}-cleanup-evidence.json", payload)
    return payload


def _load_cleanup_batch_manifest(manifest_path: str) -> dict[str, Any]:
    path = Path(manifest_path)
    if not path.is_absolute():
        path = workflow.REPO_ROOT / path
    if workflow._is_reparse_or_symlink(path):
        raise workflow.WorkflowError(f"cleanup batch manifest must not be a symlink or reparse point: {path}")
    try:
        resolved = path.resolve(strict=True)
    except OSError as exc:
        raise workflow.WorkflowError(f"cleanup batch manifest is unavailable: {path}: {exc}") from exc
    if not resolved.is_file() or workflow._is_reparse_or_symlink(resolved):
        raise workflow.WorkflowError(f"cleanup batch manifest must be a regular non-reparse file: {resolved}")
    payload = workflow._load_json(resolved)
    if payload.get("schema_version") != workflow.CLEANUP_BATCH_MANIFEST_SCHEMA:
        raise workflow.WorkflowError(
            f"cleanup batch manifest schema must be {workflow.CLEANUP_BATCH_MANIFEST_SCHEMA}"
        )
    raw_targets = payload.get("targets")
    if not isinstance(raw_targets, list) or not raw_targets:
        raise workflow.WorkflowError("cleanup batch manifest requires a non-empty targets list")
    if len(raw_targets) > workflow.CLEANUP_BATCH_MAX_TARGETS:
        raise workflow.WorkflowError(
            f"cleanup batch manifest exceeds {workflow.CLEANUP_BATCH_MAX_TARGETS} targets"
        )
    targets: list[dict[str, Any]] = []
    branches: set[str] = set()
    worktrees: set[str] = set()
    for index, raw in enumerate(raw_targets):
        if not isinstance(raw, dict):
            raise workflow.WorkflowError(f"cleanup batch target {index} must be an object")
        unknown = sorted(set(raw) - workflow.CLEANUP_BATCH_TARGET_KEYS)
        if unknown:
            raise workflow.WorkflowError(
                f"cleanup batch target {index} has unsupported fields: {unknown}"
            )
        invalid_types = sorted(
            key
            for key, value in raw.items()
            if value is not None and not isinstance(value, str)
        )
        if invalid_types:
            raise workflow.WorkflowError(
                f"cleanup batch target {index} fields must be strings: {invalid_types}"
            )
        target = {
            key: str(raw.get(key) or "").strip() or None
            for key in workflow.CLEANUP_BATCH_TARGET_KEYS
        }
        branch = str(target.get("branch") or "")
        if not branch:
            raise workflow.WorkflowError(f"cleanup batch target {index} requires branch")
        branch_check = workflow._run_command(
            ["git", "check-ref-format", "--branch", branch],
            cwd=workflow.REPO_ROOT,
            timeout=15,
        )
        if not branch_check.get("ok"):
            raise workflow.WorkflowError(f"cleanup batch target {index} has invalid branch: {branch}")
        if branch in branches:
            raise workflow.WorkflowError(f"cleanup batch manifest repeats branch: {branch}")
        branches.add(branch)
        worktree = str(target.get("worktree") or "")
        if worktree:
            worktree_key = workflow.os.path.normcase(str(Path(worktree).resolve()))
            if worktree_key in worktrees:
                raise workflow.WorkflowError(f"cleanup batch manifest repeats worktree: {worktree}")
            worktrees.add(worktree_key)
        bug_id = str(target.get("bug_id") or "")
        if bug_id and not workflow.re.fullmatch(r"BUG-\d+", bug_id.upper()):
            raise workflow.WorkflowError(f"cleanup batch target {index} has invalid bug_id: {bug_id}")
        if bug_id:
            target["bug_id"] = bug_id.upper()
        targets.append(target)
    return {
        "path": str(resolved),
        "sha256": workflow.hashlib.sha256(resolved.read_bytes()).hexdigest(),
        "targets": targets,
    }


def _finalize_cleanup_bug_completion(payload: dict[str, Any], bug_id: str | None) -> dict[str, Any]:
    if payload.get("workflow_gate") != "cleanup_done" or not bug_id:
        return payload
    canonical_bug_id = bug_id.strip().upper()
    try:
        pre_cleanup_postmortem = workflow.build_postmortem_plan(
            bug_id=canonical_bug_id,
            output_markdown=False,
        )
        if workflow._workflow_artifacts_enabled():
            pre_cleanup_path = workflow.REPO_ROOT / workflow.WORKFLOW_ROOT / canonical_bug_id / "postmortem-pre-cleanup.json"
            workflow._write_json(pre_cleanup_path, pre_cleanup_postmortem)
            payload["pre_cleanup_postmortem_path"] = workflow._repo_rel(pre_cleanup_path)
        else:
            payload["pre_cleanup_postmortem"] = {
                "artifact_policy": "compact_success_no_artifact",
                "timing_summary": pre_cleanup_postmortem.get("timing_summary"),
                "h6_summary": pre_cleanup_postmortem.get("h6_summary"),
                "context_metrics": pre_cleanup_postmortem.get("context_metrics"),
                "artifact_metrics": pre_cleanup_postmortem.get("artifact_metrics"),
                "task_card_availability": pre_cleanup_postmortem.get("task_card_availability"),
                "validation_receipt_summary": pre_cleanup_postmortem.get("validation_receipt_summary"),
            }
    except workflow.WorkflowError as exc:
        payload.setdefault("warnings", []).append(f"pre-cleanup postmortem skipped: {exc}")
    cleanup_evidence = {
        key: payload.get(key)
        for key in (
            "schema_version",
            "branch",
            "worktree",
            "canonical_root",
            "sync_root",
            "workflow_gate",
            "actions",
            "applied",
            "duration_seconds",
        )
    }
    payload["complete_state"] = workflow._write_state(
        canonical_bug_id,
        state="complete",
        root=workflow.REPO_ROOT,
        cleanup_evidence=cleanup_evidence,
        pre_cleanup_postmortem=payload.get("pre_cleanup_postmortem"),
        next_actions=[],
    )
    return payload


def _cleanup_batch_target_receipt(
    target: dict[str, Any],
    *,
    plan: dict[str, Any] | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    value = plan or {}
    return {
        "branch": target.get("branch"),
        "bug_id": target.get("bug_id"),
        "worktree": target.get("worktree"),
        "pr_url": target.get("pr_url"),
        "workflow_gate": value.get("workflow_gate") or "failed",
        "cleanup_verification": value.get("cleanup_verification"),
        "blocking": value.get("blocking") or ([error] if error else []),
        "warnings": value.get("warnings") or [],
        "duration_seconds": value.get("duration_seconds"),
        "error": error,
    }


def _cleanup_batch_failure_plan(
    target: dict[str, Any],
    *,
    root: Path,
    error: str,
) -> dict[str, Any]:
    worktree = Path(str(target["worktree"])) if target.get("worktree") else None
    try:
        verification = workflow._cleanup_post_removal_verification(
            root=root,
            worktree_path=worktree,
            branch=str(target["branch"]),
        )
    except (OSError, workflow.WorkflowError) as exc:
        verification = {
            "schema_version": "aistock_worktree_cleanup_verification_v1",
            "all_clear": False,
            "verification_error": str(exc),
        }
    return {
        "workflow_gate": "cleanup_incomplete",
        "cleanup_verification": verification,
        "blocking": [error],
        "warnings": [],
    }


def build_cleanup_after_merge_batch_plan(
    *,
    manifest_path: str,
    apply: bool = False,
    sync_root: bool = False,
    canonical_root: str | None = None,
) -> dict[str, Any]:
    root = Path(canonical_root) if canonical_root else workflow._canonical_root()
    manifest = workflow._load_cleanup_batch_manifest(manifest_path)
    targets = manifest["targets"]
    shared_fetch = workflow._cleanup_preflight_fetch_origin(root, apply=apply)
    output_dir = workflow.REPO_ROOT / workflow.WORKFLOW_ROOT / "cleanup-batch"
    checkpoint_path = output_dir / f"{manifest['sha256'][:16]}-evidence.json"
    payload: dict[str, Any] = {
        "schema_version": workflow.CLEANUP_BATCH_RESULT_SCHEMA,
        "generated_at": workflow._utc_now(),
        "manifest_path": manifest["path"],
        "manifest_sha256": manifest["sha256"],
        "target_count": len(targets),
        "canonical_root": str(root),
        "sync_root": sync_root,
        "dry_run": not apply,
        "shared_preflight_fetch": shared_fetch,
        "results": [],
        "blocking": [],
        "workflow_gate": "running",
    }
    workflow._write_json(checkpoint_path, payload)
    if apply and shared_fetch.get("status") != "fetched":
        result = shared_fetch.get("result") if isinstance(shared_fetch.get("result"), dict) else {}
        payload["blocking"] = [
            str(result.get("stderr") or result.get("stdout") or "shared cleanup fetch failed")
        ]
        payload["workflow_gate"] = "blocked"
        workflow._write_json(checkpoint_path, payload)
        return payload

    started = workflow.time.monotonic()
    for index, target in enumerate(targets, start=1):
        cleanup_started = False
        try:
            verified_pr_check = (
                workflow._verify_pr_merged(str(target["pr_url"]))
                if target.get("pr_url")
                else None
            )
            cleanup_started = True
            plan = workflow.build_cleanup_after_merge_plan(
                branch=str(target["branch"]),
                bug_id=target.get("bug_id"),
                worktree=target.get("worktree"),
                pr_url=target.get("pr_url"),
                apply=apply,
                sync_root=sync_root,
                canonical_root=str(root),
                source_receipt_path=target.get("source_receipt_path"),
                verified_pr_check=verified_pr_check,
                preflight_fetch=shared_fetch,
            )
            if apply:
                plan = workflow._finalize_cleanup_bug_completion(plan, target.get("bug_id"))
            receipt = workflow._cleanup_batch_target_receipt(target, plan=plan)
        except workflow.CleanupBlockedError as exc:
            receipt = workflow._cleanup_batch_target_receipt(target, plan=exc.payload, error=str(exc))
        except workflow.WorkflowError as exc:
            failure_plan = (
                workflow._cleanup_batch_failure_plan(target, root=root, error=str(exc))
                if cleanup_started
                else None
            )
            receipt = workflow._cleanup_batch_target_receipt(target, plan=failure_plan, error=str(exc))
        payload["results"].append(receipt)
        payload["completed_count"] = index
        payload["last_progress_at"] = workflow._utc_now()
        workflow._write_json(checkpoint_path, payload)

    success_gate = "cleanup_done" if apply else "ready_for_cleanup"
    success_count = sum(1 for item in payload["results"] if item.get("workflow_gate") == success_gate)
    failed_count = len(targets) - success_count
    payload.update(
        {
            "success_count": success_count,
            "failed_count": failed_count,
            "duration_seconds": round(workflow.time.monotonic() - started, 3),
            "workflow_gate": (
                success_gate
                if failed_count == 0
                else ("cleanup_partial" if apply and success_count else "blocked")
            ),
        }
    )
    if not apply and failed_count:
        payload["workflow_gate"] = "blocked"
    payload["blocking"] = [
        f"{item.get('branch')}: {item.get('blocking') or [item.get('error') or 'cleanup failed']}"
        for item in payload["results"]
        if item.get("workflow_gate") != success_gate
    ]
    workflow._write_json(checkpoint_path, payload)
    return payload
