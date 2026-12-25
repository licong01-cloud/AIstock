from __future__ import annotations

import argparse
import hashlib
import io
import json
import subprocess
import urllib.parse
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import scripts.aistock_issue_workflow as workflow
from scripts.aistock_bug_id_allocator import compact_terminal_reservation


@pytest.fixture
def disposal_repository(cli_task_worktree, tmp_path, monkeypatch):
    """Reuse the real unmerged Git worktree; archive and cold-restore its unique source."""
    root, task, invoke = cli_task_worktree
    monkeypatch.chdir(root)
    def git(*args, cwd=root):
        return invoke(cwd, *args)
    branch = git("branch", "--show-current", cwd=task)
    head, base = git("rev-parse", branch), git("rev-parse", "origin/main")
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    target = {"branch": branch, "head": head, "worktree": str(task.resolve())}

    def write(name, value):
        path = evidence / name
        path.write_text(json.dumps(value), encoding="utf-8")
        return {"path": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}

    authorization = write("authorization.json", {"schema_version": "aistock_cleanup_authorization_v1",
        "user_instruction": "Archive and remove these reviewed obsolete branches.",
        "actions": ["discard_reviewed_unmerged_branch"], "targets": [target]})
    reference = write("reference-review.json", {"schema_version": "aistock_disposal_reference_review_v1",
        "target": target, "remaining_dependencies": [], "reviewed_roots": [str(tmp_path)],
        "status": "NO_REMAINING_DEPENDENCIES", "protected_files": []})
    bundle = evidence / "source.bundle"
    git("bundle", "create", "--version=2", str(bundle), f"refs/heads/{branch}")
    bundle_ref = {"path": str(bundle), "sha256": hashlib.sha256(bundle.read_bytes()).hexdigest()}
    restored = evidence / "restore.git"
    git("clone", "--bare", str(bundle), str(restored))
    git("fsck", "--full", cwd=restored)
    assert git("show", f"{head}:task.txt", cwd=restored) == "task"
    recovery = write("recovery.json", {"schema_version": "aistock_bundle_restore_receipt_v1",
        "bundle_sha256": bundle_ref["sha256"], "independent_object_store": True, "fsck_passed": True,
        "restored_targets": [{"branch": branch, "head": head, "tree": git("rev-parse", f"{head}^{{tree}}", cwd=restored)}]})
    manifest = {"schema_version": "aistock_reviewed_disposal_v1", "repository": workflow.GITHUB_REPO,
        "target": target, "authorization": authorization, "recovery_bundle": bundle_ref,
        "recovery_receipt": recovery, "review": {"decision": "DISCARD_AFTER_ARCHIVE",
        "reason": "Replaced implementation; retain historical source in verified recovery.",
        "successor_commits": [base], "reference_evidence": reference}}
    manifest_ref = write("manifest.json", manifest)
    monkeypatch.setattr(workflow, "_rest_open_pr_for_branch", lambda *a, **kw: None)
    return SimpleNamespace(root=root, task=task, evidence=evidence, git=git, write=write, target=target,
        manifest=manifest, manifest_ref=manifest_ref, branch=branch, head=head, base=base)


def _disposal_arguments(case):
    return {"branch": case.branch, "bug_id": None, "expected_head": case.head,
        "worktree": str(case.task), "mode": "reviewed_disposal",
        "authority_ref": case.manifest["authorization"]["path"], "reason": "Reviewed obsolete source after recovery.",
        "replacement_pr_url": None, "supersession_comment_url": None, "remote_ref": "", "root": case.root,
        "disposal_manifest": case.manifest_ref["path"], "disposal_manifest_sha256": case.manifest_ref["sha256"]}


def _disposal_verification(case, **overrides):
    return workflow._cleanup_supersession_verification(**(_disposal_arguments(case) | overrides))


def test_reviewed_disposal_accepts_cold_recoverable_unique_source(disposal_repository):
    case = disposal_repository
    assert case.git("cherry", "origin/main", case.branch).startswith("+")
    result = _disposal_verification(case)
    assert result["verified"], result
    assert result["authority"]["source_merged"] is False
    assert case.task.exists()  # Verification itself never deletes.


@pytest.mark.parametrize("section,key,value", [
    (None, "sha256", "0" * 64), ("authorization", "actions", ["merge_source"]),
    ("manifest", "recovery_bundle.sha256", "0" * 64), ("recovery_receipt", "restored_targets.0.head", "base"),
    ("review.reference_evidence", "remaining_dependencies", ["frozen consumer"]),
    ("manifest", "review.successor_commits", "unmerged"), ("manifest", "target.worktree", "wrong-worktree"),
    ("manifest", "authorization.path", "/missing-disposal-evidence.json"),
])
def test_reviewed_disposal_rejects_incomplete_or_mismatched_evidence(disposal_repository, section, key, value):
    case = disposal_repository
    reference = case.manifest_ref
    if section not in (None, "manifest"):
        reference = case.manifest
        for part in section.split("."):
            reference = reference[part]
    payload = case.manifest if section == "manifest" else json.loads(Path(reference["path"]).read_text())
    cursor = reference if section is None else payload
    parts = key.split(".")
    for part in parts[:-1]:
        cursor = cursor[int(part) if isinstance(cursor, list) else part]
    cursor[parts[-1]] = case.base if value == "base" else [case.head] if value == "unmerged" else value
    if section not in (None, "manifest"):
        reference.update(case.write(Path(reference["path"]).name, payload))
    if section is not None:
        case.manifest_ref = case.write("manifest.json", case.manifest)
    assert not _disposal_verification(case)["verified"]
    assert case.task.exists() and case.git("rev-parse", case.branch) == case.head


@pytest.mark.parametrize("reparse", [False, True])
def test_reviewed_disposal_rejects_external_prerequisites_and_reparse(disposal_repository, monkeypatch, reparse):
    case = disposal_repository
    if reparse:
        original = workflow._is_reparse_or_symlink
        monkeypatch.setattr(workflow, "_is_reparse_or_symlink", lambda p: p == case.evidence or original(p))
    else:
        bundle = case.evidence / "partial.bundle"
        case.git("bundle", "create", "--version=2", str(bundle), case.branch, f"^{case.base}")
        case.manifest["recovery_bundle"] = {"path": str(bundle), "sha256": hashlib.sha256(bundle.read_bytes()).hexdigest()}
        case.manifest_ref = case.write("manifest.json", case.manifest)
    assert not _disposal_verification(case)["verified"] and case.task.exists()


@pytest.mark.parametrize("fault", ["open_pr", "local_head", "remote_head", "wrong_registered_worktree", "mode"])
def test_reviewed_disposal_keeps_existing_identity_and_authority_guards(disposal_repository, monkeypatch, fault):
    case = disposal_repository
    overrides = {"local_head": {"expected_head": case.base},
        "remote_head": {"remote_ref": f"{case.base}\trefs/heads/{case.branch}"},
        "wrong_registered_worktree": {"worktree": str(case.root)}, "mode": {"mode": "patch_equivalent"}}.get(fault, {})
    if fault == "open_pr":
        monkeypatch.setattr(workflow, "_rest_open_pr_for_branch", lambda *a, **kw: {"url": "https://example/pr/1"})
    assert not _disposal_verification(case, **overrides)["verified"]
    assert case.task.exists()


@pytest.mark.parametrize("fault", ["none", "evidence_drift", "active", "dirty", "unknown", "late_head_drift"])
def test_reviewed_disposal_canonical_apply_and_predelete_recheck(disposal_repository, monkeypatch, fault):
    case = disposal_repository
    monkeypatch.setattr(workflow, "REPO_ROOT", case.root)
    monkeypatch.setenv("AISTOCK_CLEANUP_RECEIPT_ROOT", str(case.evidence / "receipts"))
    monkeypatch.setattr(workflow, "_run_read_command_with_retry", lambda *a, **kw: _result())
    monkeypatch.setattr(workflow, "_worktree_active_process_profile", lambda *a: {
        "scan_status": "complete", "reference_count": int(fault == "active"), "references": []})
    if fault == "dirty":
        (case.task / "unique.py").write_text("uncommitted work\n", encoding="utf-8")
    if fault == "unknown":
        monkeypatch.setattr(workflow, "_worktree_ignored_artifact_profile", lambda *a, **kw: {
            "scan_status": "complete", "unknown_count": 1, "protected_count": 0,
            "unknown_samples": ["unknown-model.bin"], "transient_count": 0})
    if fault == "evidence_drift":
        original = workflow._git_snapshot

        def change_after_preflight(root):
            Path(case.manifest_ref["path"]).write_text("{}", encoding="utf-8")
            return original(root)

        monkeypatch.setattr(workflow, "_git_snapshot", change_after_preflight)
    if fault == "late_head_drift":
        remove = workflow._remove_worktree_with_reparse_fallback

        def advance_before_remove(**kwargs):
            (case.task / "unique.py").write_text("new_unarchived_work = 11\n", encoding="utf-8")
            case.git("add", "unique.py", cwd=case.task)
            case.git("-c", "user.name=test", "-c", "user.email=test@example.invalid", "commit", "-m", "concurrent source change", cwd=case.task)
            return remove(**kwargs)

        monkeypatch.setattr(workflow, "_remove_worktree_with_reparse_fallback", advance_before_remove)
    supersession = _disposal_arguments(case)
    for key in ("branch", "bug_id", "worktree", "remote_ref", "root"):
        supersession.pop(key)

    def apply():
        return workflow.build_cleanup_after_merge_plan(branch=case.branch, worktree=str(case.task),
            canonical_root=str(case.root), apply=True, supersession=supersession,
            preflight_fetch={"status": "fetched", "result": {"ok": True}})

    if fault == "evidence_drift":
        with pytest.raises(workflow.WorkflowError, match="changed before deletion"):
            apply()
        assert case.task.exists() and case.git("rev-parse", case.branch) == case.head
    elif fault == "late_head_drift":
        with pytest.raises(workflow.WorkflowError):
            apply()
        assert case.git("show", f"{case.branch}:unique.py") == "new_unarchived_work = 11"
    elif fault in {"active", "dirty", "unknown"}:
        message = {"active": "active processes", "dirty": "worktree is dirty", "unknown": "unknown ignored artifacts"}[fault]
        with pytest.raises(workflow.CleanupBlockedError, match=message):
            apply()
        assert case.task.exists() and case.git("rev-parse", case.branch) == case.head
    else:
        result = apply()
        assert result["workflow_gate"] == "cleanup_done", result.get("blocking")
        assert result["cleanup_verification"]["all_clear"]
        assert not case.task.exists()
        assert Path(case.manifest["recovery_bundle"]["path"]).is_file()
        durable = json.loads(Path(result["superseded_cleanup_receipt"]["path"]).read_text())
        assert durable["authority"]["recovery_bundle"] == case.manifest["recovery_bundle"]


@pytest.mark.parametrize("restriction,expected", [
    (None, {"commit", "push", "create_or_update_pr", "merge_source", "metadata_sync", "root_sync"}),
    ("no_merge", {"commit", "push", "create_or_update_pr", "metadata_sync", "root_sync"}),
    ("no_pr", {"commit", "metadata_sync", "root_sync"}),
    ("no_commit", set()), ("analysis_only", set()), ("unknown", set()),
])
def test_minimal_delivery_policy_honors_task_restrictions(tmp_path, restriction, expected):
    catalog = tmp_path / "docs/standards/aistock_development_standard_v1.5_20260523.yaml"
    catalog.parent.mkdir(parents=True)
    catalog.write_text(json.dumps({"agent_execution_defaults": {"source_delivery": {
        "enabled": True, "authorization_ref": "user-approved task",
    }}}), encoding="utf-8")
    record = {"execution_restrictions": [restriction]} if restriction else {}
    policy = workflow._agent_execution_policy(record, root=tmp_path)
    assert set(policy["source_delivery"]["actions"]) == expected
    assert policy["documentation"]["extra_narrative_files"] == 0
    assert bool(policy["warnings"]) == (restriction == "unknown")


def test_minimal_delivery_policy_never_invents_merge_authorization(tmp_path):
    assert not workflow._agent_execution_policy(root=tmp_path)["source_delivery"]["enabled"]
    catalog = tmp_path / "docs/standards/aistock_development_standard_v1.5_20260523.yaml"
    catalog.parent.mkdir(parents=True)
    catalog.write_text('{"agent_execution_defaults":{"source_delivery":{"enabled":true}}}', encoding="utf-8")
    assert not workflow._agent_execution_policy(root=tmp_path)["source_delivery"]["enabled"]


@pytest.mark.parametrize("action,restriction", [("merge", "no_merge"), ("pr", "no_pr"), ("merge", "analysis_only")])
def test_minimal_delivery_restriction_prevents_remote_mutation(tmp_path, monkeypatch, action, restriction):
    monkeypatch.setattr(workflow, "REPO_ROOT", tmp_path)
    record = tmp_path / "bug.json"
    record.write_text(json.dumps({"execution_restrictions": [restriction]}), encoding="utf-8")
    monkeypatch.setattr(workflow, "_load_state", lambda *args: {"target_bug_json": "bug.json"})
    monkeypatch.setattr(workflow, "build_finish_plan", lambda **kw: pytest.fail("restricted PR reached finish"))
    monkeypatch.setattr(workflow, "_merge_pr_if_ready_for_bug", lambda *args: pytest.fail("restricted merge reached GitHub"))
    with pytest.raises(workflow.WorkflowError, match="execution restrictions"):
        workflow.build_run_plan(bug_id="BUG-999", mode=action, issue_json=None, changed_files=[],
            create_worktree=False, dry_run=False, validation_evidence=[], task_slug=None,
            allow_missing_linkage=False, allow_closed=False, base="origin/main", head="HEAD",
            push=True, create_pr=True, merge=True, pr_url="https://github.com/licong01-cloud/AIstock/pull/1")


@pytest.fixture
def minimal_artifact_workflow(tmp_path, monkeypatch):
    monkeypatch.setattr(workflow, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(workflow, "_TASK_GIT_IDENTITY", None)
    monkeypatch.setattr(workflow, "_assert_task_git_identity", lambda *args: None)
    monkeypatch.setattr(workflow, "_update_active_index", lambda *args, **kwargs: None)
    record = {"bug_id": "BUG-999", "title": "minimal artifacts", "module": "validation", "status": "open",
        "github_issue_number": 1, "github_issue_url": "https://github.com/licong01-cloud/AIstock/issues/1",
        "allowed_write_scope": ["scripts/aistock_issue_workflow.py"], "execution_restrictions": ["no_merge"]}
    source = tmp_path / "bug.json"
    source.write_text(json.dumps(record), encoding="utf-8")
    monkeypatch.setattr(workflow, "find_bug_record", lambda **kwargs: (record, source))
    monkeypatch.setattr(workflow, "_maybe_create_worktree", lambda **kwargs: {"branch": "bug/test", "worktree": str(tmp_path), "reused": True})
    validation = {"required_plans": [], "recommended_plans": [], "production_gates": {}}
    monkeypatch.setattr(workflow.flow, "build_fix_ready", lambda *args: {"validation_selection": validation})
    monkeypatch.setattr(workflow.flow, "build_context_pack", lambda *args: {"problem_statement": "scope"})
    monkeypatch.setattr(workflow.flow, "select_validation", lambda *args, **kwargs: validation)
    monkeypatch.setattr(workflow.flow, "build_pr_quality", lambda **kwargs: {"scope_check": {"status": "passed"}})
    monkeypatch.setattr(workflow, "build_fast_path_plan", lambda **kwargs: {})
    monkeypatch.setattr(workflow, "build_runtime_contract", lambda **kwargs: {"runtime_impact": "none", "blocking": []})
    monkeypatch.setattr(workflow, "_pre_pr_gate", lambda **kwargs: {"workflow_gate": "passed", "blocking": []})
    return tmp_path, {"status": "ok", "affected_tests": {"suggested_tests": []}}


@pytest.mark.parametrize("requested", [False, True])
def test_minimal_context_is_optional_and_resume_preserves_policy(minimal_artifact_workflow, monkeypatch, requested):
    root, intel = minimal_artifact_workflow
    start = workflow.build_start_plan(bug_id="BUG-999", issue_json=None, changed_files=[],
        create_worktree=False, dry_run=False, task_slug=None, allow_missing_linkage=False,
        allow_closed=False, context_markdown=requested, code_intelligence_summary_override=intel)
    directory = root / workflow.WORKFLOW_ROOT / "BUG-999"
    assert (directory / "context-pack.md").exists() == requested
    assert (directory / "task-card.md").exists() and (directory / "task-card.json").exists()
    task_card = json.loads((directory / "task-card.json").read_text(encoding="utf-8"))
    assert bool(task_card["artifact_refs"]["context_pack_md"]) == requested
    monkeypatch.setattr(workflow, "_git_snapshot", lambda *args: {"dirty": False, "branch": "bug/test"})
    monkeypatch.setattr(workflow, "_build_resume_runtime_preflight", lambda *args: {})
    resume = workflow.build_resume_plan(bug_id="BUG-999", worktree=str(root))
    assert not resume["stop_conditions"]
    assert resume["context_resume_digest"]["execution_policy"]["execution_restrictions"] == ["no_merge"]
    assert start["context_pack_md"] == task_card["artifact_refs"]["context_pack_md"]


@pytest.mark.parametrize("requested", [False, True])
def test_minimal_finish_renders_pr_body_only_for_a_consumer(minimal_artifact_workflow, requested):
    root, intel = minimal_artifact_workflow
    finish = workflow.build_finish_plan(bug_id="BUG-999", issue_json=None,
        changed_files=["scripts/aistock_issue_workflow.py"], base="origin/main", head="HEAD",
        validation_evidence=[], plan_only=True, allow_missing_evidence=False,
        persist_pr_body=requested, code_intelligence_summary_override=intel)
    directory = root / workflow.WORKFLOW_ROOT / "BUG-999"
    assert (directory / "pr-body.md").exists() == requested
    assert bool(finish["pr_body_path"]) == requested
    assert finish["closure_ready"] is False  # Documentation reduction never supplies missing evidence.
    assert not list(directory.glob("*review*.md"))


def test_minimal_pr_command_supplies_its_real_body_consumer(minimal_artifact_workflow, monkeypatch):
    root, intel = minimal_artifact_workflow
    monkeypatch.setattr(workflow, "_build_code_intelligence_summary", lambda **kwargs: intel)
    consumed = []
    def consume(**kwargs):
        body = root / kwargs["finish"]["pr_body_path"]
        assert body.is_file() and "BUG-999" in body.read_text(encoding="utf-8")
        consumed.append(body)
        return {"dry_run": True}
    monkeypatch.setattr(workflow, "_maybe_create_pr", consume)
    workflow.build_run_plan(bug_id="BUG-999", mode="pr", issue_json=None, changed_files=[],
        create_worktree=False, dry_run=False, validation_evidence=[], task_slug=None,
        allow_missing_linkage=False, allow_closed=False, base="origin/main", head="HEAD")
    assert len(consumed) == 1


def test_minimal_finish_keeps_runtime_blocking_evidence(minimal_artifact_workflow, monkeypatch):
    _, intel = minimal_artifact_workflow
    monkeypatch.setattr(workflow, "build_runtime_contract", lambda **kwargs: {
        "runtime_impact": "backend", "backend_restart_required": True, "blocking": ["identity contract missing"],
    })
    finish = workflow.build_finish_plan(bug_id="BUG-999", issue_json=None, changed_files=[],
        base="origin/main", head="HEAD", validation_evidence=[], plan_only=True,
        allow_missing_evidence=False, code_intelligence_summary_override=intel)
    assert finish["workflow_gate"] == "blocked"
    assert "identity contract missing" in finish["validation_evidence_errors"]
    assert finish["closure_ready"] is False


def test_runner_only_janitor_skips_business_nightly_before_reading_actions(monkeypatch, tmp_path):
    monkeypatch.setattr(workflow, "REPO_ROOT", tmp_path)
    fingerprint = hashlib.sha256(b"module=advisory.modeling|group_kind=module").hexdigest()[:16]
    body = (f"<!-- aistock-nightly-failure:nightly-group-{fingerprint} -->\n"
            "<!-- aistock-issue-on-test-fail:9001 -->\n"
            f"- Commit: `{'a' * 40}`\n"
            "- module=`advisory.modeling`; sessions=`advisory_modeling_backend`\n")
    monkeypatch.setattr(workflow, "_load_github_issue", lambda _: {"number": 6984, "body": body})
    monkeypatch.setattr(workflow, "build_triage_ci_issue_plan", lambda **_: pytest.fail("business Actions diagnostics fetched"))
    result = workflow.build_ci_issue_janitor_plan(issue_numbers=[6984], runner_recovered_only=True, apply=True)
    assert result["workflow_gate"] == "no_actionable_ci_issues"
    assert result["failed_count"] == result["closed_count"] == 0


def test_runner_only_janitor_does_not_close_superseded_business_ci(monkeypatch, tmp_path):
    monkeypatch.setattr(workflow, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(workflow, "_load_github_issue", lambda _: {"body": "ordinary CI issue"})
    monkeypatch.setattr(workflow, "build_triage_ci_issue_plan", lambda **_: {
        "classification_recommendation": next(iter(workflow.SUPERSEDED_CI_CLASSIFICATIONS)),
        "linked_bug": None, "superseded_action": {"superseding_run": {"run_id": "9002"}},
        "summary": {"workflow": "CI", "failed_jobs": []},
    })
    monkeypatch.setattr(workflow, "_close_superseded_ci_issue", lambda *_: pytest.fail("business CI closed"))
    result = workflow.build_ci_issue_janitor_plan(issue_numbers=[1], runner_recovered_only=True, apply=True)
    assert result["closed_count"] == result["failed_count"] == 0


def test_runner_only_janitor_still_closes_proven_runner_recovery(monkeypatch, tmp_path):
    monkeypatch.setattr(workflow, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(workflow, "_load_github_issue", lambda _: {"body": "runner outage"})
    monkeypatch.setattr(workflow, "build_triage_ci_issue_plan", lambda **_: {
        "classification_recommendation": "infra_blocker", "linked_bug": None, "needs_bug_json": False,
        "infra_action": {"workflow_gate": "infra_recovered"},
        "summary": {"workflow": "AIstock Nightly L3 + DR", "failed_jobs": [
            {"error_signature": "self-hosted Windows runner unavailable"}]},
    })
    closed = []
    monkeypatch.setattr(workflow, "_close_infra_ci_issue", lambda *args: closed.append(args[0]) or {"ok": True, "returncode": 0})
    result = workflow.build_ci_issue_janitor_plan(issue_numbers=[1], runner_recovered_only=True, apply=True)
    assert result["workflow_gate"] == "closed"
    assert closed == [1]


@pytest.mark.parametrize("path", ["schedules", "targets", "not-registered"])
@pytest.mark.parametrize("payload,expected", [
    ({"data": {"items": []}}, "passed"),
    ({"status": "success", "data": {"items": [{"status": "failed"}]}}, "passed"),
    ({"status": "failed", "data": {"items": []}}, "failed"),
    ({"status": "success", "data": {"ok": False, "items": []}}, "failed"),
    ({"status": "success", "data": {"status": "error", "items": []}}, "failed"),
    ({"status": "success", "data": {"status": "success", "items": "bad"}}, "failed"),
])
def test_local_data_collection_smoke_accepts_real_envelope_not_error(path, payload, expected):
    verdict = _business_semantic(f"http://127.0.0.1:8001/api/v1/local-data/{path}", payload, "a" * 64)
    assert verdict["verdict"] == ("failed" if path == "not-registered" else expected)


@pytest.mark.parametrize('case,expected', [('partial', 'passed'), ('empty', 'failed'), ('fake-zero', 'failed'), ('empty-available', 'failed'), ('no-proof', 'failed'), ('loading', 'pending')])
def test_pipeline_overview_probe_validates_partial_observation_contract(case, expected):
    source = {'state': 'loading', 'data': None, 'collected_at': None, 'stale': False, 'refreshing': True}
    sources = {key: dict(source) for key in ['ci', 'runners', 'nightly', 'bugs', 'prs', 'worktrees']}
    sources['bugs'] = {'state': 'available', 'data': {'pending': 1, 'total': 3}, 'source': 'registry',
                       'collected_at': '2026-10-17T00:00:00Z', 'age_seconds': 0, 'stale': False, 'refreshing': False}
    sources['prs'] = {'state': 'unavailable', 'error': 'TimeoutError', 'data': None, 'stale': False, 'refreshing': False}
    payload = {'status': 'success', 'data': {'schema_version': 'aistock_pipeline_overview_v1', 'read_only': True, 'sections': sources}}
    mutations = {'empty': (payload['data'], 'sections', {}), 'fake-zero': (sources['ci'], 'data', {'queued': 0}),
                 'no-proof': (sources['bugs'], 'collected_at', None), 'empty-available': (sources['bugs'], 'data', {}),
                 'loading': (sources, 'bugs', dict(source))}
    if case in mutations:
        target, key, value = mutations[case]
        target[key] = value
    verdict = workflow._evaluate_business_smoke_semantics('http://127.0.0.1:8001/api/v1/validation/overview/snapshot', json.dumps(payload), response_sha256='a' * 64)[1]
    assert verdict['contract_id'] == 'pipeline_overview_observations'
    assert verdict['verdict'] == expected


@pytest.mark.parametrize("error,attempts,success", [
    ("error: fetching ref refs/remotes/origin/main failed: incorrect old value provided", 2, True),
    (f"error: cannot lock ref 'refs/remotes/origin/main': is at {'a'*40} but expected {'b'*40}", 2, True),
    ("error: fetching ref refs/remotes/origin/main failed: incorrect old value provided", 2, False),
    ("fatal: Authentication failed", 1, False),
    ("error: cannot lock ref 'refs/remotes/origin/main': Permission denied", 1, False),
    ("error: fetching ref refs/heads/main failed: incorrect old value provided", 1, False),
    ("fatal: early EOF", 2, True),
])
def test_fetch_retries_only_transport_or_exact_remote_ref_race(monkeypatch, error, attempts, success):
    calls = []
    def run(args, **kwargs):
        calls.append(args)
        return dict(ok=True, stdout="fetched") if len(calls) == 2 and success else dict(ok=False, stderr=error)
    monkeypatch.setattr(workflow, "_run_command", run)
    monkeypatch.setattr(workflow.time, "sleep", lambda _: None)
    if success:
        assert workflow._git_fetch_with_transport_retry(["origin", "main"]) == "fetched"
    else:
        with pytest.raises(workflow.WorkflowError) as failure:
            workflow._git_fetch_with_transport_retry(["origin", "main"])
        assert str(failure.value) == error
    assert calls == [["git", "fetch", "origin", "main"]] * attempts


@pytest.mark.parametrize("eligible", [False, True])
def test_nightly_issue_supersession_requires_receipt_and_bounds_reads(monkeypatch, eligible):
    rows = [dict(databaseId=n, headSha="a" * 40, status="completed", conclusion="success") for n in range(200, 180, -1)]
    monkeypatch.setattr(workflow, "_run_command", lambda *args, **kwargs: dict(ok=True, stdout=json.dumps(rows)))
    checks = []
    def receipt(**kwargs):
        checks.append(kwargs["run_id"])
        return dict(eligible=eligible, reason="source_bound_l3_receipt" if eligible else "no_live_source_bound_l3_receipt")
    monkeypatch.setattr(workflow.ci_failure_summary, "nightly_success_receipt_eligibility", receipt)
    result = workflow._find_superseding_main_success(dict(workflow="AIstock Nightly L3 + DR", branch="main", run_id="100"))
    assert (result is not None) is eligible
    assert len(checks) == (1 if eligible else 5)


@pytest.mark.parametrize('fault', ['wrapper', 'empty', 'count', 'missing', 'price', 'duplicate', 'shares', 'overflow'])
def test_tdx_raw_smoke_rejects_corrupt_facts(fault):
    row = {'Time': '2026-09-10T11:21:00+08:00', 'Open': 12800, 'High': 12800,
           'Low': 12800, 'Close': 12800, 'Volume': 0, 'Amount': 13000, 'VolumeShares': 1}
    payload = {'code': 0, 'data': {'count': 1, 'list': [row]}}
    validator = workflow._business_smoke_semantic_contract('/api/kline-all/tdx')[1]
    assert validator(payload)[0] == 'passed'
    mutations = {
        'wrapper': lambda: payload.update(code=-1),
        'empty': lambda: payload['data'].update(list=[]),
        'count': lambda: payload['data'].update(count=2),
        'missing': lambda: row.pop('Open'), 'price': lambda: row.update(Close=20000),
        'overflow': lambda: row.update(Amount=10**400), 'shares': lambda: row.update(VolumeShares=101),
        'duplicate': lambda: payload['data'].update(count=2, list=[row, dict(row)]),
    }
    mutations[fault]()
    assert validator(payload)[0] == 'failed'


@pytest.mark.parametrize("duration", [None, 0, 2.5])
def test_workflow_timing_never_labels_event_wait_as_execution(monkeypatch, duration):
    events = [dict(timestamp="2026-10-06T00:00:00Z", stage="fix_in_progress", duration_seconds=duration),
              dict(timestamp="2026-10-06T01:00:00Z", stage="validation_running", duration_seconds=None)]
    monkeypatch.setattr(workflow, "_read_events", lambda *args: events)
    monkeypatch.setattr(workflow, "_event_phase", lambda event: event["stage"])
    result = workflow._workflow_timing_summary("BUG-1768")
    assert result["code_repair_seconds"] == duration
    assert result["local_validation_seconds"] is None
    assert result["inferred_elapsed_seconds"] == 3600

@pytest.mark.parametrize("message,body,outcome", [
    ("unexpected EOF", "", "fallback"), ("net/http: TLS handshake timeout", "", "fallback"),
    ("HTTP 401: Bad credentials", "", "error"), ("PR not found", "", "error"),
    ("", '{"state":"OPEN","mergeable":"MERGEABLE"}', "direct"), ("", "invalid-json", "error"),
    ("unexpected EOF", "", "pinned_failure"),
])
def test_merge_graphql_transport_switches_once_to_strict_rest(monkeypatch, message, body, outcome):
    calls, rest = [], []
    def command(args, **kwargs):
        calls.append(kwargs["timeout"])
        return dict(ok=not message, returncode=int(bool(message)), stdout=body, stderr=message)
    def read(url):
        rest.append(url)
        return dict(merged=False, state="OPEN", mergeable_state="clean", mergeable=True, url=url,
                    head_sha="a" * 40, base_ref="main")
    monkeypatch.setattr(workflow, "_run_command", command)
    monkeypatch.setattr(workflow, "_github_pull_rest_readback", read)
    def pinned_read(url, *, expected_head, base_ref):
        rest.append((expected_head, base_ref))
        raise workflow.WorkflowError("PR head changed before REST required-check fallback")
    monkeypatch.setattr(workflow, "_rest_required_pr_check_result", pinned_read)
    monkeypatch.setattr(workflow.time, "sleep", lambda _: pytest.fail("failed GraphQL retried before REST"))
    url = "https://github.com/licong01-cloud/AIstock/pull/1"
    if outcome == "pinned_failure":
        with pytest.raises(workflow.WorkflowError, match="PR head changed"):
            workflow._merge_required_check_result_with_transport_fallback(url, payload={"headRefOid": "a" * 40, "baseRefName": "main"})
    elif outcome == "fallback":
        payload, evidence = workflow._merge_pr_view_with_transport_fallback(url)
        assert payload["headRefOid"] == "a" * 40 and evidence["graphql_attempts"] == 1
    elif outcome == "direct":
        assert workflow._merge_pr_view_with_transport_fallback(url)[1] is None
    else:
        with pytest.raises(workflow.WorkflowError, match=message or "cannot parse"):
            workflow._merge_pr_view_with_transport_fallback(url)
    assert calls == [30]
    assert rest == ([url] if outcome == "fallback" else [("a" * 40, "main")] if outcome == "pinned_failure" else [])


@pytest.mark.parametrize("selection,plans", [("l0", ["l0"]), ("l0 validation_catalog_integrity", ["l0", "validation_catalog_integrity"]), ("l0 l0 -- tests", ["l0"]), ("l0,validation_catalog_integrity", []), ("l0; unknown", []), ("l0 -s validation_catalog_integrity", []), ("l0 -- -k smoke", ["l0"])])
def test_validation_receipt_explicit_nox_sessions(monkeypatch, tmp_path, selection, plans):
    monkeypatch.setattr(workflow, "_assert_task_git_identity", lambda _: None)
    monkeypatch.setattr(workflow, "_git", lambda *args, **kwargs: "a" * 40)
    command = "python -m nox -s " + selection
    receipts, errors = workflow._build_validation_receipts([command + " -> passed"], root=tmp_path)
    assert [receipt["plan"] for receipt in receipts] == plans
    assert bool(errors) == (not plans)
    assert len({receipt["receipt_id"] for receipt in receipts}) == len(plans)
    assert all(receipt["command"] == command and receipt["commit"] == "a" * 40 for receipt in receipts)
    coverage = workflow._validation_receipt_plan_coverage(validation={"required_plans": plans}, receipts=receipts)
    assert coverage["missing_required_plans"] == []
    failed, errors = workflow._build_validation_receipts([command + " -> FAILED, 1 passed"], root=tmp_path)
    assert failed == [] and errors


@pytest.mark.parametrize("attempts,delay", [(16, 30), (6, 10), (1, 30), (4, 0), (0, -1)])
def test_required_check_schedule_preserves_budget(attempts, delay):
    fixed = workflow._required_check_poll_schedule(attempts, delay)
    adaptive = workflow._required_check_poll_schedule(attempts, delay, adaptive=True)
    assert fixed == (max(0, delay),) * (max(1, attempts) - 1)
    assert sum(adaptive) == sum(fixed)
    assert all(0 <= value <= max(0, delay) for value in adaptive)
    assert len(adaptive) <= len(fixed) + 3
    if attempts > 1 and delay > 0:
        assert adaptive[0] == min(5, delay)


@pytest.mark.parametrize("outcome,expected_calls", [("passed", 2), ("failed", 1), ("pending", 18)])
def test_adaptive_required_checks_stop_early_or_fail_closed(monkeypatch, outcome, expected_calls):
    calls, waits = [], []
    payload = {"headRefOid": "pinned-task-head"}
    def read(url, **kwargs):
        assert kwargs["payload"] is payload and url == "https://example.invalid/pr/1"
        calls.append(url)
        state = "pending" if outcome == "pending" or (outcome == "passed" and len(calls) == 1) else outcome
        return {"state": state}, None
    monkeypatch.setattr(workflow, "_merge_required_check_result_with_transport_fallback", read)
    monkeypatch.setattr(workflow, "_required_pr_check_summary", lambda result: {key: (["CI verdict"] if key == result["state"] else []) for key in ("failed", "pending", "passed", "non_blocking")})
    monkeypatch.setattr(workflow.time, "sleep", waits.append)
    _, fallback, summary, history = workflow._await_required_pr_checks("https://example.invalid/pr/1", payload=payload, attempts=16, delay_seconds=30, adaptive=True)
    assert fallback is None and len(calls) == len(history) == expected_calls
    assert summary[outcome] == ["CI verdict"]
    assert waits == ([] if outcome == "failed" else [5] if outcome == "passed" else list(workflow._required_check_poll_schedule(16, 30, adaptive=True)))


@pytest.fixture
def cli_task_worktree(tmp_path, monkeypatch):
    base, task = tmp_path / "authority", tmp_path / "task"
    base.mkdir()

    def git(root, *args):
        return subprocess.check_output(["git", "-C", str(root), *args], text=True, stderr=subprocess.STDOUT, timeout=15).strip()

    git(base, "init", "-q")
    # Git identity is supplied per command; the shared baseline can be empty.
    git(base, "-c", "user.email=workflow-test@example.invalid", "-c", "user.name=workflow-test", "commit", "--allow-empty", "-qm", "baseline")
    git(base, "update-ref", "refs/remotes/origin/main", "HEAD")
    git(base, "worktree", "add", "-qb", "bug/task-context", str(task))
    (task / "task.txt").write_text("task", encoding="utf-8")
    git(task, "add", ".")
    git(task, "-c", "user.email=workflow-test@example.invalid", "-c", "user.name=workflow-test", "commit", "-qm", "task change")
    monkeypatch.setattr(workflow, "REPO_ROOT", base)
    monkeypatch.setattr(workflow, "BUGS_ROOT", base / "tests/aistock_validation/bugs")
    monkeypatch.setattr(workflow, "SCRIPT_ROOT", base, raising=False)
    monkeypatch.chdir(task)
    return base, task, git


@pytest.mark.parametrize("create", [False, True])
def test_canonical_cli_uses_task_for_diff_receipt_branch_and_pr(cli_task_worktree, monkeypatch, create):
    base, task, git = cli_task_worktree
    original_root = workflow.REPO_ROOT
    original_flow_root = workflow.flow.REPO_ROOT
    original_exists = Path.exists
    monkeypatch.setattr(Path, "exists", lambda path: False if path == Path("F:/Dev/AIstock") else original_exists(path))
    monkeypatch.delenv("AISTOCK_CANONICAL_ROOT", raising=False)
    monkeypatch.delenv("AISTOCK_ROOT", raising=False)
    (task / "nested").mkdir()
    monkeypatch.chdir(task / "nested")
    state = task / "tmp/issue_workflow/BUG-999/state.json"
    state.parent.mkdir(parents=True)
    state.write_text('{"worktree":"real-task"}', encoding="utf-8")
    bug = task / "tests/aistock_validation/bugs/20261003_BUG-999.json"
    bug.parent.mkdir(parents=True)
    bug.write_text('{"bug_id":"BUG-999","status":"open"}', encoding="utf-8")
    calls = []

    def handler(_args):
        assert workflow.REPO_ROOT == workflow.flow.REPO_ROOT == task
        assert workflow._canonical_root() == base
        assert workflow.flow.BUGS_ROOT == task / "tests/aistock_validation/bugs"
        assert workflow.flow.TEST_PLANS == task / "tests/aistock_validation/catalog/test_plans.yaml"
        assert workflow.BUGS_ROOT == workflow.flow.BUGS_ROOT
        assert workflow.flow.FILE_OWNERSHIP == task / "tests/aistock_validation/catalog/file_ownership.yaml"
        assert workflow._load_state("BUG-999")["worktree"] == "real-task"
        assert workflow.find_bug_record("BUG-999")[1] == bug
        assert workflow._finish_changed_files("origin/main", "HEAD") == ["task.txt", "tests/", "tmp/"]
        receipts, errors = workflow._build_validation_receipts(["python -m nox -s l0 -> passed"], root=workflow.REPO_ROOT)
        assert not errors and receipts[0]["commit"] == git(task, "rev-parse", "HEAD")
        assert receipts[0]["commit"] != git(base, "rev-parse", "HEAD")
        finish = {"validation_evidence": ["passed"], "validation_receipts": receipts, "pr_body_path": "tmp/body.md"}
        monkeypatch.setattr(workflow, "_pr_worktree_guard", lambda: {"blocking": []})
        monkeypatch.setattr(workflow, "_pre_pr_gate", lambda **kwargs: {"workflow_gate": "passed", "blocking": []})
        monkeypatch.setattr(workflow, "_create_pr_with_transport_fallback", lambda **kwargs: calls.append(kwargs) or {"ok": True, "stdout": "https://github.com/test/repo/pull/1"})
        monkeypatch.setattr(workflow, "_append_event", lambda *args, **kwargs: None)
        monkeypatch.setattr(workflow, "_write_state", lambda *args, **kwargs: None)
        workflow._maybe_create_pr(bug_id="BUG-999", finish=finish, push=False, create_pr=True, watch_ci=False, pr_title=None)
        assert calls[0]["root"] == task and calls[0]["branch"] == "bug/task-context"
        assert calls[0]["expected_head"] == receipts[0]["commit"]
        state.write_text(json.dumps({"planned_worktree": str(task), "planned_branch": "bug/task-context"}), encoding="utf-8")
        plan = workflow._maybe_create_worktree(
            record={"bug_id": "BUG-999", "title": "task"}, bug_id="BUG-999",
            source_bug_json=bug, create=create, dry_run=False, task_slug=None,
        )
        assert plan["reused"] is True and not plan.get("created")
        assert plan["branch"] == "bug/task-context"
        assert workflow._actual_and_planned_worktree(plan) == (str(task), None)
        return 0

    args = SimpleNamespace(command="run", mode="pr", func=handler)
    monkeypatch.setattr(workflow, "build_parser", lambda: SimpleNamespace(parse_args=lambda _: args))
    assert workflow.main([]) == 0
    assert workflow.REPO_ROOT == original_root
    assert workflow.flow.REPO_ROOT == original_flow_root


@pytest.mark.parametrize("failure", ["unknown", "foreign", "git_override", "head_drift", "branch_drift", "receipt_mismatch", "digest_mismatch", "head_argument", "registered_branch_drift", "workflow_error"])
def test_canonical_cli_task_context_fails_closed(cli_task_worktree, monkeypatch, capsys, failure):
    base, task, git = cli_task_worktree
    original_root = workflow.REPO_ROOT
    invoked = []

    def handler(_args):
        invoked.append(True)
        if failure == "workflow_error":
            raise workflow.WorkflowError("target validation failed")
        if failure == "registered_branch_drift":
            state = task / "tmp/issue_workflow/BUG-999/state.json"
            state.parent.mkdir(parents=True)
            state.write_text(json.dumps({"worktree": str(task), "branch": "wrong/branch"}), encoding="utf-8")
            workflow._maybe_create_worktree(
                record={"bug_id": "BUG-999"}, bug_id="BUG-999", source_bug_json=task / "BUG-999.json",
                create=False, dry_run=False, task_slug=None,
            )
            pytest.fail("registered branch drift must fail closed")
        if failure == "head_drift":
            git(task, "-c", "user.email=workflow-test@example.invalid", "-c", "user.name=workflow-test", "commit", "--allow-empty", "-qm", "concurrent head change")
        if failure == "branch_drift":
            git(task, "branch", "-m", "renamed-task")
        root = workflow.REPO_ROOT
        if failure == "head_argument":
            workflow.build_finish_plan(bug_id="BUG-999", issue_json=None, changed_files=None,
                                       base="origin/main", head=git(base, "rev-parse", "HEAD"),
                                       validation_evidence=[], plan_only=True, allow_missing_evidence=False)
        if failure in {"receipt_mismatch", "digest_mismatch"}:
            finish = {"validation_evidence": ["passed"], "validation_receipts": [{"commit": git(base, "rev-parse", "HEAD")}]}
            if failure == "digest_mismatch":
                finish["validation_receipts"][0]["commit"] = git(task, "rev-parse", "HEAD")
            workflow._check_pr_receipt_identity(finish, root=root)
        else:
            workflow._build_validation_receipts(["python -m nox -s l0 -> passed"], root=root)
        return 0

    if failure in {"unknown", "foreign"}:
        other = task.parent / failure
        other.mkdir()
        if failure == "foreign":
            git(other, "init", "-q")
        monkeypatch.chdir(other)
    if failure == "git_override":
        monkeypatch.setenv("GIT_DIR", str(base / ".git"))
    args = SimpleNamespace(command="finish", func=handler)
    monkeypatch.setattr(workflow, "build_parser", lambda: SimpleNamespace(parse_args=lambda _: args))
    assert workflow.main([]) == 2
    assert workflow.REPO_ROOT == original_root
    assert capsys.readouterr().err
    assert bool(invoked) == (failure not in {"unknown", "foreign", "git_override"})


@pytest.mark.parametrize("executable", ["gh", "C:/tools/gh.exe"])
@pytest.mark.parametrize("existing", ["localhost", "api.github.com", "*"])
def test_gh_environment_bypasses_only_api_and_preserves_parent(monkeypatch, executable, existing):
    parent = {"NO_PROXY": existing, "no_proxy": "127.0.0.1", "HTTPS_PROXY": "http://127.0.0.1:7896"}
    monkeypatch.setattr(workflow.os, "environ", parent)
    monkeypatch.setattr(workflow.platform, "system", lambda: "Windows")
    env = workflow._subprocess_env([executable, "api", "graphql"])
    assert env is not None and env is not parent
    assert env["NO_PROXY"] == env["no_proxy"]
    assert set(env["NO_PROXY"].split(",")) == {existing, "127.0.0.1", "api.github.com"}
    assert env["HTTPS_PROXY"] == parent["HTTPS_PROXY"]
    assert parent == {"NO_PROXY": existing, "no_proxy": "127.0.0.1", "HTTPS_PROXY": "http://127.0.0.1:7896"}


@pytest.mark.parametrize(("system", "override"), [("Linux", "1"), ("Darwin", "1"), ("Windows", "0")])
def test_gh_route_keeps_non_windows_and_explicit_proxy_override(monkeypatch, system, override):
    parent = {"NO_PROXY": "localhost", "HTTPS_PROXY": "http://127.0.0.1:7896", "AISTOCK_GITHUB_API_DIRECT": override}
    monkeypatch.setattr(workflow.os, "environ", parent)
    monkeypatch.setattr(workflow.platform, "system", lambda: system)
    assert workflow._subprocess_env(["gh"]) == parent


@pytest.mark.parametrize("args", [[], ["python"], ["curl.exe"], ["not-gh"]])
def test_non_gh_commands_keep_inherited_network_environment(args):
    assert workflow._subprocess_env(args) is None


@pytest.mark.parametrize("command", ["promote-ci-issue", "ci-issue-janitor"])
def test_metadata_cli_starts_without_process_dependency(command):
    import sys

    code = (
        "import importlib.abc, runpy, sys\n"
        "class NoPsutil(importlib.abc.MetaPathFinder):\n"
        "    def find_spec(self, fullname, path=None, target=None):\n"
        "        if fullname == 'psutil':\n"
        "            raise ModuleNotFoundError('No psutil in metadata runner', name='psutil')\n"
        "sys.meta_path.insert(0, NoPsutil())\n"
        f"sys.argv = ['aistock_issue_workflow.py', {command!r}, '--help']\n"
        "runpy.run_path('scripts/aistock_issue_workflow.py', run_name='__main__')\n"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stdout + result.stderr
    assert command in result.stdout


def test_process_probe_fails_closed_without_prebuilt_psutil(monkeypatch):
    monkeypatch.setattr(workflow, "psutil", None)
    with pytest.raises(workflow.WorkflowError, match="requires the prebuilt psutil"):
        workflow._monthly_release_worker_process_snapshot({})


def _monthly_ready_payload() -> dict[str, Any]:
    from backend.services.dataset_release.monthly_unified import STAGES
    return {
        "schema_version": "aistock_monthly_release_status_v1",
        "data": {
            "schema_version": "aistock_monthly_release_state_v1",
            "operation_id": "dmr_" + "a" * 32,
            "status": "READY_TO_ACTIVATE", "attempt": 1,
            "plan_sha256": "b" * 64, "ready_receipt_sha256": "c" * 64,
            "cancel_requested": False, "last_error": None, "current_stage": None,
            "checkpoints": dict.fromkeys(STAGES, True),
        },
    }


def _monthly_verdict(payload):
    return _business_semantic(
        "http://127.0.0.1:8001/api/v1/qlib/monthly-releases/dmr_" + "a" * 32,
        payload, "d" * 64,
    )


def test_monthly_ready_probe_requires_operation_bound_success() -> None:
    verdict = _monthly_verdict(_monthly_ready_payload())
    assert verdict["contract_id"] == "monthly_release_ready"
    assert verdict["verdict"] == "passed"


@pytest.mark.parametrize(("key", "value"), [
    ("operation_id", "dmr_" + "f" * 32), ("status", "FAILED"),
    ("status", "SOURCE_READY"), ("status", "ACTIVATED_VERIFY_FAILED"),
    ("status", []),
    ("cancel_requested", True), ("cancel_requested", 0), ("attempt", True),
    ("ready_receipt_sha256", ""), ("plan_sha256", "invalid"),
    ("current_stage", "SOURCE"), ("last_error", {"code": "SOURCE_INCOMPLETE"}),
])
def test_monthly_probe_rejects_cross_operation_or_unready_state(key, value) -> None:
    payload = _monthly_ready_payload()
    payload["data"][key] = value
    assert _monthly_verdict(payload)["verdict"] == "failed"


@pytest.mark.parametrize("case", ["missing", "non_bool", "extra", "failed", "outer_schema", "state_schema"])
def test_monthly_probe_checkpoint_and_schema_closure(case) -> None:
    payload = _monthly_ready_payload()
    points = payload["data"]["checkpoints"]
    if case == "missing":
        del points["SOURCE"]
    elif case == "non_bool":
        points["SOURCE"] = 1
    elif case == "extra":
        points["UNREVIEWED"] = True
    elif case == "failed":
        points["SOURCE"] = False
    elif case == "outer_schema":
        payload["schema_version"] = "other"
    else:
        payload["data"]["schema_version"] = "other"
    assert _monthly_verdict(payload)["verdict"] == "failed"


def test_monthly_read_only_probe_uses_scoped_operator_file(monkeypatch, tmp_path) -> None:
    token = hashlib.sha256(b"monthly-probe-credential-fixture").hexdigest()
    secret_file = tmp_path / "operator.token"
    secret_file.write_text(token, encoding="utf-8")
    monkeypatch.setenv("DATASET_RELEASE_OPERATOR_TOKEN_FILE", str(secret_file))
    captured = []

    def open_probe(request, **_kwargs):
        captured.append(request)
        return io.BytesIO(b'{"status":"FAILED"}')

    monkeypatch.setattr(workflow, "_open_read_only_url", open_probe)
    url = "http://127.0.0.1:8001/api/v1/qlib/monthly-releases/dmr_" + "a" * 32
    receipt = workflow._read_only_http_probe("business_smoke_ref", url, allowed_origins=["http://127.0.0.1:8001"])
    assert captured[0].get_header("X-dataset-release-operator-token") == token
    assert captured[0].method == "GET"
    assert token not in json.dumps(receipt)
    assert receipt["_response_body"] == '{"status":"FAILED"}'  # HTTP success is not business success.


@pytest.mark.parametrize("url", [
    "http://node1:8001/api/v1/qlib/monthly-releases/dmr_" + "a" * 32,
    "http://127.0.0.1:8001/health",
    "http://127.0.0.1:8001/api/v1/qlib/monthly-releases/dmr_" + "a" * 32 + "/activate",
    "http://127.0.0.1:8001/api/v1/qlib/monthly-releases/dmr_" + "a" * 32 + "?redirect=evil",
])
def test_other_probes_never_read_or_forward_operator_secret(monkeypatch, url) -> None:
    from scripts import monthly_unified_dataset_release as release
    monkeypatch.setattr(release, "_token", lambda: pytest.fail("must not load secret"))
    captured = []
    monkeypatch.setattr(workflow, "_open_read_only_url", lambda request, **kw: (captured.append(request) or io.BytesIO(b"{}")))
    origin = workflow._normalized_http_origin(url)
    workflow._read_only_http_probe("business_smoke_ref", url, allowed_origins=[origin])
    assert all(request.get_header("X-dataset-release-operator-token") is None for request in captured)


def test_monthly_probe_missing_secret_fails_closed_before_network(monkeypatch) -> None:
    monkeypatch.delenv("DATASET_RELEASE_OPERATOR_TOKEN_FILE", raising=False)
    monkeypatch.setattr(workflow, "_open_read_only_url", lambda *a, **kw: pytest.fail("must not call API"))
    url = "http://127.0.0.1:8001/api/v1/qlib/monthly-releases/dmr_" + "a" * 32
    receipt = workflow._read_only_http_probe("business_smoke_ref", url, allowed_origins=["http://127.0.0.1:8001"])
    assert receipt["status"] == "blocked"


@pytest.mark.parametrize("reflect_in_error", [False, True])
def test_authenticated_probe_never_records_reflected_secret(monkeypatch, reflect_in_error) -> None:
    from scripts import monthly_unified_dataset_release as release
    import urllib.error
    token = hashlib.sha256(b"monthly-probe-reflected-fixture").hexdigest()
    monkeypatch.setattr(release, "_token", lambda: token)

    def open_probe(*args, **kwargs):
        if reflect_in_error:
            raise urllib.error.URLError(token)
        return io.BytesIO(json.dumps({"echo": token}).encode())

    monkeypatch.setattr(workflow, "_open_read_only_url", open_probe)
    url = "http://127.0.0.1:8001/api/v1/qlib/monthly-releases/dmr_" + "a" * 32 + "/receipts"
    receipt = workflow._read_only_http_probe("business_smoke_ref", url, allowed_origins=["http://127.0.0.1:8001"])
    assert receipt["status"] == "failed"
    assert token not in json.dumps(receipt)
    assert "_response_body" not in receipt


def test_pre_pr_gate_reuses_exact_ci_classifier_and_blocks_before_push(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(workflow, "_git_status_paths", lambda _root: [])
    monkeypatch.setattr(
        workflow,
        "_run_ci_changed_file_classifier",
        lambda _paths, root: {
            "workflow_gate": "blocked",
            "classification": "unexecuted_test_blocked",
            "blocking": ["changed test files are not executed by any selected CI plan: ['backend/tests/new_test.py']"],
        },
    )

    gate = workflow._pre_pr_gate(
        finish={
            "changed_files": ["backend/tests/new_test.py"],
            "scope_check": {"status": "passed"},
            "fast_path": {"ownership": {}},
            "closure_ready": True,
        },
        validation_evidence=["pytest backend/tests/new_test.py -> passed"],
        root=Path.cwd(),
        run_lint=False,
    )

    assert gate["workflow_gate"] == "blocked"
    assert gate["ci_classifier"]["classification"] == "unexecuted_test_blocked"
    assert any("local CI classifier" in item for item in gate["blocking"])


def _local_data_payload(overview: bool = False) -> dict[str, Any]:
    row = {'data_kind': 'adj_factor', 'stats_max_date': '2026-08-11',
           'audit_ready_date': '2026-09-29', 'ready_date': '2026-09-29',
           'audit_quality_status': 'ok', 'physical_max_date': None,
           'physical_max_date_source': 'not_probed', 'stats_date_source': 'data_stats_cache',
           'readiness_source': 'dataset_date_refresh_audit', 'cache_state': 'stale',
           'readiness_status': 'audit_success', 'operator_action_required': False}
    data: dict[str, Any] = {'items': [row]}
    if overview:
        data = {'datasets': [row], 'dataset_count': 1, 'stale_dataset_count': 1,
                'stale_stats_cache_count': 1, 'readiness_unknown_count': 0,
                'quality_blocked_dataset_count': 0, 'running_job_count': 0,
                'active_alert_count': 0, 'blocked_target_count': 0,
                'retry_target_count': 0, 'status': 'yellow'}
    return {'success': True, 'operation': 'local_data_health_overview' if overview else 'local_data_list_data_stats',
            'risk_level': 'read_only', 'data': data}


@pytest.mark.parametrize('overview,state', [(False, None), (True, None), (False, 'unknown'), (False, 'quality_blocked')])
def test_local_data_freshness_separates_cache_and_readiness(overview, state) -> None:
    payload = _local_data_payload(overview)
    if state:
        row = payload['data']['items'][0]
        row['readiness_status'] = state
        if state == 'unknown':
            row.update(audit_ready_date=None, ready_date=None, cache_state='audit_missing')
        else:
            row.update(audit_quality_status='low_coverage')
    endpoint = 'overview' if overview else 'data-stats'
    verdict = _business_semantic(f'http://127.0.0.1:8001/api/v1/local-data/{endpoint}', payload, 'a'*64)
    assert verdict['verdict'] == 'passed'
    assert verdict['contract_id'] == 'local_data_freshness'
    assert verdict['facts'][state or 'stale'] == 1


@pytest.mark.parametrize(('area', 'key', 'value'), [
    *(("row", key, value) for key, value in [
    ('physical_max_date', '2026-09-29'), ('physical_max_date_source', 'cache'),
    ('stats_date_source', 'live'), ('readiness_source', 'cache'),
    ('ready_date', '2026-08-11'), ('cache_state', 'fresh'),
    ('readiness_status', 'unknown'), ('operator_action_required', 0),
    ('audit_ready_date', '2026-09-31'), ('stats_max_date', '2026-8-11'),
    ('audit_quality_status', {}),
    ]),
    *(("envelope", key, value) for key, value in [('success', False), ('operation', 'wrong'), ('risk_level', 'write')]),
    *(("summary", key, value) for key, value in [('status', {}), ('dataset_count', True), ('readiness_unknown_count', -1)]),
    ("items", "items", []), ("items", "items", "duplicate"),
])
def test_local_data_freshness_rejects_invalid_readback(area: str, key: str, value: Any) -> None:
    payload = _local_data_payload(area == "summary")
    target = payload['data']['items'][0] if area == "row" else payload if area == "envelope" else payload['data']
    target[key] = payload['data']['items'] * 2 if value == "duplicate" else value
    endpoint = 'overview' if area == "summary" else 'data-stats'
    assert workflow._validate_local_data_freshness(payload, url='/api/v1/local-data/' + endpoint)[0] == 'failed'


def test_local_data_overview_validates_counters_without_hiding_real_alerts() -> None:
    payload = _local_data_payload(True)
    data = payload['data']
    data.update(status='red', blocked_target_count=4, active_alert_count=4)
    assert workflow._validate_local_data_freshness(payload, url='/api/v1/local-data/overview')[0] == 'passed'
    data['status'] = 'green'
    assert workflow._validate_local_data_freshness(payload, url='/api/v1/local-data/overview')[0] == 'failed'
    data.update(status='red', dataset_count=2, readiness_unknown_count=1)
    assert workflow._validate_local_data_freshness(payload, url='/api/v1/local-data/overview')[0] == 'passed'
    data['stale_stats_cache_count'] = 0
    assert workflow._validate_local_data_freshness(payload, url='/api/v1/local-data/overview')[0] == 'failed'


def _result(*, ok: bool = True, stdout: str = "", stderr: str = "", returncode: int = 0) -> dict[str, Any]:
    return {"ok": ok, "stdout": stdout, "stderr": stderr, "returncode": returncode}


_METRICS_PROBE = (
    "http://127.0.0.1:8001/api/v1/factor-metrics/results?factor_name=sample&calc_batch_id=batch1"
    "&eval_window=full&expected_snapshot_date=2026-08-31&expected_universe=pit_v2"
    "&expected_return_horizon=1d&limit=1"
)


def _metrics_payload() -> dict[str, Any]:
    return {"ok": True, "domain": "factor_metrics.result", "summary_first": True, "total": 1,
            "items": [{"id": 1, "factor_name": "sample", "calc_batch_id": "batch1", "eval_window": "full",
                       "snapshot_date": "2026-08-31", "universe": "pit_v2", "return_horizon": "1d",
                       "coverage": .9, "n_trading_days": 100, "ic_mean": -.1, "rank_ic_mean": -.2,
                       "icir": -2., "rank_icir": -3., "ic_positive_ratio": .4,
                       "calculated_at": "2026-09-30T13:04:21+08:00"}],
            "pagination": {"limit": 1, "offset": 0, "next_offset": 1, "total": 1, "has_more": False}}


def test_factor_metrics_semantics_bind_real_results_without_profitability_threshold() -> None:
    verdict = _business_semantic(_METRICS_PROBE, _metrics_payload(), "a" * 64)
    assert verdict["verdict"] == "passed" and verdict["contract_id"] == "factor_metrics_results"
    assert verdict["facts"]["calc_batch_id"] == "batch1"
    assert verdict["facts"]["acceptance_scope"] == "bound_metrics_readback_only"
    assert verdict["facts"]["offline_algorithm_acceptance"] == "requires_separate_bug_specific_evidence"


@pytest.mark.parametrize("query", [
    "limit=1", "", "factor_name=sample&limit=1",
    _METRICS_PROBE.split("?", 1)[1] + "&calc_batch_id=other",
    _METRICS_PROBE.split("?", 1)[1].replace("batch1", "other"),
    _METRICS_PROBE.split("?", 1)[1].replace("2026-08-31", "2026-8-31"),
    _METRICS_PROBE.split("?", 1)[1].replace("limit=1", "limit=0"),
    _METRICS_PROBE.split("?", 1)[1].replace("limit=1", "limit=" + "9" * 5000),
    _METRICS_PROBE.split("?", 1)[1] + "&offset=1",
])
def test_factor_metrics_semantics_reject_unbound_or_conflicting_probe(query: str) -> None:
    assert _business_semantic(_METRICS_PROBE.split("?", 1)[0] + "?" + query, _metrics_payload(), "a" * 64)["verdict"] == "failed"


@pytest.mark.parametrize(("area", "field", "value"), [
    *(("row", field, value) for field, value in [
    ("factor_name", "other"), ("calc_batch_id", "old_batch"), ("eval_window", "2024"),
    ("snapshot_date", "2026-06-30"), ("universe", "old_pool"), ("return_horizon", "20d"),
    ("id", True), ("n_trading_days", 0), ("coverage", float("nan")), ("ic_mean", float("inf")),
    ("rank_ic_mean", 2), ("ic_positive_ratio", -1), ("icir", None), ("rank_icir", "1"),
    ("h20_ic_mean", float("nan")), ("ic_mean", 10 ** 500),
    ("calculated_at", "2026-09-30T13:04:21"), ("calculated_at", "2026-08-30T13:04:21+08:00"),
    ]),
    *(("envelope", field, value) for field, value in [
    ("items", []), ("total", True), ("total", 0), ("ok", False), ("domain", "other"),
    ("errors", ["failed"]), ("pagination", {}),
    ("success", False), ("status", "failed"),
    ("pagination", {"limit": 1, "offset": 0, "next_offset": 1, "total": 2, "has_more": False}),
    ]),
])
def test_factor_metrics_semantics_reject_invalid_readback(area: str, field: str, value: Any) -> None:
    payload = _metrics_payload()
    (payload["items"][0] if area == "row" else payload)[field] = value
    assert workflow._validate_factor_metrics_results(payload, url=_METRICS_PROBE)[0] == "failed"


def test_factor_metrics_semantics_reject_duplicate_persisted_rows() -> None:
    payload = _metrics_payload()
    payload["items"] *= 2
    payload["total"] = 2
    payload["pagination"].update(limit=2, next_offset=2, total=2)
    assert workflow._validate_factor_metrics_results(payload, url=_METRICS_PROBE.replace("limit=1", "limit=2"))[0] == "failed"


def _business_semantic(url: str, payload: Any, response_hash: str) -> dict[str, Any]:
    return workflow._evaluate_business_smoke_semantics(url, json.dumps(payload), response_sha256=response_hash)[1]


@pytest.mark.parametrize("area,key,value,passed", [
    (None, None, None, True), ("query", "expected_terminal_status", "COMPLETED", False),
    ("query", "expected_receipt_sha256", "b" * 64, False), ("query", "expected_batch_id", "other", False),
    ("query", "expected_terminal_status", ["PARTIAL", "PARTIAL"], False),
    ("query", "expected_receipt_sha256", "", False), ("run", "range_run_id", "other", False),
    ("run", "status", "RUNNING", False), ("run", "status", "COMPLETED", False),
    ("run", "final_receipt_ref", None, False), ("ref", "file_sha256", "missing", False),
    ("ref", "relative_path", "range-receipts/../escape", False), ("ref", "artifact_kind", "DAY_RECEIPT", False),
    ("run", "failed_day_count", 0, False), ("run", "completed_day_count", True, False),
    ("run", "total_day_count", 2, False), ("run", "retryable_day_count", 1, False),
    ("run", "finished_at", None, False), ("run", "finished_at", "2020-01-01T00:00:00+00:00", False),
    ("run", "error_json", {"reason": "unexpected"}, False), ("payload", "ok", False, False),
    ("payload", "status", "FAILED", False), ("default", "status", "PARTIAL", False),
    ("default", "status", "COMPLETED", True)])
def test_advisory_partial_terminal_requires_explicit_original_receipt(area, key, value, passed):
    ref = dict(schema_version="advisory_historical_range_artifact_ref_v1", artifact_kind="RANGE_RECEIPT",
        payload_schema_version="advisory_historical_range_run_execution_receipt_v1", producer_contract_version="v1",
        relative_path="range-receipts/a.json", semantic_content_hash="a" * 64, payload_sha256="c" * 64, file_sha256="d" * 64)
    run = dict(range_run_id="ahrr_test", batch_id="ahrb_test", status="PARTIAL", final_receipt_ref=ref,
        final_receipt_hash="a" * 64, completed_day_count=2, failed_day_count=1, waiting_day_count=0,
        retryable_day_count=0, materialized_day_count=45, total_day_count=45, row_version=7,
        resume_trade_date=None, error_json=None, **dict.fromkeys(
            ("created_at", "started_at", "finished_at", "updated_at"), "2026-08-14T00:00:00+00:00"))
    payload, query = {"ok": True, "data": {"run": run}}, dict(expected_terminal_status="PARTIAL",
        expected_batch_id="ahrb_test", expected_receipt_sha256="a" * 64)
    if area == "default":
        query, run[key] = {}, value
    elif area:
        {"run": run, "ref": ref, "query": query, "payload": payload}[area][key] = value
    semantic = _business_semantic("http://localhost/api/v1/advisory/historical-range-runs/ahrr_test?"
        + urllib.parse.urlencode(query, doseq=True), payload, "e" * 64)
    assert semantic["verdict"] == ("passed" if passed else "failed")
    if passed and area != "default":
        assert semantic["facts"]["unexecuted_day_count"] == 42
        assert semantic["facts"]["failure_preserved"] and not semantic["facts"]["execution_completed"]
        assert not semantic["facts"]["artifact_content_verified"]


@pytest.mark.parametrize("state,patch,area,field,value,passed", [
    (state, {}, None, None, None, True)
    for state in ("QUEUED", "RUNNING", "WAITING_INPUT", "COMPLETED", "RETRYABLE_FAILED", "FAILED")
] + [
    ("RUNNING", {"lease_expired": True}, None, None, None, True),
    ("COMPLETED", {"operation_type": "CREATE", "request_payload_sha256": None, "planning_identity_hash": "a" * 64,
                   "lease_expires_at": "2026-10-16T00:05:00+00:00", "result_status": "PLANNING_CREATED",
                   "created_at": "2026-10-16T00:00:00.003576+00:00"}, "ref", "artifact_kind", "SOURCE_REQUIREMENT_PLAN", True),
    ("COMPLETED", {}, "row", "created_at", "2026-10-16T00:00:00.003576+00:00", False),
    ("RETRYABLE_FAILED", {"attempt_no": 0, "started_at": None, "fencing_token": None,
                          "error_json": {"schema_version": "advisory_historical_range_background_dispatch_failure_v1",
                                         "batch_id": "ahrb_test", "operation_id": "ahrop_test", "retryable": True,
                                         "command": "EXECUTION_RESUME", "stage": "CLAIM_AND_EXECUTION", "reason_code": "FAILED", "error_type": "Error",
                                         "recorded_at": "2026-10-16T00:00:00+00:00"}}, None, None, None, True),
    ("QUEUED", {}, "row", "batch_id", "other", False), ("QUEUED", {}, "row", "operation_id", "", False),
    ("QUEUED", {}, "data", "operations", [], False), ("QUEUED", {}, "payload", "ok", False, False),
    ("QUEUED", {}, "row", "attempt_no", 1, False), ("RUNNING", {}, "row", "lease_expires_at", None, False),
    ("QUEUED", {}, "row", "lease_expired", True, False), ("RUNNING", {}, "row", "fencing_token", True, False),
    ("COMPLETED", {}, "row", "error_json", {"reason": "FAILED"}, False),
    ("FAILED", {}, "row", "error_json", None, False), ("RUNNING", {}, "row", "result_hash", "a" * 64, False),
    ("COMPLETED", {}, "row", "finished_at", None, False), ("COMPLETED", {}, "row", "result_ref", None, False),
    ("COMPLETED", {}, "ref", "semantic_content_hash", "b" * 64, False),
    ("COMPLETED", {}, "ref", "artifact_kind", "SOURCE_REQUIREMENT_PLAN", False),
    ("COMPLETED", {}, "ref", "relative_path", "../escape", False),
    ("COMPLETED", {}, "row", "result_status", "NOT_REAL", False),
    ("QUEUED", {}, "page", "has_more", True, False), ("QUEUED", {}, "row", "created_at", "naive", False),
    ("QUEUED", {}, "query", "expected_operation_id", "other", False),
    ("QUEUED", {}, "query", "status", "COMPLETED", False),
    ("QUEUED", {}, "duplicate", None, None, False), ("QUEUED", {}, "payload", "data", None, False),
    ("QUEUED", {}, "row", "request_payload_sha256", "bad", False),
    ("RETRYABLE_FAILED", {"attempt_no": 0, "started_at": None}, None, None, None, False),
    ("RETRYABLE_FAILED", {}, "row", "error_json", {"schema_version": "advisory_historical_range_background_dispatch_failure_v1",
                                                    "operation_id": "wrong", "batch_id": "ahrb_test"}, False),
])
def test_advisory_operation_readback_is_not_execution_success(state, patch, area, field, value, passed):
    stamp = "2026-10-16T00:00:00+00:00"
    publishes, terminal = state in {"WAITING_INPUT", "COMPLETED", "FAILED"}, state in {"COMPLETED", "FAILED"}
    ref = dict(schema_version="advisory_historical_range_artifact_ref_v1", artifact_kind="RANGE_RECEIPT",
               relative_path="receipts/op.json", producer_contract_version="v1", payload_schema_version="v1",
               semantic_content_hash="a" * 64, payload_sha256="c" * 64, file_sha256="d" * 64)
    row = dict(operation_id="ahrop_test", batch_id="ahrb_test", operation_type="RESUME",
               operation_idempotency_key="resume-key", status=state, row_version=1,
               request_payload_sha256="a" * 64, expected_row_version=1,
               attempt_no=0 if state == "QUEUED" else 1, fencing_token=None if state == "QUEUED" else 1,
               created_at=stamp, started_at=None if state == "QUEUED" else stamp,
               finished_at=stamp if terminal else None, lease_expired=False,
               lease_expires_at="2026-10-16T00:05:00+00:00" if state == "RUNNING" else None,
               error_json={"reason": "FAILED"} if state in {"FAILED", "RETRYABLE_FAILED"} else None,
               result_ref=ref if publishes else None, result_hash="a" * 64 if publishes else None,
               result_status="PARTIAL" if publishes else None, result_row_version=2 if publishes else None)
    row.update(patch)
    data, page = {"operations": [row]}, {"limit": 50, "has_more": False, "next_cursor": None}
    payload, query = {"ok": True, "data": data, "page": page}, {"expected_operation_id": "ahrop_test"}
    if area == "duplicate":
        data["operations"].append(dict(row))
    elif area:
        {"row": row, "data": data, "page": page, "payload": payload, "ref": ref, "query": query}[area][field] = value
    semantic = _business_semantic("http://localhost/api/v1/advisory/historical-range-batches/ahrb_test/operations?"
                                  + urllib.parse.urlencode(query), payload, "e" * 64)
    assert semantic["contract_id"] == "advisory_historical_operation_status_readback"
    assert semantic["verdict"] == ("passed" if passed else "failed")
    if passed:
        assert semantic["facts"]["execution_completed"] is False
        assert semantic["facts"]["operations"][0]["status"] == state
        assert semantic["facts"]["verification_scope"] == "operation_status_readback_only"


@pytest.mark.parametrize("target,value", [
    ("native", None), ("multi_alpha", None), ("valid_empty", None), ("legacy", None), ("history", None),
    ("single_provider_mismatch", "multi_alpha_live_inference_v2"), ("multi_alpha_provider_mismatch", "strategy_package_live_inference_v2"),
    ("multi_alpha_missing_provider_hash", None), ("multi_alpha_invalid_provider_hash", "invalid"),
    ("multi_alpha_header_tamper", None), ("multi_alpha_score_tamper", None),
    ("row.status", "FAILED"), ("row.status", "PENDING"), ("row.error_json", {"error_code": "DATA_UNAVAILABLE"}),
    ("row.artifact_id", "other"), ("row.package_id", "other"), ("row.manifest_sha256", "0" * 64),
    ("row.runtime_config_hash", "0" * 64), ("row.trade_date", "2026-10-13"), ("row.data_source", "other"),
    ("query.expected_artifact_id", ""), ("query.expected_artifact_id", ["duplicate", "duplicate"]),
    ("query.expected_trade_date", "invalid"), ("query.expected_manifest_sha256", "invalid"), ("payload.ok", False),
    ("payload.artifacts", []), ("payload.artifacts", [None]), ("duplicate", None), ("missing_error", None),
    ("metadata.authority_scope", "diagnostic_backtest_only"), ("metadata.source_type", []),
    ("row.artifact_sha256", None), ("row.artifact_payload_sha256", "0" * 64), ("row.artifact_input_context_hash", []),
    ("metadata.provider_semantics_id", "other"), ("row.score_count", 2), ("row.score_count", True),
    ("row.score_preview", [None]), ("score.score", float("nan")), ("score.score", True), ("row.score_preview", None),
    ("row.top_score_symbol", "other"), ("row.artifact_contract_version", []), ("metadata.candidate_outcome", "other"),
    ("metadata.multi_alpha_parent_parity_hash", []), ("legacy_empty", None), ("score.score", 0.6),
])
def test_selection_artifact_semantic_native_readback(target, value):
    # Use the real writer's pure model/digest helpers as an independent contract oracle; no repository I/O.
    from backend.services.strategy_package.selection_artifact import SelectionScoreArtifact, StrategyPackageSelectionArtifactRepository

    empty = target in {"valid_empty", "legacy_empty"}
    scores = [] if empty else [{"symbol": "000001.SZ", "score": 0.5}]
    artifact = SelectionScoreArtifact(
        package_id="pkg_native", manifest_sha256="a" * 64, trade_date="2026-10-14", data_source="DB",
        runtime_config_hash="b" * 64, scores_json=scores, score_count=len(scores), universe_count=2,
        top_score_symbol=None if empty else "000001.SZ", artifact_contract_version="selection_score_artifact_v2",
        artifact_input_context_hash="c" * 64, source_revision_set_hash="d" * 64, asset_closure_hash="e" * 64,
        metadata=dict(authority_scope="authoritative_selection", source_type="live_multi_alpha_inference_v1" if target.startswith("multi_alpha") else "live_qe_model_inference_v1",
                      candidate_outcome="VALID_NO_CANDIDATE" if empty else "CANDIDATES_PRESENT",
                      empty_stage="alpha_raw" if empty else None,
                      provider_semantics_id=value if target.endswith("provider_mismatch") else (
                          "multi_alpha_live_inference_v2" if target.startswith("multi_alpha") else "strategy_package_live_inference_v2"),
                      provider_semantics_hash="f" * 64))
    # Bind genuine writer digests before checking incompatible source/provider pairs.
    if target.endswith("provider_hash"):
        artifact.metadata["provider_semantics_hash"] = value
    row = StrategyPackageSelectionArtifactRepository._with_digest(artifact).model_dump(mode="json")
    row["score_preview"] = row.pop("scores_json")[:10]
    query = {"expected_" + key: row[key] for key in ("artifact_id", "manifest_sha256", "runtime_config_hash", "trade_date", "data_source")}
    payload = dict(ok=True, package_id="pkg_native", artifacts=[row])
    if "." in target:
        area, key = target.split(".")
        {"row": row, "query": query, "payload": payload, "metadata": row["metadata"], "score": row["score_preview"][0]}[area][key] = value
    elif target in {"legacy", "legacy_empty"}:
        row["artifact_contract_version"] = None
    elif target == "multi_alpha_header_tamper":
        row["metadata"]["provider_semantics_hash"] = "0" * 64
    elif target == "multi_alpha_score_tamper":
        row["score_preview"][0]["score"] = 0.6
    elif target == "missing_error":
        row.pop("error_json")
    elif target == "duplicate":
        payload["artifacts"] *= 2
    elif target == "history":
        payload["artifacts"].append({**row, "artifact_id": "old", "status": "FAILED", "error_json": {"error_code": "DATA_UNAVAILABLE"}})
    semantic = _business_semantic("http://127.0.0.1:8001/api/v1/strategy-packages/pkg_native/selection-artifacts?"
                                  + urllib.parse.urlencode(query, doseq=True), payload, "1" * 64)
    passed = target in {"native", "multi_alpha", "valid_empty", "legacy", "history"}
    assert (semantic["contract_id"], semantic["verdict"]) == ("strategy_package_selection_artifact_readback", "passed" if passed else "failed")
    if target == "row.error_json":
        assert semantic["facts"]["error_code"] == "DATA_UNAVAILABLE"


@pytest.mark.parametrize("case", ["valid", "no_future", "weekend", "false_ok", "not_calendar", "empty", "duplicate", "reverse",
                                   "future", "latest", "next", "count", "bounds", "date", "lookback", "query_as_of", "nested"])
def test_advisory_calendar_defaults_semantics(case):
    payload = dict(ok=True, calendar_only=True, as_of_date="2026-10-16", lookback_trading_days=10,
                   latest_trading_day="2026-10-16", next_trading_day="2026-10-19",
                   trading_days=["2026-10-15", "2026-10-16"], replay_start_date="2026-10-15",
                   replay_end_date="2026-10-16", available_trading_day_count=2,
                   trading_day_status=dict(ok=True, as_of_date="2026-10-16", latest_completed_trading_day="2026-10-16",
                                           next_trading_day="2026-10-19"))
    changes = {
        "false_ok": (payload, "ok", False), "not_calendar": (payload, "calendar_only", False),
        "empty": (payload, "trading_days", []), "duplicate": (payload, "trading_days", ["2026-10-16"] * 2),
        "reverse": (payload, "trading_days", ["2026-10-16", "2026-10-15"]),
        "future": (payload, "trading_days", ["2026-10-16", "2026-10-19"]),
        "latest": (payload, "latest_trading_day", "2026-10-15"), "next": (payload, "next_trading_day", "2026-10-16"),
        "count": (payload, "available_trading_day_count", True), "bounds": (payload, "replay_start_date", "2026-10-14"),
        "date": (payload, "as_of_date", "2026-1-1"), "lookback": (payload, "lookback_trading_days", True),
        "nested": (payload["trading_day_status"], "latest_completed_trading_day", "2026-10-15"),
    }
    if case in changes:
        target, key, value = changes[case]
        target[key] = value
    if case == "no_future":
        payload["next_trading_day"] = payload["trading_day_status"]["next_trading_day"] = None
    if case == "weekend":
        payload["as_of_date"] = payload["trading_day_status"]["as_of_date"] = "2026-10-17"
    url = "http://127.0.0.1:8001/api/v1/advisory/trading-days/defaults?lookback_trading_days=10"
    if case == "query_as_of":
        url += "&as_of_date=2026-10-15"
    result = _business_semantic(url, payload, "a" * 64)
    assert result["contract_id"] == "advisory_calendar_defaults_only"
    assert result["verdict"] == ("passed" if case in {"valid", "no_future", "weekend"} else "failed")
    if result["verdict"] == "passed":
        assert result["facts"]["market_data_readiness"] == "not_evaluated"


def _returns_payload(state="SETTLED", *, reported="2026-10-13T08:00:00+00:00", cutoff="2026-10-13"):
    settled, marked = state == "SETTLED", state == "EXECUTED"
    row = dict(program_id="advp_test", episode_id="ep_test", status="ACTIVE" if marked else "EXITED",
               performance_state=state, performance_reason_code=None if settled or marked else "EXIT_NOT_FINALIZED",
               effective_entry_date="2026-10-12", effective_exit_date="2026-10-13" if settled else "2026-10-14",
               entry_price=10, exit_price=11 if settled else None, exit_reason="TAKE_PROFIT",
               metric_as_of_trade_date=cutoff, realized_gross_return_bps=100 if settled else None,
               unrealized_gross_return_bps=200 if marked else None, realized_net_return_bps=None, cost_drag_bps=None,
               realized_inclusion_status="INCLUDED" if settled else "EXCLUDED", win_rate_inclusion_status="INCLUDED" if settled else "EXCLUDED")
    if marked:
        row["evidence_json"] = {"open_mark_to_market": dict(trade_date=cutoff, mark_price=10.2)}
    def dist(value):
        return dict(sample_count=int(value is not None), win_count=int(value is not None), loss_count=0, flat_count=0,
                    win_rate=1.0 if value is not None else None, avg_return_bps=value, median_return_bps=value)
    metrics = dict(schema_version="advisory_program_metrics_v2", metric_basis="SETTLED_GROSS_REFERENCE_EPISODES",
                   execution_evidence_level="REFERENCE_HYPOTHETICAL", metric_as_of_trade_date=cutoff, reported_at=reported, entered_episode_count=1, active_count=int(marked),
                   take_profit_count=int(settled), stop_loss_count=0, metric_evaluable_count=int(settled),
                   win_rate=1.0 if settled else None, avg_return_bps=100 if settled else None, median_return_bps=100 if settled else None,
                   open_mark_count=int(marked), missing_open_mark_count=0, cost_contract=None, metric_mark_trade_date=cutoff if marked else None,
                   metric_status="READY" if settled else "UNREALIZED_ONLY" if marked else "WAITING_MARKET_DATA",
                   settled=dict(gross=dist(100 if settled else None), net={**dist(None), "reason_code": "COST_UNSPECIFIED"}),
                   unrealized=dict(gross=dist(200 if marked else None), basis="CLOSE_MARK_NOT_REALIZED",
                                   liquidation_net={**dist(None), "reason_code": "COST_UNSPECIFIED"}),
                   coverage=dict(total_count=1, due_count=int(settled), settled_count=int(settled),
                                 settled_coverage=1.0 if settled else None, state_counts={state: 1}, reason_counts={} if settled or marked else {"EXIT_NOT_FINALIZED": 1},
                                 immature_exit_count=int(not settled and not marked)))
    if state == "EMPTY":
        metrics.update(entered_episode_count=0, metric_status="NO_EPISODES")
        metrics["coverage"].update(total_count=0, state_counts={}, reason_counts={}, immature_exit_count=0)
    return dict(ok=True, returns=[] if state == "EMPTY" else [row], metrics=metrics)


@pytest.mark.parametrize("state,reported,cutoff", [
    *((state, "2026-10-13T08:00:00+00:00", "2026-10-13") for state in ["SETTLED", "PLANNED", "EXECUTED", "UNKNOWN", "DEFERRED", "EMPTY"]),
    ("PLANNED", "2026-10-13T06:59:59+00:00", "2026-10-12"), ("SETTLED", "2026-10-13T07:00:00+00:00", "2026-10-13"),
])
def test_advisory_returns_semantics_accept_honest_states(state, reported, cutoff):
    result = _business_semantic("http://localhost/api/v1/advisory/programs/advp_test/returns", _returns_payload(state, reported=reported, cutoff=cutoff), "a" * 64)
    assert result["contract_id"] == "advisory_returns_metrics_v2" and result["verdict"] == "passed"


@pytest.mark.parametrize("section,key,value", [
    ("metrics", "schema_version", "advisory_program_metrics_v1"),
    ("metrics", "metric_as_of_trade_date", "2026-10-14"), ("metrics", "metric_evaluable_count", 2),
    ("metrics", "take_profit_count", 2), ("metrics", "reported_at", "2026-10-13T10:00:00"),
    ("row", "effective_exit_date", "2026-10-14"), ("row", "status", "ACTIVE"),
    ("row", "program_id", "other"), ("row", "realized_gross_return_bps", float("nan")),
    ("row", "realized_gross_return_bps", 10 ** 1000), ("metrics", "metric_evaluable_count", True),
    ("metrics", "cost_contract", []), ("metrics", "settled", {}),
    ("metrics", "metric_mark_trade_date", "2026-10-14"),
])
def test_advisory_returns_semantics_reject_false_settlement(section, key, value):
    payload = _returns_payload()
    (payload["metrics"] if section == "metrics" else payload["returns"][0])[key] = value
    assert _business_semantic("http://localhost/api/v1/advisory/programs/advp_test/returns", payload, "a" * 64)["verdict"] == "failed"


@pytest.mark.parametrize("broken", [None, "future_mark", "mixed_denominator", "unknown_cost", "duplicate", "no_reason"])
def test_advisory_returns_semantics_mixed_snapshot(broken):
    payload = _returns_payload()
    active, planned = _returns_payload("EXECUTED")["returns"][0], _returns_payload("PLANNED")["returns"][0]
    active["episode_id"], planned["episode_id"] = "active", "planned"
    payload["returns"] += [active, planned]
    metrics = payload["metrics"]
    metrics.update(entered_episode_count=3, active_count=1, open_mark_count=1, metric_mark_trade_date="2026-10-13")
    metrics["unrealized"] = _returns_payload("EXECUTED")["metrics"]["unrealized"]
    metrics["coverage"].update(total_count=3, immature_exit_count=1, state_counts=dict(SETTLED=1, EXECUTED=1, PLANNED=1), reason_counts={"EXIT_NOT_FINALIZED": 1})
    mutations = dict(future_mark=(active["evidence_json"]["open_mark_to_market"], "trade_date", "2026-10-14"),
                     mixed_denominator=(metrics, "metric_evaluable_count", 3),
                     unknown_cost=(metrics["settled"], "net", dict(metrics["settled"]["gross"])),
                     duplicate=(active, "episode_id", "ep_test"), no_reason=(planned, "performance_reason_code", None))
    if broken:
        target, key, value = mutations[broken]
        target[key] = value
    result = _business_semantic("http://localhost/api/v1/advisory/programs/advp_test/returns", payload, "a" * 64)
    assert result["verdict"] == ("passed" if broken is None else "failed")


def _sector_entry_payload():
    receipt = dict(program_id="advp_test", list_version_id="list-test", binding_version_id="binding-test",
                   review_run_id="review-test", selection_run_id="selection-test", decision_date="2026-08-27",
                   target_date="2026-08-28", candidate_scope="ORIGINAL_PUBLISHED_TOP20", candidate_count=0,
                   original_list_item_count=0, candidate_roster_sha256=hashlib.sha256(b"[]").hexdigest(),
                   source_review_policy_sha256=None, unmodeled_items=[], native_receipt_created=False,
                   source_evidence="CURRENT_DB_ORIGINAL_PUBLISHED_LIST_NOT_ORIGINAL_DATA_CAPTURE",
                   package_qualification_rechecked=False, database_written=False, outcomes_read=False, new_selection_runs=0)
    payload = dict(schema_version="economic_sector_daily_service_v1", model_family="M1_SECTOR_PRICE_VALUE_V1",
                   program_id="advp_test", requested_target_date="2026-08-28", requested_list_version_id="list-test",
                   decision_date="2026-08-27", target_date="2026-08-28", status="NO_CANDIDATES", candidate_receipt=receipt,
                   candidates=[], unmodeled_items=[], decision_use="NAVIGATION_ONLY", deployable=False,
                   economic_effectiveness="NOT_CONFIRMED", fit_count=0, database_written=False, outcomes_read=False,
                   package_qualification_rechecked=False, source_review_policy_sha256=None,
                   **{key: "a" * 64 for key in ("model_sha256", "bundle_sha256", "config_sha256",
                                               "model_parent_policy_identity", "model_value_policy_identity")})
    return payload


def _sector_entry_semantic(payload, query="target_trade_date=2026-08-28&list_version_id=list-test"):
    payload = dict(payload)
    payload["projection_sha256"] = workflow._runtime_identity_proof_digest(payload)
    return _business_semantic("http://127.0.0.1:8001/api/v1/advisory/programs/advp_test/sector-entry-price?" + query,
                              dict(ok=True, **payload), "e" * 64)


def test_sector_entry_semantic_proves_real_empty_roster_not_empty_response():
    result = _sector_entry_semantic(_sector_entry_payload())
    assert result["contract_id"] == "advisory_sector_entry_original_list"
    assert result["verdict"] == "passed"
    assert result["facts"]["candidate_count"] == 0
    assert result["facts"]["status"] == "NO_CANDIDATES"
    assert _sector_entry_semantic({})["verdict"] == "failed"


@pytest.mark.parametrize("area,key,value", [
    ("", "status", "NOT_CONFIGURED"), ("", "database_written", True), ("", "fit_count", False),
    ("", "program_id", "foreign"), ("", "target_date", "2026-08-29"), ("", "model_sha256", "missing"),
    ("candidate_receipt", "list_version_id", "foreign"), ("candidate_receipt", "candidate_count", 1),
    ("candidate_receipt", "original_list_item_count", 1), ("candidate_receipt", "native_receipt_created", True),
    ("candidate_receipt", "candidate_roster_sha256", "b" * 64), ("candidate_receipt", "new_selection_runs", False),
    ("candidate_receipt", "source_evidence", "SYNTHETIC_TEST_ROSTER"),
])
def test_sector_entry_semantic_rejects_unbound_or_mutating_readback(area, key, value):
    payload = _sector_entry_payload()
    (payload[area] if area else payload)[key] = value
    assert _sector_entry_semantic(payload)["verdict"] == "failed"


@pytest.mark.parametrize("query", ["", "target_trade_date=2026-08-28", "target_trade_date=2026-08-28&list_version_id=",
                                  "target_trade_date=2026-08-28&list_version_id=list-test&list_version_id=list-test"])
def test_sector_entry_semantic_requires_explicit_unambiguous_subject(query):
    assert _sector_entry_semantic(_sector_entry_payload(), query)["verdict"] == "failed"


@pytest.mark.parametrize("name", ["comparison", "memory", "full_evaluation"])
def test_offline_factor_research_keeps_online_and_unknown_sources_fail_closed(name):
    test_name = "assistance" if name == "memory" else name
    files = [f"backend/services/factor_research/{name}.py", f"backend/tests/factor_research/test_{test_name}.py",
             "docs/analysis/factor-comparison.md", "tests/aistock_validation/bugs/20261015_BUG-1914-issue.json"]
    offline = workflow._classify_runtime_impact(files)
    assert (offline["runtime_impact"], offline["target_ids"]) == ("none", [])
    for online in ("backend/routers/factor_metrics.py", "backend/services/factor_research/not_registered.py"):
        mixed = workflow._classify_runtime_impact([*files, online])
        assert (mixed["runtime_impact"], mixed["target_ids"]) == ("backend", ["backend-main"])
        contract = workflow.build_runtime_contract(record={}, changed_files=[*files, online])
        assert contract["inferred_runtime_files"] == [online] and contract["pre_pr_ready"] is False
        assert f"runtime_source: `{online}`" in workflow.render_task_card_markdown({"runtime_contract": contract})
        original = {key: value for key, value in contract.items() if key != "inferred_runtime_files"}
        assert workflow._runtime_contract_digest(contract) == workflow._runtime_contract_digest(original)


def test_sector_entry_semantic_preserves_nonempty_calculation_and_rejects_tampered_hash():
    payload = _sector_entry_payload()
    payload.update(status="COMPUTED", candidates=[{"instrument": "000001.SZ"}])
    payload["candidate_receipt"].update(candidate_count=1, original_list_item_count=1, candidate_roster_sha256="b" * 64)
    assert _sector_entry_semantic(payload)["verdict"] == "passed"
    payload.update(ok=True, projection_sha256="c" * 64)
    url = "http://127.0.0.1:8001/api/v1/advisory/programs/advp_test/sector-entry-price?target_trade_date=2026-08-28&list_version_id=list-test"
    assert _business_semantic(url, payload, "e" * 64)["verdict"] == "failed"


@pytest.mark.parametrize("name", ["comparison", "memory", "full_evaluation", "member"])
def test_factor_research_provisional_backend_contract_reconciles_to_offline(name):
    result = workflow.build_runtime_contract(record={"runtime_contract": {
        "schema_version": workflow.RUNTIME_CONTRACT_SCHEMA, "runtime_impact": "backend",
        "target_ids": ["backend-main"], "provisional": True, "inference_basis": "planned_scope",
    }}, changed_files=["backend/services/hmm_risk/risk_l2_member_return.py" if name == "member" else f"backend/services/factor_research/{name}.py"])
    assert result["runtime_impact"] == "none" and result["target_ids"] == []
    assert (result["pre_pr_ready"] is True, result["backend_restart_required"] is False, result["inferred_runtime_files"]) == (True, True, [])


def test_runtime_task_card_bounds_source_output_without_losing_attribution():
    contract = workflow.build_runtime_contract(record={}, changed_files=[f"backend/services/new_{i:02}.py" for i in range(12)])
    text = workflow.render_task_card_markdown({"runtime_contract": contract})
    assert len(contract["inferred_runtime_files"]) == 12 and text.count("- runtime_source:") == 10
    assert "runtime_source_count: `12`" in text and "new_11.py" not in text


@pytest.mark.parametrize("case", ["valid", "empty", "wrong_program", "paused", "promoted", "fit", "count",
                                 "late", "naive", "duplicate", "malformed", "recent_failure", "old_failure"])
def test_advisory_lstm_shadow_capture_semantic_contract(case):
    day = {"decision_date": "2026-10-27", "target_date": "2026-10-28", "observed_at": "2026-10-27T22:00:00+08:00",
           "prediction_sha256": "a" * 64, "evaluation": {"status": "IMMATURE_OR_PENDING"}}
    payload = {"ok": True, "program_id": "advp_test", "status": "SHADOW_ONLY", "production_ranking_replaced": False,
               "independent_economic_confirmation": False, "captured_days": 1, "complete_days": 0, "days": [day],
               "release": {"schema": "lstm_spo_shadow_v1", "program_id": "advp_test", "mode": "SHADOW_ONLY",
                           "physical_fit_count": 0, "sha256": "b" * 64, "model_sha256": "c" * 64}}
    payload.update({
        "empty": {"days": [], "captured_days": 0},
        "wrong_program": {"program_id": "another"},
        "paused": {"status": "PAUSED"},
        "promoted": {"production_ranking_replaced": True},
        "count": {"complete_days": 1},
        "duplicate": {"days": [day, day], "captured_days": 2},
        "malformed": {"days": [None]},
    }.get(case, {}))
    if case == "fit":
        payload["release"]["physical_fit_count"] = 1
    elif case == "late":
        day["observed_at"] = "2026-10-28T09:30:00+08:00"
    elif case == "naive":
        day["observed_at"] = "2026-10-27T22:00:00"
    elif case.endswith("failure"):
        payload["last_failure"] = {"observed_at": "2026-10-27T23:00:00+08:00" if case == "recent_failure" else "2026-10-27T21:00:00+08:00"}
    semantic = _business_semantic("http://127.0.0.1:8001/api/v1/advisory/programs/advp_test/reranking-shadow", payload, "e" * 64)
    assert semantic["contract_id"] == "advisory_lstm_shadow_capture"
    assert semantic["verdict"] == ("passed" if case in {"valid", "old_failure"} else "failed")


@pytest.mark.parametrize("patch,row,query,passed", [
    ({}, {}, "", True), ({}, {}, "target_date=2026-11-09&snapshot_id=" + "a" * 64, True),
    ({"status": "NO_CURRENT_LIST", "list_version_id": None, "summary": None, "items": [], "total_count": 0}, {}, "", True),
    *[({key: value}, {}, "", False) for key, value in {"program_id": "other", "target_date": "2026-11-9",
        "snapshot_id": "missing", "binding_version_id": None, "limit": True, "total_count": 3,
        "schema_version": "wrong", "status": "FAILED"}.items()],
    ({"status": "NO_CURRENT_LIST"}, {}, "", False), (None, {}, "", False),
    *[({}, {key: "other"}, "", False) for key in ("program_id", "list_version_id", "binding_version_id", "symbol")],
    ({}, {"symbol": "000002.SZ"}, "", False),
    *[({}, {}, query, False) for query in ("target_date=2026-11-10", "snapshot_id=" + "b" * 64,
        "offset=20", "target_date=2026-11-09&target_date=2026-11-09")]])
def test_advisory_workbench_daily_semantic_contract(patch, row, query, passed):
    payload = {"schema_version": "advisory_workbench_v1", "program_id": "advp_test",
        "target_date": "2026-11-09", "snapshot_id": "a" * 64, "status": "PUBLISHED",
        "list_version_id": "list-test", "binding_version_id": "binding-test", "summary": {},
        "limit": 20, "offset": 0, "total_count": 2}
    identity = {key: payload[key] for key in ("program_id", "list_version_id", "binding_version_id")}
    payload["items"] = [dict(identity, symbol=symbol) for symbol in ("000001.SZ", "000002.SZ")]
    payload["items"][0].update(row)
    payload = dict(payload, **patch) if patch is not None else None
    semantic = _business_semantic("http://localhost/api/v1/advisory/workbench/programs/advp_test/daily?" + query, payload, "e" * 64)
    assert semantic["contract_id"] == "advisory_workbench_daily_snapshot"
    assert semantic["verdict"] == ("passed" if passed else "failed")
    if passed:
        assert semantic["facts"]["economic_acceptance"] == "not_evaluated"
        assert semantic["facts"]["default_explicit_roundtrip"] == "requires_separate_readback"


@pytest.mark.parametrize("configured,override,reason", [
    (False, {}, None), (True, {}, None),
    (False, {"ok": False}, "ok=true"),
    (False, {"errors": ["readback failed"]}, "without errors"),
    (False, {"schema_version": "wrong"}, "schema_version"),
    (False, {"program_id": "advp_other"}, "does not match"),
    (False, {"configured": "false"}, "configured must be boolean"),
    (False, {"status": "CONFIGURED"}, "must be NOT_CONFIGURED"),
    (False, {"database_written": True}, "database_written=false"),
    (False, {"configured": True, "status": "CONFIGURED", "binding_activated": True}, "binding_activated=false"),
])
def test_entry_price_status_semantic_contract(configured, override, reason):
    """Shared setup retains both positive and every original negative oracle."""
    payload = dict(ok=True, schema_version="advisory_entry_price_status_v1", configured=configured,
        program_id="advp_test", status="QUALITY_REVIEW_REQUIRED" if configured else "NOT_CONFIGURED",
        database_written=False, **({"binding_activated": False} if configured else {})) | override
    semantic = _business_semantic("http://127.0.0.1:8001/api/v1/advisory/programs/advp_test/entry-price/status", payload, "e" * 64)
    assert semantic["contract_id"] == "advisory_entry_price_status"
    assert semantic["verdict"] == ("passed" if reason is None else "failed")
    if reason is None:
        assert semantic["facts"] == {key: payload[key] for key in ("program_id", "configured", "status", "database_written")}
    else:
        assert reason in semantic["reason"]


def _rotation_l2_overview_payload(run_id: str = "a" * 64) -> dict[str, Any]:
    return {
        "status": "ok",
        "data": {
            "run_id": run_id,
            "model_hash": "b" * 64,
            "trade_date": "2026-09-26",
            "as_of_date": "2026-09-25",
            "sector_count": 131,
            "available_count": 119,
            "canonical_row_sha256": "c" * 64,
        },
    }


_ROTATION_RUN_QUERY = "run_id=" + "a" * 64


@pytest.mark.parametrize("query,envelope,fields,reason", [
    (_ROTATION_RUN_QUERY, {}, {}, None),
    (_ROTATION_RUN_QUERY, {"status": "failed"}, {}, "status=ok"),
    (_ROTATION_RUN_QUERY, {"ok": False}, {}, "status=ok"),
    (_ROTATION_RUN_QUERY, {"errors": ["readback failed"]}, {}, "status=ok"),
    ("", {}, {}, "exactly one non-empty run_id"),
    (_ROTATION_RUN_QUERY + "&" + _ROTATION_RUN_QUERY, {}, {}, "exactly one non-empty run_id"),
    ("run_id=" + "A" * 64, {}, {"run_id": "A" * 64}, "lowercase SHA-256"),
    (_ROTATION_RUN_QUERY, {}, {"run_id": "e" * 64}, "does not match"),
    (_ROTATION_RUN_QUERY, {}, {"sector_count": 130}, "complete 131-sector catalog"),
    (_ROTATION_RUN_QUERY, {}, {"sector_count": True}, "complete 131-sector catalog"),
    (_ROTATION_RUN_QUERY, {}, {"available_count": 132}, "outside the sector catalog"),
    (_ROTATION_RUN_QUERY, {}, {"canonical_row_sha256": None}, "lowercase SHA-256"),
    (_ROTATION_RUN_QUERY, {}, {"trade_date": "2026-09-31"}, "ISO date"),
    (_ROTATION_RUN_QUERY, {}, {"trade_date": "2026-9-26"}, "ISO date"),
    (_ROTATION_RUN_QUERY, {}, {"as_of_date": "2026-09-26"}, "must precede"),
])
def test_rotation_l2_overview_semantic_contract(query, envelope, fields, reason):
    """One setup retains the full-run mapping and every original rejection."""
    payload = _rotation_l2_overview_payload()
    payload.update(envelope)
    payload["data"].update(fields)
    semantic = _business_semantic(f"http://127.0.0.1:8001/api/v1/hmm-risk/rotation-l2/overview?{query}", payload, "d" * 64)
    assert semantic["contract_id"] == "hmm_rotation_l2_overview"
    assert semantic["verdict"] == ("passed" if reason is None else "failed")
    if reason is None:
        assert semantic["facts"] == payload["data"]
    else:
        assert reason in semantic["reason"]


def _extension_probe():
    policy = dict(schema_version="hmm_coefficient_extension_policy_v1", enabled=True, snapshot_id="snapshot-1",
                  model_sha256="a" * 64, config_sha256="b" * 64, coefficient_start="2026-06-01", signal_presets=["balanced"])
    identity = dict(generation="generation-1", release_id="release-1", dataset_manifest_sha256="c" * 64,
                    dataset_manifest_file_sha256="d" * 64, active_profile_sha256="e" * 64)
    origin = dict(train_start="2023-02-13", train_end="2026-02-13", validation_start="2026-02-24",
                  validation_end="2026-05-19", history_start="2023-01-26", origin_authority="snapshot_metrics_original_precompute_origin_v1")
    plan = dict(config_id="config-1", snapshot_id="snapshot-1", signal_preset="balanced", model_sha256="a" * 64,
                source_mode="qe_frozen_file", generation_mode="frozen_window_extension_v1", policy=dict(policy),
                test_start="2026-06-01", backtest_end="2026-08-31", windows=[["2026-06-01", "2026-08-31"]],
                generator_sha256="f" * 64, extension_reader_sha256="0" * 64,
                model_inference_origin=origin, dataset_identity=identity, preset_coeffs={"bull": 1.1})
    # Golden canonical writer key, including the frozen reader digest. Do not
    # derive it from the validator: a matching omission would hide this bug.
    plan["extension_key"] = "83e6e761ff52860f7e066fc080414c16665d8a4188ae9631b771886e95d32ffd"
    filename = f"coefficients_balanced_2026-06-01_2026-08-31__auto_{plan['extension_key'][:16]}__{'9' * 16}.json"
    window = dict(role="automatic_frozen_model_extension", preset="balanced", test_start="2026-06-01", backtest_end="2026-08-31",
                  strict_no_leakage=True, snapshot_id="snapshot-1", config_id="config-1", model_sha256="a" * 64,
                  dataset_generation="generation-1", release_id="release-1", dataset_manifest_identity="c" * 64,
                  dataset_manifest_file_sha256="d" * 64, active_profile_sha256="e" * 64, coefficient_filename=filename,
                  coefficient_sha256="9" * 64, coefficient_bytes=123, extension_key=plan["extension_key"],
                  generator_sha256="f" * 64, extension_reader_sha256="0" * 64)
    result = dict(status="REGISTERED", training_performed=False, output_path="F:/models/" + filename, artifact_sha256="9" * 64,
                  windows=[window], dataset_identity=dict(identity), extension_key=plan["extension_key"], model_sha256="a" * 64, generator_sha256="f" * 64)
    job = dict(job_id="job-1", config_id="config-1", snapshot_id="snapshot-1", signal_preset="balanced",
               generation_mode="frozen_window_extension_v1", status="COMPLETED", result_status="REGISTERED", plan_json=plan,
               result_json=result, output_path=result["output_path"], artifact_sha256="9" * 64, completed_at="2026-10-18T00:00:00+08:00")
    for obj in (job, plan):
        obj.update(as_of_trade_date="2026-08-31", effective_trade_date="2026-08-31", input_data_max_dates={"frozen_release": "2026-08-31"})
    return dict(config_id="config-1", policy=policy, jobs=[job])


@pytest.mark.parametrize("field,value", [
    ("valid", None), ("pinned", None), ("history", None), ("payload", None), ("payload", {}), ("config_id", "other"), ("policy", None), ("policy.enabled", False),
    ("policy.model_sha256", "bad"), ("policy.signal_presets", ["balanced", "balanced"]), ("policy.coefficient_start", "2026-02-30"),
    ("jobs", []), ("jobs", [None]), ("duplicate", None), ("ambiguous", None), ("query", "?job_id=missing"), ("query", "?job_id=&job_id=job-1"),
    *(("jobs.0." + k, v) for k, v in (("status", "PENDING"), ("status", "RUNNING"), ("status", "FAILED"),
        ("error_message", "failed"), ("plan_json", None), ("result_json", None), ("config_id", "other"), ("snapshot_id", "other"),
        ("result_status", "GENERATED"), ("completed_at", "2026-10-18T00:00:00"), ("artifact_sha256", "8" * 64),
        ("as_of_trade_date", "2026-08-30"), ("input_data_max_dates", {"database_daily": "2026-08-31"}),
        ("completed_at", "2026-08-30T00:00:00+08:00"), ("completed_at", "2099-01-01T00:00:00+08:00"))),
    *(("jobs.0.plan_json." + k, v) for k, v in (("model_inference_origin", None), ("model_inference_origin.validation_end", "2026-06-01"),
        ("model_inference_origin.origin_authority", "mutable_config"), ("model_sha256", "8" * 64), ("source_mode", "database_daily"),
        ("extension_key", "8" * 64), ("windows", []), ("dataset_identity.active_profile_sha256", "bad"),
        ("extension_reader_sha256", None), ("extension_reader_sha256", "bad"), ("extension_reader_sha256", "8" * 64))),
    *(("jobs.0.result_json." + k, v) for k, v in (("training_performed", True), ("status", "FAILED"), ("windows", []),
        ("windows.0.strict_no_leakage", False), ("windows.0.test_start", "2024-07-01"), ("windows.0.snapshot_id", "other"),
        ("windows.0.coefficient_bytes", True), ("windows.0.coefficient_filename", "other.json"), ("output_path", "F:/other.json"),
        ("windows.0.extension_reader_sha256", None), ("windows.0.extension_reader_sha256", "8" * 64))),
])
def test_coefficient_extension_semantic_contract(field, value):
    payload, query = _extension_probe(), ""
    if field in {"duplicate", "ambiguous", "history"}:
        row = json.loads(json.dumps(payload["jobs"][0]))
        if field != "duplicate":
            row["job_id"] = "job-2"
        if field == "history":
            row["generation_mode"], row["status"] = "daily_asof_prediction_v1", "RUNNING"
        payload["jobs"].append(row)
    elif field == "pinned":
        payload["jobs"].append({**payload["jobs"][0], "job_id": "job-2"})
        query = "?job_id=job-1"
    elif field == "query":
        query = value
    elif field == "payload":
        payload = value
    elif field != "valid":
        obj, *parts = payload, *field.split(".")
        for part in parts[:-1]:
            obj = obj[int(part)] if isinstance(obj, list) else obj[part]
        obj[parts[-1]] = value
    semantic = _business_semantic("http://127.0.0.1:8001/api/v1/hmm-training/configs/config-1/coefficient-extension" + query, payload, "f" * 64)
    assert semantic["contract_id"] == "hmm_frozen_coefficient_extension"
    assert semantic["verdict"] == ("passed" if field in {"valid", "pinned", "history"} else "failed")
    if semantic["verdict"] == "passed":
        assert semantic["facts"]["acceptance_scope"] == "one_registered_frozen_extension"
        assert semantic["facts"]["artifact_bytes_verified"] is False


def _daily_job_probe():
    identity = dict(schema_version="hmm_database_daily_input_v1", source_mode="database_daily",
                    as_of_trade_date="2026-10-12", effective_trade_date="2026-10-13",
                    read_cutoff_at="2026-10-13T00:00:00+08:00", input_sha256="a" * 64)
    identity.update(completion_authority="market.dataset_date_refresh_audit", knowledge_mode="forward_current_read_snapshot",
                    historical_as_known_verified=False, completion_statuses={name: dict(dataset=name, trade_date="2026-10-12",
                    status="success", row_count=1, refreshed_at="2026-10-12T23:00:00+08:00")
                    for name in ("sector_data", "sw_daily", "index_daily")})
    common = dict(snapshot_id="snapshot-1", config_id="config-1", signal_preset="balanced",
                  as_of_trade_date="2026-10-12", effective_trade_date="2026-10-13", generation_mode="daily_asof_prediction_v1")
    plan = dict(common, source_mode="database_daily", model_sha256="b" * 64, parameter_sha256="c" * 64,
                generator_sha256="d" * 64, input_identity=identity, generation_available=True)
    # Golden writer fingerprint: canonical UTF-8 JSON with terminal newline.
    plan["daily_key"] = "785ade97f7209b945737f6f46d487001c195073a5917b544fad56e3d80e3ff9c"
    plan["output_path"] = f"F:/models/coefficients_balanced_2026-10-13_2026-10-13__daily_{plan['daily_key']}.json"
    plan["input_data_max_dates"] = dict.fromkeys(("sector_data", "sw_daily", "index_daily_000300"), "2026-10-12")
    common.update(output_path=plan["output_path"], input_data_max_dates=plan["input_data_max_dates"])
    result = dict(common, source_mode="database_daily", input_identity=dict(identity), status="GENERATED",
                  registration_status="REGISTERED_READBACK", artifact_sha256="e" * 64, coefficient_bytes=100,
                  date_count=1, sector_count=131, requires_wsl=False)
    row = dict(common, job_id="job-1", status="COMPLETED", result_status="GENERATED", plan_json=plan,
               result_json=result, artifact_sha256="e" * 64, completed_at="2026-10-13T01:00:00+08:00")
    query = dict(config_id="config-1", signal_preset="balanced", as_of_trade_date="2026-10-12", effective_trade_date="2026-10-13",
                 daily_key=plan["daily_key"], model_sha256="b" * 64, job_id="job-1", input_sha256="a" * 64, artifact_sha256="e" * 64)
    return row, query


@pytest.mark.parametrize("target,value", [("valid", None), ("exists", None), ("empty", None), ("duplicate", None),
    ("query.job_id", ""), ("query.job_id", ["job-1", "job-1"]), ("duplicate_asset", None), ("status", "RUNNING"), ("status", "FAILED"),
    ("query.job_id", "other"), ("snapshot_id", "other"), ("signal_preset", "other"), ("plan_json.source_mode", "qe_frozen_file"),
    ("plan_json.as_of_trade_date", "2026-10-13"), ("plan_json.effective_trade_date", "2026-10-12"),
    ("plan_json.daily_key", "f" * 64), ("plan_json.model_sha256", "f" * 64), ("plan_json.input_identity.input_sha256", "f" * 64),
    ("artifact_sha256", "f" * 64), ("result_json.registration_status", "PUBLISHED"),
    ("result_json.input_identity.input_sha256", "f" * 64), ("result_json.coefficient_bytes", True), ("error_message", "failed"),
    ("plan_json.input_identity.read_cutoff_at", "2026-10-14T00:00:00+08:00"), ("query.model_sha256", "b" * 12),
    ("plan_json.parameter_sha256", "f" * 64), ("plan_json.generator_sha256", "f" * 64), ("result_json.status", []),
    ("plan_json", None), ("query.as_of_trade_date", "2026-10-32"), ("plan_json.input_identity.read_cutoff_at", "2026-10-13T00:00:00"),
    ("result_json.date_count", 2), ("input_data_max_dates", {}), ("plan_json.input_identity.schema_version", "wrong"),
    ("plan_json.generation_available", False), ("result_json.output_path", "F:/other.json"),
    ("result_json.generation_mode", "file_extension"), ("result_json.requires_wsl", True),
    ("plan_json.input_identity.completion_statuses", {}), ("plan_json.input_identity.historical_as_known_verified", True),
    ("completed_at", "2099-10-13T01:00:00+08:00")])
def test_daily_coefficient_jobs_semantics(target, value):
    row, query = _daily_job_probe()
    if target == "exists":
        row["result_status"] = row["result_json"]["status"] = "EXISTS"
    elif target not in {"valid", "empty", "duplicate", "duplicate_asset"}:
        parts = target.split(".")
        obj = {**row, "query": query} if parts[0] == "query" else row
        for part in parts[:-1]:
            obj = obj[part]
        obj[parts[-1]] = value
    payload = [] if target == "empty" else [row, row] if target == "duplicate" else [row]
    if target == "duplicate_asset":
        payload.append({**row, "job_id": "job-2"})
    semantic = _business_semantic("http://127.0.0.1:8001/api/v1/hmm-training/snapshots/snapshot-1/daily-coefficients/jobs?"
                                 + urllib.parse.urlencode(query, doseq=True), payload, "f" * 64)
    assert (semantic["contract_id"], semantic["verdict"]) == ("hmm_database_daily_coefficient_jobs", "passed" if target in {"valid", "exists"} else "failed")


@pytest.mark.parametrize("kind,case,expected", [
    *((kind, "valid", "passed") for kind in ("worker", "risk", "records")), ("health", "valid", "failed"),
    *(("worker", case, "failed") for case in ("empty", "no_query", "stale", "future", "wrong_owner", "duplicate", "pid_bool")),
    *(("risk", case, "failed") for case in ("no_query", "wrong_run", "unvalidated", "tail", "counts")),
    *(("records", case, "failed") for case in ("empty", "duplicate", "no_query")),
    *(("records", (field, "other"), "failed") for field in (
        "experiment_id", "source_task_id", "research_domain", "pipeline_type", "record_version")),
    *(("records", (field, value), "failed") for field, width in (
        ("record_key_sha256", 64), ("hmm_config_sig", 12), ("non_hmm_config_sig", 12))
      for value in (None, False, 123, "", "a" * (width - 1), "a" * (width + 1), "g" * width, "A" * width,
                    "a" * (12 if width == 64 else 64))),
])
def test_hmm_readonly_semantics_bind_real_evidence(kind, case, expected):
    now = workflow.datetime.now(workflow.timezone.utc)
    worker = dict(owner_id="worker-a", pid=123, host="node", runtime_status="running", health="healthy",
                  started_at="2026-01-01T00:00:00+00:00", last_poll_at=now.isoformat(), healthy_max_poll_age_seconds=120)
    risk = dict(run_id="a" * 64, model_hash="b" * 64, input_hash="c" * 64, acceptance_hash="d" * 64,
                compact_summary={"row_hash": "e" * 64}, day_summary=dict(sector_count=131, available_count=120,
                unavailable_count=11, warning_count=10, unknown_warning_count=0), dates=["2026-10-06"],
                trade_date="2026-10-06", as_of_date="2026-10-05", tail_accessed=False, research_surface_status="AVAILABLE_EXPERIMENTAL")
    record = dict(experiment_id="exp-a", source_task_id="task-a", pipeline_type="hmm_research", research_domain="hmm",
                  record_version="hmm_backtest_record_v1", record_key_sha256="a" * 64, hmm_config_sig="0123456789ab", non_hmm_config_sig="abcdef012345")
    path = {"worker": "hmm-evolution/workers?owner_id=worker-a", "risk": "hmm-risk/risk-l2/overview?run_id=" + "a" * 64,
            "records": "research-pipeline/experiments/exp-a/backtest-records?research_domain=hmm&source_task_id=task-a",
            "health": "research-pipeline/health"}[kind]
    data = {"worker": {"workers": [worker]}, "risk": risk, "records": [record],
            "health": {"service": "research-pipeline", "status": "ok"}}[kind]
    mutations = {"stale": (worker, "last_poll_at", "2026-01-01T00:00:00+00:00"),
                 "future": (worker, "last_poll_at", "2099-01-01T00:00:00+00:00"),
                 "wrong_owner": (worker, "owner_id", "other"), "pid_bool": (worker, "pid", True),
                 "wrong_run": (risk, "run_id", "f" * 64), "unvalidated": (risk, "research_surface_status", "NOT_AVAILABLE"),
                 "tail": (risk, "tail_accessed", True), "counts": (risk["day_summary"], "available_count", True)}
    mutation = (record, *case) if isinstance(case, tuple) else mutations.get(case)
    if mutation:
        target, key, value = mutation
        target[key] = value
    if case == "empty":
        data = {"workers": []} if kind == "worker" else []
    if case == "no_query":
        path = path.split("?")[0]
    if case == "duplicate":
        (data["workers"] if kind == "worker" else data).append(worker if kind == "worker" else record)
    semantic = _business_semantic("http://127.0.0.1:8001/api/v1/" + path,
                                 {"status": "ok" if kind in {"worker", "risk"} else "success", "data": data}, "f" * 64)
    assert semantic["verdict"] == expected and semantic["contract_id"] is not None
    if kind == "records" and isinstance(case, tuple) and case[1] == "other":
        assert "experiment/source identity" in semantic["reason"]
    if kind == "records" and case == "duplicate":
        assert "duplicate canonical records" in semantic["reason"]
    if kind == "health":
        assert semantic["facts"]["route_ready"] is True and "readiness only" in semantic["reason"]


def _ci_issue_failure(error_signature, excerpt=()):
    return {"diagnostic_status": "complete", "failed_jobs": [
        {"error_signature": error_signature, "key_log_excerpt": list(excerpt)}]}


def test_ci_issue_classification_ignores_successful_runner_and_no_network_metadata() -> None:
    summary = _ci_issue_failure("Nightly failed sessions: validation_center_backend", [
        "runner_preflight: success", "FAILED backend/tests/scripts/test_issue_flow.py::test_validation_select"])
    issue = {
        "title": "[P1][validation_center] Nightly failed: validation_center_backend",
        "body": """## Nightly Statuses

- runner_preflight: `success`
- nightly_l3: `failure`

## LLM Triage Advice

- reason: `schema_quality_smoke_no_network`

## Agent Handoff

Restore the self-hosted runner when infrastructure fails.
""",
    }

    assert workflow._classify_ci_issue(summary, issue) == "real_regression_candidate"


@pytest.mark.parametrize(
    ("title", "error_signature"),
    [
        ("P1 Nightly blocked: self-hosted Windows runner unavailable", "Nightly failed"),
        ("P1 Nightly failed", "no online GitHub Actions runner matches required labels"),
        ("P1 Nightly failed", "runner_preflight=failure"),
    ],
)
def test_ci_issue_classification_keeps_explicit_runner_failures_infrastructure(
    title: str,
    error_signature: str,
) -> None:
    summary = _ci_issue_failure(error_signature)

    assert workflow._classify_ci_issue(summary, {"title": title, "body": ""}) == "infra_blocker"


def test_merge_uses_stable_quality_contract_and_ignores_advisory_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    commands: list[list[str]] = []

    def fake_run(args: list[str], **kwargs: Any) -> dict[str, Any]:
        commands.append(args)
        if args[:3] == ["gh", "pr", "view"]:
            return _result(
                stdout=json.dumps(
                    {
                        "state": "OPEN",
                        "statusCheckRollup": [
                            {"name": "CI verdict", "status": "COMPLETED", "conclusion": "SUCCESS"},
                            {"name": "advisory", "status": "COMPLETED", "conclusion": "FAILURE"},
                        ],
                    }
                )
            )
        if args[:3] == ["gh", "pr", "checks"]:
            return _result(
                stdout=json.dumps(
                    [
                        {"name": name, "state": "SUCCESS", "bucket": "pass", "workflow": "quality"}
                        for name in workflow.MERGE_QUALITY_CHECK_CONTEXTS
                    ]
                    + [{"name": "advisory", "state": "FAILURE", "bucket": "fail", "workflow": "advisory"}]
                )
            )
        if args[:3] == ["gh", "pr", "merge"]:
            return _result()
        raise AssertionError(args)

    monkeypatch.setattr(workflow, "_run_command", fake_run)
    monkeypatch.setattr(
        workflow,
        "_verify_pr_merged",
        lambda pr_url: {"checked": True, "merged": True, "pr": {"mergeCommit": {"oid": "merge123"}}},
    )

    payload = workflow._merge_pr_if_ready("https://github.example/pull/199")

    assert payload["check_summary"]["passed"] == list(workflow.MERGE_QUALITY_CHECK_CONTEXTS)
    assert payload["check_summary"]["failed"] == []
    assert any(args[:3] == ["gh", "pr", "merge"] for args in commands)


def test_required_check_unknown_bucket_fails_closed() -> None:
    summary = workflow._required_pr_check_summary(
        _result(stdout=json.dumps([{"name": "CI verdict", "bucket": "mystery"}]))
    )

    assert summary["failed"] == ["CI verdict"]
    assert summary["passed"] == []


_LOCALSIM_DIR = "backend/services/simulation_execution/localsim/"
_LOCALSIM_ONLINE_FILES = [_LOCALSIM_DIR + name + ".py" for name in
                         ("dual_mode_projection", "research_performance", "native_research", "runtime", "dual_mode_research_v2")]
_REPRESENTATIVE_RUNTIME_ROLES = [
    ('backend/main.py', ['backend-main']),
    ('backend/routers/monthly_dataset_releases.py', ['worker-scheduler']),
    ('backend/services/dataset_release/monthly_repair_inputs.py', ['worker-scheduler']),
    ('backend/services/dataset_release/monthly_postgres_source.py', ['worker-scheduler']),
    ('backend/routers/quantevolver.py', ['backend-main']),
    ('backend/services/dataset_release/index_contract.py', ['worker-scheduler']),
    ('backend/services/hmm_risk/rotation_l1_gbdt.py', []),
    ('backend/services/hmm_risk/observed_industry_authority.py', []),
    ('backend/services/hmm_risk/risk_l2_value_replay.py', []),
    ('backend/services/hmm_risk/risk_l2_member_return_v2.py', ['backend-main']),
    (['backend/services/hmm_risk/risk_l2_member_return.py', 'backend/services/dataset_release/worker.py'], ['worker-scheduler']),
    ('backend/services/hmm_risk/risk_l2_prediction.py', ['backend-main']),
    ('backend/routers/hmm_risk.py', ['backend-main']),
    ('backend/services/hmm_risk/unknown_consumer.py', ['backend-main']),
    ('scripts/aistock_runner_health.py', []),
    (_LOCALSIM_DIR + 'dual_mode_research.py', []),
    *((path, ['backend-main']) for path in _LOCALSIM_ONLINE_FILES),
]


@pytest.mark.parametrize("family", ["value", "industry", "advisory", "localsim", "member"])
def test_exact_offline_roles_cannot_downgrade_mixed_online_scope(family, monkeypatch) -> None:
    source = ("backend/services/hmm_risk/risk_l2_member_return.py" if family == "member" else
              _LOCALSIM_DIR + "dual_mode_research.py" if family == "localsim" else "backend/services/hmm_risk/observed_industry_authority.py")
    fixed5 = [f"backend/services/advisory_model_first/generic_price_5td_{kind}_v2.py" for kind in ("valuation", "revaluation")]
    expected = [source] if family in {"industry", "localsim", "member"} else fixed5
    rule_id = ("offline-hmm-signed-member-return" if family == "member" else "offline-localsim-dual-mode-study" if family == "localsim" else
               "offline-hmm-observed-industry-authority" if family == "industry" else "offline-advisory-fixed5-valuation")
    rule = next(rule for rule in workflow._load_runtime_target_catalog()["source_role_rules"]
                if rule["rule_id"] == rule_id)
    assert set(rule["source_globs"]) == set(expected)
    files = {
        "value": ["backend/services/hmm_risk/risk_l2_value_replay.py", "scripts/hmm_risk/replay_risk_l2_value.py",
                  "backend/tests/hmm_risk/test_risk_l2_value_replay.py"],
        "industry": [source, "scripts/hmm_risk/build_observed_industry_authority.py",
                     "backend/tests/hmm_risk/test_observed_industry_authority.py"],
        "advisory": [*fixed5, "backend/tests/advisory_model_first/test_generic_price_5td_labels_v1.py",
                     "docs/architecture/advisory_generic_price_5td_v1_f2_design_20261006.md",
                     "tests/aistock_validation/bugs/20261009_BUG-1824-advisory-5.json"],
        "localsim": [source, "backend/tests/simulation_execution/test_localsim_dual_mode_comparison.py",
                      "backend/tests/simulation_execution/test_localsim_replay_performance.py"],
        "member": [source, "scripts/hmm_risk/run_risk_l2_member_return.py", "backend/tests/hmm_risk/test_risk_l2_member_return.py"],
    }[family]
    offline = workflow._classify_runtime_impact(files)
    assert (offline["runtime_impact"], offline["runtime_files"], offline["target_ids"], offline["catalog_error"]) == ("none", [], [], None)
    contract = workflow.build_runtime_contract(record={}, changed_files=files)
    assert contract["blocking"] == [] and contract["backend_restart_required"] is False
    online_paths = ([*(path.replace("_v2.py", "_v3.py") for path in fixed5), "backend/routers/advisory_model_first.py"]
                    if family == "advisory" else ["backend/routers/hmm_risk.py", source.replace(".py", "_consumer.py")])
    if family == "localsim":
        online_paths = _LOCALSIM_ONLINE_FILES
    for online in online_paths:
        mixed = workflow._classify_runtime_impact([*files, online])
        assert (mixed["runtime_impact"], mixed["target_ids"], mixed["runtime_files"]) == ("backend", ["backend-main"], [online])
        contract = workflow.build_runtime_contract(record={"runtime_contract": {
            "schema_version": workflow.RUNTIME_CONTRACT_SCHEMA, "runtime_impact": "none"}}, changed_files=[*files, online])
        assert contract["backend_restart_required"] is True
        assert any("cannot downgrade" in reason for reason in contract["blocking"])
    if family == "member":
        refs = set(workflow._git(["grep", "-l", "-F", Path(source).stem, "--", "*.py"]).splitlines())
        # Reviewed research-only consumers added after the original role audit.
        # Keep exact equality: an unreviewed caller must still fail this audit.
        assert refs == {
            *files[1:], Path(__file__).relative_to(workflow.REPO_ROOT).as_posix(),
            "backend/services/hmm_risk/risk_l2_member_nonlinear.py", "backend/services/hmm_risk/risk_l2_margin_information.py",
            "backend/services/hmm_risk/risk_l2_earnings_information.py", "backend/tests/hmm_risk/test_risk_l2_member_within.py",
            "scripts/hmm_risk/run_risk_l2_member_nonlinear.py", "scripts/hmm_risk/run_risk_l2_member_within.py",
            "scripts/hmm_risk/run_risk_l2_margin_information.py", "scripts/hmm_risk/run_risk_l2_earnings_information.py",
        }
    if family in {"localsim", "member"}:
        catalog = workflow._load_runtime_target_catalog()
        catalog["targets"]["backend-main"]["source_globs"].append(source)
        monkeypatch.setattr(workflow, "_load_runtime_target_catalog", lambda _root=None: catalog)
        assert workflow._classify_runtime_impact([source])["runtime_impact"] == "unknown"


@pytest.mark.parametrize("monthly", [True, False, "build_stage.py", "monthly_construction_facts.py", "source_authority.py", "monthly_postgres_source.py", "artifact_ready_build_source.py", "monthly_unified.py", "monthly_supervised_build.py", "candidate_consumer_smoke.py", "consumer-script", "monthly_industry_history.py", "history-with-build", "wsl_resource_guardian.py", "resource_supervisor.py", "monthly_minute_repair.py", "monthly_prev_close_repair.py", "monthly_suspension_repair.py", "component_artifact_manifest.py", "component_manifest_producer.py", "factor_materializer.py", "source_fact_history.py", "artifact_ready_source.py", "candidate_validator.py", "canonical_stock_transformer.py", *(f"legacy:{name}.py" for name in ("component_artifact_manifest", "component_manifest_producer", "factor_materializer", "source_fact_history", "artifact_ready_source", "candidate_validator", "canonical_stock_transformer"))])
def test_release_sources_select_their_own_process_probe(monthly) -> None:
    target = workflow._load_runtime_target_catalog()["targets"]["worker-scheduler"]
    assert set(target["probe_routes"][0]["source_globs"]).isdisjoint(target["probe_routes"][1]["required_source_globs"])
    monthly_sources = [
        "backend/services/dataset_release/artifact_ready_build_source.py",
        "backend/services/dataset_release/build_stage.py",
        "backend/services/dataset_release/candidate_validator.py",
        "backend/services/dataset_release/factor_materializer.py",
        "backend/services/dataset_release/monthly_consumer_layout.py",
        "backend/services/dataset_release/monthly_local_validation.py",
        "backend/services/dataset_release/monthly_worker_nodes.py",
        "backend/services/dataset_release/monthly_worker_runtime.py",
    ]
    if monthly == "consumer-script":
        monthly_sources = ["scripts/dataset_release_candidate_consumer_smoke.py"]
    elif monthly == "history-with-build":
        monthly_sources = ["backend/services/dataset_release/monthly_industry_history.py",
                           "backend/services/dataset_release/build_stage.py"]
    elif isinstance(monthly, str):
        monthly_sources = [f"backend/services/dataset_release/{monthly.removeprefix('legacy:')}"]
        if monthly.startswith("legacy:"):
            monthly_sources.append("scripts/dataset_release_worker.py")

    selected, error = workflow._select_runtime_probe_route(
        target, runtime_files=monthly_sources if monthly else ["scripts/dataset_release_worker.py"],
    )

    assert error is None
    if monthly and not str(monthly).startswith("legacy:"):
        assert selected["probe_route_id"] == "monthly_release_worker_process"
        assert selected["probe_mode"] == workflow._MONTHLY_RELEASE_WORKER_PROCESS_MODE
        assert selected["probes"] == workflow._MONTHLY_RELEASE_WORKER_PROCESS_REFS
        assert selected["probe_origins"] == ["http://127.0.0.1:8001", "http://localhost:8001"]
    else:
        assert selected["probe_route_id"] == "dataset_release_worker_heartbeat"
        assert selected["probe_mode"] == workflow._DATASET_RELEASE_WORKER_HEARTBEAT_MODE


@pytest.mark.parametrize("other", ["scripts/dataset_release_worker.py", "backend/services/dataset_release/unknown.py"])
def test_monthly_build_probe_does_not_accept_legacy_or_unknown_mixed_sources(other) -> None:
    target = workflow._load_runtime_target_catalog()["targets"]["worker-scheduler"]
    _, error = workflow._select_runtime_probe_route(
        target, runtime_files=["backend/services/dataset_release/build_stage.py", other],
    )
    assert error and "mix routed and non-routed" in error


@pytest.mark.parametrize("worker_count", [1, 2])
def test_monthly_release_process_probes_bind_exact_worker_count(monkeypatch, worker_count) -> None:
    target = {
        "probe_origins": ["http://127.0.0.1:8001"],
        "probes": workflow._MONTHLY_RELEASE_WORKER_PROCESS_REFS,
    }
    snapshot = {
        "schema_version": "aistock_monthly_release_worker_process_snapshot_v1",
        "backend_listener_count": 1,
        "worker_count": worker_count,
        "healthy": worker_count == 1,
        "workers": [{"pid": 101 + index, "ppid": 100} for index in range(worker_count)],
    }
    monkeypatch.setattr(workflow, "_monthly_release_worker_process_snapshot", lambda _target: snapshot)
    monkeypatch.setattr(
        workflow,
        "_read_only_http_probe",
        lambda name, url, **_kwargs: {
            "name": name,
            "url": url,
            "status": "passed",
            "_response_body": json.dumps({"commit": "a" * 40}),
        },
    )
    monkeypatch.setattr(
        workflow,
        "_read_dataset_release_worker_heartbeat_probes",
        lambda *_args, **_kwargs: pytest.fail("monthly process probe must not read generic heartbeat"),
    )

    results = workflow._read_monthly_release_worker_process_probes(target, 3.0)

    assert [item["name"] for item in results] == ["health_ref", "identity_ref", "business_smoke_ref"]
    assert results[2]["semantic"]["contract_id"] == "monthly_release_worker_supervision"
    if worker_count == 1:
        assert all(item["status"] == "passed" for item in results)
    else:
        assert results[0]["status"] == "failed"
        assert results[2]["status"] == "failed"
        assert results[2]["semantic"]["verdict"] == "failed"
        assert "worker_count=2" in results[2]["error"]


def test_monthly_release_process_snapshot_binds_worker_to_backend_listener(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    parent_port = 8_000 + 1
    worker_path = tmp_path / "scripts" / "monthly_unified_dataset_release_worker.py"
    worker_path.parent.mkdir(parents=True)
    worker_path.write_text("# worker\n", encoding="utf-8")

    child = SimpleNamespace(
        pid=102, ppid=lambda: 101, cwd=lambda: str(tmp_path),
        cmdline=lambda: ["python", str(worker_path), "--serve", "--poll-seconds", "5.0"],
    )
    def children(*, recursive):
        assert recursive is False
        return [child]
    parent = SimpleNamespace(
        pid=101, cwd=child.cwd, children=children,
        cmdline=lambda: ["python", "-m", "uvicorn", "backend.main:app", "--port", str(parent_port)],
    )

    monkeypatch.setattr(workflow, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(
        workflow.psutil,
        "net_connections",
        lambda **_kwargs: [
            SimpleNamespace(
                pid=101,
                status=workflow.psutil.CONN_LISTEN,
                laddr=SimpleNamespace(port=parent_port),
            )
        ],
    )
    monkeypatch.setattr(workflow.psutil, "Process", lambda pid: parent if pid == 101 else pytest.fail())

    snapshot = workflow._monthly_release_worker_process_snapshot(
        {
            "local_probe": {
                "worker_script": "scripts/monthly_unified_dataset_release_worker.py",
                "worker_mode": "--serve",
                "parent_module": "backend.main:app",
                "parent_port": parent_port,
            }
        }
    )

    assert snapshot["backend_listener_count"] == 1
    assert snapshot["worker_count"] == 1
    assert snapshot["healthy"] is True


@pytest.mark.parametrize("path,targets", [*_REPRESENTATIVE_RUNTIME_ROLES, ("tdx-api-main/pagination_test.go", []), ("tdx-api-main/web/integrity_test.go", []),
    ("tdx-api-main/protocol/model_kline.go", ["tdx-go-backend"]), ("tdx-api-main/web/server.go", ["tdx-go-backend"]),
    ("tdx-api-main/go.mod", ["tdx-go-backend"]), ("tdx-api-main/web/go.sum", ["tdx-go-backend"]),
    ("scripts/start_tdx_go_backend.py", ["tdx-go-backend"]), ("backend/data_service/tdx_adapter.py", ["backend-main"]),
    ("frontend/next.config.mjs", []), ("frontend/scripts/next-config-3100.test.mjs", []), (["frontend/next.config.mjs", "backend/routers/health.py"], ["backend-main"]),
    ("backend/services/advisory_model_first/generic_daily_price_input_v1.py", []),
    ("backend/services/hmm_risk/b3_d1_inactive_dimension.py", ["backend-main"]),
    ("backend/services/hmm_risk/b3_mixed_dimension.py", ["backend-main"]),
    ("backend/services/hmm_risk/b3_training.py", ["backend-main"]),
    ("backend/services/hmm_risk/contracts.py", ["backend-main"]),
    ("backend/services/hmm_risk/risk_l1_prediction.py", ["backend-main"]),
    ("backend/services/hmm_risk/state_model_set.py", ["backend-main"]),
    ("backend/services/hmm_risk/stock_fact_observation.py", ["backend-main"]),
    (["backend/services/advisory_model_first/generic_daily_price_input_v1.py", "backend/tests/advisory_model_first/test_generic_daily_price_input_v1.py", "docs/analysis/advisory-input.md", "tests/aistock_validation/bugs/BUG-1778.json"], []),
    (["backend/services/advisory_model_first/generic_daily_price_input_v1.py", "backend/routers/advisory.py"], ["backend-main"]),
    ("backend/services/advisory_model_first/generic_unregistered_input_v1.py", ["backend-main"])])
def test_catalog_runtime_roles_keep_exact_offline_exclusions_and_online_targets(path, targets):
    result = workflow._classify_runtime_impact([path] if isinstance(path, str) else path)
    contract = workflow.build_runtime_contract(record={}, changed_files=[path] if isinstance(path, str) else path)
    assert (result["runtime_impact"], result["target_ids"]) == ("frontend" if path == "frontend/next.config.mjs" else "worker_scheduler" if targets == ["worker-scheduler"] else "backend" if targets else "none", targets)
    assert (result["catalog_error"], contract["backend_restart_required"], contract["activation_states"]["frontend_activation"]) == (None, bool(targets), "required" if path == "frontend/next.config.mjs" else "not_required")
    assert all(workflow._classify_runtime_impact([neighbor])["runtime_impact"] == "unknown" for neighbor in ["frontend/next.config.other.mjs", "frontend/scripts/other.test.mjs", "frontend/scripts/next-config-3100.mjs"])


@pytest.fixture
def invalid_runtime_catalog(monkeypatch: pytest.MonkeyPatch) -> str:
    message = "runtime target catalog contains one stale source"

    def fail_catalog(_root: Path | None = None) -> dict[str, Any]:
        raise workflow.WorkflowError(message)

    monkeypatch.setattr(workflow, "_load_runtime_target_catalog", fail_catalog)
    return message


@pytest.mark.parametrize("paths", [["backend/services/hmm_risk/contracts.py"], ["frontend/next.config.mjs"], ["frontend/scripts/next-config-3100.test.mjs"]])
def test_runtime_catalog_validation_error_cannot_be_downgraded(invalid_runtime_catalog: str, paths) -> None:
    payload = workflow._classify_runtime_impact(paths)
    record = {"runtime_contract": dict(
        schema_version=workflow.RUNTIME_CONTRACT_SCHEMA, runtime_impact="none", target_ids=[]
    )}
    contract = workflow.build_runtime_contract(record=record, changed_files=paths)
    assert payload["runtime_impact"] == contract["runtime_impact"] == "unknown"
    assert payload["target_ids"] == (["backend-main"] if paths[0].startswith("backend/") else [])
    assert payload["catalog_error"] == contract["catalog_validation_error"] == invalid_runtime_catalog
    assert f"runtime target catalog validation failed: {invalid_runtime_catalog}" in contract["blocking"]
    assert contract["pre_pr_ready"] is False


@pytest.mark.parametrize("path,registered", [
    ("/api/v1/audit-unregistered-contract", False),
    ("/api/v1/advisory/historical-range-batches/ahrb_test/operations", True),
    ("/api/v1/factor-metrics/results", True),
    ("/api/v1/hmm-training/snapshots/snapshot-1/daily-coefficients/jobs", True),
    ("/api/v1/hmm-training/configs/fc0683a9-6ca0-4d55-b053-17c2360c3c40/coefficient-extension", True),
    ("/api/v1/advisory/programs/advp_test/sector-entry-price?target_trade_date=2026-08-28&list_version_id=list-test", True),
])
def test_runtime_preflight_checks_semantic_registration_without_http(path, registered) -> None:
    root = workflow.REPO_ROOT
    runbook = next((root / "docs/operations").glob("*.md")).relative_to(root).as_posix()
    contract = workflow.build_runtime_contract(
        record={"runtime_contract": {
            "schema_version": workflow.RUNTIME_CONTRACT_SCHEMA,
            "operator_runbook_ref": runbook,
            "identity_ref": "http://127.0.0.1:8001/api/v1/runtime/identity",
            "business_smoke_ref": "http://127.0.0.1:8001" + path,
            "fresh_process_evidence": ["synthetic-contract-presence-only"],
        }},
        changed_files=["backend/main.py"],
    )
    semantic_errors = [error for error in contract["blocking"] if "semantic contract" in error]
    assert bool(semantic_errors) is not registered
    assert (contract["pre_pr_ready"], contract["runtime_impact"], contract["target_ids"]) == (registered, "backend", ["backend-main"])


HMM_DATABASE_SOURCE = "backend/services/hmm_risk/risk_l2_database_inference.py"


@pytest.mark.parametrize("refs,extra,ready", [
    ({}, [], True), ({"fresh_process_evidence": []}, [], False),
    *(({}, [path], False) for path in ("backend/main.py", "backend/services/hmm_risk/contracts.py")),
    ({"operator_runbook_ref": "docs/operations/backend_main_runtime_restart_runbook.md",
      "identity_ref": "http://localhost:8001/api/v1/runtime-identity",
      "business_smoke_ref": "http://localhost:8001/api/v1/hmm-risk/risk-l2/overview?run_id=" + "b" * 64}, [], True),
    *(({key: value}, [], False) for key, value in (
        ("operator_runbook_ref", ""), ("operator_runbook_ref", "docs/operations/absent.md"),
        ("identity_ref", ""), ("identity_ref", "http://untrusted:8001/api/v1/runtime-identity"),
        ("business_smoke_ref", ""), ("business_smoke_ref", "http://127.0.0.1:8001/api/v1/health"),
        ("business_smoke_ref", "http://127.0.0.1:8001/api/v1/unregistered")))])
def test_hmm_database_finish_contract_keeps_real_acceptance_pending(monkeypatch, refs, extra, ready):
    monkeypatch.setattr(workflow, "_read_only_http_probe", lambda *a, **kw: pytest.fail("finish must not probe services"))
    record = {"runtime_contract": {"schema_version": workflow.RUNTIME_CONTRACT_SCHEMA, "fresh_process_evidence": ["unit-fixture-only"], **refs}}
    contract = workflow.build_runtime_contract(record=record, changed_files=[HMM_DATABASE_SOURCE, "backend/services/hmm_risk/stock_fact_repository.py", *extra])
    assert (contract["runtime_impact"], contract["target_ids"], contract["backend_restart_required"], contract["backend_restart_owner"]) == ("backend", ["backend-main"], True, "user")
    assert (contract["pre_pr_ready"], bool(contract["blocking"])) == (ready, not ready)
    assert (contract["post_restart_effective_gate"], contract["runtime_identity_match"], contract["activation_states"]["backend_restart"]) == ("pending_user_restart", "pending", "pending_user_action")
    if ready:
        assert contract["operator_runbook_ref"] == refs.get("operator_runbook_ref", "docs/operations/hmm_database_runtime_finish_runbook.md")
        probes = contract["target"]["probes"]
        assert probes["identity_ref"] == refs.get("identity_ref", "http://127.0.0.1:8001/api/v1/runtime-identity")
        altered = {**contract, "target": {**contract["target"], "business_smoke_contract_id": "health_ok"}}
        assert workflow._runtime_contract_digest(contract) != workflow._runtime_contract_digest(altered)


@pytest.mark.parametrize("field,value", [
    *(("route.source_globs", [path]) for path in ("backend/**/*.py", "../backend/main.py", "backend/services/hmm_risk/missing.py")),
    ("route.operator_runbook_ref", "docs/operations/missing.md"), ("route.probes", None),
    ("route.probes.identity_ref", "http://untrusted:8001/api/v1/runtime-identity"),
    ("route.probes.business_smoke_ref", "http://127.0.0.1:8001/api/v1/health"),
    ("target.runtime_kind", "worker_scheduler"), ("target.probe_routes", "duplicate")])
def test_http_route_catalog_does_not_relax_validation(monkeypatch, field, value):
    catalog = workflow._load_runtime_target_catalog()
    target = catalog["targets"]["backend-main"]
    obj, parts = {"target": target, "route": target["probe_routes"][0]}, field.split(".")
    for part in parts[:-1]:
        obj = obj[part]
    obj[parts[-1]] = target["probe_routes"] * 2 if value == "duplicate" else value
    monkeypatch.setattr(workflow.yaml, "safe_load", lambda _: catalog)
    with pytest.raises(workflow.WorkflowError):
        workflow._load_runtime_target_catalog()


def test_find_bug_record_parses_only_matching_or_opaque_filenames(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    matching = tmp_path / "20260813_BUG-199-example.json"
    unrelated = tmp_path / "20260813_BUG-200-example.json"
    opaque = tmp_path / "legacy.json"
    matching.write_text(json.dumps({"bug_id": "BUG-199"}), encoding="utf-8")
    unrelated.write_text(json.dumps({"bug_id": "BUG-200"}), encoding="utf-8")
    opaque.write_text(json.dumps({"bug_id": "BUG-201"}), encoding="utf-8")
    loaded: list[Path] = []
    original = workflow._load_json

    def recording_load(path: Path) -> dict[str, Any]:
        loaded.append(path)
        return original(path)

    monkeypatch.setattr(workflow, "_bug_files", lambda: [matching, unrelated, opaque])
    monkeypatch.setattr(workflow, "_load_json", recording_load)

    record, path = workflow.find_bug_record("BUG-199")

    assert record["bug_id"] == "BUG-199"
    assert path == matching
    assert loaded == [matching, opaque]


def test_compact_terminal_reservation_is_exact_and_keeps_other_records(tmp_path: Path) -> None:
    target = tmp_path / "BUG-199.json"
    other = tmp_path / "BUG-200.json"
    target.write_text(json.dumps({"bug_id": "BUG-199", "status": "registered"}), encoding="utf-8")
    other.write_text(json.dumps({"bug_id": "BUG-200", "status": "registered"}), encoding="utf-8")

    removed = compact_terminal_reservation(tmp_path, "BUG-199", min_age_seconds=0)

    assert removed == str(target)
    assert not target.exists()
    assert other.exists()


def test_read_command_retry_is_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = 0

    def fake_run(args: list[str], **kwargs: Any) -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return _result(ok=calls == 3, stderr="TLS EOF" if calls < 3 else "", returncode=0 if calls == 3 else 1)

    monkeypatch.setattr(workflow, "_run_command", fake_run)
    monkeypatch.setattr(workflow.time, "sleep", lambda seconds: None)

    result = workflow._run_read_command_with_retry(["gh", "pr", "view", "1"], attempts=3)

    assert result["ok"] is True
    assert result["attempts"] == 3
    assert calls == 3


@pytest.mark.parametrize("module", ["validation.workflow_automation", "unknown"])
def test_github_issue_create_only_recovers_nested_module_labels(tmp_path, monkeypatch, module) -> None:
    commands: list[list[str]] = []

    def fake_run(args: list[str], **kwargs: Any) -> dict[str, Any]:
        commands.append(args)
        if len(commands) == 1:
            return _result(
                ok=False,
                stderr=f"could not add label: 'module:{module}' not found",
                returncode=1,
            )
        return _result(stdout="https://github.com/licong01-cloud/AIstock/issues/4601\n")

    monkeypatch.setattr(workflow, "_run_command", fake_run)
    body = tmp_path / "body.md"
    body.write_text("issue", encoding="utf-8")

    def create():
        return workflow._create_github_issue_with_recovery(
            bug_id="BUG-1461", title="BUG-1461 P2: example", body_path=body,
            labels=["aistock:bug", f"module:{module}", "status:open"], cwd=tmp_path,
        )
    if module == "unknown":
        with pytest.raises(workflow.WorkflowError, match="module:unknown"):
            create()
        assert len(commands) == 1
        return
    result = create()

    assert result["number"] == 4601
    assert result["warnings"] == [
        "GitHub label module:validation.workflow_automation was unavailable; used module:validation"
    ]
    assert len(commands) == 2
    assert "module:validation.workflow_automation" in commands[0][-1]
    assert "module:validation" in commands[1][-1]
    assert "module:validation.workflow_automation" not in commands[1][-1]


def test_workflow_smoke_does_not_call_full_doctor(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    issue = tmp_path / "bug.json"
    issue.write_text(json.dumps({"bug_id": "BUG-199"}), encoding="utf-8")
    monkeypatch.setattr(workflow, "build_doctor_report", lambda **kwargs: pytest.fail("full doctor called"))
    monkeypatch.setattr(workflow, "_git_status_paths", lambda root: [])
    monkeypatch.setattr(workflow, "build_fast_path_plan", lambda **kwargs: {"workflow_gate": "planned"})
    monkeypatch.setattr(workflow, "build_start_plan", lambda **kwargs: {"bug_id": "BUG-199"})
    monkeypatch.setattr(
        workflow,
        "build_finish_plan",
        lambda **kwargs: {"workflow_gate": "plan_ready", "artifact_metrics": {}},
    )
    monkeypatch.setattr(workflow, "_workflow_timing_summary", lambda *args, **kwargs: {"event_count": 0})

    payload = workflow.build_workflow_smoke_plan(
        bug_id="BUG-199",
        issue_json=str(issue),
        changed_files=["scripts/aistock_issue_workflow.py"],
        module="validation",
    )

    assert payload["workflow_gate"] == "passed"
    assert payload["client_manifest"] is None


def test_runtime_pending_close_sync_does_not_create_intermediate_pr(monkeypatch: pytest.MonkeyPatch) -> None:
    emitted: dict[str, Any] = {}
    for name, value in {
        "build_close_sync_plan": lambda **kwargs: {"bug_id": "BUG-199", "workflow_gate": "fixed_source_pending_user_restart"},
        "_maybe_commit_and_pr_close_sync": lambda **kwargs: pytest.fail("intermediate close-sync PR created"),
        "_production_gates_payload": lambda args=None: {}, "_emit_args": lambda payload, args: emitted.update(payload),
    }.items():
        monkeypatch.setattr(workflow, name, value)
    args = argparse.Namespace(bug_id="BUG-199", issue_json=None, pr_url="https://github.example/pull/199",
        apply=True, allow_missing_linkage=False, validation_evidence=["pytest -> passed"], merge_commit="a" * 40,
        skip_github_check=False, create_registry_worktree=True, allow_current_worktree=False,
        post_restart_receipt=None, create_pr=True)
    assert workflow.cmd_close_sync(args) == 0
    assert emitted["close_sync_commit"]["workflow_gate"] == "deferred_runtime_verification"


@pytest.mark.parametrize("mode", ["merged", "planned", "invalid"])
def test_post_restart_scope_comes_from_recorded_merge_not_planned_paths(cli_task_worktree, monkeypatch, mode):
    base, task, git = cli_task_worktree
    record = {"bug_id": "BUG-199", "file_scope_contract": {"changed_files": ["backend/services/dataset_release/build_stage.py"]}}
    if mode != "planned":
        record["fix_commit"] = git(task, "rev-parse", "HEAD") if mode == "merged" else "a" * 40
    monkeypatch.setattr(workflow, "find_bug_record", lambda **kwargs: (record, base / "BUG-199.json"))
    def capture(**kwargs):
        expected = ["task.txt"] if mode == "merged" else record["file_scope_contract"]["changed_files"]
        assert kwargs["changed_files"] == expected
        raise RuntimeError("scope captured before probes")
    monkeypatch.setattr(workflow, "build_runtime_contract", capture)
    # An operator identity override is not authority to replace the source delta.
    with pytest.raises(workflow.WorkflowError if mode == "invalid" else RuntimeError,
                       match=None if mode == "invalid" else "scope captured"):
        workflow.build_post_restart_verify(bug_id="BUG-199", issue_json=None,
                                           target_id="backend-main", expected_identity="b" * 40)


@pytest.mark.parametrize("pr_number,commit,accepted,recovery_number,guard_accepted", [
    (199, "a", True, 199, True), (200, "a", False, 199, True),
    (199, "b", False, 199, True), (199, "a", True, 200, False),
])
def test_recoverable_close_sync_dirty_record_requires_exact_source_identity(
    tmp_path, monkeypatch, pr_number, commit, accepted, recovery_number, guard_accepted,
) -> None:
    dirty_path = "tests/aistock_validation/bugs/BUG-199.json"
    issue = tmp_path / dirty_path
    issue.parent.mkdir(parents=True)
    record = {"bug_id": "BUG-199", "status": "fixed", "fix_commit": "a" * 40,
              "pr_url": "https://github.example/pull/199"}
    issue.write_text(json.dumps(record), encoding="utf-8")
    monkeypatch.setattr(workflow, "_dirty_files", lambda _root: [dirty_path])
    recovered = workflow._recoverable_close_sync_dirty_record(
        tmp_path, "BUG-199", issue, source_pr_url=f"https://github.example/pull/{pr_number}", merge_commit=commit * 40,
    )
    if accepted:
        assert recovered is not None and recovered["path"] == dirty_path
    else:
        assert recovered is None
    monkeypatch.setattr(
        workflow, "_validate_registry_apply_target", lambda _root: {
            "blocking": ["registry target is dirty (1 file(s)); start from a clean task worktree"],
            "warnings": [],
            "git": {"dirty": True, "dirty_count": 1},
        },
    )
    recovery = {**record, "path": f"tests/aistock_validation/bugs/BUG-{recovery_number}.json"}
    result = workflow._validate_close_sync_apply_target(tmp_path, recoverable_dirty_record=recovery)
    if guard_accepted:
        assert result["blocking"] == []
        assert result["recoverable_dirty_record"] == recovery
    else:
        assert result["blocking"] == ["registry target is dirty (1 file(s)); start from a clean task worktree"]


def test_windows_process_scan_builds_full_caller_ancestor_exclusion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}
    monkeypatch.setattr(workflow.os, "name", "nt")

    def fake_run(args: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        captured["args"] = args
        captured["env"] = kwargs["env"]
        return subprocess.CompletedProcess(args=args, returncode=0, stdout="[]", stderr="")

    monkeypatch.setattr(workflow.shutil, "which", lambda name: "powershell.exe")
    monkeypatch.setattr(workflow.subprocess, "run", fake_run)

    profile = workflow._worktree_active_process_profile(tmp_path)

    assert profile["reference_count"] == 0
    assert "AISTOCK_CLEANUP_CALLER_PID" in captured["env"]
    assert "ParentProcessId" in captured["args"][-1]
    assert "AISTOCK_CLEANUP_EXCLUDE_PIDS" not in captured["env"]


@pytest.mark.parametrize("valid_format", [True, False])
def test_backend_lifespan_logs_are_transient_only_for_exact_bounded_format(tmp_path, valid_format) -> None:
    log_root = tmp_path / "backend" / "logs"
    log_root.mkdir(parents=True)
    (log_root / "aistock.log").write_text(
        "2026-08-13 03:10:31 INFO [backend.main] lifespan validation started\n"
        if valid_format else "Traceback: retain this evidence\n",
        encoding="utf-8",
    )
    paths = ["backend/logs/aistock.log"]
    if valid_format:
        (log_root / "errors.log").write_text("", encoding="utf-8")
        paths.append("backend/logs/errors.log")

    accepted, reason = workflow._validated_backend_lifespan_log_transient_paths(
        paths,
        worktree_path=tmp_path,
    )

    if not valid_format:
        assert accepted == set()
        assert reason == "backend_lifespan_log_format_mismatch"
        return
    assert accepted == set(paths)
    assert reason == "bounded_test_created_backend_lifespan_log"

    (log_root / "aistock.log.1").write_text("rotated evidence", encoding="utf-8")
    rejected, reject_reason = workflow._validated_backend_lifespan_log_transient_paths(
        ["backend/logs/aistock.log", "backend/logs/errors.log", "backend/logs/aistock.log.1"],
        worktree_path=tmp_path,
    )

    assert rejected == set()
    assert reject_reason == "backend_lifespan_log_inventory_mismatch"


def test_cleanup_discovers_registered_worktree_when_argument_is_omitted(tmp_path, monkeypatch):
    branch, task_worktree = "bug/BUG-199-workflow", tmp_path / "task-worktree"
    task_worktree.mkdir()
    git_results = {("branch", "--show-current"): "main",
        ("for-each-ref", "--format=%(refname:short)", "refs/heads"): branch,
        ("branch", "--format=%(refname:short)", "--merged", "origin/main"): branch}
    def fake_run(args, **kwargs):
        assert args[:2] in (["git", "status"], ["git", "ls-files"], ["git", "ls-remote"]), args
        return _result()
    for name, value in {
        "_canonical_root": lambda: tmp_path,
        "_registered_worktree_for_branch": lambda value, cwd=None: task_worktree,
        "_git": lambda args, **kw: git_results.get(tuple(args), ""), "_run_command": fake_run,
        "_path_is_registered_worktree": lambda path, cwd=None: True,
        "_git_snapshot": lambda root: {"branch": "main", "dirty": False},
        "_dirty_files": lambda root: [], "_cleanup_protected_receipt_paths": lambda bug_id: set(),
        "_cleanup_evidence_finalization": lambda bug_id: {"durable_receipt_present": True, "status": "finalized_structured_receipt"},
    }.items():
        monkeypatch.setattr(workflow, name, value)
    payload = workflow.build_cleanup_after_merge_plan(branch=branch, apply=False)
    assert payload["workflow_gate"] == "ready_for_cleanup"
    assert payload["worktree"] == str(task_worktree) and payload["worktree_registered"] is True


@pytest.mark.parametrize("cache_matches", [True, False])
def test_cleanup_merged_pr_cache_is_reused_only_for_exact_identity(tmp_path, monkeypatch, cache_matches) -> None:
    branch = "bug/BUG-199-already-partially-cleaned"
    pr_url = "https://github.example/pull/199"
    head = "a" * 40
    merge_commit = "b" * 40
    verified = {"checked": True, "merged": True, "pr": {"url": pr_url,
        "headRefName": branch, "headRefOid": head, "mergeCommit": {"oid": merge_commit}}}
    readbacks = []
    def readback(value):
        assert cache_matches is False, "cached PR check was reread"
        assert value == pr_url
        readbacks.append(value)
        return verified
    monkeypatch.setattr(workflow, "_verify_pr_merged", readback)
    monkeypatch.setattr(workflow, "_git_commit_is_ancestor",
        lambda ancestor, descendant, root: ancestor == head and descendant == merge_commit)
    cached = verified if cache_matches else {**verified, "pr": {**verified["pr"], "headRefName": "bug/other"}}
    result = workflow._cleanup_merge_verification(branch, pr_url, False, cwd=tmp_path, verified_pr_check=cached)
    assert result["verified"] is True
    assert result["method"] == "merged_pr_head_is_ancestor_of_merge_commit"
    assert result["tree_equivalence_ref"] == head
    assert len(readbacks) == (0 if cache_matches else 1)


def test_cleanup_preflight_reuses_successful_same_finalizer_fetch(tmp_path, monkeypatch):
    cached = {"status": "fetched", "command": "git fetch origin --prune", "result": _result()}
    monkeypatch.setattr(workflow, "_cleanup_preflight_fetch_origin",
        lambda root, apply: pytest.fail("successful cached fetch was repeated"))
    result = workflow._cleanup_preflight_fetch_for_plan(tmp_path, apply=True, cached=cached)
    assert result["status"] == "fetched" and result["reused"] is True


@pytest.mark.parametrize("stale", [False, True])
def test_merge_aftercare_publishes_changed_and_existing_stale_client_lanes(tmp_path, monkeypatch, stale):
    events = []
    changed = [".codex/skills/aistock-merge-aftercare/SKILL.md"]
    if not stale:
        changed += [".claude/commands/aistock-task-router.md", "docs/standards/README.md"]
    manifest = {
        "codex_entries": {"merge_aftercare": {"status": "current"}, "validation_delegation": {"status": "stale"}},
        "claude_entries": {"validation_delegation": {"status": "stale_global"}, "readonly_triage": {"status": "missing_global"}},
    } if stale else {}
    def fake_install(*, apply, selected_lane, **kwargs):
        events.append(f"install:{selected_lane}")
        return {"workflow_gate": "installed", "blocking": []}
    for name, value in {
        "_canonical_root": lambda: tmp_path,
        "_cleanup_preflight_fetch_origin": lambda root, apply: {"status": "fetched", "result": _result()},
        "_git_snapshot": lambda root: {"branch": "main", "dirty": False,
            "head": "same" if stale else "old", "origin_main": "same" if stale else "new"},
        "_run_command": lambda args, **kwargs: events.append(
            "root_sync" if args[:2] == ["git", "merge"] else "merge_containment") or _result(),
        "_merge_commit_changed_files": lambda merge_commit, root: {"ok": True, "files": changed},
        "build_client_install_plan": fake_install,
        "_ClientInstallLock": lambda: workflow.contextlib.nullcontext(),
        "_client_manifest": lambda: manifest,
        "_client_lane_verification": lambda *args, **kwargs: {"ready": True, "blocking": []},
    }.items():
        monkeypatch.setattr(workflow, name, value)
    result = workflow._publish_changed_clients_after_merge(merge_commit="c" * 40, sync_root=True, apply=True)

    assert result["workflow_gate"] == "installed_and_verified"
    if stale:
        assert result["changed_lanes"] == ["merge_aftercare"]
        assert result["stale_lanes_before"] == ["readonly_triage", "validation_delegation"]
        assert [event for event in events if event.startswith("install:")] == [
            "install:merge_aftercare", "install:readonly_triage", "install:validation_delegation"]
    else:
        assert result["selected_lanes"] == ["merge_aftercare", "router"]
        assert events == ["root_sync", "merge_containment", "install:merge_aftercare", "install:router"]
        assert result["merge_commit_containment"]["ok"] is True


@pytest.mark.parametrize("case", ["update", "noop", "foreign", "nonancestor", "drift", "transport", "crlf_update", "crlf_noop", "crlf_transport", "body_change"])
def test_owned_pr_receipt_sync_is_exact_and_recoverable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    url, branch, old, new = "https://github.com/licong01-cloud/AIstock/pull/1", "bug/task", "a" * 40, "b" * 40
    body = tmp_path / "body.md"
    body.write_text("validated receipts\nexact task identity\n", encoding="utf-8")
    row = {"pr_number": 1, "url": url, "state": "OPEN", "head_ref": branch, "base_ref": "main",
           "head_repo": "foreign/repo" if case == "foreign" else workflow.GITHUB_REPO,
           "head_sha": new if case in {"noop", "crlf_noop"} else old,
           "body": body.read_text().replace("\n", "\r\n") if case == "crlf_noop" else body.read_text() if case == "noop" else "stale"}
    writes: list[str] = []
    monkeypatch.setattr(workflow, "_github_pull_rest_readback", lambda url: dict(row))
    def run(args: list[str], **kwargs: Any) -> dict[str, Any]:
        if args[0] == "git":
            return {"ok": case != "nonancestor"}
        writes.append("PATCH")
        row["body"] = body.read_text()
        if case.startswith("crlf_"):
            row["body"] = row["body"].replace("\n", "\r\n")
        if case == "body_change":
            row["body"] += " "
        if case in {"transport", "crlf_transport"}:
            return {"ok": False, "stderr": "TLS handshake timeout"}
        return {"ok": True, "stdout": json.dumps({"state": "open", "body": row["body"], "number": 1, "html_url": url,
            "head": {"sha": new if case == "drift" else old, "ref": branch, "repo": {"full_name": workflow.GITHUB_REPO}},
            "base": {"ref": "main"}})}
    monkeypatch.setattr(workflow, "_run_command", run)
    if case in {"foreign", "nonancestor", "drift", "body_change"}:
        with pytest.raises(workflow.WorkflowError):
            workflow._sync_owned_pr_body(pr_url=url, branch=branch, body_path=body, expected_head=new, before_push=True)
        assert len(writes) == (1 if case in {"drift", "body_change"} else 0)
    else:
        result = workflow._sync_owned_pr_body(pr_url=url, branch=branch, body_path=body, expected_head=new, before_push=True)
        assert result["body_updated"] == (case not in {"noop", "crlf_noop"})


@pytest.mark.parametrize("same_head", [False, True])
def test_existing_source_pr_receipts_are_published_before_push_and_reused(monkeypatch: pytest.MonkeyPatch, same_head: bool) -> None:
    events: list[str] = []
    url = "https://github.com/licong01-cloud/AIstock/pull/1"
    monkeypatch.setattr(workflow, "_load_state", lambda bug_id: {"pr_url": url})
    monkeypatch.setattr(workflow, "_pr_worktree_guard", lambda: {"blocking": []})
    monkeypatch.setattr(workflow, "_current_branch", lambda: "bug/task")
    monkeypatch.setattr(workflow, "_check_pr_receipt_identity", lambda *args, **kwargs: None)
    monkeypatch.setattr(workflow, "_pre_pr_gate", lambda **kwargs: {"workflow_gate": "passed"})
    monkeypatch.setattr(workflow, "_git", lambda *args, **kwargs: "b" * 40)
    monkeypatch.setattr(workflow, "_run_command", lambda *args, **kwargs: {"ok": True, "stdout": "b" * 40})
    monkeypatch.setattr(workflow, "_sync_owned_pr_body", lambda **kwargs: events.append("receipt_before_push" if kwargs["before_push"] else "head_readback") or {"url": url, "head_sha": ("b" if same_head else "a") * 40})
    monkeypatch.setattr(workflow, "_execute_workflow_command", lambda *args, **kwargs: events.append("push") or {"ok": True})
    monkeypatch.setattr(workflow, "_create_pr_with_transport_fallback", lambda **kwargs: pytest.fail("existing PR recreated"))
    monkeypatch.setattr(workflow, "_write_state", lambda *args, **kwargs: None)
    monkeypatch.setattr(workflow, "_append_event", lambda *args, **kwargs: None)
    result = workflow._maybe_create_pr(bug_id="BUG-999", finish={"validation_evidence": ["passed"], "pr_body_path": "body.md"},
        push=True, create_pr=True, watch_ci=False, pr_title=None)
    assert events == (["receipt_before_push", "head_readback"] if same_head else ["receipt_before_push", "push", "head_readback"])
    assert result["pr_url"] == url


@pytest.mark.skipif(workflow.os.name != "nt", reason="Windows offline mirror helper")
@pytest.mark.parametrize("outcome", ["ready", "timeout", "mismatch", "dirty", "prefix_collision"])
def test_post_sync_mirror_is_bounded_and_never_blocks_aftercare(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: str) -> None:
    helper = tmp_path / "scripts" / "maintain_aistock_git_mirror.ps1"
    helper.parent.mkdir()
    helper.write_text("# fixture", encoding="utf-8")
    monkeypatch.setenv("AISTOCK_GITHUB_RUNNER_PREBUILT_ROOT", str(tmp_path))
    sha = "a" * 9 + "b" * 31
    monkeypatch.setattr(workflow, "_git_snapshot", lambda root: {
        "branch": "main", "head": sha[:9], "origin_main": sha[:9], "dirty": outcome == "dirty"})
    calls: list[Any] = []
    def run(args: list[str], **kwargs: Any) -> dict[str, Any]:
        calls.append((args, kwargs))
        if args[:2] == ["git", "rev-parse"]:
            return {"ok": True, "stdout": sha + "\n" + ("a" * 9 + "c" * 31 if outcome == "prefix_collision" else sha)}
        return {"ok": outcome != "timeout", "stdout": workflow.json.dumps({
            "status": "ready", "main_sha": sha if outcome == "ready" else "b" * 40,
            "network_accessed": False, "process_control_performed": False})}
    monkeypatch.setattr(workflow, "_run_command", run)
    receipt = workflow._refresh_ci_git_mirror_after_root_sync(tmp_path)
    assert receipt["status"] == ("ready" if outcome == "ready" else "warning")
    assert "blocking" not in receipt
    helper_calls = [call for call in calls if call[0][0] == "powershell.exe"]
    assert bool(helper_calls) == (outcome not in {"dirty", "prefix_collision"})
    if helper_calls:
        assert helper_calls[0][1]["timeout"] == 60 and "-Apply" in helper_calls[0][0]


@pytest.mark.parametrize("cleanup,gate", [(False, "close_sync_persisted"), (True, "complete"), (True, "fixed_source_pending_user_restart")])
def test_merge_wrapper_forwards_only_explicit_aftercare_and_does_not_recreate_source(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cleanup: bool, gate: str) -> None:
    source, canonical = tmp_path / "source", tmp_path / "canonical"
    source.mkdir()
    canonical.mkdir()
    monkeypatch.setattr(workflow, "REPO_ROOT", source)
    monkeypatch.setattr(workflow, "_canonical_root", lambda: canonical)
    monkeypatch.setattr(workflow, "_merge_pr_if_ready_for_bug", lambda *args: {"verified": {"checked": True}})
    states: list[Any] = []
    monkeypatch.setattr(workflow, "_write_state", lambda *args, **kwargs: states.append(kwargs))
    def finalizer(**kwargs: Any) -> dict[str, Any]:
        assert kwargs["cleanup"] == cleanup and kwargs["merge_close_sync_pr"] == cleanup
        assert kwargs["source_pr_check"] == {"checked": True}
        if cleanup:
            source.rmdir()
        return {"workflow_gate": gate, "cleanup": {"workflow_gate": "cleanup_done"} if cleanup else None,
                "close_sync_pr_merge": {"workflow_gate": "merged"}, "source_merge_commit": "a" * 40}
    monkeypatch.setattr(workflow, "build_merge_finalizer_plan", finalizer)
    result = workflow.build_run_plan(bug_id="BUG-999", mode="merge", issue_json=None, changed_files=[], create_worktree=False,
        dry_run=False, validation_evidence=["python -m nox -s l0 -> passed"], task_slug=None, allow_missing_linkage=False,
        allow_closed=False, base="origin/main", head="HEAD", pr_url="https://github.com/licong01-cloud/AIstock/pull/1",
        merge=True, cleanup=cleanup, merge_close_sync_pr=cleanup, branch="bug/task", worktree=str(source))
    assert states[-1]["root"] == (canonical if cleanup else source)
    assert source.exists() != cleanup
    assert result["workflow_gate"] == ("merged_runtime_verification_pending" if "pending" in gate else "merged_close_synced")


def test_merge_aftercare_apply_flags_and_blocked_exit_are_explicit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(workflow.sys, "argv", ["workflow.py", "run", "--bug-id", "BUG-999", "--mode", "merge", "--merge", "--cleanup", "--merge-close-sync-pr"])
    args = workflow.build_parser().parse_args()
    def plan(**kwargs: Any) -> dict[str, Any]:
        assert kwargs["cleanup"] is True and kwargs["merge_close_sync_pr"] is True
        return {"workflow_gate": "merged_aftercare_blocked"}
    monkeypatch.setattr(workflow, "build_run_plan", plan)
    monkeypatch.setattr(workflow, "_emit_args", lambda *args: None)
    assert workflow.cmd_run(args) == 2


def test_finalizer_records_state_and_postmortem_outside_deleted_source(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    source, canonical = tmp_path / "source", tmp_path / "canonical"
    source.mkdir()
    canonical.mkdir()
    monkeypatch.setattr(workflow, "REPO_ROOT", source)
    monkeypatch.setattr(workflow, "_canonical_root", lambda: canonical)
    monkeypatch.setattr(workflow, "_cwd_is_inside", lambda _: False)
    monkeypatch.setattr(workflow, "_relocate_cwd_before_cleanup", lambda _: None)
    for name in ("_close_sync_is_complete", "_close_sync_pr_in_progress_marker", "_source_merge_receipt_from_close_sync"):
        monkeypatch.setattr(workflow, name, lambda *args, **kwargs: None)
    monkeypatch.setattr(workflow, "_publish_changed_clients_after_merge", lambda **kwargs: {"workflow_gate": "ready"})
    monkeypatch.setattr(workflow, "build_close_sync_plan", lambda **kwargs: {"workflow_gate": "closed"})
    monkeypatch.setattr(workflow, "_persist_source_merge_receipt_for_close_sync", lambda plan, **kwargs: plan)
    monkeypatch.setattr(workflow, "_maybe_commit_and_pr_close_sync", lambda **kwargs: {"workflow_gate": "pr_opened"})
    monkeypatch.setattr(workflow, "_merge_close_sync_pr_if_ready", lambda **kwargs: {"workflow_gate": "merged"})
    def cleanup(**kwargs: Any) -> tuple[dict[str, Any], None]:
        source.rmdir()
        return {"workflow_gate": "cleanup_done", "sync_root": True}, None
    monkeypatch.setattr(workflow, "_build_cleanup_after_merge_plan_with_root_sync_deferral", cleanup)
    monkeypatch.setattr(workflow, "_build_close_sync_cleanup_after_merge_plan_with_root_sync_deferral", lambda **kwargs: ({"workflow_gate": "cleanup_done"}, None))
    states: list[Any] = []
    monkeypatch.setattr(workflow, "_write_state", lambda *args, **kwargs: states.append(kwargs))
    monkeypatch.setattr(workflow, "build_postmortem_plan", lambda **kwargs: {"worktree": kwargs["worktree"]})
    result = workflow.build_merge_finalizer_plan(bug_id="BUG-999", source_pr_url="https://github.com/licong01-cloud/AIstock/pull/1",
        source_branch="bug/task", source_worktree=str(source), validation_evidence=["python -m nox -s l0 -> passed"],
        cleanup=True, merge_close_sync_pr=True, apply=True, source_pr_check={"pr": {"mergeCommit": {"oid": "a" * 40}}})
    assert result["workflow_gate"] == "complete" and not source.exists()
    assert states[-1]["root"] == canonical and result["postmortem"]["worktree"] == str(canonical)


def test_merge_finalizer_stops_before_close_sync_when_client_publish_blocks(monkeypatch):
    for name, value in {
        "_publish_changed_clients_after_merge": lambda **kwargs: {
            "workflow_gate": "blocked", "blocking": ["client publish failed"]},
        "build_close_sync_plan": lambda **kwargs: pytest.fail("close-sync started before client publish"),
    }.items():
        monkeypatch.setattr(workflow, name, value)
    payload = workflow.build_merge_finalizer_plan(
        bug_id="BUG-199", source_pr_url="https://github.example/pull/199",
        source_branch=None, source_worktree=None, validation_evidence=["pytest -> passed"],
        sync_root=True, apply=True,
        source_pr_check={"checked": True, "merged": True, "pr": {"mergeCommit": {"oid": "d" * 40}}},
    )

    assert payload["workflow_gate"] == "blocked"
    assert payload["blocking"] == ["client publish failed"]


def test_merge_finalizer_in_source_pr_closed_bug_is_noop_with_zero_prs(monkeypatch: pytest.MonkeyPatch) -> None:
    record = {"bug_id": "BUG-199", "status": "fixed", "closed_in_source_pr": True, "github_issue_number": 199}
    assert workflow._bug_record_matches_close_sync(
        record, source_pr_url="https://github.example/pull/199", merge_commit="a" * 40, allow_source_pr_direct_close=True,
    )
    assert not workflow._bug_record_matches_close_sync(
        {**record, "pr_url": "https://github.example/pull/200"},
        source_pr_url="https://github.example/pull/199", merge_commit="a" * 40, allow_source_pr_direct_close=True,
    )
    for name, value in {
        "_publish_changed_clients_after_merge": lambda **kw: {"workflow_gate": "ready"},
        "_close_sync_is_complete": lambda **kw: {
            "workflow_gate": "already_close_synced", "bug_id": "BUG-199",
            "snapshot_source": "origin_main_ref", "merge_commit": "a" * 40,
        },
        "find_bug_record": lambda **kw: (record, Path("BUG-199.json")),
        "_sync_closed_issue_status_labels": lambda *a, **kw: {"ok": True, "verified": True},
        "build_close_sync_plan": lambda **kw: pytest.fail("close-sync plan should not run"),
        "_maybe_commit_and_pr_close_sync": lambda **kw: pytest.fail("close-sync PR should not be created"),
        "_write_state": lambda *a, **kw: None,
        "build_postmortem_plan": lambda **kw: {"workflow_gate": "skipped"},
    }.items():
        monkeypatch.setattr(workflow, name, value)
    payload = workflow.build_merge_finalizer_plan(
        bug_id="BUG-199", source_pr_url="https://github.example/pull/199",
        source_branch=None, source_worktree=None, validation_evidence=["pytest -> passed"],
        apply=True, source_pr_check={"pr": {"mergeCommit": {"oid": "a" * 40}}},
    )
    assert payload["workflow_gate"] == "close_sync_persisted"
    assert payload["close_sync_commit"]["workflow_gate"] == "noop"
    assert payload["close_sync_pr_merge"]["workflow_gate"] == "noop"
    assert payload["close_sync_worktrees_created"] == 0 and payload["close_sync_prs_created"] == 0


@pytest.mark.parametrize("legacy,runtime_pending", [(False, False), (False, True), (True, False)])
def test_merge_finalizer_retires_standalone_close_sync_pr_by_default(
    monkeypatch: pytest.MonkeyPatch, legacy: bool, runtime_pending: bool,
) -> None:
    calls: dict[str, Any] = {}
    def fake_close_sync(**kwargs: Any) -> dict[str, Any]:
        calls["close_sync_kwargs"] = kwargs
        return {
            "workflow_gate": "fixed_source_pending_user_restart" if runtime_pending else "close_synced",
            "registry_worktree_plan": {"created": bool(kwargs.get("create_registry_worktree"))},
        }
    def fake_commit_pr(**kwargs: Any) -> dict[str, Any]:
        if not legacy:
            pytest.fail("default merge-finalizer must not create standalone close-sync PR")
        return {"workflow_gate": "pr_opened", "pr_url": "https://github.example/pull/200", "worktree_created": True}
    for name, value in {
        "_publish_changed_clients_after_merge": lambda **kw: {"workflow_gate": "ready"},
        "_close_sync_is_complete": lambda **kw: None,
        "_close_sync_pr_in_progress_marker": lambda **kw: None,
        "build_close_sync_plan": fake_close_sync,
        "_persist_source_merge_receipt_for_close_sync": lambda plan, **kw: plan,
        "_maybe_commit_and_pr_close_sync": fake_commit_pr,
        "_merge_close_sync_pr_if_ready": lambda **kw: {"workflow_gate": "merged"},
        "_write_state": lambda *a, **kw: None,
        "build_postmortem_plan": lambda **kw: {"workflow_gate": "skipped"},
    }.items():
        monkeypatch.setattr(workflow, name, value)
    payload = workflow.build_merge_finalizer_plan(
        bug_id="BUG-199", source_pr_url="https://github.example/pull/199",
        source_branch=None, source_worktree=None, validation_evidence=["pytest -> passed"],
        legacy_close_sync_pr=legacy, apply=True,
        source_pr_check={"pr": {"mergeCommit": {"oid": "a" * 40}}},
    )
    assert calls["close_sync_kwargs"]["create_registry_worktree"] is legacy
    if not legacy:
        assert calls["close_sync_kwargs"]["persist_bug_json"] is False
        assert payload["close_sync_worktrees_created"] == 0 and payload["close_sync_prs_created"] == 0
        expected_commit = "pending_restart_verify" if runtime_pending else "direct_synced"
        assert payload["close_sync_commit"]["workflow_gate"] == expected_commit
        if runtime_pending:
            assert payload["workflow_gate"] == "fixed_source_pending_user_restart"
            assert "run_close_post_restart_batch" in payload["next_actions"]
    else:
        assert payload["close_sync_worktrees_created"] == 1 and payload["close_sync_prs_created"] == 1


def test_post_restart_batch_closure_validates_receipts_and_clears_ledger(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(workflow, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(workflow, "_canonical_root", lambda: tmp_path)
    for bug_id, pr_num in (("BUG-201", 201), ("BUG-202", 202)):
        workflow._record_pending_restart_verify_entry(
            bug_id=bug_id, source_pr_url=f"https://github.example/pull/{pr_num}", merge_commit="a" * 40,
            target_id="backend-main", operator_runbook_ref="docs/runbook.md",
            validation_evidence=["pytest -> passed"], production_gates={"production_ddl_gate": "noop"},
            root=tmp_path,
        )
    monkeypatch.setattr(
        workflow, "find_bug_record",
        lambda bug_id, issue_json=None: ({"bug_id": bug_id, "github_issue_number": int(bug_id.split("-")[1])}, tmp_path / f"{bug_id}.json"),
    )
    monkeypatch.setattr(workflow, "_merged_commit_changed_files", lambda commit: ["backend/main.py"])
    monkeypatch.setattr(workflow, "build_runtime_contract", lambda **kw: {"target_id": "backend-main", "backend_restart_required": True, "blocking": []})
    blocked = workflow.build_post_restart_batch_closure_plan(apply=True)
    assert blocked["workflow_gate"] == "blocked"
    assert len(workflow._load_pending_restart_ledger(tmp_path)["entries"]) == 2
    receipts: dict[str, str] = {}
    for bug_id in ("BUG-201", "BUG-202"):
        rpath = tmp_path / f"{bug_id}-receipt.json"
        rpath.write_text(json.dumps({"bug_id": bug_id, "post_restart_effective_gate": "passed"}), encoding="utf-8")
        receipts[bug_id] = str(rpath)
    monkeypatch.setattr(
        workflow, "_validate_post_restart_receipt",
        lambda ref, **kw: ({"bug_id": kw["canonical_bug_id"], "post_restart_effective_gate": "passed"}, Path(ref), []),
    )
    monkeypatch.setattr(workflow, "_post_restart_receipt_summary", lambda p, r: {"path": str(p), "gate": "passed"})
    monkeypatch.setattr(workflow, "_sync_github_issue_after_close", lambda *a, **kw: {"status": "synced"})
    monkeypatch.setattr(workflow, "_write_state", lambda *a, **kw: None)
    monkeypatch.setattr(workflow, "_append_event", lambda *a, **kw: None)
    closed = workflow.build_post_restart_batch_closure_plan(receipt_paths=receipts, apply=True)
    assert closed["workflow_gate"] == "close_synced"
    assert closed["closed_bug_ids"] == ["BUG-201", "BUG-202"]
    assert closed["close_sync_worktrees_created"] == 0 and closed["close_sync_prs_created"] == 0
    assert closed["ledger_remaining_count"] == 0


def test_safe_cleanup_merged_source_worktree_unlinks_reparse_before_remove(
    cli_task_worktree, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    base, task, git = cli_task_worktree
    monkeypatch.setattr(workflow, "_canonical_root", lambda: base)
    monkeypatch.setattr(workflow, "_default_worktree_root", lambda: tmp_path / "worktrees")
    monkeypatch.setattr(workflow, "_worktree_active_process_profile", lambda p: {"scan_status": "complete", "reference_count": 0, "references": []})
    target_nm = tmp_path / "shared_node_modules"
    target_nm.mkdir()
    sentinel = target_nm / "keep.txt"
    sentinel.write_text("preserve", encoding="utf-8")
    fake_link = task / "frontend" / "node_modules"
    fake_link.parent.mkdir(parents=True, exist_ok=True)
    exclude = base / ".git" / "info" / "exclude"
    exclude.write_text("frontend/node_modules\nfrontend/node_modules/\n", encoding="utf-8")
    try:
        fake_link.symlink_to(target_nm, target_is_directory=True)
    except OSError:
        fake_link.mkdir()
        orig_reparse = workflow._is_reparse_or_symlink
        monkeypatch.setattr(workflow, "_is_reparse_or_symlink", lambda p: p == fake_link or orig_reparse(p))
    # Unmerged branch is blocked before any deletion.
    unmerged = workflow.safe_cleanup_merged_source_worktree(
        worktree_path=task, branch="bug/task-context", canonical_root=base, apply=False,
    )
    assert unmerged["workflow_gate"] == "blocked"
    # Fast-forward origin/main to include task HEAD, then verify dirty blocks and clean succeeds.
    task_head = git(task, "rev-parse", "HEAD")
    git(base, "update-ref", "refs/remotes/origin/main", task_head)
    dirty_file = task / "dirty.txt"
    dirty_file.write_text("dirty", encoding="utf-8")
    dirty_plan = workflow.safe_cleanup_merged_source_worktree(
        worktree_path=task, branch="bug/task-context", merge_commit=task_head, canonical_root=base, apply=False,
    )
    assert dirty_plan["workflow_gate"] == "blocked"
    dirty_file.unlink()
    order: list[str] = []
    orig_unlink = workflow._unlink_worktree_reparse_points
    orig_run = workflow._run_command
    def track_unlink(path: Path, **kw: Any) -> dict[str, Any]:
        res = orig_unlink(path, **kw)
        if not kw.get("dry_run"):
            order.append("unlink_reparse")
        return res
    def track_run(args: list[str], **kw: Any) -> dict[str, Any]:
        if args[:3] == ["git", "worktree", "remove"]:
            order.append("git_worktree_remove")
        return orig_run(args, **kw)
    monkeypatch.setattr(workflow, "_unlink_worktree_reparse_points", track_unlink)
    monkeypatch.setattr(workflow, "_run_command", track_run)
    done = workflow.safe_cleanup_merged_source_worktree(
        worktree_path=task, branch="bug/task-context", merge_commit=task_head, canonical_root=base, apply=True,
    )
    assert done["workflow_gate"] == "cleanup_done"
    assert done["worktree_removed"] is True and done["branch_deleted"] is True
    assert done["unlinked_reparse_points"] == ["frontend/node_modules"]
    assert order == ["unlink_reparse", "git_worktree_remove"]
    assert sentinel.read_text(encoding="utf-8") == "preserve"
    # Protected canonical root is always refused.
    refused = workflow.safe_cleanup_merged_source_worktree(
        worktree_path=base, branch="main", canonical_root=base, apply=False,
    )
    assert refused["workflow_gate"] == "blocked"
