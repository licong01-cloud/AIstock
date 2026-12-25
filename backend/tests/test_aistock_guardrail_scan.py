from __future__ import annotations

import importlib.util
import hashlib
import json
import sys
from pathlib import Path

import pytest
import yaml

from backend.services.validation.file_ownership import FileOwnershipCatalog


ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = ROOT / "scripts" / "aistock_guardrail_scan.py"
CATALOG_PATH = ROOT / "docs" / "standards" / "aistock_development_standard_v1.5_20260523.yaml"
RUNTIME_TARGET_CATALOG_PATH = ROOT / "docs" / "standards" / "aistock_runtime_targets_v1.yaml"
WINDOWS_LAUNCHER_PATH = ROOT / "start_all_ai_stock.bat"


def _load_module():
    spec = importlib.util.spec_from_file_location("aistock_guardrail_scan", SCRIPT_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _unified_controls(catalog: dict) -> dict[str, dict]:
    controls: dict[str, dict] = {}
    for item in catalog["rules"]:
        control_id = item["rule_id"]
        assert control_id not in controls
        controls[control_id] = item
    for item in catalog.get("manual_review_controls", []):
        control_id = item["control_id"]
        assert control_id not in controls
        controls[control_id] = item
    return controls


@pytest.mark.parametrize("source,expected", [
    ("requests.post(\n url, timeout=30,\n)", False),
    ("requests.post(url, timeout=configured_timeout)", False),
    ("requests.post(url)", True),
    ("requests.post(url, timeout=None)", True),
    ("import requests as http\nhttp.get(url)", True),
    ("import requests as http\nhttp.get(url, timeout=5)", False),
    ("requests.post(\n url,\n)", True),
    ("requests.post(\n url, timeout=30,", True),  # Invalid syntax keeps conservative regex fallback.
    ("subprocess.Popen(args)", True),
    ("p = subprocess.Popen(args)\np.communicate(timeout=3)", True),
    ("p = subprocess.Popen(args)\ntry:\n p.communicate(timeout=3)\nexcept subprocess.TimeoutExpired:\n p.kill()\n p.communicate(timeout=1)", False),
    ("p = subprocess.Popen(args)\ntry:\n p.communicate()\nexcept subprocess.TimeoutExpired:\n p.kill()\n p.wait(timeout=1)", True),
    ("p = subprocess.Popen(args)\ntry:\n p.communicate(timeout=3)\nexcept subprocess.TimeoutExpired:\n other.kill()\n p.wait(timeout=1)", True),
    ("p = subprocess.Popen(args)\ndef unrelated():\n try:\n  p.communicate(timeout=3)\n except subprocess.TimeoutExpired:\n  p.kill()\n  p.wait(timeout=1)", True),
    ("p = subprocess.Popen(args)\np = other\ntry:\n p.communicate(timeout=3)\nexcept subprocess.TimeoutExpired:\n p.kill()\n p.wait(timeout=1)", True),
    ("p = subprocess.Popen(args)\ntry:\n p.communicate(timeout=3)\nexcept subprocess.TimeoutExpired:\n cleanup(p)\n p.wait(timeout=1)\ndef cleanup(proc):\n pass", True),
    ("def cleanup(proc):\n proc.kill()\np = subprocess.Popen(args)\ntry:\n p.communicate(timeout=3)\nexcept subprocess.TimeoutExpired:\n cleanup(p)\n p.wait(timeout=1)", False),
    ("p = subprocess.Popen(args)\ntry:\n p.communicate(timeout=3)\nexcept subprocess.TimeoutExpired:\n p.wait(timeout=1)\n p.kill()", True),
    ("p = subprocess.Popen(args)\ntry:\n p.communicate(timeout=3)\nexcept subprocess.TimeoutExpired:\n if False:\n  p.kill()\n p.wait(timeout=1)", True),
    ("def cleanup(proc):\n return\n proc.kill()\np = subprocess.Popen(args)\ntry:\n p.communicate(timeout=3)\nexcept subprocess.TimeoutExpired:\n cleanup(p)\n p.wait(timeout=1)", True),
    ("try:\n def run():\n  p = subprocess.Popen(args)\n  p.communicate(timeout=3)\nexcept subprocess.TimeoutExpired:\n p.kill()\n p.wait(timeout=1)", True),
    ("def cleanup(proc):\n proc.kill()\ndef run(cleanup):\n p = subprocess.Popen(args)\n try:\n  p.communicate(timeout=3)\n except subprocess.TimeoutExpired:\n  cleanup(p)\n  p.wait(timeout=1)", True),
])
def test_resource_timeout_contract_is_structural(tmp_path, source, expected):
    scanner = _load_module()
    rule = next(r for r in scanner.compile_rules(scanner.load_catalog(CATALOG_PATH)) if r.rule_id == "RESOURCE-TIMEOUT-001")
    path = tmp_path / "backend/services/sample.py"
    path.parent.mkdir(parents=True)
    path.write_text(source, encoding="utf-8")
    findings = scanner.scan_files([path], [rule], tmp_path)
    assert bool(findings) is expected
    assert all(f.severity == "P2" and f.effect == "warn" for f in findings)


def test_scanner_reads_text_only_once_across_rules(tmp_path, monkeypatch):
    scanner = _load_module()
    path = tmp_path / "backend/services/sample.py"
    path.parent.mkdir(parents=True)
    path.write_text("requests.post(\n url,\n)", encoding="utf-8")
    rules = scanner.compile_rules(scanner.load_catalog(CATALOG_PATH))
    original, reads = Path.read_text, []
    def capture(self, *args, **kwargs):
        reads.append(self)
        return original(self, *args, **kwargs)
    monkeypatch.setattr(Path, "read_text", capture)
    scanner.scan_files([path], rules, tmp_path)
    assert reads == [path]


def test_resource_contract_uses_actual_bounded_call_sites():
    scanner = _load_module()
    cases = {"scripts/aistock_issue_workflow.py", "scripts/ci_changed_files.py",
             "backend/services/quantevolver/factor_cache_remote_sync_service.py"}
    rule = next(r for r in scanner.compile_rules(scanner.load_catalog(CATALOG_PATH)) if r.rule_id == "RESOURCE-TIMEOUT-001")
    assert scanner.scan_files([ROOT / p for p in cases], [rule], ROOT) == []


def test_catalog_loads_and_compiles_regex_rules() -> None:
    scanner = _load_module()

    catalog = scanner.load_catalog(CATALOG_PATH)
    rules = scanner.compile_rules(catalog)

    rule_ids = {rule.rule_id for rule in rules}
    rules_by_id = {rule.rule_id: rule for rule in rules}
    assert "ARCH-WSL-001" in rule_ids
    assert "ERR-FALLBACK-001" in rule_ids
    assert "MEMORY-DATAFRAME-001" in rule_ids
    assert "BACKEND-RESTART-OWNERSHIP-001" in rule_ids
    assert "DB-COMMENT-001" not in rule_ids  # external checker, not regex scanner scope
    assert rules_by_id["ROOT-POLLUTION-001"].effect == "block"
    assert rules_by_id["DOC-LOCATION-001"].effect == "warn"


def test_ci_workflow_policy_is_enforced_by_guardrail_scanner(tmp_path: Path) -> None:
    scanner = _load_module()
    workflow = tmp_path / ".github" / "workflows" / "bad.yml"
    workflow.parent.mkdir(parents=True)
    workflow.write_text(
        """
        jobs:
          test:
            services:
              postgres:
                image: postgres:16
            steps:
              - uses: actions/setup-python@v5
              - run: python -m pip install pytest
        """,
        encoding="utf-8",
    )

    findings = scanner.scan_ci_workflow_policy([workflow], tmp_path)

    assert {finding.rule_id for finding in findings} == {
        "CI-DATABASE-SAFETY-001",
        "CI-ENVIRONMENT-PARITY-001",
    }
    assert all(finding.severity == "P0" for finding in findings)


def test_changed_standard_digest_drift_is_a_blocking_finding(tmp_path: Path) -> None:
    scanner = _load_module()
    standard = tmp_path / "standard.md"
    catalog_path = tmp_path / "standard.yaml"
    standard.write_text("# Authority\n\nchanged\n", encoding="utf-8")
    catalog_path.write_text("source_sha256: stale\n", encoding="utf-8")
    catalog = {
        "source_standard": "standard.md",
        "source_sha256": "stale",
        "rule_sync_policy": {"source_digest_required": True},
    }

    findings = scanner.scan_standard_digest_consistency(
        [standard, catalog_path],
        root=tmp_path,
        catalog=catalog,
        catalog_path=catalog_path,
    )

    assert len(findings) == 1
    assert findings[0].rule_id == "STANDARD-SOURCE-DIGEST"
    assert findings[0].severity == "P1"
    assert "expected=" in findings[0].message
    assert "set source_sha256" in findings[0].remediation
    assert scanner.blocking_findings(findings, "P1", fail_new_only=True) == findings


def test_unchanged_standard_digest_contract_is_not_scanned(tmp_path: Path) -> None:
    scanner = _load_module()
    standard = tmp_path / "standard.md"
    catalog_path = tmp_path / "standard.yaml"
    standard.write_text("# Authority\n", encoding="utf-8")
    catalog_path.write_text("source_sha256: stale\n", encoding="utf-8")

    findings = scanner.scan_standard_digest_consistency(
        [tmp_path / "unrelated.py"],
        root=tmp_path,
        catalog={
            "source_standard": "standard.md",
            "source_sha256": "stale",
            "rule_sync_policy": {"source_digest_required": True},
        },
        catalog_path=catalog_path,
    )

    assert findings == []


def test_catalog_references_current_human_readable_standard() -> None:
    scanner = _load_module()

    catalog = scanner.load_catalog(CATALOG_PATH)
    standard_path = ROOT / catalog["source_standard"]
    standard_text = standard_path.read_text(encoding="utf-8")

    assert catalog["source_version"] == "1.5"
    assert catalog["rule_sync_policy"]["catalog_role"] == "machine_enforcement_metadata_only"
    normalized_standard = standard_text.replace("\r\n", "\n").replace("\r", "\n").encode("utf-8")
    assert catalog["source_digest_normalization"] == "utf8_lf"
    assert catalog["source_sha256"] == hashlib.sha256(normalized_standard).hexdigest()
    assert standard_path.name == "aistock_development_standard_v1.5_20260523.md"
    effects = set(catalog["control_taxonomy"]["effects"])
    phases = set(catalog["control_taxonomy"]["enforcement_phases"])
    for rule in catalog["rules"]:
        if not rule.get("enabled", True):
            continue
        assert rule.get("standard_ref", "").startswith(catalog["source_standard"])
        assert rule["rule_id"] in standard_text
        assert rule["effect"] in effects
        assert rule["enforcement_phase"] in phases
        if (rule.get("checker") or {}).get("type") == "manual_review":
            assert rule.get("failure_policy")
    for control in catalog.get("manual_review_controls", []):
        assert control.get("standard_ref", "").startswith(catalog["source_standard"])
        control_ref = control["standard_ref"].split("#", 1)[1]
        assert control_ref in standard_text
        assert control["effect"] in effects
        assert control["enforcement_phase"] in phases
        assert control.get("failure_policy")

    controls = _unified_controls(catalog)
    assert len(controls) == 33
    assert set(item["control_id"] for item in catalog["manual_review_controls"]) == {
        "DESIGN-COMPLIANCE-001",
        "ISSUE-GITHUB-SYNC-001",
        "DESIGN-MAIN-001",
        "STD-SYNC-001",
        "INDEPENDENT-CODE-AUDIT-001",
    }
    effect_counts = {effect: sum(item["effect"] == effect for item in controls.values()) for effect in effects}
    assert effect_counts == {"block": 23, "warn": 8, "advisory": 2}


def test_independent_code_audit_control_is_bounded_and_fail_closed() -> None:
    scanner = _load_module()

    catalog = scanner.load_catalog(CATALOG_PATH)
    controls = _unified_controls(catalog)
    control = controls["INDEPENDENT-CODE-AUDIT-001"]

    assert control["failure_policy"] == "block_unreviewed_t2_t3_merge_and_escalate_after_round_2"
    assert {
        "ephemeral_zero_history_readonly_auditor_session",
        "four_ci_blindspot_checks_verified",
        "blocking_findings_include_file_line_counterexample_and_acceptance",
        "r1_exhaustive_freeze_and_r2_delta_only_scope",
        "hard_two_round_cap_escalates_without_sick_merge",
    } <= set(control["required_evidence"])
    auditor_cfg = catalog["agent_execution_defaults"]["independent_code_auditor"]
    assert auditor_cfg["stateless_ephemeral_only"] is True
    assert auditor_cfg["max_auto_rounds"] == 2
    assert auditor_cfg["escalation_state"] == "AUDIT_ESCALATED"
    model_policy = catalog["agent_execution_defaults"]["domain_model_policy"]
    assert model_policy["RESEARCH"] == {"model": "gpt-6.3-astra", "reasoning_effort": "persistent"}
    assert model_policy["ENGINEERING"] == {"model": "gpt-6.2-sol", "reasoning_effort": "high"}
    assert model_policy["AUDIT"] == {"model": "gpt-6.3-astra", "reasoning_effort": "high"}


def test_rdagent_release_identity_control_is_fail_closed() -> None:
    scanner = _load_module()

    catalog = scanner.load_catalog(CATALOG_PATH)
    controls = _unified_controls(catalog)
    control = controls["RDAGENT-RELEASE-IDENTITY-001"]

    assert control["failure_policy"] == "block_release_deploy_restart_and_verified_claims"
    assert {
        "merged_commit_in_target_branch",
        "clean_source_checkout",
        "repository_merge_tree_manifest_match",
        "immutable_release_path",
        "repo_external_rdagent_state_root",
        "deployment_receipt",
        "atomic_current_pointer",
        "separate_source_deploy_restart_runtime_states",
        "rollback_target",
        "no_source_overlay",
    } <= set(control["checker"]["required_evidence"])


def test_worktree_cleanup_evidence_control_is_fail_closed() -> None:
    scanner = _load_module()

    catalog = scanner.load_catalog(CATALOG_PATH)
    control = _unified_controls(catalog)["WORKTREE-CLEANUP-EVIDENCE-001"]

    assert control["effect"] == "block"
    assert control["enforcement_phase"] == "issue_lifecycle"
    assert control["failure_policy"] == (
        "block_cleanup_done_when_durable_or_unknown_artifacts_or_four_state_drift_remain"
    )
    assert {
        "compact_commit_bound_receipt_persisted",
        "runtime_post_restart_receipt_summary_durable_before_local_copy_cleanup",
        "ignored_artifact_manifest_classifies_transient_protected_unknown",
        "active_process_and_path_boundary_preflight",
        "manifest_unchanged_before_purge",
        "path_registration_local_remote_four_state_readback",
    } <= set(control["checker"]["required_evidence"])


def test_restart_controls_and_runtime_target_catalog_fail_closed() -> None:
    scanner = _load_module()
    catalog = scanner.load_catalog(CATALOG_PATH)
    controls = _unified_controls(catalog)

    assert controls["BACKEND-RESTART-OWNERSHIP-001"]["failure_policy"] == (
        "block_process_control_and_runtime_verified_claims"
    )
    assert controls["BUG-RESTART-EFFECTIVE-001"]["failure_policy"] == (
        "block_issue_close_sync_and_verified_claims"
    )

    runtime_catalog = yaml.safe_load(RUNTIME_TARGET_CATALOG_PATH.read_text(encoding="utf-8"))
    assert runtime_catalog["schema_version"] == "aistock_runtime_target_catalog_v1"
    assert runtime_catalog["policy"]["backend_restart_owner"] == "user"
    assert runtime_catalog["policy"]["post_restart_verify_mode"] == "read_only"
    assert runtime_catalog["targets"]["backend-main"]["production_port"] == 8001
    assert runtime_catalog["targets"]["backend-main"]["isolated_validation_ports"] == [8011, 8012]
    assert "start_all_ai_stock.bat" in runtime_catalog["targets"]["backend-main"]["source_globs"]
    assert {
        "backend/services/validation/catalog_integrity.py",
        "backend/services/validation/plan_catalog.py",
        "scripts/aistock_runner_health.py",
        "scripts/configure_aistock_github_runner.ps1",
        "scripts/start_aistock_github_runner.ps1",
        "scripts/supervise_aistock_github_runner.ps1",
    } <= set(runtime_catalog["non_runtime_source_paths"])


def test_windows_backend_launcher_uses_the_aistock_interpreter_in_one_shared_path() -> None:
    text = WINDOWS_LAUNCHER_PATH.read_text(encoding="utf-8")
    helper = (ROOT / "scripts/start_ai_stock.py").read_text(encoding="utf-8")
    assert '"%AISTOCK_BACKEND_PYTHON%" -X utf8 "%AIROOT%scripts\\start_ai_stock.py" %*' in text
    assert '[sys.executable, "-m", "uvicorn", "backend.main:app"' in helper
    assert '"--reload"' not in helper
    assert "where wt.exe >nul 2>nul" in text
    assert "call conda activate AIstock & uvicorn backend.main:app" not in text
    assert " & uvicorn backend.main:app" not in text


def test_windows_backend_launcher_fails_before_startup_when_runtime_paths_are_missing() -> None:
    text = WINDOWS_LAUNCHER_PATH.read_text(encoding="utf-8")

    assert 'set "AISTOCK_CONDA_BAT=C:\\Users\\lc999\\miniconda3\\condabin\\conda.bat"' in text
    assert 'set "AISTOCK_BACKEND_PYTHON=C:\\Users\\lc999\\miniconda3\\envs\\AIstock\\python.exe"' in text
    assert (
        'if not exist "%AISTOCK_CONDA_BAT%" (\n'
        "  echo ERROR: Conda activation script not found: %AISTOCK_CONDA_BAT%\n"
        "  pause\n"
        "  exit /b 1\n"
        ")"
    ) in text
    assert (
        'if not exist "%AISTOCK_BACKEND_PYTHON%" (\n'
        "  echo ERROR: AIstock backend Python not found: %AISTOCK_BACKEND_PYTHON%\n"
        "  pause\n"
        "  exit /b 1\n"
        ")"
    ) in text
    assert text.index('if not exist "%AISTOCK_CONDA_BAT%"') < text.index("scripts\\start_ai_stock.py")
    assert text.index('if not exist "%AISTOCK_BACKEND_PYTHON%"') < text.index("scripts\\start_ai_stock.py")
    assert 'call "%AISTOCK_CONDA_BAT%" activate AIstock\nset "AISTOCK_CONDA_EXIT=%errorlevel%"' in text
    assert (
        'if not "%AISTOCK_CONDA_EXIT%"=="0" (\n'
        "  echo ERROR: AIstock Conda activation failed. Backend not started; other service tabs are independent.\n"
        "  pause\n"
        "  exit /b 1\n"
        ")"
    ) in text
    assert text.index('if not "%AISTOCK_CONDA_EXIT%"=="0"') < text.index("scripts\\start_ai_stock.py")


def test_windows_backend_launcher_has_platform_config_ownership() -> None:
    ownership = FileOwnershipCatalog().match_path("start_all_ai_stock.bat")

    assert ownership.ownership_status == "mapped"
    assert ownership.primary_module == "platform.config"
    assert "platform.api" in ownership.impact_modules
    helper = FileOwnershipCatalog().match_path("scripts/start_ai_stock.py")
    assert helper.primary_module == "platform.api"


@pytest.mark.parametrize(
    "command",
    [
        "Restart-Service backend-api\n",
        "python scripts/_restart_backend.py\n",
        "python backend/main.py\n",
        "uvicorn backend.main:app --port " + str(8000 + 1) + "\n",
        "sc.exe stop backend-api\n",
    ],
)
def test_scanner_blocks_user_backend_process_control_in_client_workflow(
    tmp_path: Path,
    command: str,
) -> None:
    scanner = _load_module()
    command_file = tmp_path / ".claude" / "commands" / "unsafe.md"
    command_file.parent.mkdir(parents=True)
    command_file.write_text(command, encoding="utf-8")

    catalog = scanner.load_catalog(CATALOG_PATH)
    findings = scanner.scan_files([command_file], rules=scanner.compile_rules(catalog), root=tmp_path)

    assert any(finding.rule_id == "BACKEND-RESTART-OWNERSHIP-001" for finding in findings)


def test_scanner_detects_silent_fallback_in_runtime_code(tmp_path: Path) -> None:
    scanner = _load_module()
    runtime_file = tmp_path / "backend" / "services" / "example.py"
    runtime_file.parent.mkdir(parents=True)
    runtime_file.write_text(
        "def run():\n"
        "    try:\n"
        "        do_work()\n"
        "    except Exception:\n"
        "        return []\n",
        encoding="utf-8",
    )

    catalog = scanner.load_catalog(CATALOG_PATH)
    rules = scanner.compile_rules(catalog)
    findings = scanner.scan_files([runtime_file], rules=rules, root=tmp_path)

    assert any(finding.rule_id == "ERR-FALLBACK-001" for finding in findings)


def test_scanner_respects_rule_exclude_globs_for_tests(tmp_path: Path) -> None:
    scanner = _load_module()
    test_file = tmp_path / "backend" / "tests" / "test_example.py"
    test_file.parent.mkdir(parents=True)
    test_file.write_text(
        "def test_fixture():\n"
        "    try:\n"
        "        raise RuntimeError()\n"
        "    except Exception:\n"
        "        return []\n",
        encoding="utf-8",
    )

    catalog = scanner.load_catalog(CATALOG_PATH)
    rules = scanner.compile_rules(catalog)
    findings = scanner.scan_files([test_file], rules=rules, root=tmp_path)

    assert not any(finding.rule_id == "ERR-FALLBACK-001" for finding in findings)


def test_trading_fallback_guardrail_ignores_test_file_names(tmp_path: Path) -> None:
    scanner = _load_module()
    test_file = tmp_path / "backend" / "tests" / "selection_center" / "test_price_guidance.py"
    test_file.parent.mkdir(parents=True)
    test_file.write_text(
        "def test_missing_signal_ref_price_degrades_without_default_price():\n"
        "    assert True\n",
        encoding="utf-8",
    )

    catalog = scanner.load_catalog(CATALOG_PATH)
    rules = scanner.compile_rules(catalog)
    findings = scanner.scan_files([test_file], rules=rules, root=tmp_path)

    assert not any(finding.rule_id == "TRADING-FALLBACK-001" for finding in findings)


def test_scanner_detects_root_pollution_by_path(tmp_path: Path) -> None:
    scanner = _load_module()
    root_script = tmp_path / "one_off_debug.py"
    root_script.write_text("print('debug')\n", encoding="utf-8")

    catalog = scanner.load_catalog(CATALOG_PATH)
    rules = scanner.compile_rules(catalog)
    findings = scanner.scan_files([root_script], rules=rules, root=tmp_path)

    assert any(finding.rule_id == "ROOT-POLLUTION-001" for finding in findings)


def test_scanner_allows_root_agents_authority_file(tmp_path: Path) -> None:
    scanner = _load_module()
    agents_file = tmp_path / "AGENTS.md"
    agents_file.write_text("# Repository instructions\n", encoding="utf-8")

    catalog = scanner.load_catalog(CATALOG_PATH)
    findings = scanner.scan_files([agents_file], rules=scanner.compile_rules(catalog), root=tmp_path)

    assert not any(
        finding.rule_id in {"ROOT-POLLUTION-001", "DOC-LOCATION-001"}
        for finding in findings
    )


def test_scanner_allows_debug_tools_one_off_scripts(tmp_path: Path) -> None:
    scanner = _load_module()
    debug_script = tmp_path / "debug_tools" / "qe" / "20260504_issue" / "one_off_debug.py"
    debug_script.parent.mkdir(parents=True)
    debug_script.write_text("print('debug')\n", encoding="utf-8")

    catalog = scanner.load_catalog(CATALOG_PATH)
    rules = scanner.compile_rules(catalog)
    findings = scanner.scan_files([debug_script], rules=rules, root=tmp_path)

    assert not any(finding.rule_id == "ROOT-POLLUTION-001" for finding in findings)


def test_scanner_detects_concat_inside_loop_without_backtracking(tmp_path: Path) -> None:
    scanner = _load_module()
    runtime_file = tmp_path / "scripts" / "build_large_dataset.py"
    runtime_file.parent.mkdir(parents=True)
    runtime_file.write_text(
        "import pandas as pd\n\n"
        "def build(parts):\n"
        "    out = pd.DataFrame()\n"
        "    for part in parts:\n"
        "        frame = load(part)\n"
        "        out = pd.concat([out, frame])\n"
        "    return out\n",
        encoding="utf-8",
    )

    catalog = scanner.load_catalog(CATALOG_PATH)
    rules = scanner.compile_rules(catalog)
    findings = scanner.scan_files([runtime_file], rules=rules, root=tmp_path)

    assert any(finding.rule_id == "MEMORY-DATAFRAME-001" for finding in findings)


def test_git_changed_files_uses_utf8_for_unicode_paths(tmp_path: Path, monkeypatch) -> None:
    scanner = _load_module()

    def fake_check_output(args, **kwargs):
        assert kwargs["encoding"] == "utf-8"
        assert kwargs["errors"] == "replace"
        if args[:3] == ["git", "diff", "--name-only"]:
            return "docs/鍒嗘瀽鎶ュ憡.md\n"
        return "scripts/娴嬭瘯鑴氭湰.py\n"

    monkeypatch.setattr(scanner.subprocess, "check_output", fake_check_output)

    paths = scanner.git_changed_files(tmp_path)

    assert [path.relative_to(tmp_path).as_posix() for path in paths] == [
        "docs/鍒嗘瀽鎶ュ憡.md",
        "scripts/娴嬭瘯鑴氭湰.py",
    ]


def test_git_staged_files_uses_cached_diff_only(tmp_path: Path, monkeypatch) -> None:
    scanner = _load_module()

    def fake_check_output(args, **kwargs):
        assert args[:4] == ["git", "diff", "--cached", "--name-only"]
        assert kwargs["encoding"] == "utf-8"
        return "backend/services/new_feature.py\n"

    monkeypatch.setattr(scanner.subprocess, "check_output", fake_check_output)

    paths = scanner.git_staged_files(tmp_path)

    assert [path.relative_to(tmp_path).as_posix() for path in paths] == ["backend/services/new_feature.py"]


def test_changed_line_filter_ignores_unchanged_baseline_findings(tmp_path: Path) -> None:
    scanner = _load_module()
    findings = [
        scanner.Finding(
            rule_id="ERR-FALLBACK-001",
            title="Broad exception handlers must not return fake success or defaults",
            severity="P0",
            category="error_handling",
            file="backend/main.py",
            line=90,
            message="Broad exception handlers must not return fake success or defaults",
            remediation="Fail fast.",
            baseline_policy="block_new_only",
            fingerprint="old90",
        ),
        scanner.Finding(
            rule_id="ERR-FALLBACK-001",
            title="Broad exception handlers must not return fake success or defaults",
            severity="P0",
            category="error_handling",
            file="backend/main.py",
            line=504,
            message="Broad exception handlers must not return fake success or defaults",
            remediation="Fail fast.",
            baseline_policy="block_new_only",
            fingerprint="new504",
        ),
    ]

    filtered = scanner.filter_findings_to_changed_lines(
        findings,
        {"backend/main.py": {504}},
    )

    assert [finding.fingerprint for finding in filtered] == ["new504"]


def test_changed_line_numbers_handles_pure_insertion_hunks(tmp_path: Path, monkeypatch) -> None:
    scanner = _load_module()

    def fake_git_output(args, root):
        assert args[:3] == ["git", "diff", "--unified=0"]
        return (
            "diff --git a/backend/main.py b/backend/main.py\n"
            "--- a/backend/main.py\n"
            "+++ b/backend/main.py\n"
            "@@ -506,0 +507,2 @@ def create_app() -> FastAPI:\n"
            "+    app.include_router(paper_trading_v2.router, prefix=\"/api/v1\")\n"
            "+    app.include_router(simulation_runtime.router, prefix=\"/api/v1\")\n"
        )

    monkeypatch.setattr(scanner, "_git_output", fake_git_output)

    changed = scanner._changed_line_numbers(
        tmp_path,
        [tmp_path / "backend" / "main.py"],
        staged=True,
    )

    assert changed == {"backend/main.py": {507, 508}}


def test_baseline_status_and_new_only_blocking(tmp_path: Path) -> None:
    scanner = _load_module()
    finding = scanner.Finding(
        rule_id="ERR-FALLBACK-001",
        title="Broad exception handlers must not return fake success or defaults",
        severity="P0",
        category="error_handling",
        file="backend/services/example.py",
        line=10,
        message="Broad exception handlers must not return fake success or defaults",
        remediation="Fail fast.",
        baseline_policy="block_new_only",
        fingerprint="abc123",
    )
    baseline_json = tmp_path / "baseline.json"
    baseline_json.write_text(json.dumps({"findings": [{"fingerprint": "abc123"}]}), encoding="utf-8")

    baseline_fingerprints = scanner.load_baseline_fingerprints(baseline_json)
    classified = scanner.apply_baseline_status([finding], baseline_fingerprints)

    assert classified[0].baseline_status == "baseline"
    assert scanner.blocking_findings(classified, "P1", fail_new_only=True) == []
    assert scanner.blocking_findings(classified, "P1", fail_new_only=False) == classified


def test_only_block_effect_can_fail_the_gate() -> None:
    scanner = _load_module()
    common = {
        "title": "Repository placement finding",
        "severity": "P1",
        "category": "repository_hygiene",
        "file": "AGENTS.md",
        "line": 1,
        "message": "Repository placement finding",
        "remediation": "Review placement.",
        "baseline_policy": "block_new_only",
        "baseline_status": "new",
    }
    block = scanner.Finding(rule_id="BLOCK-001", fingerprint="block", effect="block", **common)
    warn = scanner.Finding(rule_id="WARN-001", fingerprint="warn", effect="warn", **common)
    advisory = scanner.Finding(rule_id="ADVISORY-001", fingerprint="advisory", effect="advisory", **common)

    assert scanner.blocking_findings([block, warn, advisory], "P1", fail_new_only=True) == [block]
    assert warn.to_dict()["effect"] == "warn"


def test_missing_baseline_marks_findings_as_new() -> None:
    scanner = _load_module()
    finding = scanner.Finding(
        rule_id="ERR-FALLBACK-001",
        title="Broad exception handlers must not return fake success or defaults",
        severity="P0",
        category="error_handling",
        file="backend/services/example.py",
        line=10,
        message="Broad exception handlers must not return fake success or defaults",
        remediation="Fail fast.",
        baseline_policy="block_new_only",
        fingerprint="new123",
    )

    classified = scanner.apply_baseline_status([finding], set())

    assert classified[0].baseline_status == "new"
    assert scanner.blocking_findings(classified, "P1", fail_new_only=True) == classified


def test_guardrail_scope_summary_classifies_repository_areas() -> None:
    scanner = _load_module()

    assert scanner._finding_scope("backend/services/example.py") == "runtime_or_pipeline"
    assert scanner._finding_scope("scripts/aistock_guardrail_scan.py") == "runtime_or_pipeline"
    assert scanner._finding_scope("frontend/src/app/page.tsx") == "frontend_runtime"
    assert scanner._finding_scope("tests/aistock_validation/catalog/test_plans.yaml") == "config_or_metadata"
    assert scanner._finding_scope("backend/tests/test_example.py") == "test_or_validation"
    assert scanner._finding_scope("docs/architecture/legacy.md") == "docs_or_historical"


def test_guardrail_summarize_includes_scope_visibility_without_changing_blocking() -> None:
    scanner = _load_module()
    findings = [
        scanner.Finding(
            rule_id="ERR-FALLBACK-001",
            title="Broad exception handlers must not return fake success or defaults",
            severity="P0",
            category="error_handling",
            file="backend/services/example.py",
            line=10,
            message="Broad exception handlers must not return fake success or defaults",
            remediation="Fail fast.",
            baseline_policy="block_new_only",
            fingerprint="runtime",
            baseline_status="new",
        ),
        scanner.Finding(
            rule_id="ARCH-WSL-001",
            title="Historical WSL path reference",
            severity="P2",
            category="portability",
            file="docs/architecture/legacy.md",
            line=3,
            message="Historical WSL path reference",
            remediation="Classify before remediation.",
            baseline_policy="block_new_only",
            fingerprint="docs",
            baseline_status="baseline",
        ),
    ]

    summary = scanner.summarize(findings)

    assert summary["by_effect"] == {"block": 2}
    assert summary["by_scope"] == {"docs_or_historical": 1, "runtime_or_pipeline": 1}
    assert summary["by_scope_and_severity"]["runtime_or_pipeline"]["P0"] == 1
    assert summary["top_runtime_or_pipeline_rules"] == [{"rule_id": "ERR-FALLBACK-001", "count": 1}]
    assert scanner.blocking_findings(findings, "P1", fail_new_only=True) == [findings[0]]


def test_scanner_writes_json_and_markdown_summary(tmp_path: Path) -> None:
    scanner = _load_module()
    runtime_file = tmp_path / "backend" / "services" / "example.py"
    runtime_file.parent.mkdir(parents=True)
    runtime_file.write_text(
        "def run():\n"
        "    try:\n"
        "        do_work()\n"
        "    except Exception:\n"
        "        pass\n",
        encoding="utf-8",
    )
    json_path = tmp_path / "result.json"
    md_path = tmp_path / "summary.md"

    catalog = scanner.load_catalog(CATALOG_PATH)
    rules = scanner.compile_rules(catalog)
    findings = scanner.scan_files([runtime_file], rules=rules, root=tmp_path)
    findings = scanner.apply_baseline_status(findings, set())
    scanner.write_json(
        json_path,
        findings=findings,
        files_scanned=1,
        mode="unit_test",
        fail_on_severity="P1",
        fail_new_only=True,
    )
    scanner.write_summary_md(md_path, findings=findings, files_scanned=1, mode="unit_test", max_findings=10)

    payload = json.loads(json_path.read_text(encoding="utf-8"))
    summary = md_path.read_text(encoding="utf-8")
    assert payload["schema_version"] == "aistock_guardrail_scan_result_v1"
    assert payload["gate"]["status"] == "failed"
    assert payload["summary"]["by_baseline_status"]["new"] >= 1
    assert payload["summary"]["by_effect"]["block"] >= 1
    assert payload["summary"]["by_scope"]["runtime_or_pipeline"] >= 1
    assert payload["summary"]["total_findings"] >= 1
    assert "AIstock Guardrail Baseline Scan" in summary
    assert "Summary By Baseline Status" in summary
    assert "Summary By Effect" in summary
    assert "Summary By Scope" in summary
    assert "Top Runtime Or Pipeline Rules" in summary
    assert "ERR-FALLBACK-001" in summary


def test_success_stdout_is_compact_when_details_are_artifacts(capsys) -> None:
    scanner = _load_module()
    finding = scanner.Finding(
        rule_id="ARCH-WSL-001",
        title="Historical WSL path reference",
        severity="P2",
        category="portability",
        file="docs/architecture/legacy.md",
        line=3,
        message="Historical WSL path reference",
        remediation="Classify before remediation.",
        baseline_policy="block_new_only",
        fingerprint="docs",
        baseline_status="baseline",
    )

    scanner.print_stdout_summary(
        findings=[finding],
        blocked=[],
        files_scanned=1,
        mode="unit_test",
        output_json="tmp/validation/guardrails/example.json",
        summary_md="tmp/validation/guardrails/example.md",
        verbose_findings=False,
        max_stdout_findings=80,
    )

    stdout = capsys.readouterr().out
    assert "ARCH-WSL-001 docs/architecture/legacy.md" not in stdout
    assert "findings=1, blocking=0" in stdout
    assert "details=tmp/validation/guardrails/example.json,tmp/validation/guardrails/example.md" in stdout


def test_failure_stdout_prints_only_blocking_findings(capsys) -> None:
    scanner = _load_module()
    baseline = scanner.Finding(
        rule_id="ARCH-WSL-001",
        title="Historical WSL path reference",
        severity="P2",
        category="portability",
        file="docs/architecture/legacy.md",
        line=3,
        message="Historical WSL path reference",
        remediation="Classify before remediation.",
        baseline_policy="block_new_only",
        fingerprint="docs",
        baseline_status="baseline",
    )
    blocking = scanner.Finding(
        rule_id="ERR-FALLBACK-001",
        title="Broad exception handlers must not return fake success or defaults",
        severity="P0",
        category="error_handling",
        file="backend/services/example.py",
        line=10,
        message="Broad exception handlers must not return fake success or defaults",
        remediation="Fail fast.",
        baseline_policy="block_new_only",
        fingerprint="runtime",
        baseline_status="new",
    )

    scanner.print_stdout_summary(
        findings=[baseline, blocking],
        blocked=[blocking],
        files_scanned=2,
        mode="unit_test",
        output_json=None,
        summary_md=None,
        verbose_findings=False,
        max_stdout_findings=80,
    )

    stdout = capsys.readouterr().out
    assert "ERR-FALLBACK-001 backend/services/example.py" in stdout
    assert "ARCH-WSL-001 docs/architecture/legacy.md" not in stdout
    assert "findings=2, blocking=1" in stdout


def test_content_anchored_baseline_tolerates_line_drift_and_blocks_extra_or_changed(tmp_path: Path) -> None:
    scanner = _load_module()
    rules = scanner.compile_rules(scanner.load_catalog(CATALOG_PATH))
    target = tmp_path / "backend" / "services" / "drift.py"
    target.parent.mkdir(parents=True)
    target.write_text("def run():\n    try:\n        work()\n    except Exception:\n        return []\n", encoding="utf-8")
    baseline_json = tmp_path / "baseline.json"
    scanner.write_json(baseline_json, findings=scanner.scan_files([target], rules=rules, root=tmp_path), files_scanned=1, mode="baseline")
    index = scanner.load_baseline_index(baseline_json)

    # Shift existing baselined violation down by 10 comment lines -> no false positive.
    target.write_text("# comment\n" * 10 + target.read_text(encoding="utf-8"), encoding="utf-8")
    shifted = scanner.apply_baseline_status(scanner.scan_files([target], rules=rules, root=tmp_path), index)
    assert len(shifted) == 1 and shifted[0].baseline_status == "baseline"
    assert scanner.blocking_findings(shifted, "P1", fail_new_only=True) == []

    # Add a second identical violation -> multiset count exceeds baseline -> fail-closed block.
    target.write_text(
        target.read_text(encoding="utf-8") + "def run2():\n    try:\n        work()\n    except Exception:\n        return []\n",
        encoding="utf-8",
    )
    duplicated = scanner.apply_baseline_status(scanner.scan_files([target], rules=rules, root=tmp_path), index)
    assert len(scanner.blocking_findings(duplicated, "P1", fail_new_only=True)) == 1

    # Replace baselined line in-place with a different violation -> fail-closed block.
    target.write_text("def run():\n    try:\n        work()\n    except Exception:\n        pass\n", encoding="utf-8")
    replaced = scanner.apply_baseline_status(scanner.scan_files([target], rules=rules, root=tmp_path), index)
    assert len(scanner.blocking_findings(replaced, "P1", fail_new_only=True)) == 1


def test_diff_base_scopes_to_changed_hunks_and_catches_new_or_collapsed_violations(tmp_path: Path, monkeypatch) -> None:
    import subprocess

    scanner = _load_module()
    def git(*args: str) -> str:
        return subprocess.check_output(["git", *args], cwd=tmp_path, text=True, encoding="utf-8")

    git("init")
    git("config", "user.email", "ci@example.com")
    git("config", "user.name", "CI")
    src = tmp_path / "backend" / "services" / "sample.py"
    src.parent.mkdir(parents=True)
    src.write_text(
        "def legacy():\n    try:\n        a()\n    except Exception:\n        pass\n"
        "def safe():\n    try:\n        b()\n    except Exception:\n        log()\n        return []\n",
        encoding="utf-8",
    )
    git("add", ".")
    git("commit", "-m", "base")
    base_sha = git("rev-parse", "HEAD").strip()

    # Pure line-number drift above legacy violation: 0 blocking findings in --diff-base mode.
    src.write_text("# shift\n" * 10 + src.read_text(encoding="utf-8"), encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", ["aistock_guardrail_scan.py", "backend/services/sample.py", "--catalog", str(CATALOG_PATH), "--diff-base", base_sha, "--fail-on-severity", "P1"])
    assert scanner.main() == 0

    # Deleting log() collapses safe() into a new silent fallback -> fail-closed block.
    src.write_text(src.read_text(encoding="utf-8").replace("        log()\n", ""), encoding="utf-8")
    assert scanner.main() == 1

    # Untracked new file with violation -> fail-closed block.
    new_file = tmp_path / "backend" / "services" / "untracked_bad.py"
    new_file.write_text("def bad():\n    try:\n        x()\n    except Exception:\n        pass\n", encoding="utf-8")
    monkeypatch.setattr(sys, "argv", ["aistock_guardrail_scan.py", "backend/services/untracked_bad.py", "--catalog", str(CATALOG_PATH), "--diff-base", base_sha, "--fail-on-severity", "P1"])
    assert scanner.main() == 1


def test_legacy_six_rule_parity_covers_chinese_fallback_and_case_insensitive_paths(tmp_path: Path) -> None:
    scanner = _load_module()
    rules = scanner.compile_rules(scanner.load_catalog(CATALOG_PATH))
    src = tmp_path / "backend" / "services" / "parity.py"
    src.parent.mkdir(parents=True)
    src.write_text(
        'UNC = r"\\\\WSL$\\Ubuntu\\data"\n'
        'LOCAL = r"c:\\users\\demo\\file.txt"\n'
        'NOTE = "分钟行情缺失时降级为日频计算"\n'
        "def run():\n    try:\n        work()\n    except Exception:\n        return [];\n",
        encoding="utf-8",
    )
    cfg = tmp_path / "config" / "service.yml"
    cfg.parent.mkdir(parents=True)
    cfg.write_text(
        'token: "abcdefgh"\n'
        'path: "\\\\wsl$\\Ubuntu\\data"\n'
        'mode: "# 降级到日频"\n'
        "except Exception:\n    return [];\n",
        encoding="utf-8",
    )
    py_ids = {f.rule_id for f in scanner.scan_files([src], rules=rules, root=tmp_path)}
    cfg_ids = {f.rule_id for f in scanner.scan_files([cfg], rules=rules, root=tmp_path)}
    assert {"ARCH-WSL-001", "CONFIG-HARDCODE-001", "TRADING-FALLBACK-001", "ERR-FALLBACK-001"} <= py_ids
    assert {"ARCH-WSL-001", "CONFIG-HARDCODE-001", "TRADING-FALLBACK-001", "ERR-FALLBACK-001"} <= cfg_ids


def test_diff_base_legacy_and_content_baselines_block_replacement_and_duplicates(tmp_path: Path, monkeypatch) -> None:
    import subprocess

    scanner = _load_module()
    rules = scanner.compile_rules(scanner.load_catalog(CATALOG_PATH))
    def git(*args: str) -> str:
        return subprocess.check_output(["git", *args], cwd=tmp_path, text=True, encoding="utf-8")

    git("init")
    git("config", "user.email", "ci@example.com")
    git("config", "user.name", "CI")
    src = tmp_path / "backend" / "services" / "guarded.py"
    src.parent.mkdir(parents=True)
    base_code = 'TOKEN = "abcdefgh"\ndef run():\n    try:\n        work()\n    except Exception:\n        return []\n'
    src.write_text(base_code, encoding="utf-8")
    git("add", ".")
    git("commit", "-m", "base")
    base_sha = git("rev-parse", "HEAD").strip()

    # Build BOTH a legacy baseline (no content_fingerprint) and a content-aware baseline.
    base_findings = scanner.scan_files([src], rules=rules, root=tmp_path)
    modern_bl = tmp_path / "modern_baseline.json"
    scanner.write_json(modern_bl, findings=base_findings, files_scanned=1, mode="baseline")
    legacy_bl = tmp_path / "legacy_baseline.json"
    legacy_payload = json.loads(modern_bl.read_text(encoding="utf-8"))
    for item in legacy_payload["findings"]:
        item.pop("content_fingerprint", None)
    legacy_bl.write_text(json.dumps(legacy_payload), encoding="utf-8")
    monkeypatch.chdir(tmp_path)

    def run_cli(bl_path: Path) -> int:
        monkeypatch.setattr(
            sys, "argv",
            ["aistock_guardrail_scan.py", "backend/services/guarded.py", "--catalog", str(CATALOG_PATH),
             "--diff-base", base_sha, "--baseline-json", str(bl_path), "--fail-new-only", "--fail-on-severity", "P1"],
        )
        return scanner.main()

    # 1) Legacy baseline: in-place replacement (return [] -> return True) MUST block.
    src.write_text(base_code.replace("return []", "return True"), encoding="utf-8")
    assert run_cli(legacy_bl) == 1

    # 2) Duplicate appended below original -> MUST block for BOTH modern and legacy baselines.
    src.write_text(base_code + 'TOKEN = "abcdefgh"\n', encoding="utf-8")
    assert run_cli(modern_bl) == 1
    assert run_cli(legacy_bl) == 1

    # 3) Duplicate prepended above original (shifting original down) -> MUST block for BOTH baselines.
    src.write_text('TOKEN = "abcdefgh"\n' + base_code, encoding="utf-8")
    assert run_cli(modern_bl) == 1
    assert run_cli(legacy_bl) == 1

    # 4) Pure comment shift above untouched original -> MUST pass for BOTH baselines.
    src.write_text("# comment\n" * 5 + base_code, encoding="utf-8")
    assert run_cli(modern_bl) == 0
    assert run_cli(legacy_bl) == 0


def test_diff_base_handles_unicode_quoted_paths_empty_additions_and_pure_renames(tmp_path: Path, monkeypatch) -> None:
    import subprocess

    scanner = _load_module()
    # Direct parser check: quoted UTF-8 path after ASCII file + added line starting with "++ " ("+++ x").
    diff_text = (
        "diff --git a/backend/a.py b/backend/a.py\n--- a/backend/a.py\n+++ b/backend/a.py\n"
        "@@ -1,0 +2,2 @@\n+++ x\n+y = 1\n"
        'diff --git "a/backend/\\347\\255\\226\\347\\225\\245.py" "b/backend/\\347\\255\\226\\347\\225\\245.py"\n'
        '--- /dev/null\n+++ "b/backend/\\347\\255\\226\\347\\225\\245.py"\n@@ -0,0 +1,1 @@\n+token = "abcdefgh"\n'
    )
    changed, new_files = scanner._parse_diff_changed_lines(diff_text)
    assert changed == {"backend/a.py": {2, 3}, "backend/策略.py": {1}}
    assert new_files == {"backend/策略.py"}
    assert scanner._unquote_git_path('"backend/\\347\\255\\226\\347\\225\\245.py"') == "backend/策略.py"

    def git(*args: str) -> str:
        return subprocess.check_output(["git", *args], cwd=tmp_path, text=True, encoding="utf-8")

    git("init")
    git("config", "user.email", "ci@example.com")
    git("config", "user.name", "CI")
    clean = tmp_path / "backend" / "services" / "clean.py"
    clean.parent.mkdir(parents=True)
    clean.write_text("VALUE = 1\n", encoding="utf-8")
    git("add", ".")
    git("commit", "-m", "base")
    base_sha = git("rev-parse", "HEAD").strip()
    monkeypatch.chdir(tmp_path)

    def run_for(*rel_paths: str) -> int:
        monkeypatch.setattr(
            sys, "argv",
            ["aistock_guardrail_scan.py", *rel_paths, "--catalog", str(CATALOG_PATH),
             "--diff-base", base_sha, "--fail-on-severity", "P1"],
        )
        return scanner.main()

    # Tracked Unicode file + empty root file + pure rename to root + untracked Unicode file.
    tracked_uni = tmp_path / "backend" / "策略.py"
    tracked_uni.write_text('token = "abcdefgh"\n', encoding="utf-8")
    empty_root = tmp_path / "scratch.py"
    empty_root.write_text("", encoding="utf-8")
    git("add", "backend/策略.py", "scratch.py")
    git("mv", "backend/services/clean.py", "renamed_root.py")
    git("commit", "-m", "edge cases")
    untracked_uni = tmp_path / "backend" / "未跟踪.py"
    untracked_uni.write_text('token = "abcdefgh"\n', encoding="utf-8")

    assert run_for("backend/策略.py") == 1
    assert run_for("backend/未跟踪.py") == 1
    assert run_for("scratch.py") == 1
    assert run_for("renamed_root.py") == 1
