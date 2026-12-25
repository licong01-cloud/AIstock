from __future__ import annotations

import json
import os
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import noxfile  # noqa: E402


def _reset_nox_env_loader(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(noxfile, "_VALIDATION_ENV_LOADED", False)


@pytest.mark.parametrize("workers", [4, 6])
def test_offline_shards_cover_all_files_once_keep_fixtures_and_are_stable(tmp_path, monkeypatch, workers):
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)
    expected = []
    for index in range(13):
        path = tmp_path / "tests" / f"test_{index}.py"
        path.parent.mkdir(exist_ok=True)
        path.write_text("# fixture\n" * (index + 1), encoding="utf8")
        expected.append(path.relative_to(tmp_path).as_posix())
    groups = noxfile._pytest_file_shards(("tests", "tests"), workers=workers)
    flattened = [path for group in groups for path in group]
    assert len(groups) == workers and sorted(flattened) == sorted(expected)
    assert len(flattened) == len(set(flattened))
    assert groups == noxfile._pytest_file_shards(("tests",), workers=workers)
    with pytest.raises(RuntimeError, match="no test files"):
        noxfile._pytest_file_shards(("missing",))


@pytest.mark.parametrize("workers", [1, 2, 6])
def test_measured_long_tail_cost_balances_without_losing_files_or_module_fixtures(tmp_path, monkeypatch, workers):
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)
    long_tail = "tests/test_long_tail.py"
    paths = [long_tail, *[f"tests/test_fast_{i}.py" for i in range(9)]]
    for index, relative in enumerate(paths):
        path = tmp_path / relative
        path.parent.mkdir(exist_ok=True)
        path.write_text("# fixture\n", encoding="utf-8")
    costs = {long_tail: 12}
    groups = noxfile._pytest_file_shards(("tests", "tests"), workers=workers, cost_multipliers=costs)
    assert sorted(path for group in groups for path in group) == sorted(paths)
    assert len(groups) == workers
    assert groups == noxfile._pytest_file_shards(("tests",), workers=workers, cost_multipliers=costs)
    if workers > 1:
        assert [long_tail] in groups
    with pytest.raises(RuntimeError, match="absent"):
        noxfile._pytest_file_shards(("tests",), cost_multipliers={"tests/test_missing.py": 12})
    with pytest.raises(ValueError, match="worker"):
        noxfile._pytest_file_shards(("tests",), workers=0)


@pytest.mark.parametrize("value", [0, -1, True, float("nan"), 1.5])
def test_invalid_shard_cost_is_rejected(tmp_path, monkeypatch, value):
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)
    (tmp_path / "test_cost.py").touch()
    with pytest.raises(ValueError, match="positive integer"):
        noxfile._pytest_file_shards((".",), cost_multipliers={"test_cost.py": value})


@pytest.mark.parametrize("fault", [None, "failed", "empty", "coverage_missing"])
def test_offline_shards_isolate_receipts_preserve_failures_and_enforce_union_coverage(tmp_path, monkeypatch, fault):
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)
    monkeypatch.setenv(noxfile.NIGHTLY_SESSION_RUNNER_ENV, "1")
    for index in range(4):
        (tmp_path / f"test_{index}.py").touch()
    env = {"AISTOCK_TEST_PLAN": "hmm_risk_backend", "OMP_NUM_THREADS": "1",
           "AISTOCK_TEST_METRICS_RECEIPT": str(tmp_path / "metrics.jsonl"),
           "AISTOCK_TEST_DIAGNOSTICS_RECEIPT": str(tmp_path / "failures.jsonl")}
    calls = []
    def run(command, **kwargs):
        worker = kwargs["env"]
        assert command[:3] == [sys.executable, "-m", "pytest"]
        assert "--cov-fail-under=0" in command and "--cov-branch" in command
        temporary = Path(next(arg.split("=", 1)[1] for arg in command if arg.startswith("--basetemp=")))
        assert temporary.parent.parent == tmp_path.parent and temporary.parent.name.startswith("aistock-pytest-")
        assert not temporary.is_relative_to(tmp_path) and len(str(temporary)) < 240
        assert all(worker[key] == str(temporary.parent) for key in ("TEMP", "TMP", "TMPDIR"))
        assert kwargs["cwd"] == tmp_path and worker["OMP_NUM_THREADS"] == "1"
        Path(worker["AISTOCK_TEST_METRICS_RECEIPT"]).write_text('{"executed_items":1}\n', encoding="utf8")
        if fault != "coverage_missing":
            Path(worker["COVERAGE_FILE"]).touch()
        junit = next(arg.split("=", 1)[1] for arg in command if arg.startswith("--junitxml="))
        Path(junit).write_text('<testsuites><testsuite tests="1"/></testsuites>', encoding="utf8")
        calls.append(command)
        return subprocess.CompletedProcess(command, 1 if fault == "failed" else 5 if fault == "empty" else 0)
    monkeypatch.setattr(noxfile.subprocess, "run", run)
    class Session:
        def error(self, message):
            raise RuntimeError(message)
        def run(self, *args, **kwargs):
            calls.append(args)
    if fault:
        with pytest.raises(RuntimeError, match="coverage receipt missing" if fault == "coverage_missing" else "shard failed"):
            noxfile._run_nightly_pytest_shards(Session(), (".",), ("--cov=sample", "--cov-branch"), env,
                                               coverage_file=tmp_path / ".coverage")
        assert len(calls) == 4
    else:
        assert noxfile._run_nightly_pytest_shards(Session(), (".",), ("--cov=sample", "--cov-branch"), env,
                                                  coverage_file=tmp_path / ".coverage")
        assert len(calls) == 7
        assert "combine" in calls[4] and "xml" in calls[5] and "--fail-under=70" in calls[6]
        assert len(noxfile.ElementTree.parse(tmp_path / "junit.xml").getroot()) == 4
    assert len((tmp_path / "metrics.jsonl").read_text().splitlines()) == 4
    assert "COVERAGE_FILE" not in env


def test_offline_sharding_never_changes_local_or_pr_execution(monkeypatch):
    monkeypatch.delenv(noxfile.NIGHTLY_SESSION_RUNNER_ENV, raising=False)
    monkeypatch.setattr(noxfile, "_pytest_file_shards", lambda *_: pytest.fail("local run was sharded"))
    assert noxfile._run_nightly_pytest_shards(object(), (), (), {}) is False


def test_advisory_full_shards_keep_roots_workers_numeric_limits_and_X_output_contract(monkeypatch):
    monkeypatch.setattr(noxfile, "_env", lambda env: env)
    calls = []
    monkeypatch.setattr(noxfile, "_run_nightly_pytest_shards", lambda *args, **kwargs: calls.append((args, kwargs)) or True)
    class Session:
        name = "advisory_modeling_backend"
        def run(self, *args, **kwargs):
            pytest.fail("complete regression escaped its shard runner")
    roots = ("backend/tests/advisory_modeling", "backend/tests/advisory_model_first")
    noxfile._run_pytest(Session(), *roots, "-q")
    args, options = calls[0]
    assert args[1] == roots and args[2] == ("-q",) and options == {"workers": 6}
    assert all(args[3][key] == "1" for key in noxfile.HMM_TEST_NUMERIC_ENV)
    assert noxfile._offline_fixture_parent(Session.name) == (Path("X:/") if os.name == "nt" else Path("/mnt/x"))
    assert noxfile._offline_fixture_parent("hmm_risk_backend") == noxfile.ROOT.parent


def test_simulation_full_matrix_shards_only_primary_roots_and_retains_tail_regression(monkeypatch):
    monkeypatch.setattr(noxfile, "_env", lambda env: env)
    shards, direct = [], []
    monkeypatch.setattr(noxfile, "_run_nightly_pytest_shards", lambda *args, **kwargs: shards.append((args, kwargs)) or True)
    class Session:
        name = "simulation_core_l2"
        def run(self, *args, **kwargs):
            direct.append((args, kwargs))
    noxfile.simulation_core_l2(Session())
    assert len(shards) == 1
    args, options = shards[0]
    assert args[1] == (
        "backend/tests/simulation_runtime", "backend/tests/simulation_architecture",
        "backend/tests/simulation_data", "backend/tests/simulation_signal",
        "backend/tests/simulation_execution",
    )
    assert args[2] == ("-q", "-p", "no:cacheprovider") and options == {"workers": 4}
    assert args[3] == {"AISTOCK_TEST_PLAN": "simulation_core_l2"}
    assert direct[0][0][:3] == ("python", "-m", "compileall")
    tail = direct[1][0]
    assert tail[:3] == ("python", "-m", "pytest")
    assert "backend/tests/e2e/test_paper_v2_qe_candidate_platform_devdb.py" in tail
    assert "backend/tests/trading_core/sim_gateway/test_sim_gateway_unit.py" in tail
    assert "backend/tests/advisory_phase1/test_stage_trace.py" in tail
    assert "backend/tests/qmt_strategy_ledger/test_repository.py" in tail
    assert "backend/tests/qmt_strategy_ledger/test_order_service_preflight.py" in tail
    assert "backend/tests/test_data_quality_smoke_env.py" in tail
    assert not any("miniqmt" in target for target in tail)
    assert len(direct) == 2


def test_qlib_data_backend_shards_mixed_file_and_directory_targets_only_in_nightly(tmp_path, monkeypatch):
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)
    (tmp_path / "pkg").mkdir()
    for rel in ("pkg/test_dir_a.py", "pkg/test_dir_b.py", "test_single_a.py", "test_single_b.py"):
        (tmp_path / rel).write_text("# fixture\n", encoding="utf-8")
    groups = noxfile._pytest_file_shards(
        ("pkg", "test_single_a.py", "test_single_b.py", "test_single_a.py"), workers=2,
    )
    flattened = [path for group in groups for path in group]
    assert sorted(flattened) == ["pkg/test_dir_a.py", "pkg/test_dir_b.py", "test_single_a.py", "test_single_b.py"]
    assert len(flattened) == len(set(flattened))

    monkeypatch.setattr(noxfile, "_env", lambda env: env)
    monkeypatch.setattr(noxfile, "_direct_neighbor_pr_targets", lambda **_: None)
    shards = []
    monkeypatch.setattr(noxfile, "_run_nightly_pytest_shards", lambda *args, **kwargs: shards.append((args, kwargs)) or True)
    class Session:
        name = "qlib_data_backend"
        def run(self, *args, **kwargs):
            pytest.fail("complete qlib_data_backend nightly run escaped its shard runner")
    noxfile.qlib_data_backend(Session())
    assert len(shards) == 1
    args, options = shards[0]
    assert "backend/tests/qlib_exporter" in args[1]
    assert "backend/tests/dataset_release/test_monthly_build_resume.py" in args[1]
    assert args[2] == ("-q", "-p", "no:cacheprovider") and options == {"workers": 4}
    assert args[3] == {"AISTOCK_TEST_PLAN": "qlib_data_backend"}


def test_validation_env_loader_ignores_live_advisory_feishu_preferences(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "AISTOCK_ADVISORY_FEISHU_PACKAGE_IDS=pkg_live\n"
        "AISTOCK_ADVISORY_FEISHU_FIRST_SEND_AT=2026-12-25T08:00:00+08:00\n",
        encoding="utf-8",
    )
    _reset_nox_env_loader(monkeypatch)
    monkeypatch.setenv("AISTOCK_ENV_FILE", str(env_file))
    monkeypatch.delenv("AISTOCK_ADVISORY_FEISHU_PACKAGE_IDS", raising=False)
    monkeypatch.delenv("AISTOCK_ADVISORY_FEISHU_FIRST_SEND_AT", raising=False)
    env = noxfile._env()
    assert "AISTOCK_ADVISORY_FEISHU_PACKAGE_IDS" not in env
    assert "AISTOCK_ADVISORY_FEISHU_FIRST_SEND_AT" not in env


def test_retired_broker_has_no_nox_or_validation_catalog_entry():
    from backend.services.validation.catalog_integrity import CatalogIntegrityChecker
    from backend.tests.conftest import collect_ignore
    from scripts import ci_change_classifier as classifier
    from scripts.nightly_adaptive_scheduler import RETIRED_SIMULATION_PLANS

    plans = classifier.flow.validation_catalog_snapshot().plans
    sessions = CatalogIntegrityChecker(repo_root=classifier.ROOT)._collect_nox_sessions()
    retired = RETIRED_SIMULATION_PLANS - {"paper_v2_live"}
    assert set(plans).isdisjoint(retired)
    assert sessions.isdisjoint(retired)
    assert "miniqmt_execution_runtime" in collect_ignore
    targets, error = classifier._selected_nox_test_targets(
        repo_root=classifier.ROOT, sessions=sorted(sessions),
    )
    assert error is None
    assert all(
        not target.startswith("backend/tests/miniqmt_execution_runtime")
        for session_targets in targets.values() for target in session_targets
    )


def test_offline_shards_real_processes_combine_branch_coverage(tmp_path, monkeypatch):
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)
    monkeypatch.setenv(noxfile.NIGHTLY_SESSION_RUNNER_ENV, "1")
    (tmp_path / "sample.py").write_text("def value(flag):\n    return 1 if flag else 2\n", encoding="utf8")
    for index in range(2):
        (tmp_path / f"test_{index}.py").write_text(
            f"from sample import value\ndef test_value():\n    assert value({bool(index)}) == {1 if index else 2}\n", encoding="utf8")
    class Session:
        def error(self, message):
            pytest.fail(message)
        def run(self, *args, **kwargs):
            subprocess.run(args, cwd=tmp_path, env=kwargs["env"], check=True, capture_output=True, text=True, timeout=60)
    env = {**os.environ, "AISTOCK_TEST_PLAN": "hmm_risk_backend", "PYTHONPATH": str(tmp_path)}
    assert noxfile._run_nightly_pytest_shards(Session(), (".",), ("--cov=sample", "--cov-branch", "-q", "-p", "no:cacheprovider"), env,
                                              coverage_file=tmp_path / ".coverage")
    assert (tmp_path / "coverage.xml").is_file() and (tmp_path / "junit.xml").is_file()


def test_hmm_nightly_diagnostics_keep_plan_identity_and_survive_later_sessions(monkeypatch):
    monkeypatch.setenv("AISTOCK_TEST_DIAGNOSTICS_RECEIPT", "X:/run/test-failures.jsonl")
    monkeypatch.setattr(noxfile, "_env", lambda extra: extra)
    calls = []
    class Session:
        def run(self, *args, **kwargs):
            calls.append((args, kwargs))
    noxfile.hmm_risk_backend(Session())
    env = calls[-1][1]["env"]
    assert env["AISTOCK_TEST_PLAN"] == "hmm_risk_backend"
    assert env["AISTOCK_TEST_DIAGNOSTICS_RECEIPT"].replace("\\", "/") == "X:/run/hmm-risk-test-failures.jsonl"
    assert all(env[key] == "1" for key in noxfile.HMM_TEST_NUMERIC_ENV)


@pytest.mark.parametrize("plan", ["advisory_modeling_backend", "unrelated_plan"])
def test_advisory_fixture_numeric_pools_are_subprocess_local_and_diagnostics_are_plan_owned(monkeypatch, plan):
    monkeypatch.setenv("OMP_NUM_THREADS", "16")
    monkeypatch.setenv("AISTOCK_TEST_DIAGNOSTICS_RECEIPT", "X:/run/test-failures.jsonl")
    monkeypatch.setattr(noxfile, "_nightly_shared_pytest_args", lambda name, args: args)
    calls = []
    class Session:
        name = plan
        def run(self, *args, **kwargs):
            calls.append((args, kwargs))
    noxfile._run_pytest(Session(), "backend/tests/advisory_modeling", "-q")
    env = calls[-1][1]["env"]
    assert env["AISTOCK_TEST_PLAN"] == plan
    assert env["OMP_NUM_THREADS"] == ("1" if plan == "advisory_modeling_backend" else "16")
    assert env["AISTOCK_TEST_DIAGNOSTICS_RECEIPT"].replace("\\", "/").endswith(
        "/advisory-modeling-test-failures.jsonl" if plan == "advisory_modeling_backend" else "/test-failures.jsonl")
    assert os.environ["OMP_NUM_THREADS"] == "16"


def test_budget_contract_is_not_nested_in_catalog_but_remains_in_nightly():
    from scripts.ci_change_classifier import _selected_nox_test_targets
    targets, error = _selected_nox_test_targets(repo_root=ROOT,
        sessions=['validation_catalog_integrity', 'validation_workflow_automation'])
    assert error is None
    budget = 'backend/tests/scripts/test_aistock_validation_budget.py'
    assert budget not in targets['validation_catalog_integrity']
    assert budget in targets['validation_workflow_automation']


@pytest.mark.parametrize("nightly,completed,args,reused", [
    ("1", "validation_center_backend", (), True),
    ("0", "validation_center_backend", (), False),
    ("1", "", (), False),
    ("1", "validation_center_backend", ("--cov=backend",), False),
    ("1", "validation_center_backend", ("-k", "smoke"), False),
    ("1", "validation_center_backend", ("backend/tests/missing_test.py",), False),
    ("1", "validation_center_backend", ("unknown_test_root",), False),
])
def test_shared_pytest_reuse_is_successful_same_nightly_and_coverage_safe(monkeypatch, nightly, completed, args, reused):
    monkeypatch.setenv(noxfile.NIGHTLY_SESSION_RUNNER_ENV, nightly)
    monkeypatch.setenv(noxfile.NIGHTLY_COMPLETED_SESSIONS_ENV, completed)
    target = "backend/tests/test_validation_center_api.py"
    result = noxfile._nightly_shared_pytest_args("data_sync_autonomy_backend", (target, "-q", *args))
    assert (result is None) is reused
    if args and "backend/tests/missing_test.py" in args:
        assert "backend/tests/missing_test.py" in result


@pytest.mark.parametrize("session,target", [
    ("research_mcp_contract", "backend/tests/mcp"),
    ("mcp_gateway_phase6_resource_monitor", "tests/mcp/test_mcp_gateway_cli.py"),
])
@pytest.mark.parametrize("nightly,completed,addopts,reused", [
    ("1", "mcp_gateway_manifest_quality", "-x -p scripts.ci_plan_coverage", True),
    ("0", "mcp_gateway_manifest_quality", "", False),
    ("1", "", "", False),
    ("1", "validation_center_backend", "", False),
    ("1", "mcp_gateway_manifest_quality", "--lf", False),
    ("1", "mcp_gateway_manifest_quality", "--collect-only", False),
    ("1", "mcp_gateway_manifest_quality", "--cov=backend.mcp", False),
    ("1", "mcp_gateway_manifest_quality", "--deselect=some_test", False),
    ("1", "mcp_gateway_manifest_quality", "-p", False),
    ("1", "mcp_gateway_manifest_quality", "'unterminated", False),
])
def test_mcp_pytest_reuses_only_unfiltered_same_nightly_success(monkeypatch, session, target, nightly, completed, addopts, reused):
    monkeypatch.setenv(noxfile.NIGHTLY_SESSION_RUNNER_ENV, nightly)
    monkeypatch.setenv(noxfile.NIGHTLY_COMPLETED_SESSIONS_ENV, completed)
    monkeypatch.setenv("PYTEST_ADDOPTS", addopts)
    args = (target, "-q", "-p", "no:cacheprovider")
    assert noxfile._nightly_shared_pytest_args(session, args) == (None if reused else args)


@pytest.mark.parametrize("addopts", ["--lf", "--collect-only", "--unknown-plugin-selection", "-p selecting_plugin"])
def test_center_reuse_does_not_assume_unknown_addopts_are_full_execution(monkeypatch, addopts):
    monkeypatch.setenv(noxfile.NIGHTLY_SESSION_RUNNER_ENV, "1")
    monkeypatch.setenv(noxfile.NIGHTLY_COMPLETED_SESSIONS_ENV, "validation_center_backend")
    monkeypatch.setenv("PYTEST_ADDOPTS", addopts)
    args = ("backend/tests/test_validation_center_api.py", "-q")
    assert noxfile._nightly_shared_pytest_args("data_sync_autonomy_backend", args) == args


def test_center_and_workflow_have_disjoint_targets_without_skipping_workflow(monkeypatch):
    monkeypatch.setenv(noxfile.NIGHTLY_SESSION_RUNNER_ENV, "1")
    monkeypatch.setenv(noxfile.NIGHTLY_COMPLETED_SESSIONS_ENV, "validation_center_backend")
    monkeypatch.setattr(noxfile, "_env", lambda *_args: {})
    calls = {}
    class Session:
        def __init__(self, name):
            self.name = name
        def run(self, *args, **kwargs):
            calls.setdefault(self.name, []).append(args)
    for name in ("validation_center_backend", "validation_workflow_automation"):
        getattr(noxfile, name)(Session(name))
    center = next(args for args in calls['validation_center_backend'] if 'pytest' in args)
    workflow = next(args for args in calls['validation_workflow_automation'] if 'pytest' in args)
    center_tests = {arg for arg in center if arg.startswith('backend/tests/')}
    workflow_tests = {arg for arg in workflow if arg.startswith('backend/tests/')}
    assert not center_tests & workflow_tests
    assert {'backend/tests/scripts/test_ci_failure_issue_summary.py',
            'backend/tests/scripts/test_aistock_issue_workflow_fast.py',
            'backend/tests/scripts/test_nightly_adaptive_scheduler.py'} <= workflow_tests
    assert '--cov=backend.services.validation' in center and '--cov-branch' in center


@pytest.mark.parametrize("completed,pytest_count", [("mcp_gateway_manifest_quality", 0), ("", 1)])
def test_mcp_reuse_preserves_non_pytest_plan_steps(monkeypatch, completed, pytest_count):
    monkeypatch.setenv(noxfile.NIGHTLY_SESSION_RUNNER_ENV, "1")
    monkeypatch.setenv(noxfile.NIGHTLY_COMPLETED_SESSIONS_ENV, completed)
    monkeypatch.setenv("PYTEST_ADDOPTS", "-x -p scripts.ci_plan_coverage")
    monkeypatch.setattr(noxfile, "_env", lambda *_args: {})
    class Session:
        def run(self, *args, **kwargs):
            self.calls.append(args)
    for name in ("research_mcp_contract", "mcp_gateway_phase6_resource_monitor"):
        session = Session()
        session.name, session.calls = name, []
        getattr(noxfile, name)(session)
        assert sum("pytest" in args for args in session.calls) == pytest_count
        assert any("compileall" in args for args in session.calls)
        if name == "mcp_gateway_phase6_resource_monitor":
            assert any("--startup-summary" in args for args in session.calls)
            assert any("--self-check" in args for args in session.calls)
            assert any("scripts/aistock_mcp_gateway_doctor.py" in args for args in session.calls)


def test_l0_scan_paths_use_explicit_scope_without_git(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(noxfile.subprocess, "run", lambda *_args, **_kwargs: pytest.fail("git should not run"))

    assert noxfile._l0_scan_paths(["scripts\\issue_flow.py", "scripts/issue_flow.py"]) == [
        "scripts/issue_flow.py"
    ]


def test_l0_scan_paths_use_nightly_scope_file_without_git(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    scope_file = tmp_path / "l0-scope.json"
    scope_file.write_text(
        json.dumps(["scripts\\issue_flow.py", "backend/tests/test_example.py"]),
        encoding="utf-8",
    )
    monkeypatch.setenv(noxfile.NIGHTLY_SESSION_ARGS_FILE_ENV, str(scope_file))
    monkeypatch.setattr(noxfile.subprocess, "run", lambda *_args, **_kwargs: pytest.fail("git should not run"))

    assert noxfile._l0_scan_paths([]) == ["scripts/issue_flow.py", "backend/tests/test_example.py"]


def test_l0_scan_paths_default_to_branch_and_worktree_changes(monkeypatch: pytest.MonkeyPatch) -> None:
    commands: list[list[str]] = []
    outputs = iter(
        [
            "scripts/issue_flow.py\n",
            "noxfile.py\nscripts/issue_flow.py\n",
            "backend/tests/test_noxfile_validation_env.py\n",
            "backend/services/new_feature.py\n",
        ]
    )

    def fake_run(args: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        commands.append(args)
        return subprocess.CompletedProcess(args, 0, stdout=next(outputs), stderr="")

    monkeypatch.setattr(noxfile.subprocess, "run", fake_run)

    assert noxfile._l0_scan_paths([]) == [
        "scripts/issue_flow.py",
        "noxfile.py",
        "backend/tests/test_noxfile_validation_env.py",
        "backend/services/new_feature.py",
    ]
    assert commands[0] == [
        "git",
        "diff",
        "--name-only",
        "--diff-filter=ACMRT",
        "origin/main...HEAD",
        "--",
    ]


def test_l0_skill_validation_stays_within_changed_path_scope() -> None:
    paths = [".codex/skills/verify-aistock-feature/SKILL.md", "scripts/issue_flow.py"]

    assert noxfile._path_scope_includes(paths, ".codex/skills/verify-aistock-feature") is True
    assert noxfile._path_scope_includes(paths, ".codex/skills/fix-aistock-issue") is False


def test_l0_runs_unified_guardrail_scanner_only_and_forwards_diff_base(monkeypatch: pytest.MonkeyPatch) -> None:
    commands: list[tuple[object, ...]] = []

    class DummySession:
        posargs = ["scripts/aistock_guardrail_scan.py"]

        def run(self, *args: object, **_kwargs: object) -> None:
            commands.append(args)

        def error(self, message: str) -> None:
            raise AssertionError(message)

    monkeypatch.setenv("AISTOCK_GUARDRAIL_DIFF_BASE", "deadbeef")
    noxfile.l0(DummySession())  # type: ignore[arg-type]

    assert len(commands) == 1
    assert "scripts/aistock_guardrail_scan.py" in commands[0]
    assert not any("scan_quality_guardrails.py" in str(arg) for arg in commands[0])
    assert "--diff-base" in commands[0] and "deadbeef" in commands[0]


def test_validation_registry_l0_keeps_business_dependencies_out(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest_args: list[str] = []

    class DummySession:
        def run(self, *_args: object, **_kwargs: object) -> None:
            return None

    def capture_pytest(_session: object, *args: str) -> None:
        pytest_args.extend(args)

    monkeypatch.setattr(noxfile, "_run_pytest", capture_pytest)
    noxfile.validation_module_registry_l0(DummySession())  # type: ignore[arg-type]

    assert "backend/tests/test_validation_module_ownership.py" in pytest_args
    assert "backend/tests/test_validation_ui_target_catalog.py" not in pytest_args


def _configure_hmm_pr_targets(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *,
    changed_files: list[str],
    existing_paths: list[str] | None = None,
) -> None:
    for relative in [*noxfile.HMM_RISK_PR_SMOKE_TESTS, *(existing_paths or [])]:
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("# test fixture\n", encoding="utf-8")
    summary = tmp_path / "summary.json"
    summary.write_text(json.dumps({"changed_files": changed_files}), encoding="utf-8")
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)
    monkeypatch.setenv("AISTOCK_CI_CLASSIFIER_SUMMARY", str(summary))


def _configure_direct_neighbor_targets(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *,
    changed_files: list[str],
    existing_paths: list[str],
) -> None:
    for relative in existing_paths:
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("# fixture\n", encoding="utf-8")
    summary = tmp_path / "summary.json"
    summary.write_text(json.dumps({"changed_files": changed_files}), encoding="utf-8")
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)
    monkeypatch.setenv("AISTOCK_CI_CLASSIFIER_SUMMARY", str(summary))


@pytest.mark.parametrize("case", ["test", "source", "unmapped", "mixed", "shared", "catalog", "local", "nightly"])
def test_validation_center_pr_slice_keeps_changed_tests_and_full_fallback(monkeypatch, tmp_path, case):
    direct = "backend/tests/test_validation_execution_runner.py"
    extra = "backend/tests/test_validation_new_contract.py"
    source = "backend/services/validation/execution_runner.py"
    unknown = "backend/services/validation/new_contract.py"
    changed = {"test": [direct], "source": [source], "unmapped": [unknown],
               "mixed": [unknown, extra], "shared": ["noxfile.py", extra],
               "catalog": ["tests/aistock_validation/catalog/test_plans.yaml", extra],
               "local": [direct], "nightly": [direct]}[case]
    _configure_direct_neighbor_targets(monkeypatch, tmp_path, changed_files=changed,
        existing_paths=[direct, extra, source, unknown, "backend/tests/test_validation_center_runner_smoke.py"])
    monkeypatch.setenv(noxfile.NIGHTLY_SESSION_RUNNER_ENV, "1" if case == "nightly" else "0")
    if case == "local":
        monkeypatch.delenv("AISTOCK_CI_CLASSIFIER_SUMMARY")
    calls = []
    class Session:
        name = "validation_center_backend"
        def run(self, *args, **kwargs):
            calls.append(tuple(str(arg) for arg in args))
    noxfile.validation_center_backend(Session())
    invocation = next(args for args in calls if "pytest" in args)
    assert direct in invocation
    if case in {"test", "source"}:
        assert "backend/tests/test_validation_center_api.py" not in invocation
        assert "backend/tests/test_validation_center_runner_smoke.py" in invocation
        assert not any(arg.startswith("--cov") for arg in invocation)
        assert not any("coverage" in args for args in calls)
    elif case in {"unmapped", "mixed", "shared", "catalog"}:
        assert "backend/tests/test_validation_center_api.py" in invocation
        if case in {"mixed", "shared", "catalog"}:
            assert extra in invocation
        if case == "mixed":
            from scripts.ci_change_classifier import _selected_nox_test_targets
            targets, error = _selected_nox_test_targets(
                repo_root=Path(__file__).resolve().parents[2], sessions=["validation_center_backend"])
            assert error is None
            assert direct in targets["validation_center_backend"]
            assert "direct-neighbor-glob:backend/tests/test_validation_*.py" in targets["validation_center_backend"]
            assert "direct-neighbor-glob:backend/tests/test_noxfile_validation_env.py" in targets["validation_center_backend"]
    else:
        assert "backend/tests/test_validation_center_api.py" in invocation
        assert "--cov=backend.services.validation" in invocation
        coverage = next(args for args in calls if "coverage" in args)
        assert coverage[coverage.index("--line-threshold") + 1] == "75"
        assert coverage[coverage.index("--branch-threshold") + 1] == "55"


def test_direct_neighbor_pr_targets_select_smoke_changed_test_source_neighbor_and_override(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    smoke = "backend/tests/example/test_contract.py"
    changed_test = "backend/tests/example/test_reader.py"
    source = "backend/services/example/writer.py"
    source_neighbor = "backend/tests/example/test_writer.py"
    router = "backend/routers/example.py"
    router_neighbor = "backend/tests/example/test_api.py"
    _configure_direct_neighbor_targets(
        monkeypatch,
        tmp_path,
        changed_files=[changed_test, source, router],
        existing_paths=[smoke, changed_test, source, source_neighbor, router, router_neighbor],
    )

    assert noxfile._direct_neighbor_pr_targets(
        fallback_tests=("backend/tests/example",),
        smoke_tests=(smoke,),
        source_test_roots=(("backend/services/example/", "backend/tests/example/"),),
        test_globs=("backend/tests/example/test_*.py",),
        overrides={router: router_neighbor},
    ) == [smoke, changed_test, source_neighbor, router_neighbor]


@pytest.mark.parametrize("source", ["unmapped.py", "__init__.py", "deleted.py", "override.py"])
def test_direct_neighbor_pr_targets_fallback_preserves_changed_tests(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, source: str
) -> None:
    source_path = f"backend/services/example/{source}"
    changed_test = "backend/tests/example/test_changed.py"
    deleted_test = "backend/tests/example/test_deleted.py"
    full = ("backend/tests/example/test_full.py",)
    _configure_direct_neighbor_targets(
        monkeypatch,
        tmp_path,
        changed_files=[source_path, changed_test, deleted_test, changed_test],
        existing_paths=[changed_test, *full, *([source_path] if source != "deleted.py" else [])],
    )

    assert noxfile._direct_neighbor_pr_targets(
        fallback_tests=full,
        smoke_tests=(),
        source_test_roots=(("backend/services/example/", "backend/tests/example/"),),
        test_globs=("backend/tests/example/test_*.py",),
        overrides={source_path: "backend/tests/example/test_missing_override.py"} if source == "override.py" else {},
    ) == [*full, changed_test]


def test_direct_neighbor_pr_targets_skip_deleted_tests_without_hiding_live_changes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    smoke = "backend/tests/example/test_contract.py"
    deleted_test = "backend/tests/example/test_retired.py"
    changed_test = "backend/tests/example/test_reader.py"
    _configure_direct_neighbor_targets(
        monkeypatch,
        tmp_path,
        changed_files=[deleted_test, changed_test],
        existing_paths=[smoke, changed_test],
    )

    assert noxfile._direct_neighbor_pr_targets(
        fallback_tests=("backend/tests/example",),
        smoke_tests=(smoke,),
        source_test_roots=(("backend/services/example/", "backend/tests/example/"),),
        test_globs=("backend/tests/example/test_*.py",),
    ) == [smoke, changed_test]


def test_direct_neighbor_pr_targets_preserves_full_plan_without_ci_summary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("AISTOCK_CI_CLASSIFIER_SUMMARY", raising=False)

    assert noxfile._direct_neighbor_pr_targets(
        fallback_tests=("backend/tests/example",),
        smoke_tests=(),
        source_test_roots=(),
        test_globs=(),
    ) is None


@pytest.mark.parametrize("missing", [False, True])
def test_direct_neighbor_multi_consumer_override_requires_all_targets(monkeypatch, tmp_path, missing):
    source = "backend/services/example/contract.py"
    consumers = ("backend/tests/example/test_reader.py", "backend/tests/example/test_writer.py")
    changed = "backend/tests/example/test_changed.py"
    _configure_direct_neighbor_targets(
        monkeypatch, tmp_path, changed_files=[source, changed],
        existing_paths=[source, changed, *(consumers[:1] if missing else consumers)],
    )
    targets = noxfile._direct_neighbor_pr_targets(
        fallback_tests=("backend/tests/example",), smoke_tests=(),
        source_test_roots=(("backend/services/example/", "backend/tests/example/"),),
        test_globs=("backend/tests/example/test_*.py",), overrides={source: consumers},
    )
    assert targets == (["backend/tests/example", changed] if missing else [*consumers, changed])


@pytest.mark.parametrize("case", ["contracts", "inference", "mixed_unknown", "shared", "nightly"])
def test_advisory_5td_explicit_consumer_mapping_preserves_safety(monkeypatch, tmp_path, case):
    src = "backend/services/advisory_model_first/"
    tests = "backend/tests/advisory_model_first/"
    consumers = [tests + f"test_generic_price_5td_{name}_v1.py" for name in ("labels", "models", "pipeline")]
    contract, inference, unknown, shared = [src + name for name in (
        "generic_price_5td_contracts_v1.py", "generic_price_5td_inference_v1.py",
        "unmapped.py", "contracts.py",
    )]
    changed = {"contracts": [contract], "inference": [inference],
               "mixed_unknown": [contract, unknown, consumers[0]], "shared": [contract, shared]}
    if case == "nightly":
        monkeypatch.delenv("AISTOCK_CI_CLASSIFIER_SUMMARY", raising=False)
    else:
        _configure_direct_neighbor_targets(monkeypatch, tmp_path, changed_files=changed[case],
                                           existing_paths=[contract, inference, unknown, shared, *consumers])
    calls = []
    monkeypatch.setattr(noxfile, "_run_pytest", lambda _session, *args: calls.append(args))
    noxfile.advisory_modeling_backend(object())
    targets = calls[0][:-3]
    full = ("backend/tests/advisory_modeling", "backend/tests/advisory_model_first")
    if case in {"mixed_unknown", "shared", "nightly"}:
        assert targets == ((*full, consumers[0]) if case == "mixed_unknown" else full)
    else:
        assert not set(full).intersection(targets)
        assert set(consumers if case == "contracts" else [consumers[1]]).issubset(targets)
        assert len(targets) <= 6


@pytest.mark.parametrize(
    "session_name",
    [
        "qlib_data_backend",
        "advisory_phase0b_backend",
        "advisory_modeling_backend",
        "qe_read_backend",
        "position_timing_backend",
    ],
)
def test_direct_neighbor_sessions_execute_selected_pr_slice(
    monkeypatch: pytest.MonkeyPatch,
    session_name: str,
) -> None:
    selected = ["backend/tests/example/test_selected.py"]
    pytest_args: list[str] = []

    class DummySession:
        def run(self, *_args: object, **_kwargs: object) -> None:
            return None

    monkeypatch.setattr(noxfile, "_direct_neighbor_pr_targets", lambda **_kwargs: selected)
    monkeypatch.setattr(
        noxfile,
        "_run_pytest",
        lambda _session, *args: pytest_args.extend(args),
    )

    getattr(noxfile, session_name)(DummySession())

    assert selected[0] in pytest_args


@pytest.mark.parametrize("source_first", [False, True])
def test_qe_read_fallback_preserves_full_plan_and_changed_test(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, source_first: bool
) -> None:
    changed_test = "backend/tests/unified_engine/test_label_horizon.py"
    sources = [
        "backend/services/quantevolver/config_composer.py",
        "backend/services/quantevolver/qe_custom_loaders.py",
    ]
    calls: list[tuple[str, ...]] = []
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)
    monkeypatch.delenv("AISTOCK_CI_CLASSIFIER_SUMMARY", raising=False)
    monkeypatch.setattr(noxfile, "_run_pytest", lambda _session, *args: calls.append(args))
    noxfile.qe_read_backend(object())
    full_targets = calls.pop()[:-3]
    _configure_direct_neighbor_targets(
        monkeypatch,
        tmp_path,
        changed_files=[*sources, changed_test] if source_first else [changed_test, *sources],
        existing_paths=[changed_test, *sources],
    )

    noxfile.qe_read_backend(object())

    assert calls == [(*full_targets, changed_test, "-q", "-p", "no:cacheprovider")]


@pytest.mark.parametrize("case", ["source", "test", "override", "unknown", "offline", "shared"])
def test_advisory_modeling_neighbor_or_complete_fallback(monkeypatch, tmp_path, case):
    prefix = "backend/tests/advisory_model_first/"
    source = "backend/services/advisory_model_first/economic_moneyflow_price_v1.py"
    neighbor = prefix + "test_economic_moneyflow_price_v1.py"
    changed = prefix + "test_changed_contract.py"
    override = "backend/services/advisory_modeling/bundle_store.py"
    unknown = "backend/services/advisory_model_first/unmapped_contract.py"
    shared = "backend/services/advisory_model_first/research_control_contracts.py"
    calls = []
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)
    monkeypatch.setattr(noxfile, "_run_pytest", lambda _session, *args: calls.append(args))
    monkeypatch.delenv("AISTOCK_CI_CLASSIFIER_SUMMARY", raising=False)
    noxfile.advisory_modeling_backend(object())
    full = calls.pop()[:-3]
    assert full == ("backend/tests/advisory_modeling", "backend/tests/advisory_model_first")
    if case != "offline":
        paths = {"source": [source], "test": [changed], "override": [override], "unknown": [unknown, changed], "shared": [shared, changed]}[case]
        _configure_direct_neighbor_targets(monkeypatch, tmp_path, changed_files=paths, existing_paths=[source, neighbor, changed, override, unknown, shared, prefix + "test_research_control_contracts.py", "backend/tests/advisory_modeling/test_artifacts_shadow_isolation.py"])
    noxfile.advisory_modeling_backend(object())
    targets = calls.pop()[:-3]
    if case in {"unknown", "offline", "shared"}:
        assert targets == ((*full, changed) if case == "unknown" else full)
    else:
        assert not set(full).intersection(targets) and len(targets) <= 4
        assert {"source": neighbor, "test": changed, "override": "backend/tests/advisory_modeling/test_artifacts_shadow_isolation.py"}[case] in targets
        assert prefix + "test_evidence_level_boundaries.py" in targets


def test_direct_neighbor_fallback_passes_actual_collection_gate(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from scripts import ci_plan_coverage as coverage

    full_test = "backend/tests/example/test_full.py"
    changed_test = "backend/tests/example/test_changed.py"
    source = "backend/services/example/unmapped.py"
    _configure_direct_neighbor_targets(
        monkeypatch, tmp_path, changed_files=[source, changed_test], existing_paths=[source, full_test, changed_test]
    )
    for path in (full_test, changed_test):
        (tmp_path / path).write_text("def test_contract():\n    assert True\n", encoding="utf-8")
    targets = noxfile._direct_neighbor_pr_targets(
        fallback_tests=(full_test,), smoke_tests=(),
        source_test_roots=(("backend/services/example/", "backend/tests/example/"),),
        test_globs=("backend/tests/example/test_*.py",),
    )
    assert targets == [full_test, changed_test]
    receipt = tmp_path / "collected.txt"
    env = dict(os.environ, PYTHONPATH=str(ROOT))
    env[coverage.RECEIPT_ENV] = str(receipt)
    env[coverage.REPO_ROOT_ENV] = str(tmp_path)
    env.pop("PYTEST_ADDOPTS", None)
    monkeypatch.delenv(coverage.CLASSIFIER_SUMMARY_ENV, raising=False)
    env.pop(coverage.CLASSIFIER_SUMMARY_ENV, None)
    result = subprocess.run(
        [sys.executable, "-m", "pytest", *targets, "-q", "-p", "no:cacheprovider", "-p", "scripts.ci_plan_coverage"],
        cwd=tmp_path, env=env, capture_output=True, text=True, check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert coverage.verify_changed_test_coverage(
        [changed_test], collected_tests=receipt.read_text(encoding="utf-8").splitlines(), repo_root=tmp_path
    )["workflow_gate"] == "passed"


def test_factor_research_session_executes_compact_full_suite_with_dev_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    selected = "backend/tests/factor_research/test_selected.py"
    calls: list[tuple[tuple[object, ...], dict[str, object]]] = []

    class DummySession:
        def run(self, *args: object, **kwargs: object) -> None:
            calls.append((args, kwargs))

    monkeypatch.setattr(noxfile, "_direct_neighbor_pr_targets", lambda **_kwargs: [selected])

    noxfile.factor_research_backend(DummySession())

    pytest_args, pytest_kwargs = calls[0]
    assert selected not in pytest_args
    assert "backend/tests/factor_research/test_contracts.py" in pytest_args
    assert "backend/tests/factor_research/test_repository_dev.py" in pytest_args
    pytest_env = pytest_kwargs["env"]
    assert isinstance(pytest_env, dict)
    assert pytest_env["AISTOCK_DEV_DB_E2E"] == "0"
    assert pytest_env["FACTOR_RESEARCH_DEV_ENV_FILE"] == ""


def test_hmm_risk_pr_targets_use_changed_tests_and_direct_neighbors(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    targets = [
        *noxfile.HMM_RISK_PR_SMOKE_TESTS,
        "backend/tests/hmm_risk/test_rotation_l1_prediction.py",
        "backend/tests/hmm_risk/test_rotation_l1_gbdt.py",
    ]
    _configure_hmm_pr_targets(
        monkeypatch,
        tmp_path,
        changed_files=[
            "backend/services/hmm_risk/rotation_l1_prediction.py",
            "backend/tests/hmm_risk/test_rotation_l1_prediction.py",
            "scripts/hmm_risk/run_rotation_l1_g2a.py",
        ],
        existing_paths=targets[3:],
    )

    assert noxfile._hmm_risk_pr_test_targets() == targets


def test_hmm_risk_pr_targets_default_to_smoke_without_classifier_summary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("AISTOCK_CI_CLASSIFIER_SUMMARY", raising=False)

    assert noxfile._hmm_risk_pr_test_targets() == list(noxfile.HMM_RISK_PR_SMOKE_TESTS)


@pytest.mark.parametrize("changed_files", [
    ["scripts/hmm_risk/build_observed_industry_authority.py"],
    ["backend/services/hmm_risk/observed_industry_authority.py"],
    ["scripts/hmm_risk/build_observed_industry_authority.py",
     "backend/services/hmm_risk/observed_industry_authority.py",
     "backend/tests/hmm_risk/test_observed_industry_authority.py"],
])
def test_observed_authority_pr_slice_executes_direct_contract_once(monkeypatch, tmp_path, changed_files):
    direct = "backend/tests/hmm_risk/test_observed_industry_authority.py"
    _configure_hmm_pr_targets(monkeypatch, tmp_path, changed_files=changed_files,
                              existing_paths=[*changed_files, direct])
    assert noxfile._hmm_risk_pr_test_targets() == [*noxfile.HMM_RISK_PR_SMOKE_TESTS, direct]


def test_observed_authority_pr_slice_rejects_missing_direct_contract(monkeypatch, tmp_path):
    cli = "scripts/hmm_risk/build_observed_industry_authority.py"
    _configure_hmm_pr_targets(monkeypatch, tmp_path, changed_files=[cli], existing_paths=[cli])
    with pytest.raises(ValueError, match="mapped direct-neighbor test is missing"):
        noxfile._hmm_risk_pr_test_targets()


@pytest.mark.parametrize("sources", [
    ["backend/services/hmm_risk/earnings_information_input.py"],
    ["backend/services/hmm_risk/risk_l2_earnings_information.py"],
    ["scripts/hmm_risk/run_risk_l2_earnings_information.py"],
    ["backend/services/hmm_risk/earnings_information_input.py",
     "backend/services/hmm_risk/risk_l2_earnings_information.py",
     "scripts/hmm_risk/run_risk_l2_earnings_information.py"],
])
def test_earnings_pr_slice_selects_one_real_contract_and_rejects_its_loss(monkeypatch, tmp_path, sources):
    direct = "backend/tests/hmm_risk/test_earnings_information.py"
    _configure_hmm_pr_targets(monkeypatch, tmp_path, changed_files=sources,
                              existing_paths=[*sources, direct])
    assert noxfile._hmm_risk_pr_test_targets() == [*noxfile.HMM_RISK_PR_SMOKE_TESTS, direct]
    _configure_hmm_pr_targets(monkeypatch, tmp_path, changed_files=[*sources, direct],
                              existing_paths=[*sources, direct])
    assert noxfile._hmm_risk_pr_test_targets() == [*noxfile.HMM_RISK_PR_SMOKE_TESTS, direct]
    (tmp_path / direct).unlink()
    with pytest.raises(ValueError, match="mapped direct-neighbor test is missing"):
        noxfile._hmm_risk_pr_test_targets()
    _configure_hmm_pr_targets(monkeypatch, tmp_path, changed_files=[direct], existing_paths=sources)
    with pytest.raises(ValueError, match="deleted HMM direct-neighbor test still covers live source"):
        noxfile._hmm_risk_pr_test_targets()


def test_hmm_risk_pr_targets_map_router_and_schema_to_direct_contracts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    targets = [
        *noxfile.HMM_RISK_PR_SMOKE_TESTS,
        "backend/tests/hmm_risk/test_rotation_l1_api.py",
    ]
    _configure_hmm_pr_targets(
        monkeypatch,
        tmp_path,
        changed_files=["backend/routers/hmm_risk.py"],
        existing_paths=targets[3:],
    )

    assert noxfile._hmm_risk_pr_test_targets() == targets


def test_hmm_risk_pr_targets_fail_closed_without_neighbor_mapping(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    changed_source = "backend/services/hmm_risk/new_contract.py"
    _configure_hmm_pr_targets(
        monkeypatch,
        tmp_path,
        changed_files=[changed_source],
        existing_paths=[changed_source],
    )

    with pytest.raises(ValueError, match="lacks a direct-neighbor test mapping"):
        noxfile._hmm_risk_pr_test_targets()


@pytest.mark.parametrize(
    ("deleted_source", "deleted_test"),
    [
        (
            "backend/services/hmm_risk/retired_contract.py",
            "backend/tests/hmm_risk/test_retired_contract.py",
        ),
        (
            "scripts/hmm_risk/retired_contract.py",
            "backend/tests/hmm_risk/test_retired_contract.py",
        ),
        (
            "scripts/hmm_risk/prepare_state_model_set.py",
            "backend/tests/hmm_risk/test_prepare_state_model_set_b3.py",
        ),
    ],
)
def test_hmm_risk_pr_targets_allow_atomic_source_and_neighbor_retirement(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    deleted_source: str,
    deleted_test: str,
) -> None:
    _configure_hmm_pr_targets(
        monkeypatch,
        tmp_path,
        changed_files=[deleted_source, deleted_test],
    )

    assert noxfile._hmm_risk_pr_test_targets() == list(noxfile.HMM_RISK_PR_SMOKE_TESTS)


def test_hmm_risk_pr_targets_run_remaining_neighbor_for_deleted_source(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    neighbor = "backend/tests/hmm_risk/test_prepare_state_model_set_b3.py"
    targets = [*noxfile.HMM_RISK_PR_SMOKE_TESTS, neighbor]
    _configure_hmm_pr_targets(
        monkeypatch,
        tmp_path,
        changed_files=["scripts/hmm_risk/prepare_state_model_set.py"],
        existing_paths=[neighbor],
    )

    assert noxfile._hmm_risk_pr_test_targets() == targets


def test_hmm_risk_pr_targets_fail_closed_when_existing_override_loses_its_test(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    changed_source = "scripts/hmm_risk/prepare_state_model_set.py"
    _configure_hmm_pr_targets(
        monkeypatch,
        tmp_path,
        changed_files=[changed_source],
        existing_paths=[changed_source],
    )

    with pytest.raises(ValueError, match="mapped direct-neighbor test is missing"):
        noxfile._hmm_risk_pr_test_targets()


@pytest.mark.parametrize(
    ("live_source", "deleted_test"),
    [
        (
            "backend/services/hmm_risk/new_contract.py",
            "backend/tests/hmm_risk/test_new_contract.py",
        ),
        (
            "scripts/hmm_risk/prepare_state_model_set.py",
            "backend/tests/hmm_risk/test_prepare_state_model_set_b3.py",
        ),
    ],
)
def test_hmm_risk_pr_targets_reject_test_only_deletion_for_live_source(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    live_source: str,
    deleted_test: str,
) -> None:
    _configure_hmm_pr_targets(
        monkeypatch,
        tmp_path,
        changed_files=[deleted_test],
        existing_paths=[live_source],
    )

    with pytest.raises(ValueError, match="deleted HMM direct-neighbor test still covers live source"):
        noxfile._hmm_risk_pr_test_targets()


def test_changed_file_guardrail_uses_committed_branch_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    commands: list[tuple[object, ...]] = []

    class DummySession:
        posargs = ["--changed-only"]

        def run(self, *args: object, **_kwargs: object) -> None:
            commands.append(args)

        def error(self, message: str) -> None:
            raise AssertionError(message)

    monkeypatch.setattr(
        noxfile,
        "_l0_scan_paths",
        lambda _posargs: ["scripts/issue_flow.py", "backend/tests/scripts/test_issue_flow.py"],
    )
    noxfile.guardrail_changed_files(DummySession())  # type: ignore[arg-type]

    assert len(commands) == 2
    for command in commands:
        assert "--changed-only" not in command
        assert "scripts/issue_flow.py" in command
        assert "backend/tests/scripts/test_issue_flow.py" in command


def test_env_prefers_self_hosted_source_dotenv_without_copying(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _reset_nox_env_loader(monkeypatch)
    source = tmp_path / "source"
    source.mkdir()
    (source / ".env").write_text(
        "TDX_DB_HOST=127.0.0.1\nTDX_DB_PASSWORD=secret-for-test\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("AISTOCK_SELF_HOSTED_SOURCE", str(source))
    monkeypatch.delenv("AISTOCK_ENV_FILE", raising=False)
    monkeypatch.delenv("TDX_DB_PASSWORD", raising=False)

    env = noxfile._env()

    assert env["AISTOCK_ENV_FILE"] == str(source / ".env")
    assert env["TDX_DB_PASSWORD"] == "secret-for-test"
    assert os.environ["TDX_DB_PASSWORD"] == "secret-for-test"


def test_env_uses_canonical_root_dotenv_for_worktree(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _reset_nox_env_loader(monkeypatch)
    canonical = tmp_path / "canonical"
    worktree = tmp_path / "worktree"
    canonical.mkdir()
    worktree.mkdir()
    (canonical / ".env").write_text(
        "TDX_DB_HOST=127.0.0.1\nTDX_DB_PASSWORD=canonical-secret-for-test\n",
        encoding="utf-8",
    )
    monkeypatch.delenv("AISTOCK_ENV_FILE", raising=False)
    monkeypatch.delenv("AISTOCK_SELF_HOSTED_SOURCE", raising=False)
    monkeypatch.delenv("TDX_DB_PASSWORD", raising=False)
    monkeypatch.setattr(noxfile, "CANONICAL_ROOT", canonical)
    monkeypatch.setattr(noxfile, "ROOT", worktree)

    env = noxfile._env()

    assert env["AISTOCK_ENV_FILE"] == str(canonical / ".env")
    assert env["TDX_DB_PASSWORD"] == "canonical-secret-for-test"


def test_managed_backend_refuses_production_port() -> None:
    class DummySession:
        def error(self, message: str) -> None:
            raise RuntimeError(message)

    with pytest.raises(RuntimeError, match="production port 8001"):
        with noxfile._managed_validation_backend(DummySession(), "8001"):
            pass


def test_frontend_node_modules_install_runs_only_when_direct_entrypoints_are_missing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    frontend = tmp_path / "frontend"
    frontend.mkdir()
    caller_cwd = tmp_path / "caller"
    caller_cwd.mkdir()
    monkeypatch.chdir(caller_cwd)
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    monkeypatch.delenv("AISTOCK_CI_INSTALL_FORBIDDEN", raising=False)
    calls: list[tuple[tuple[str, ...], Path, dict[str, object]]] = []

    class DummySession:
        def log(self, message: str) -> None:
            calls.append((("log", message), Path.cwd(), {}))

        def run(self, *args: str, **kwargs: object) -> None:
            calls.append((tuple(args), Path.cwd(), dict(kwargs)))

    noxfile._ensure_frontend_node_modules(DummySession())
    assert (("npm", "ci"), frontend, {"external": True}) in calls
    assert Path.cwd() == caller_cwd

    calls.clear()
    for relative in noxfile.FRONTEND_DIRECT_ENTRYPOINTS:
        direct_cli = frontend / "node_modules" / relative
        direct_cli.parent.mkdir(parents=True, exist_ok=True)
        direct_cli.write_text("// pinned CLI\n", encoding="utf-8")

    noxfile._ensure_frontend_node_modules(DummySession())
    assert calls == []


def test_frontend_sessions_invoke_direct_entrypoints_without_npm_bin_shims(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    frontend = tmp_path / "frontend"
    frontend.mkdir()
    for relative in noxfile.FRONTEND_DIRECT_ENTRYPOINTS:
        entrypoint = frontend / "node_modules" / relative
        entrypoint.parent.mkdir(parents=True, exist_ok=True)
        entrypoint.write_text("// pinned CLI\n", encoding="utf-8")
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)
    calls: list[tuple[str, ...]] = []

    class DummySession:
        posargs = []

        def run(self, *args: str, **_kwargs: object) -> None:
            calls.append(tuple(args))

    noxfile.frontend_type_lint(DummySession())  # type: ignore[arg-type]
    noxfile._run_mocked_frontend_target(DummySession(), "tests/watchlist")  # type: ignore[arg-type]
    monkeypatch.setattr(noxfile, "_is_port_open", lambda *_args: False)
    noxfile.validation_center_ui(DummySession())  # type: ignore[arg-type]

    assert calls.pop(0) == ("node", "--test", "scripts/next-config-3100.test.mjs")
    assert calls[0] == (
        "node",
        "node_modules/typescript/bin/tsc",
        "--noEmit",
        "--incremental",
        "false",
    )
    assert calls[1] == ("node", "node_modules/next/dist/bin/next", "lint")
    assert calls[2][:4] == (
        "node",
        "node_modules/@playwright/test/cli.js",
        "test",
        "tests/watchlist",
    )
    assert all(command[0] != "npm" for command in calls)
    assert calls[-2] == calls[0]
    assert calls[-1][:4] == (
        "node", "node_modules/@playwright/test/cli.js", "test",
        "tests/validation-center/validation-center.spec.ts",
    )


@pytest.mark.parametrize("runner_temp", ["F:/runner/_temp", "C:/runner/_temp", "X:/other-job/tmp"])
def test_local_data_ui_preserves_verified_temp_over_runner_temp(monkeypatch, tmp_path, runner_temp):
    for relative in noxfile.FRONTEND_DIRECT_ENTRYPOINTS:
        entry = tmp_path / "frontend/node_modules" / relative
        entry.parent.mkdir(parents=True, exist_ok=True)
        entry.touch()
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)
    monkeypatch.setattr(noxfile, "_VALIDATION_ENV_LOADED", True)
    monkeypatch.setenv("RUNNER_TEMP", runner_temp)
    verified = dict.fromkeys(("TEMP", "TMP", "TMPDIR"), "X:/AIstock-CI/job-6782/tmp")
    for key, value in verified.items():
        monkeypatch.setenv(key, value)
    calls = []

    class Session:
        def run(self, *args, **kwargs):
            calls.append((args, {key: kwargs["env"][key] for key in verified}))

    noxfile.local_data_integrity_ui(Session())
    assert calls == [(("node", "frontend/node_modules/@playwright/test/cli.js", "test",
                      "--config=frontend/tests/local-data-integrity.config.ts"), verified)]
    assert {key: os.environ[key] for key in verified} == verified


def test_local_data_ui_missing_prebuilt_dependencies_fails_before_execution(monkeypatch, tmp_path):
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)

    class Session:
        def error(self, message):
            raise RuntimeError(message)

        def run(self, *args, **kwargs):
            pytest.fail("missing dependencies must not trigger install or frontend execution")

    with pytest.raises(RuntimeError, match="prebuilt dependencies"):
        noxfile.local_data_integrity_ui(Session())


def test_mcp_gateway_phase5_invokes_prebuilt_frontend_entrypoints_directly(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    frontend = tmp_path / "frontend"
    frontend.mkdir()
    for relative in noxfile.FRONTEND_DIRECT_ENTRYPOINTS:
        entrypoint = frontend / "node_modules" / relative
        entrypoint.parent.mkdir(parents=True, exist_ok=True)
        entrypoint.write_text("// pinned CLI\n", encoding="utf-8")
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)
    calls: list[tuple[str, ...]] = []

    class DummySession:
        def run(self, *args: str, **_kwargs: object) -> None:
            calls.append(tuple(args))

        def chdir(self, path: str) -> None:
            calls.append(("chdir", path))

    noxfile.mcp_gateway_phase5_assistant(DummySession())  # type: ignore[arg-type]

    assert ("node", "node_modules/next/dist/bin/next", "lint") in calls
    assert ("node", "node_modules/next/dist/bin/next", "build") in calls
    assert (
        "node",
        "node_modules/@playwright/test/cli.js",
        "test",
        "tests/research-assistant/phase5-mcp-gateway-ui.spec.ts",
        "--project",
        "chromium",
    ) in calls
    assert not any(command[:2] in {("npm", "run"), ("npx", "playwright")} for command in calls)


def test_ra_phase7_invokes_prebuilt_frontend_entrypoints_directly(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    frontend = tmp_path / "frontend"
    frontend.mkdir()
    for relative in noxfile.FRONTEND_DIRECT_ENTRYPOINTS:
        entrypoint = frontend / "node_modules" / relative
        entrypoint.parent.mkdir(parents=True, exist_ok=True)
        entrypoint.write_text("// pinned CLI\n", encoding="utf-8")
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)
    calls: list[tuple[str, ...]] = []

    class DummySession:
        def run(self, *args: str, **_kwargs: object) -> None:
            calls.append(tuple(args))

        def chdir(self, path: str) -> None:
            calls.append(("chdir", path))

    noxfile.ra_phase7_full_accept(DummySession())  # type: ignore[arg-type]

    assert ("node", "node_modules/next/dist/bin/next", "lint") in calls
    assert ("node", "node_modules/next/dist/bin/next", "build") in calls
    assert sum(
        command[:3]
        == ("node", "node_modules/@playwright/test/cli.js", "test")
        for command in calls
    ) == 2
    assert not any(command[:2] in {("npm", "run"), ("npx", "playwright")} for command in calls)


def test_nightly_ra_sessions_reuse_only_successful_same_run_prerequisites(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    frontend = tmp_path / "frontend"
    frontend.mkdir()
    for relative in noxfile.FRONTEND_DIRECT_ENTRYPOINTS:
        entrypoint = frontend / "node_modules" / relative
        entrypoint.parent.mkdir(parents=True, exist_ok=True)
        entrypoint.write_text("// pinned CLI\n", encoding="utf-8")
    monkeypatch.setattr(noxfile, "ROOT", tmp_path)
    monkeypatch.setenv(noxfile.NIGHTLY_SESSION_RUNNER_ENV, "1")
    monkeypatch.setenv(
        noxfile.NIGHTLY_COMPLETED_SESSIONS_ENV,
        "mcp_gateway_phase5_assistant",
    )
    calls: list[tuple[str, ...]] = []
    logs: list[str] = []

    class DummySession:
        def run(self, *args: str, **_kwargs: object) -> None:
            calls.append(tuple(args))

        def chdir(self, path: str) -> None:
            calls.append(("chdir", path))

        def log(self, message: str) -> None:
            logs.append(message)

    noxfile.ra_phase7_full_accept(DummySession())  # type: ignore[arg-type]

    assert any("backend/tests/research_assistant" in command for command in calls)
    assert ("node", "node_modules/next/dist/bin/next", "lint") not in calls
    assert ("node", "node_modules/next/dist/bin/next", "build") not in calls
    assert any("mcp_gateway_phase5_assistant" in message for message in logs)

    calls.clear()
    noxfile.mcp_gateway_phase5_assistant(DummySession())  # type: ignore[arg-type]

    assert any("tests/mcp" in command for command in calls)
    assert ("node", "node_modules/next/dist/bin/next", "lint") in calls
    assert ("node", "node_modules/next/dist/bin/next", "build") in calls

    calls.clear()
    monkeypatch.setenv(
        noxfile.NIGHTLY_COMPLETED_SESSIONS_ENV,
        "ra_phase7_full_accept",
    )
    noxfile.research_assistant_backend(DummySession())  # type: ignore[arg-type]

    assert any("backend/services/research_assistant" in command for command in calls)
    assert not any("backend/tests/research_assistant" in command for command in calls)
    assert any("ra_phase7_full_accept" in message for message in logs)


def test_research_assistant_backend_runs_full_without_nightly_predecessor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(noxfile.NIGHTLY_SESSION_RUNNER_ENV, raising=False)
    monkeypatch.delenv(noxfile.NIGHTLY_COMPLETED_SESSIONS_ENV, raising=False)
    calls: list[tuple[str, ...]] = []

    class DummySession:
        def run(self, *args: str, **_kwargs: object) -> None:
            calls.append(tuple(args))

    noxfile.research_assistant_backend(DummySession())  # type: ignore[arg-type]

    assert any("backend/tests/research_assistant" in command for command in calls)


def test_nightly_session_reuse_is_disabled_without_runner_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(
        noxfile.NIGHTLY_COMPLETED_SESSIONS_ENV,
        "research_assistant_backend,ra_phase7_full_accept",
    )
    monkeypatch.delenv(noxfile.NIGHTLY_SESSION_RUNNER_ENV, raising=False)

    assert noxfile._nightly_session_completed("research_assistant_backend") is False

    monkeypatch.setenv(noxfile.NIGHTLY_SESSION_RUNNER_ENV, "1")
    monkeypatch.setenv(noxfile.NIGHTLY_COMPLETED_SESSIONS_ENV, "")

    assert noxfile._nightly_session_completed("research_assistant_backend") is False


def test_terminate_process_tree_uses_taskkill_on_windows(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, ...]] = []

    class DummyProc:
        pid = 12345

        def poll(self) -> None:
            return None

        def wait(self, timeout: int) -> int:
            return 0

    monkeypatch.setattr(noxfile.os, "name", "nt")
    monkeypatch.setattr(
        noxfile.subprocess,
        "run",
        lambda args, **_kwargs: calls.append(tuple(args)),
    )

    noxfile._terminate_process_tree(DummyProc())  # type: ignore[arg-type]

    assert calls == [("taskkill", "/PID", "12345", "/T", "/F")]


def test_kill_windows_listeners_on_port_only_targets_listening(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, ...]] = []

    class Result:
        stdout = (
            "  TCP    0.0.0.0:3012   0.0.0.0:0   LISTENING   111\n"
            "  TCP    127.0.0.1:3012 127.0.0.1:50000 TIME_WAIT 0\n"
        )
        returncode = 0

    def fake_run(args: list[str], **_kwargs: object) -> Result:
        calls.append(tuple(args))
        return Result()

    monkeypatch.setattr(noxfile.os, "name", "nt")
    monkeypatch.setattr(noxfile.subprocess, "run", fake_run)

    noxfile._kill_windows_listeners_on_port("3012")

    assert calls[0] == ("netstat", "-ano")
    assert ("taskkill", "/PID", "111", "/T", "/F") in calls


def test_kill_windows_listeners_falls_back_when_taskkill_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, ...]] = []

    class NetstatResult:
        stdout = "  TCP    127.0.0.1:3012   0.0.0.0:0   LISTENING   222\n"
        returncode = 0

    class FailedKillResult:
        stdout = ""
        returncode = 1

    def fake_run(args: list[str], **_kwargs: object) -> NetstatResult | FailedKillResult:
        calls.append(tuple(args))
        return NetstatResult() if args[0] == "netstat" else FailedKillResult()

    monkeypatch.setattr(noxfile.os, "name", "nt")
    monkeypatch.setattr(noxfile.subprocess, "run", fake_run)

    noxfile._kill_windows_listeners_on_port("3012")

    assert ("taskkill", "/PID", "222", "/T", "/F") in calls
    assert any(call[:4] == ("powershell", "-NoProfile", "-Command", "Stop-Process -Id 222 -Force -ErrorAction SilentlyContinue") for call in calls)


def test_reclaim_validation_ports_enabled_in_github_actions(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AISTOCK_RECLAIM_VALIDATION_PORTS", raising=False)
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    assert noxfile._reclaim_validation_ports() is True


def test_paper_v2_live_skips_realtime_gate_by_default_when_configured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PAPER_V2_SKIP_REALTIME", "1")
    monkeypatch.delenv("PAPER_V2_FORCE_REALTIME", raising=False)
    calls: list[tuple[str, ...]] = []
    logs: list[str] = []

    class DummySession:
        posargs: list[str] = []

        def skip(self, message: str) -> None:
            logs.append(message)
            raise RuntimeError("skipped")

        def run(self, *args: str, **_kwargs: object) -> None:
            calls.append(tuple(args))

    with pytest.raises(RuntimeError, match="skipped"):
        noxfile.paper_v2_live(DummySession())  # type: ignore[arg-type]

    assert calls == []
    assert any("PAPER_V2_SKIP_REALTIME=1" in message for message in logs)


def test_paper_v2_live_force_realtime_still_runs_service_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PAPER_V2_SKIP_REALTIME", "1")
    monkeypatch.setenv("PAPER_V2_FORCE_REALTIME", "1")
    calls: list[tuple[str, ...]] = []

    @contextmanager
    def fake_backend(_session: object, _port: str):
        yield

    monkeypatch.setattr(noxfile, "_managed_validation_backend", fake_backend)

    class DummySession:
        posargs: list[str] = []

        def run(self, *args: str, **_kwargs: object) -> None:
            calls.append(tuple(args))

    noxfile.paper_v2_live(DummySession())  # type: ignore[arg-type]

    assert calls[0][:3] == ("python", "scripts/aistock_validate.py", "services")
    assert calls[1][:2] == ("python", "scripts/paper_v2_live_validation.py")
