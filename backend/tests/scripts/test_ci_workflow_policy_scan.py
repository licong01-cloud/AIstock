from __future__ import annotations

import json
from pathlib import Path

import pytest

from scripts.ci_workflow_policy_scan import (
    build_contract_evidence,
    main,
    scan_nox_text,
    scan_repository,
    scan_workflow_text,
    scan_workflows,
)

VALID_WORKFLOW = """
name: Sample CI
on:
  pull_request:
jobs:
  ci-verdict:
    runs-on: [self-hosted, Windows, aistock-ci]
    timeout-minutes: 60
    steps:
      - uses: actions/checkout@v7
      - run: python -m pytest -q
"""


def _rules(findings: list[dict[str, str]]) -> set[str]:
    return {item["rule"] for item in findings}


def test_valid_self_hosted_and_control_jobs_pass() -> None:
    wf = """
    jobs:
      runner-preflight:
        runs-on: ubuntu-latest
        timeout-minutes: 5
        steps:
          - run: echo ok
      ci-verdict:
        runs-on: [self-hosted, Windows, aistock-ci]
        timeout-minutes: 120
        steps:
          - uses: actions/checkout@v7
          - run: |
              # pip install pytest (comment ignored)
              docker ps --filter name=timescaledb
              python -m pip check
    """
    assert scan_workflow_text(wf, "ok.yml") == []


@pytest.mark.parametrize(
    "cmd",
    [
        "python -m pip install pytest",
        "pip install requests",
        "npm ci",
        "npm install lodash",
        "conda install numpy",
        "poetry install",
        "go mod download",
    ],
)
def test_redline1_forbids_online_package_install(cmd: str) -> None:
    wf = VALID_WORKFLOW.replace("python -m pytest -q", cmd)
    assert "no_online_package_install" in _rules(scan_workflow_text(wf, "bad.yml"))


def test_redline1_allows_explicit_offline_install_and_checks_nox_guard() -> None:
    wf = VALID_WORKFLOW.replace("python -m pytest -q", "pip install --no-index --offline wheel.whl")
    assert scan_workflow_text(wf, "offline.yml") == []
    assert scan_nox_text('session.run("npm", "ci", external=True)')
    assert scan_nox_text('if _ci_dependency_install_forbidden(): session.error("no"); session.run("npm", "ci")') == []


@pytest.mark.parametrize(
    "snippet",
    [
        """
        jobs:
          ci:
            runs-on: [self-hosted, Windows, aistock-ci]
            timeout-minutes: 30
            services:
              postgres:
                image: timescale/timescaledb:latest
            steps:
              - run: echo test
        """,
        """
        jobs:
          ci:
            runs-on: [self-hosted, Windows, aistock-ci]
            timeout-minutes: 30
            container: postgres:16
            steps:
              - run: echo test
        """,
        """
        jobs:
          ci:
            runs-on: [self-hosted, Windows, aistock-ci]
            timeout-minutes: 30
            steps:
              - run: docker run --rm postgres:16
        """,
    ],
)
def test_redline2_forbids_ephemeral_db_containers(snippet: str) -> None:
    findings = scan_workflow_text(snippet, "db.yml")
    assert "no_ephemeral_db_containers" in _rules(findings)
    assert any(
        tok in item["reason"]
        for item in findings
        for tok in ("database", "postgres", "timescale", "services", "container")
    )


@pytest.mark.parametrize("action", ["actions/setup-python@v5", "actions/setup-node@v4", "actions/setup-go@v5"])
def test_redline3_forbids_remote_toolchain_downloads(action: str) -> None:
    wf = VALID_WORKFLOW.replace("actions/checkout@v7", action)
    assert "no_remote_toolchain_downloads" in _rules(scan_workflow_text(wf, "setup.yml"))


@pytest.mark.parametrize(
    "cmd",
    [
        "psql -c 'CREATE DATABASE tmp_ci'",
        "psql -c 'DROP DATABASE aistock'",
        "psql -c 'ALTER TABLE stocks ADD COLUMN x int'",
        "curl http://127.0.0.1:8001/health",
        "PGPORT=5432 psql -c 'SELECT 1'",
    ],
)
def test_redline4_forbids_ci_ddl_dml_and_prod_targets(cmd: str) -> None:
    wf = VALID_WORKFLOW.replace("python -m pytest -q", cmd)
    findings = scan_workflow_text(wf, "ddl.yml")
    assert "no_ci_ddl_dml_or_prod_db" in _rules(findings)
    assert any("database" in item["reason"] for item in findings)


def test_redline4_forbids_prod_db_env_targeting() -> None:
    wf = """
    jobs:
      ci:
        runs-on: [self-hosted, Windows, aistock-ci]
        timeout-minutes: 30
        env:
          PGPORT: '5432'
          PGDATABASE: aistock
        steps:
          - run: echo test
    """
    assert "no_ci_ddl_dml_or_prod_db" in _rules(scan_workflow_text(wf, "env.yml"))


@pytest.mark.parametrize(
    "job_yaml",
    [
        "runs-on: windows-latest\n    timeout-minutes: 20",
        "runs-on: ubuntu-latest\n    timeout-minutes: 30",
        "runs-on: [self-hosted, Windows, unknown-label]\n    timeout-minutes: 20",
        "runs-on: [self-hosted, Windows, aistock-ci]",
        "runs-on: [self-hosted, Windows, aistock-ci]\n    timeout-minutes: 0",
        "runs-on: [self-hosted, Windows, aistock-ci]\n    timeout-minutes: 240",
    ],
)
def test_redline5_enforces_runner_and_timeout_bounds(job_yaml: str) -> None:
    wf = f"jobs:\n  build:\n    {job_yaml}\n    steps:\n      - run: echo hi\n"
    assert "runner_and_timeout_policy" in _rules(scan_workflow_text(wf, "runner.yml"))


def test_live_repository_workflows_pass_and_zombies_retired(tmp_path: Path) -> None:
    workflows = sorted(Path(".github/workflows").glob("*.yml"))
    names = {p.name for p in workflows}
    assert names == {
        "code-intelligence-refresh.yml",
        "codeql.yml",
        "nightly.yml",
        "runner-queue-watchdog.yml",
        "test.yml",
    }
    assert scan_workflows(workflows) == []
    assert scan_repository() == []
    evidence = build_contract_evidence(workflows)
    assert all(evidence.values())

    receipt_path = tmp_path / "receipt.json"
    assert main(["--output-json", str(receipt_path)]) == 0
    payload = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert payload["schema_version"] == "aistock_ci_workflow_policy_receipt_v1"
    assert payload["status"] == "pass"
    assert payload["workflow_count"] == 5
    assert payload["findings"] == []


def test_policy_test_has_one_owner_matching_its_guardrail_source() -> None:
    from backend.services.validation.file_ownership import FileOwnershipCatalog

    catalog = FileOwnershipCatalog()
    owner = catalog.match_path("backend/tests/scripts/test_ci_workflow_policy_scan.py")
    assert owner.ownership_status == "mapped"
    assert owner.primary_module == catalog.match_path("scripts/ci_workflow_policy_scan.py").primary_module
