"""Fail-closed semantic policy scanner for AIstock CI workflows.

Enforces the 5 core CI security redlines across `.github/workflows/*.yml`
and the fail-closed Nox dependency guard:
1. Forbid online package installation (`pip`/`npm`/`conda`/`mamba`/`poetry`/`go`).
2. Forbid ephemeral database containers (`services:`, `container:`, `docker run/compose`).
3. Forbid remote toolchain downloads (`actions/setup-*`).
4. Forbid destructive/production CI DDL/DML and prod DB/service targeting.
5. Enforce approved self-hosted runner `runs-on` policy and `timeout-minutes` bounds.
"""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path
from typing import Any, Iterable

import yaml

DEFAULT_WORKFLOW_ROOT = Path(".github/workflows")
DEFAULT_NOX_PATH = Path("noxfile.py")

APPROVED_SELF_HOSTED_LABELS = frozenset({"aistock-ci", "aistock-ci-security"})
MAX_JOB_TIMEOUT_MINUTES = 180
MAX_CONTROL_JOB_TIMEOUT_MINUTES = 20

_INSTALL_RE = re.compile(
    r"\b(?:python(?:\d+(?:\.\d+)?)?\s+-m\s+)?pip(?:\d+(?:\.\d+)?)?\s+install\b"
    r"|\bnpm\s+(?:ci|install)\b|\b(?:conda|mamba|poetry)\s+install\b|\bgo\s+mod\s+download\b",
    re.IGNORECASE,
)
_OFFLINE_ALLOW_RE = re.compile(r"(?:^|\s)--(?:offline|no-index)(?:\s|$)", re.IGNORECASE)
_SETUP_ACTION_RE = re.compile(r"^actions/setup-(?:python|node|go|miniconda|java|dotnet|ruby)@", re.IGNORECASE)
_DB_TOKEN_RE = re.compile(r"\b(?:postgres(?:ql)?|timescale(?:db)?)\b", re.IGNORECASE)
_DB_CONTAINER_CMD_RE = re.compile(
    r"\b(?:docker\s+(?:run|compose\s+(?:up|run))|docker-compose\s+(?:up|run))\b[^\n]*\b(?:postgres|timescale)\b",
    re.IGNORECASE,
)
_DDL_DML_RE = re.compile(
    r"\b(?:CREATE|DROP)\s+(?:DATABASE|SCHEMA|TABLE|INDEX)\b|\bALTER\s+TABLE\b|\bTRUNCATE\s+(?:TABLE\s+)?[A-Za-z_]"
    r"|\b(?:psql|sqlcmd)\b[^\n]*(?:\bcreate\s+(?:database|table|index)\b|\balter\s+table\b"
    r"|\bdrop\s+|\binsert\s+into\b|\bupdate\s+\w+\s+set\b|\bdelete\s+from\b|\btruncate\s+)",
    re.IGNORECASE,
)
_PROD_TARGET_RE = re.compile(
    r"(?:postgres(?:ql)?://[^\s'\"]*:5432\b|(?:127\.0\.0\.1|localhost):(?:5432|8001|3000|19080|8765)\b|\bPGPORT\s*=\s*['\"]?5432\b)",
    re.IGNORECASE,
)
_CONTROL_JOB_ID_RE = re.compile(r"(?:preflight|summary|watchdog|reconcile|metadata)", re.IGNORECASE)


def _finding(path: str, line: int, rule: str, reason: str, text: str) -> dict[str, str]:
    return {"path": path, "line": str(line), "rule": rule, "reason": reason, "text": text.strip()}


def _locate_line(lines: list[str], needle: str, start: int = 0) -> int:
    target = needle.strip()
    if target:
        for idx in range(start, len(lines)):
            if target in lines[idx]:
                return idx + 1
        for idx, line in enumerate(lines):
            if target in line:
                return idx + 1
    return 1


def _scan_run_script(script: str, path: str, lines: list[str], start: int) -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    for raw in script.splitlines():
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue
        line_no = _locate_line(lines, stripped, start)
        if _INSTALL_RE.search(stripped) and not _OFFLINE_ALLOW_RE.search(stripped):
            findings.append(_finding(path, line_no, "no_online_package_install", "online package installation is prohibited in CI", stripped))
        if _DB_CONTAINER_CMD_RE.search(stripped):
            findings.append(_finding(path, line_no, "no_ephemeral_db_containers", "ephemeral postgres/timescale container creation is prohibited in CI", stripped))
        if _DDL_DML_RE.search(stripped):
            findings.append(_finding(path, line_no, "no_ci_ddl_dml_or_prod_db", "destructive database DDL/DML execution is prohibited in CI", stripped))
        elif _PROD_TARGET_RE.search(stripped):
            findings.append(_finding(path, line_no, "no_ci_ddl_dml_or_prod_db", "production database or service port targeting is prohibited in CI", stripped))
    return findings


def _scan_env_map(env: Any, path: str, lines: list[str], start: int) -> list[dict[str, str]]:
    if not isinstance(env, dict):
        return []
    findings: list[dict[str, str]] = []
    for key, val in env.items():
        k, v = str(key).upper(), str(val or "").strip()
        if (k == "PGPORT" and v == "5432") or (k == "PGDATABASE" and v.lower() == "aistock") or _PROD_TARGET_RE.search(v):
            findings.append(_finding(path, _locate_line(lines, f"{key}:", start), "no_ci_ddl_dml_or_prod_db",
                                     "production database or service port targeting is prohibited in CI", f"{key}: {v}"))
    return findings


def _check_runner_and_timeout(job_id: str, job: dict[str, Any], path: str, lines: list[str], start: int) -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    runs_on, timeout = job.get("runs-on"), job.get("timeout-minutes")
    is_ubuntu = isinstance(runs_on, str) and runs_on.strip().lower() == "ubuntu-latest"

    valid_runner = False
    if isinstance(runs_on, list):
        lowered = {str(item).strip().lower() for item in runs_on}
        valid_runner = "self-hosted" in lowered and bool(lowered & APPROVED_SELF_HOSTED_LABELS)
    elif isinstance(runs_on, str):
        lower = runs_on.strip().lower()
        valid_runner = ("self-hosted" in lower and any(lbl in lower for lbl in APPROVED_SELF_HOSTED_LABELS)) if "${{" in lower else (is_ubuntu and bool(_CONTROL_JOB_ID_RE.search(job_id)))

    if not valid_runner:
        findings.append(_finding(path, _locate_line(lines, "runs-on:", start), "runner_and_timeout_policy",
                                 "job must target an approved self-hosted runner or bounded control lane", f"{job_id}: runs-on={runs_on!r}"))

    valid_timeout = isinstance(timeout, int) and not isinstance(timeout, bool) and 1 <= timeout <= MAX_JOB_TIMEOUT_MINUTES
    if valid_timeout and is_ubuntu and timeout > MAX_CONTROL_JOB_TIMEOUT_MINUTES:
        valid_timeout = False
    if not valid_timeout:
        line_no = _locate_line(lines, "timeout-minutes:", start) if timeout is not None else start + 1
        findings.append(_finding(path, line_no, "runner_and_timeout_policy",
                                 "job must declare explicit timeout-minutes within allowed bounds", f"{job_id}: timeout-minutes={timeout!r}"))
    return findings


def scan_workflow_text(text: str, path: str = "workflow.yml") -> list[dict[str, str]]:
    lines = text.splitlines()
    try:
        doc = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        return [_finding(path, 1, "yaml_parse", f"invalid workflow YAML: {exc}", path)]

    if not isinstance(doc, dict) or not isinstance(doc.get("jobs"), dict):
        findings = _scan_run_script(text, path, lines, 0)
        for idx, raw in enumerate(lines, start=1):
            stripped = raw.strip()
            if not stripped or stripped.startswith("#"):
                continue
            if re.match(r"^(?:-\s*)?services\s*:", stripped, re.IGNORECASE):
                findings.append(_finding(path, idx, "no_ephemeral_db_containers", "CI workflow services are prohibited; use existing DEV database lane", stripped))
            elif re.match(r"^(?:-\s*)?uses\s*:\s*actions/setup-(?:python|node|go|miniconda|java|dotnet|ruby)@", stripped, re.IGNORECASE):
                findings.append(_finding(path, idx, "no_remote_toolchain_downloads", "remote toolchain download via actions/setup-* is prohibited; use prebuilt runner", stripped))
        return findings

    findings: list[dict[str, str]] = _scan_env_map(doc.get("env"), path, lines, 0)
    for job_id, job in doc["jobs"].items():
        if not isinstance(job, dict):
            continue
        job_start = max(0, _locate_line(lines, f"  {job_id}:", 0) - 1)
        findings.extend(_scan_env_map(job.get("env"), path, lines, job_start))
        if job.get("services"):
            findings.append(_finding(path, _locate_line(lines, "services:", job_start), "no_ephemeral_db_containers",
                                     "CI workflow services are prohibited; use existing DEV database lane", f"{job_id}: services"))
        container = job.get("container")
        container_img = container.get("image", "") if isinstance(container, dict) else str(container or "")
        if container_img and _DB_TOKEN_RE.search(str(container_img)):
            findings.append(_finding(path, _locate_line(lines, "container:", job_start), "no_ephemeral_db_containers",
                                     "ephemeral postgres/timescale container is prohibited in CI", f"{job_id}: {container_img}"))
        for step in job.get("steps") or []:
            if not isinstance(step, dict):
                continue
            uses = str(step.get("uses") or "").strip()
            if uses and _SETUP_ACTION_RE.search(uses):
                findings.append(_finding(path, _locate_line(lines, uses, job_start), "no_remote_toolchain_downloads",
                                         "remote toolchain download via actions/setup-* is prohibited; use prebuilt runner", uses))
            findings.extend(_scan_env_map(step.get("env"), path, lines, job_start))
            if isinstance(step.get("run"), str):
                findings.extend(_scan_run_script(step["run"], path, lines, job_start))
        findings.extend(_check_runner_and_timeout(str(job_id), job, path, lines, job_start))
    return findings


def scan_workflows(paths: Iterable[Path]) -> list[dict[str, str]]:
    return [item for path in paths for item in scan_workflow_text(path.read_text(encoding="utf-8"), path.as_posix())]


def scan_nox_text(text: str, path: str = "noxfile.py") -> list[dict[str, str]]:
    """Ensure Nox npm ci fallback fails closed inside CI."""
    if "npm" not in text or re.search(r"npm[\"']\s*,\s*[\"']ci", text, re.IGNORECASE) is None:
        return []
    if "_ci_dependency_install_forbidden" in text and "session.error" in text:
        return []
    return [_finding(path, 1, "no_online_package_install", "Nox contains npm ci without a CI fail-closed dependency guard", "npm ci")]


def build_contract_evidence(paths: Iterable[Path], *, nox_path: Path = DEFAULT_NOX_PATH) -> dict[str, bool]:
    path_list = list(paths)
    failed_rules = {item.get("rule", "") for item in scan_workflows(path_list)}
    nox_ok = nox_path.exists() and not scan_nox_text(nox_path.read_text(encoding="utf-8"), nox_path.as_posix())
    evidence = {
        "no_online_package_install": "no_online_package_install" not in failed_rules,
        "no_ephemeral_db_containers": "no_ephemeral_db_containers" not in failed_rules,
        "no_remote_toolchain_downloads": "no_remote_toolchain_downloads" not in failed_rules,
        "no_ci_ddl_dml_or_prod_db": "no_ci_ddl_dml_or_prod_db" not in failed_rules,
        "runner_and_timeout_policy": "runner_and_timeout_policy" not in failed_rules and "yaml_parse" not in failed_rules,
        "nox_ci_install_fail_closed_guard": nox_ok,
    }
    evidence["policy_scanner_environment_and_nox_contract_checks"] = bool(path_list) and all(evidence.values())
    return evidence


def scan_repository(workflow_root: Path = DEFAULT_WORKFLOW_ROOT, nox_path: Path = DEFAULT_NOX_PATH) -> list[dict[str, str]]:
    findings = scan_workflows(sorted(workflow_root.glob("*.yml")))
    if nox_path.exists():
        findings.extend(scan_nox_text(nox_path.read_text(encoding="utf-8"), nox_path.as_posix()))
    else:
        findings.append(_finding(nox_path.as_posix(), 1, "nox_missing", "Nox validation contract file is missing", nox_path.as_posix()))
    return findings


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workflow-root", type=Path, default=DEFAULT_WORKFLOW_ROOT)
    parser.add_argument("--nox-path", type=Path, default=DEFAULT_NOX_PATH)
    parser.add_argument("--output-json", type=Path)
    args = parser.parse_args(argv)
    paths = sorted(args.workflow_root.glob("*.yml"))
    findings = scan_repository(args.workflow_root, args.nox_path)
    payload = {
        "schema_version": "aistock_ci_workflow_policy_receipt_v1",
        "workflow_count": len(paths),
        "nox_checked": args.nox_path.as_posix(),
        "contract_evidence": build_contract_evidence(paths, nox_path=args.nox_path),
        "status": "pass" if not findings else "blocked",
        "findings": findings,
    }
    encoded = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    if args.output_json:
        args.output_json.parent.mkdir(parents=True, exist_ok=True)
        args.output_json.write_text(encoded, encoding="utf-8")
    print(encoded, end="")
    return 0 if not findings else 1


if __name__ == "__main__":
    raise SystemExit(main())
