from __future__ import annotations

import argparse
import contextlib
import json
import os
import subprocess
import sys
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping

DEFAULT_REPO = "licong01-cloud/AIstock"
DEFAULT_WORKFLOW = "nightly.yml"
SCHEMA_VERSION = "aistock_runner_health_v1"
GITHUB_API = "https://api.github.com"
MAX_QUEUED_RUNS_TO_INSPECT = 5
# Wall-clock schedule in UTC+8; repository_dispatch retains automatic admission.
SCHEDULED_WORKFLOWS = {
    "code-intelligence-refresh.yml": ("aistock_code_intelligence", 2, 30, 45),
    "nightly.yml": ("aistock_nightly", 3, 7, 180),
    "codeql.yml": ("aistock_codeql", 4, 27, 75),
}


def _dispatch_api(path: str, payload: dict | None = None) -> Any:
    """Use existing gh authentication/transport; never print credential/error bodies."""
    args = ["gh", "api", path]
    if payload is not None:
        args += ["--method", "POST", "--input", "-"]
    # Same command-scoped REST route as the canonical workflow; no global proxy edits.
    env = os.environ.copy()
    bypass = [entry.strip() for key in ("NO_PROXY", "no_proxy")
              for entry in env.get(key, "").split(",") if entry.strip()]
    if "api.github.com" not in {entry.lower() for entry in bypass}:
        bypass.append("api.github.com")
    env["NO_PROXY"] = env["no_proxy"] = ",".join(bypass)
    # gh emits UTF-8, not the Windows console code page. Decode on this thread so
    # invalid bytes become a catchable error rather than a reader-thread crash.
    result = subprocess.run(args, input=json.dumps(payload).encode("utf-8") if payload is not None else None,
                            capture_output=True, timeout=30, check=False, env=env)
    if result.returncode:
        raise RuntimeError(f"GitHub scheduled-dispatch request failed (exit {result.returncode})")
    output = result.stdout.decode("utf-8")
    data = json.loads(output) if output.strip() else {}
    if not isinstance(data, dict):
        raise ValueError("GitHub scheduled-dispatch response must be an object")
    return data


def _save_cycle(path: Path, receipt: dict) -> None:
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


@contextlib.contextmanager
def _dispatch_lock(root: Path):
    """OS lock is released on exit/crash; no stale lock pruning or process control."""
    root.mkdir(parents=True, exist_ok=True)
    with (root / "dispatch.lock").open("a+b") as stream:
        if stream.tell() == 0:
            stream.write(b"0")
            stream.flush()
        stream.seek(0)
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            stream.seek(0)
            if os.name == "nt":
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(stream, fcntl.LOCK_UN)


def dispatch_scheduled_cycle(*, state_root: Path, apply: bool = False,
                             now: datetime | None = None, request=None) -> dict:
    """One bounded tick. Dispatch is not validation; ambiguous POST is never replayed."""
    observed = now if now is not None else datetime.now(timezone.utc)
    if observed.tzinfo is None or observed.utcoffset() is None:
        raise ValueError("scheduler clock must include a timezone")
    local = observed.astimezone(timezone(timedelta(hours=8)))
    cycle = local.date().isoformat()
    request = request or _dispatch_api
    report = {"schema_version": "aistock_scheduled_dispatch_v1",
              "cycle_date": cycle, "observed_at": local.isoformat(),
              "validation_status": "not_executed", "workflows": [], "blocking": []}
    if not apply:
        report["workflows"] = [{"workflow": name, "trigger": f"{hour:02}:{minute:02}",
                                "budget_minutes": budget}
                               for name, (_, hour, minute, budget) in SCHEDULED_WORKFLOWS.items()]
        return report  # No files, auth lookup, network, or execution.
    with _dispatch_lock(state_root):
        for name, (event, hour, minute, budget) in SCHEDULED_WORKFLOWS.items():
            due = local.replace(hour=hour, minute=minute, second=0, microsecond=0)
            if local < due:
                continue
            path = state_root / f"{cycle}-{name}.json"
            receipt = {
                "workflow": name, "cycle_date": cycle, "status": "pending",
                "validation_status": "not_executed",
            }
            phase = "receipt"
            try:
                loaded = _read_json(path) if path.exists() else receipt
                if not isinstance(loaded, dict) or loaded.get("workflow") != name or loaded.get("cycle_date") != cycle:
                    raise ValueError("scheduled receipt identity mismatch")
                if loaded.get("status") not in {"pending", "submitted", "uncertain", "run_observed", "missed_window"}:
                    raise ValueError("unrecognized scheduled receipt state")
                receipt = loaded
                if receipt.get("run_status") == "completed":
                    if receipt.get("conclusion") != "success":
                        report["blocking"].append(f"{name}: observed run failed; validation is not certified")
                    report["workflows"].append(receipt)
                    continue
                phase = "query"
                title = f"AIstock schedule {name} {cycle}"
                runs = request(f"repos/{DEFAULT_REPO}/actions/workflows/{name}/runs"
                               f"?event=repository_dispatch&branch=main&per_page=20")["workflow_runs"]
                if not isinstance(runs, list) or any(not isinstance(run, dict) for run in runs):
                    raise ValueError("GitHub workflow runs must be a list of objects")
                matches = [run for run in runs if run.get("display_title") == title
                           and run.get("event") == "repository_dispatch" and run.get("head_branch") == "main"]
                if len(matches) > 1:
                    raise ValueError("duplicate automatic cycle runs require reconciliation")
                if matches:
                    run = matches[0]
                    head = str(run.get("head_sha", ""))
                    if (not str(run.get("id", "")).isdecimal() or len(head) != 40
                            or any(c not in "0123456789abcdef" for c in head)
                            or run.get("status") not in {"queued", "in_progress", "completed", "waiting", "pending", "requested"}):
                        raise ValueError("automatic run identity/status invalid")
                    receipt.update(status="run_observed", run_id=matches[0]["id"],
                                   source_head=head, run_status=run["status"], conclusion=run.get("conclusion"))
                    if run["status"] == "completed" and run.get("conclusion") != "success":
                        report["blocking"].append(f"{name}: observed run failed; validation is not certified")
                    elif local > due.replace(hour=7, minute=0) - timedelta(minutes=budget) and run["status"] != "in_progress":
                        report["blocking"].append(f"{name}: execution window missed; inspect run {run['id']}")
                elif receipt["status"] in {"submitted", "uncertain", "run_observed"}:
                    # Never replay a request which may already have reached GitHub.
                    report["blocking"].append(f"{name}: dispatch not yet observed; no POST replay")
                elif local > due.replace(hour=7, minute=0) - timedelta(minutes=budget):
                    receipt["status"] = "missed_window"
                    report["blocking"].append(f"{name}: overnight budget unavailable; not executed")
                else:
                    receipt.update(status="uncertain", attempted_at=local.isoformat())
                    _save_cycle(path, receipt)  # Durable intent BEFORE the only side effect.
                    phase = "dispatch"
                    request(f"repos/{DEFAULT_REPO}/dispatches",
                            {"event_type": event, "client_payload": {"cycle_date": cycle}})
                    receipt["status"] = "submitted"
                receipt.pop("error_type", None)
                receipt.pop("error_phase", None)
            except (RuntimeError, OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as exc:
                receipt["error_type"] = type(exc).__name__
                receipt["error_phase"] = phase
                report["blocking"].append(f"{name}: {phase}: {type(exc).__name__}; see last-tick.json")
            # Never overwrite an unreadable/mismatched receipt or lose its POST intent.
            if phase != "receipt":
                _save_cycle(path, receipt)
            report["workflows"].append(receipt)
        _save_cycle(state_root / "last-tick.json", report)
    return report


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_time(value: str | None) -> datetime | None:
    if not value:
        return None
    raw = value.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _read_json(path: str | Path) -> Any:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def resolve_github_token() -> tuple[str | None, str]:
    """Resolve a GitHub token for local and Actions runner-health checks."""
    for name in ("AISTOCK_RUNNER_HEALTH_TOKEN", "GH_TOKEN", "GITHUB_TOKEN"):
        value = os.environ.get(name)
        if value:
            return value, name
    try:
        proc = subprocess.run(
            ["gh", "auth", "token"],
            text=True,
            capture_output=True,
            check=False,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return None, f"gh_auth_error:{type(exc).__name__}"
    token = proc.stdout.strip()
    if proc.returncode == 0 and token:
        return token, "gh_auth_token"
    return None, "missing"


def _github_get(path: str, *, token: str | None, timeout_seconds: int = 30) -> Any:
    request = urllib.request.Request(f"{GITHUB_API}{path}")
    request.add_header("Accept", "application/vnd.github+json")
    request.add_header("X-GitHub-Api-Version", "2022-11-28")
    request.add_header("User-Agent", "AIstock-runner-health")
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"GitHub API {path} failed: HTTP {exc.code}: {body}") from exc
    except Exception as exc:  # pragma: no cover - network failures vary by host
        raise RuntimeError(f"GitHub API {path} failed: {exc}") from exc


def _github_post(path: str, *, token: str | None, timeout_seconds: int = 30) -> None:
    request = urllib.request.Request(f"{GITHUB_API}{path}", data=b"", method="POST")
    request.add_header("Accept", "application/vnd.github+json")
    request.add_header("X-GitHub-Api-Version", "2022-11-28")
    request.add_header("User-Agent", "AIstock-runner-health")
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(request, timeout=timeout_seconds):
            return
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"GitHub API {path} failed: HTTP {exc.code}: {body}") from exc
    except Exception as exc:  # pragma: no cover - network failures vary by host
        raise RuntimeError(f"GitHub API {path} failed: {exc}") from exc


def _label_names(runner: dict[str, Any]) -> set[str]:
    return {str(item.get("name") or "").lower() for item in runner.get("labels") or []}


def _job_label_names(job: dict[str, Any]) -> set[str]:
    labels: set[str] = set()
    for item in job.get("labels") or []:
        value = item.get("name") if isinstance(item, dict) else item
        if value:
            labels.add(str(value).lower())
    return labels


def _runner_summary(runner: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": runner.get("id"),
        "name": runner.get("name"),
        "os": runner.get("os"),
        "status": runner.get("status"),
        "busy": runner.get("busy"),
        "labels": sorted(_label_names(runner)),
    }


def _matching_runners(runners: list[dict[str, Any]], required_labels: list[str]) -> list[dict[str, Any]]:
    required = {label.lower() for label in required_labels}
    matches: list[dict[str, Any]] = []
    for runner in runners:
        labels = _label_names(runner)
        if str(runner.get("status") or "").lower() == "online" and required.issubset(labels):
            matches.append(_runner_summary(runner))
    return matches


def _runner_role_matches(
    runners: list[dict[str, Any]],
    required_roles: Mapping[str, list[str]],
) -> dict[str, list[dict[str, Any]]]:
    return {
        role: _matching_runners(runners, labels)
        for role, labels in required_roles.items()
    }


def _stale_queued_runs(
    runs: list[dict[str, Any]],
    *,
    stale_minutes: int,
    now: datetime,
    include_in_progress: bool = False,
) -> list[dict[str, Any]]:
    allowed = {"queued", "waiting", "pending", "requested"}
    if include_in_progress:
        allowed.add("in_progress")
    stale: list[dict[str, Any]] = []
    for run in runs:
        if str(run.get("status") or "").lower() not in allowed:
            continue
        created_at = _parse_time(str(run.get("created_at") or ""))
        age_minutes = None
        if created_at:
            age_minutes = max(0.0, (now - created_at).total_seconds() / 60.0)
        if age_minutes is None or age_minutes >= stale_minutes:
            stale.append(
                {
                    "run_id": run.get("id") or run.get("databaseId"),
                    "status": run.get("status"),
                    "created_at": run.get("created_at") or run.get("createdAt"),
                    "age_minutes": round(age_minutes, 1) if age_minutes is not None else None,
                    "url": run.get("html_url") or run.get("url"),
                    "head_branch": run.get("head_branch") or run.get("headBranch"),
                    "head_sha": run.get("head_sha") or run.get("headSha"),
                    "event": run.get("event"),
                    "display_title": run.get("display_title"),
                }
            )
    return stale


def cancel_stale_scheduled_runs(
    *,
    repo: str,
    workflow: str,
    stale_queued_minutes: int,
    current_run_id: int,
    current_event: str,
    expected_head_branch: str,
    token: str | None,
    now: datetime | None = None,
    runs_payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Cancel only superseded scheduled runs which still have no active job."""
    receipt: dict[str, Any] = {
        "schema_version": "aistock_runner_queue_reconciliation_v1",
        "workflow": workflow,
        "current_run_id": current_run_id,
        "current_event": current_event,
        "expected_head_branch": expected_head_branch,
        "stale_queued_minutes": stale_queued_minutes,
        "cancelled_run_ids": [],
        "skipped": [],
        "errors": [],
        "workflow_gate": "ready",
    }
    if current_event != "schedule":
        receipt["action"] = "noop_non_scheduled_run"
        return receipt
    if not token:
        receipt["errors"].append("GitHub Actions write token is unavailable")
        receipt["workflow_gate"] = "blocked"
        return receipt

    try:
        payload = runs_payload or _github_get(
            f"/repos/{repo}/actions/workflows/{workflow}/runs?status=queued&per_page={MAX_QUEUED_RUNS_TO_INSPECT}",
            token=token,
        )
    except Exception as exc:
        receipt["errors"].append({"run_id": None, "error": str(exc)})
        receipt["workflow_gate"] = "blocked"
        receipt["action"] = "query_failed"
        return receipt
    stale_runs = _stale_queued_runs(
        list(payload.get("workflow_runs") or payload.get("runs") or []),
        stale_minutes=stale_queued_minutes,
        now=now or datetime.now(timezone.utc),
    )
    for run in stale_runs:
        run_id = run.get("run_id")
        if not run_id or int(run_id) == int(current_run_id):
            continue
        if not _automatic_run(run, workflow) or run.get("head_branch") != expected_head_branch:
            receipt["skipped"].append({"run_id": run_id, "reason": "identity_mismatch"})
            continue
        try:
            exact = _github_get(f"/repos/{repo}/actions/runs/{run_id}", token=token)
            if (
                str(exact.get("status") or "").lower() != "queued"
                or not _automatic_run(exact, workflow)
                or exact.get("head_branch") != expected_head_branch
            ):
                receipt["skipped"].append({"run_id": run_id, "reason": "state_changed"})
                continue
            jobs = _github_get(f"/repos/{repo}/actions/runs/{run_id}/jobs?per_page=100", token=token)
            active_jobs = [
                job
                for job in jobs.get("jobs") or []
                if str(job.get("status") or "").lower() == "in_progress"
            ]
            if active_jobs:
                receipt["skipped"].append({"run_id": run_id, "reason": "active_job"})
                continue
            _github_post(f"/repos/{repo}/actions/runs/{run_id}/cancel", token=token)
            receipt["cancelled_run_ids"].append(int(run_id))
        except Exception as exc:  # fail closed and retain the exact run
            receipt["errors"].append({"run_id": run_id, "error": str(exc)})
    if receipt["errors"]:
        receipt["workflow_gate"] = "blocked"
    receipt["action"] = "cancelled_stale_runs" if receipt["cancelled_run_ids"] else "noop"
    return receipt


def _automatic_run(run: Mapping[str, Any], workflow: str) -> bool:
    if run.get("event") == "schedule":
        return True
    if run.get("event") != "repository_dispatch" or workflow not in SCHEDULED_WORKFLOWS:
        return False
    title = str(run.get("display_title", ""))
    prefix = f"AIstock schedule {workflow} "
    if not title.startswith(prefix):
        return False
    try:
        cycle = datetime.strptime(title[len(prefix):], "%Y-%m-%d").date().isoformat()
    except ValueError:
        return False
    return title == prefix + cycle


def _queued_job_summaries(payload: Mapping[str, Any], *, now: datetime | None = None) -> list[dict[str, Any]]:
    queued_statuses = {"queued", "waiting", "pending", "requested"}
    summaries: list[dict[str, Any]] = []
    for job in payload.get("jobs") or []:
        status = str(job.get("status") or "").lower()
        if status not in queued_statuses:
            continue
        created_raw = job.get("created_at") or job.get("createdAt")
        created_at = _parse_time(str(created_raw or ""))
        age_minutes = round(max(0.0, (now - created_at).total_seconds() / 60.0), 1) if (now and created_at) else None
        summaries.append(
            {
                "job_id": job.get("id") or job.get("databaseId"),
                "name": job.get("name"),
                "status": status,
                "created_at": created_raw,
                "age_minutes": age_minutes,
                "labels": sorted(_job_label_names(job)),
                "url": job.get("html_url") or job.get("url"),
            }
        )
    return summaries


def _job_payload_for_run(
    run_id: int | str,
    *,
    repo: str,
    token: str | None,
    jobs_payloads: Mapping[int | str, Mapping[str, Any]] | None,
    fetch_jobs: bool,
) -> Mapping[str, Any]:
    if jobs_payloads is not None:
        return jobs_payloads.get(run_id) or jobs_payloads.get(str(run_id)) or {"jobs": []}
    if not fetch_jobs:
        return {"jobs": []}
    return _github_get(
        f"/repos/{repo}/actions/runs/{run_id}/jobs?filter=all&per_page=100",
        token=token,
        timeout_seconds=10,
    )


def _annotate_stale_runs_with_jobs(
    stale_runs: list[dict[str, Any]],
    *,
    repo: str,
    required_labels: list[str],
    required_roles: Mapping[str, list[str]] | None = None,
    stale_minutes: int = 10,
    now: datetime | None = None,
    token: str | None,
    jobs_payloads: Mapping[int | str, Mapping[str, Any]] | None,
    fetch_jobs: bool,
    errors: list[str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    role_label_sets = [
        {label.lower() for label in labels}
        for labels in (required_roles or {}).values()
        if labels
    ]
    if not role_label_sets:
        role_label_sets = [{label.lower() for label in required_labels}]
    effective_stale: list[dict[str, Any]] = []
    matching: list[dict[str, Any]] = []
    other_role: list[dict[str, Any]] = []
    for run in stale_runs:
        run_id = run.get("run_id")
        is_in_progress = str(run.get("status") or "").lower() == "in_progress"
        try:
            jobs_payload = _job_payload_for_run(
                run_id,
                repo=repo,
                token=token,
                jobs_payloads=jobs_payloads,
                fetch_jobs=fetch_jobs,
            )
        except Exception as exc:
            errors.append(str(exc))
            run["queued_jobs"] = []
            run["queue_role_match"] = "unknown"
            effective_stale.append(run)
            matching.append(run)
            continue
        queued_jobs = _queued_job_summaries(jobs_payload, now=now)
        if is_in_progress:
            # In-progress runs are only stale if they contain a queued job whose own
            # queue wait exceeds stale_minutes (avoiding false positives on freshly
            # queued downstream jobs inside a long-running workflow).
            queued_jobs = [
                job
                for job in queued_jobs
                if (
                    job.get("age_minutes")
                    if job.get("age_minutes") is not None
                    else run.get("age_minutes")
                )
                is None
                or float(
                    job["age_minutes"]
                    if job.get("age_minutes") is not None
                    else run["age_minutes"]
                )
                >= stale_minutes
            ]
            if not queued_jobs:
                continue
            job_ages = [job["age_minutes"] for job in queued_jobs if job.get("age_minutes") is not None]
            if job_ages:
                run["age_minutes"] = max(job_ages)
        run["queued_jobs"] = queued_jobs
        effective_stale.append(run)
        jobs_with_labels = [job for job in queued_jobs if job.get("labels")]
        matching_jobs = [
            job
            for job in jobs_with_labels
            if any(role_set.issubset(set(job["labels"])) for role_set in role_label_sets)
        ]
        if matching_jobs:
            run["queue_role_match"] = "matching"
            run["matching_queued_jobs"] = matching_jobs
            matching.append(run)
        elif jobs_with_labels:
            run["queue_role_match"] = "other_role"
            other_role.append(run)
        else:
            # A workflow can be queued by concurrency before GitHub creates a job.
            # Preserve the old fail-closed behavior when no job labels exist.
            run["queue_role_match"] = "unknown"
            matching.append(run)
    return effective_stale, matching, other_role


def _idle_runner_can_accept_stale_run(
    run: Mapping[str, Any],
    idle_runners: list[dict[str, Any]],
) -> bool:
    if not idle_runners:
        return False
    if run.get("queue_role_match") != "matching":
        return True
    for job in run.get("matching_queued_jobs") or []:
        job_labels = set(job.get("labels") or [])
        if not job_labels:
            return True
        if any(job_labels.issubset(set(runner.get("labels") or [])) for runner in idle_runners):
            return True
    return False


def build_runner_health_report(
    *,
    repo: str = DEFAULT_REPO,
    workflow: str = DEFAULT_WORKFLOW,
    required_labels: list[str] | None = None,
    required_roles: Mapping[str, list[str]] | None = None,
    advisory_roles: Mapping[str, list[str]] | None = None,
    stale_queued_minutes: int = 10,
    runners_payload: dict[str, Any] | None = None,
    runs_payload: dict[str, Any] | None = None,
    jobs_payloads: Mapping[int | str, Mapping[str, Any]] | None = None,
    token: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    required = required_labels or ["self-hosted", "windows"]
    current_time = now or datetime.now(timezone.utc)
    errors: list[str] = []
    if runners_payload is None:
        try:
            runners_payload = _github_get(f"/repos/{repo}/actions/runners?per_page=100", token=token)
        except Exception as exc:
            runners_payload = {"total_count": None, "runners": []}
            errors.append(str(exc))
    fetch_jobs = runs_payload is None
    if runs_payload is None:
        combined_runs: list[dict[str, Any]] = []
        seen_run_ids: set[Any] = set()
        for run_status in ("queued", "in_progress"):
            try:
                page = _github_get(
                    f"/repos/{repo}/actions/workflows/{workflow}/runs?status={run_status}&per_page={MAX_QUEUED_RUNS_TO_INSPECT}",
                    token=token,
                )
            except Exception as exc:
                errors.append(str(exc))
                continue
            for item in list(page.get("workflow_runs") or page.get("runs") or []):
                rid = item.get("id") or item.get("databaseId")
                if rid is not None and rid in seen_run_ids:
                    continue
                if rid is not None:
                    seen_run_ids.add(rid)
                combined_runs.append(item)
        runs_payload = {"workflow_runs": combined_runs}

    runners = list(runners_payload.get("runners") or [])
    matching = _matching_runners(runners, required)
    effective_required_roles = dict(required_roles or {})
    effective_advisory_roles = {
        role: labels
        for role, labels in (advisory_roles or {}).items()
        if role not in effective_required_roles
    }
    role_matches = _runner_role_matches(runners, effective_required_roles)
    advisory_role_matches = _runner_role_matches(runners, effective_advisory_roles)
    queued_runs = list(runs_payload.get("workflow_runs") or runs_payload.get("runs") or [])
    candidate_stale_runs = _stale_queued_runs(
        queued_runs,
        stale_minutes=stale_queued_minutes,
        now=current_time,
        include_in_progress=True,
    )
    stale_runs, matching_stale_runs, other_role_stale_runs = _annotate_stale_runs_with_jobs(
        candidate_stale_runs,
        repo=repo,
        required_labels=required,
        required_roles=effective_required_roles,
        stale_minutes=stale_queued_minutes,
        now=current_time,
        token=token,
        jobs_payloads=jobs_payloads,
        fetch_jobs=fetch_jobs,
        errors=errors,
    )
    idle_matching = (
        [
            runner
            for matches in role_matches.values()
            for runner in matches
            if not bool(runner.get("busy"))
        ]
        if role_matches
        else [runner for runner in matching if not bool(runner.get("busy"))]
    )
    online_but_not_accepting_work = any(
        _idle_runner_can_accept_stale_run(run, idle_matching) for run in matching_stale_runs
    )
    blocking: list[str] = []
    warnings: list[str] = []
    if errors:
        blocking.append("unable to query GitHub runner health")
        if any("HTTP 403" in item or "HTTP 401" in item for item in errors):
            warnings.append(
                "runner API requires a token with repository Administration read permission; "
                "configure AISTOCK_RUNNER_HEALTH_TOKEN when GITHUB_TOKEN is insufficient"
            )
    if not matching:
        blocking.append(
            "no online GitHub Actions runner matches required labels: " + ", ".join(required)
        )
    for role, matches in role_matches.items():
        if not matches:
            blocking.append(
                f"no online GitHub Actions runner matches role {role}: "
                + ", ".join(effective_required_roles[role])
            )
    if role_matches and all(role_matches.values()):
        role_runner_ids = {
            int(runner["id"])
            for matches in role_matches.values()
            for runner in matches
            if runner.get("id") is not None
        }
        if len(role_runner_ids) < len(role_matches):
            blocking.append("runner roles do not provide distinct online capacity")
    missing_advisory_roles: list[str] = []
    for role, matches in advisory_role_matches.items():
        if not matches:
            missing_advisory_roles.append(role)
            warnings.append(
                f"advisory role {role} has no online GitHub Actions runner: "
                + ", ".join(effective_advisory_roles[role])
            )
    all_matched_roles = {**role_matches, **advisory_role_matches}
    if advisory_role_matches and all_matched_roles and all(all_matched_roles.values()):
        all_role_runner_ids = {
            int(runner["id"])
            for matches in all_matched_roles.values()
            for runner in matches
            if runner.get("id") is not None
        }
        if len(all_role_runner_ids) < len(all_matched_roles):
            warnings.append("advisory runner roles do not have distinct online capacity from required roles")
    if stale_runs:
        warnings.append(f"{len(stale_runs)} queued {workflow} run(s) exceed {stale_queued_minutes} minutes")
    if other_role_stale_runs:
        warnings.append(
            f"{len(other_role_stale_runs)} stale queued {workflow} run(s) belong to other runner roles"
        )
    if online_but_not_accepting_work:
        blocking.append(
            "online idle runner matches required labels but queued work exceeds "
            f"{stale_queued_minutes} minutes; inspect a stuck self-update or listener"
        )
    gate = "blocked" if blocking else "ready"
    return {
        "schema_version": SCHEMA_VERSION,
        "generated_at": _utc_now(),
        "repo": repo,
        "workflow": workflow,
        "required_labels": required,
        "workflow_gate": gate,
        "blocking": blocking,
        "warnings": warnings,
        "errors": errors,
        "all_runners_count": runners_payload.get("total_count", len(runners)),
        "all_runners": [_runner_summary(runner) for runner in runners],
        "online_matching_runners": matching,
        "online_but_not_accepting_work": online_but_not_accepting_work,
        "runner_roles": role_matches,
        "advisory_runner_roles": advisory_role_matches,
        "stale_queued_runs": stale_runs,
        "matching_stale_queued_runs": matching_stale_runs,
        "other_role_stale_queued_runs": other_role_stale_runs,
        "next_actions": _next_actions(gate, required, missing_advisory_roles=missing_advisory_roles),
        "production_gates": {
            "production_ddl_gate": "noop",
            "production_frontend_dependency_gate": "noop",
            "production_backend_dependency_gate": "noop",
        },
    }


def _next_actions(
    gate: str,
    required_labels: list[str],
    *,
    missing_advisory_roles: list[str] | None = None,
) -> list[str]:
    if gate == "ready":
        actions = ["continue AIstock Nightly L3 + DR on the matching self-hosted runner"]
        if missing_advisory_roles:
            actions.append(
                "inspect offline advisory runner role(s): " + ", ".join(missing_advisory_roles)
            )
        return actions
    return [
        "configure AISTOCK_RUNNER_HEALTH_TOKEN with repository Administration read permission if runner API access is denied",
        "inspect runner self-update state and the supervised listener before restarting or re-registering it",
        "start or register the AIstock self-hosted Windows GitHub Actions runner with automatic updates disabled",
        "verify runner labels include: " + ", ".join(required_labels),
        "rerun AIstock Nightly L3 + DR after the runner is online",
    ]


def render_markdown(report: dict[str, Any]) -> str:
    lines = [
        "# AIstock Runner Health",
        "",
        f"- repo: `{report.get('repo')}`",
        f"- workflow: `{report.get('workflow')}`",
        f"- workflow_gate: `{report.get('workflow_gate')}`",
        f"- required_labels: `{', '.join(report.get('required_labels') or [])}`",
        f"- all_runners_count: `{report.get('all_runners_count')}`",
        f"- online_matching_runners: `{len(report.get('online_matching_runners') or [])}`",
        "",
        "## Blocking",
    ]
    blocking = report.get("blocking") or []
    lines.extend([f"- {item}" for item in blocking] or ["- none"])
    lines.extend(["", "## Warnings"])
    warnings = report.get("warnings") or []
    lines.extend([f"- {item}" for item in warnings] or ["- none"])
    lines.extend(["", "## Matching Runners"])
    matches = report.get("online_matching_runners") or []
    if matches:
        for runner in matches:
            lines.append(f"- `{runner.get('name')}` labels={runner.get('labels')} busy={runner.get('busy')}")
    else:
        lines.append("- none")
    lines.extend(["", "## Runner Roles"])
    roles = report.get("runner_roles") or {}
    if roles:
        for role, role_matches in roles.items():
            names = [str(item.get("name")) for item in role_matches]
            lines.append(f"- `{role}`: `{', '.join(names) if names else 'missing'}`")
    else:
        lines.append("- not requested")
    advisory_roles = report.get("advisory_runner_roles") or {}
    if advisory_roles:
        lines.extend(["", "## Advisory Runner Roles"])
        for role, role_matches in advisory_roles.items():
            names = [str(item.get("name")) for item in role_matches]
            lines.append(f"- `{role}`: `{', '.join(names) if names else 'missing (advisory)'}`")
    lines.extend(["", "## Stale Queued Runs"])
    stale = report.get("stale_queued_runs") or []
    if stale:
        for run in stale:
            lines.append(
                f"- run `{run.get('run_id')}` status={run.get('status')} age_minutes={run.get('age_minutes')} url={run.get('url')}"
            )
    else:
        lines.append("- none")
    lines.extend(["", "## Next Actions"])
    lines.extend([f"- {item}" for item in report.get("next_actions") or []])
    lines.extend(["", "## Production Gates"])
    for key, value in (report.get("production_gates") or {}).items():
        lines.append(f"- {key}: `{value}`")
    return "\n".join(lines) + "\n"


def _write_outputs(report: dict[str, Any], *, output_json: str | None, output_md: str | None) -> None:
    if output_json:
        path = Path(output_json)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, indent=2, ensure_ascii=True) + "\n", encoding="utf-8")
    if output_md:
        path = Path(output_md)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(render_markdown(report), encoding="utf-8")


def scheduled_admission(
    *, event: str, budget_minutes: int, source_head: str, run_id: str,
    now: datetime | None = None, cycle_date: str | None = None,
) -> dict[str, Any]:
    """Local admission only: never query GitHub, cancel work, or certify validation.

    Scheduled host work must fit entirely inside 00:00-07:00 UTC+8. Recheck
    after acquiring a runner because queue latency can invalidate preflight.
    An explicitly dispatched operation retains its existing authorization.
    """
    if event not in {"schedule", "workflow_dispatch", "repository_dispatch"}:
        raise ValueError("unsupported background admission event")
    if not 0 < budget_minutes <= 420:
        raise ValueError("background budget must be between 1 and 420 minutes")
    if len(source_head) != 40 or any(c not in "0123456789abcdef" for c in source_head):
        raise ValueError("background source_head must be an exact lowercase commit SHA")
    if not run_id.isdecimal():
        raise ValueError("background run_id must be numeric")
    observed = now if now is not None else datetime.now(timezone.utc)
    if observed.tzinfo is None or observed.utcoffset() is None:
        raise ValueError("background observation must include a timezone")
    local = observed.astimezone(timezone(timedelta(hours=8)))
    if event == "repository_dispatch" and cycle_date != local.date().isoformat():
        raise ValueError("automatic dispatch cycle is missing, stale or future")
    start = local.replace(hour=0, minute=0, second=0, microsecond=0)
    end = start + timedelta(hours=7)
    remaining = max(0.0, (end - local).total_seconds())
    manual = event == "workflow_dispatch"
    admitted = manual or remaining >= budget_minutes * 60
    reason = ("explicit_dispatch" if manual else "fits_overnight_window" if admitted
              else "outside_overnight_window" if local >= end else "insufficient_window_budget")
    return {
        "schema_version": "scheduled_background_admission_v1",
        "admitted": admitted,
        "status": "admitted" if admitted else "deferred",
        "reason": reason,
        "event": event,
        "cycle_date": cycle_date,
        "source_head": source_head,
        "run_id": run_id,
        "workflow": os.environ.get("GITHUB_WORKFLOW", ""),
        "job": os.environ.get("GITHUB_JOB", ""),
        "observed_at": observed.astimezone(timezone.utc).isoformat(),
        "local_observed_at": local.isoformat(),
        "window_end": end.isoformat(),
        "next_scheduled_window": (start + timedelta(days=1)).isoformat(),
        "budget_minutes": budget_minutes,
        "remaining_window_seconds": remaining,
        "validation_status": "not_executed",
        "advances_validation_watermark": False,
        "recovery": "next scheduled run retains prior validation receipts; explicit dispatch remains available",
    }


def _emit_admission(receipt: dict[str, Any], output_json: str | None) -> None:
    if output_json:
        path = Path(output_json)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    if os.environ.get("GITHUB_OUTPUT"):
        with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as stream:
            stream.write(f"background_admitted={str(receipt['admitted']).lower()}\n")
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf-8") as stream:
            stream.write(
                f"\nBackground admission: **{receipt['status']}** ({receipt['reason']}); "
                f"validation=not_executed, watermark unchanged.\n"
                f"Source `{receipt['source_head']}`, budget {receipt['budget_minutes']} min, "
                f"next window `{receipt['next_scheduled_window']}`.\n"
            )
    print(json.dumps(receipt, indent=2))
    if not receipt["admitted"]:
        print("::notice::Scheduled background work deferred to protect daytime PR capacity; not validated.")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Check AIstock GitHub Actions self-hosted runner readiness.")
    sub = parser.add_subparsers(dest="command", required=True)
    admission = sub.add_parser("scheduled-admission", help="Local overnight budget check; no GitHub access.")
    admission.add_argument("--event", default=os.environ.get("GITHUB_EVENT_NAME", ""))
    admission.add_argument("--budget-minutes", type=int, required=True)
    admission.add_argument("--source-head", default=os.environ.get("GITHUB_SHA", ""))
    admission.add_argument("--run-id", default=os.environ.get("GITHUB_RUN_ID", ""))
    admission.add_argument("--output-json")
    dispatch = sub.add_parser("dispatch-scheduled", help="Bounded local wall-clock tick; no business work.")
    dispatch.add_argument("--state-root", type=Path, required=True)
    dispatch.add_argument("--apply", action="store_true", help="Authorize only existing automatic workflows.")
    dispatch.add_argument("--gh-config-dir", type=Path, help="Existing credential location, never copied or printed.")
    dispatch.add_argument("--check-access", action="store_true", help="Read-only workflow access check, no dispatch.")
    doctor = sub.add_parser("doctor", help="Check runner availability for a workflow.")
    doctor.add_argument("--repo", default=DEFAULT_REPO)
    doctor.add_argument("--workflow", default=DEFAULT_WORKFLOW)
    doctor.add_argument("--required-label", action="append", default=[])
    doctor.add_argument(
        "--required-role",
        action="append",
        default=[],
        metavar="ROLE=LABEL,LABEL",
        help="Require one distinct online runner per named role.",
    )
    doctor.add_argument(
        "--advisory-role",
        action="append",
        default=[],
        metavar="ROLE=LABEL,LABEL",
        help="Observe an optional runner role and warn when offline without blocking.",
    )
    doctor.add_argument("--stale-queued-minutes", type=int, default=10)
    doctor.add_argument("--runners-json", help="Use a local runners API payload for tests/offline dry-runs.")
    doctor.add_argument("--runs-json", help="Use a local workflow-runs API payload for tests/offline dry-runs.")
    doctor.add_argument(
        "--jobs-json",
        help="Use a run-id to jobs API payload mapping for deterministic role-aware queue checks.",
    )
    doctor.add_argument("--output-json")
    doctor.add_argument("--output-md")
    cancel = sub.add_parser(
        "cancel-stale-queued",
        help="Cancel stale scheduled runs after exact queued/no-active-job revalidation.",
    )
    cancel.add_argument("--repo", default=DEFAULT_REPO)
    cancel.add_argument("--workflow", default=DEFAULT_WORKFLOW)
    cancel.add_argument("--stale-queued-minutes", type=int, default=30)
    cancel.add_argument("--current-run-id", type=int, required=True)
    cancel.add_argument("--current-event", required=True)
    cancel.add_argument("--expected-head-branch", default="main")
    cancel.add_argument("--runs-json", help="Use a local workflow-runs payload for deterministic tests.")
    cancel.add_argument("--output-json")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "scheduled-admission":
        try:
            cycle_date = None
            if args.event == "repository_dispatch":
                event_payload = _read_json(os.environ["GITHUB_EVENT_PATH"])
                if event_payload.get("action") not in {item[0] for item in SCHEDULED_WORKFLOWS.values()}:
                    raise ValueError("unregistered automatic dispatch type")
                cycle_date = event_payload.get("client_payload", {}).get("cycle_date")
            receipt = scheduled_admission(
                event=args.event, budget_minutes=args.budget_minutes,
                source_head=args.source_head, run_id=args.run_id, cycle_date=cycle_date,
            )
        except (ValueError, OSError, KeyError, TypeError) as exc:
            print(f"::error::Invalid background admission context: {exc}", file=sys.stderr)
            return 2
        _emit_admission(receipt, args.output_json)
        return 0  # Admission completed; not a validation PASS receipt.
    if args.command == "dispatch-scheduled":
        try:
            if args.gh_config_dir:
                if not (args.gh_config_dir / "hosts.yml").is_file():
                    raise ValueError("authenticated gh config location is unavailable")
                os.environ["GH_CONFIG_DIR"] = str(args.gh_config_dir.resolve())
            if args.check_access:
                if args.apply:
                    raise ValueError("access check cannot be combined with dispatch apply")
                for name in SCHEDULED_WORKFLOWS:
                    workflow = _dispatch_api(f"repos/{DEFAULT_REPO}/actions/workflows/{name}")
                    if workflow.get("state") != "active" or workflow.get("path") != f".github/workflows/{name}":
                        raise ValueError("scheduled workflow missing, inactive, or mismatched")
                print("scheduled workflow access: PASS (read-only; no dispatch/validation)")
                return 0
            receipt = dispatch_scheduled_cycle(state_root=args.state_root, apply=args.apply)
        except (ValueError, OSError, RuntimeError, subprocess.SubprocessError) as exc:
            print(f"Scheduler failed closed: {type(exc).__name__}", file=sys.stderr)
            return 2
        print(json.dumps(receipt, indent=2))
        return 2 if receipt["blocking"] else 0
    token, token_source = resolve_github_token()
    if args.command == "cancel-stale-queued":
        receipt = cancel_stale_scheduled_runs(
            repo=args.repo,
            workflow=args.workflow,
            stale_queued_minutes=args.stale_queued_minutes,
            current_run_id=args.current_run_id,
            current_event=args.current_event,
            expected_head_branch=args.expected_head_branch,
            token=token,
            runs_payload=_read_json(args.runs_json) if args.runs_json else None,
        )
        receipt["token_source"] = token_source
        if args.output_json:
            path = Path(args.output_json)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(receipt, indent=2, ensure_ascii=True) + "\n", encoding="utf-8")
        print(json.dumps(receipt, indent=2, ensure_ascii=True))
        return 0 if receipt["workflow_gate"] == "ready" else 2

    required = args.required_label or ["self-hosted", "windows"]
    required_roles = _parse_role_specs(args.required_role, "--required-role")
    advisory_roles = _parse_role_specs(args.advisory_role, "--advisory-role")
    runners_payload = _read_json(args.runners_json) if args.runners_json else None
    runs_payload = _read_json(args.runs_json) if args.runs_json else None
    jobs_payloads = _read_json(args.jobs_json) if args.jobs_json else None
    report = build_runner_health_report(
        repo=args.repo,
        workflow=args.workflow,
        required_labels=required,
        required_roles=required_roles,
        advisory_roles=advisory_roles,
        stale_queued_minutes=args.stale_queued_minutes,
        runners_payload=runners_payload,
        runs_payload=runs_payload,
        jobs_payloads=jobs_payloads,
        token=token,
    )
    report["token_source"] = token_source
    _write_outputs(report, output_json=args.output_json, output_md=args.output_md)
    print(json.dumps(report, indent=2, ensure_ascii=True))
    if os.environ.get("GITHUB_ACTIONS"):
        for warning in report.get("warnings") or []:
            print(f"::warning title=Runner health advisory::{warning}", file=sys.stderr)
        if report["workflow_gate"] != "ready":
            message = "; ".join(report.get("blocking") or ["runner health blocked"])
            print(f"::error::{message}", file=sys.stderr)
    return 0 if report["workflow_gate"] == "ready" else 2


def _parse_role_specs(values: list[str], flag: str) -> dict[str, list[str]]:
    parsed: dict[str, list[str]] = {}
    for raw in values:
        role, separator, labels_text = raw.partition("=")
        labels = [item.strip() for item in labels_text.split(",") if item.strip()]
        if not separator or not role.strip() or not labels:
            raise SystemExit(f"invalid {flag} value: {raw}")
        parsed[role.strip()] = labels
    return parsed


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
