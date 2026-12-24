from __future__ import annotations

import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import pytest

from scripts import aistock_runner_health as health


def _online_runner(identifier, name, *roles):
    return {"id": identifier, "name": name, "os": "Windows", "status": "online", "busy": False,
            "labels": [{"name": label} for label in ("self-hosted", "Windows", *roles)]}


def test_nightly_preflight_decouples_optional_security_role_from_dr_and_l3() -> None:
    import yaml

    root = Path(__file__).resolve().parents[3]
    workflow_text = (root / ".github" / "workflows" / "nightly.yml").read_text(encoding="utf-8")
    workflow = yaml.safe_load(workflow_text)
    preflight_steps = workflow["jobs"]["runner-preflight"]["steps"]
    check_step = next(step for step in preflight_steps if step.get("name") == "Check self-hosted runner availability")
    compose_step = next(
        step for step in workflow["jobs"]["full-summary"]["steps"] if step.get("name") == "Compose nightly summary"
    )

    assert check_step["env"]["RUN_GENERAL_LANE"] == (
        "${{ github.event_name != 'workflow_dispatch' || inputs.run_dr || inputs.run_nightly_l3 }}"
    )
    assert check_step["env"]["RUN_CODE_INTELLIGENCE"] == (
        "${{ github.event_name == 'workflow_dispatch' && inputs.run_code_intelligence }}"
    )
    assert "--required-role general=self-hosted,windows,aistock-ci" in check_step["run"]
    assert "--advisory-role general=self-hosted,windows,aistock-ci" in check_step["run"]
    assert "--required-role security=self-hosted,windows,aistock-ci-security" in check_step["run"]
    assert "--advisory-role security=self-hosted,windows,aistock-ci-security" in check_step["run"]
    assert "--required-label aistock-ci" not in workflow_text
    assert "## Runner Health Advisory" in compose_step["run"]
    assert "tmp/validation/runner_health/runner-health.json" in compose_step["run"]


@pytest.mark.parametrize(
    "event_name,run_dr,run_l3,run_ci,general_online,security_online,expected_rc,expected_advisory_missing",
    [
        # Scheduled / repository_dispatch: security offline must NEVER block DR + L3, but must warn.
        ("repository_dispatch", False, True, False, True, False, 0, ["security"]),
        ("schedule", False, True, False, True, False, 0, ["security"]),
        # Manual workflow_dispatch without run_code_intelligence: security offline must NOT block DR + L3.
        ("workflow_dispatch", False, True, False, True, False, 0, ["security"]),
        ("workflow_dispatch", True, True, False, True, False, 0, ["security"]),
        ("workflow_dispatch", False, False, False, True, False, 0, ["security"]),
        # Manual workflow_dispatch WITH run_code_intelligence=true: security offline MUST block.
        ("workflow_dispatch", False, True, True, True, False, 2, []),
        ("workflow_dispatch", True, True, True, True, False, 2, []),
        ("workflow_dispatch", False, False, True, True, False, 2, []),
        # Manual workflow_dispatch WITH run_code_intelligence=true and both distinct runners online: ready.
        ("workflow_dispatch", False, True, True, True, True, 0, []),
        # Code-intelligence-only manual dispatch with only security runner online: ready.
        ("workflow_dispatch", False, False, True, False, True, 0, []),
        # General runner offline on scheduled or normal manual run: MUST block DR + L3.
        ("repository_dispatch", False, True, False, False, False, 2, ["security"]),
        ("workflow_dispatch", True, True, False, False, False, 2, ["security"]),
    ],
)
def test_nightly_preflight_role_selection_matrix(
    tmp_path: Path,
    capsys,
    monkeypatch,
    event_name: str,
    run_dr: bool,
    run_l3: bool,
    run_ci: bool,
    general_online: bool,
    security_online: bool,
    expected_rc: int,
    expected_advisory_missing: list[str],
) -> None:
    run_general_lane = event_name != "workflow_dispatch" or run_dr or run_l3
    run_code_intelligence = event_name == "workflow_dispatch" and run_ci

    role_args: list[str] = []
    if run_general_lane or not run_code_intelligence:
        role_args.extend(["--required-role", "general=self-hosted,windows,aistock-ci"])
    else:
        role_args.extend(["--advisory-role", "general=self-hosted,windows,aistock-ci"])
    if run_code_intelligence:
        role_args.extend(["--required-role", "security=self-hosted,windows,aistock-ci-security"])
    else:
        role_args.extend(["--advisory-role", "security=self-hosted,windows,aistock-ci-security"])

    runners = []
    if general_online:
        runners.append(_online_runner(10, "aistock-general", "aistock-ci"))
    if security_online:
        runners.append(_online_runner(11, "aistock-security", "aistock-ci", "aistock-ci-security"))
    runners_file = tmp_path / "runners.json"
    runs_file = tmp_path / "runs.json"
    out_json = tmp_path / "runner-health.json"
    out_md = tmp_path / "runner-health.md"
    runners_file.write_text(json.dumps({"total_count": len(runners), "runners": runners}), encoding="utf-8")
    runs_file.write_text(json.dumps({"workflow_runs": []}), encoding="utf-8")
    monkeypatch.setenv("GITHUB_ACTIONS", "true")

    rc = health.main(
        [
            "doctor",
            "--workflow",
            "nightly.yml",
            *role_args,
            "--stale-queued-minutes",
            "30",
            "--runners-json",
            str(runners_file),
            "--runs-json",
            str(runs_file),
            "--output-json",
            str(out_json),
            "--output-md",
            str(out_md),
        ]
    )

    assert rc == expected_rc
    report = json.loads(out_json.read_text(encoding="utf-8"))
    captured = capsys.readouterr()
    assert report["workflow_gate"] == ("ready" if expected_rc == 0 else "blocked")
    for role in expected_advisory_missing:
        assert report["advisory_runner_roles"][role] == []
        assert any(f"advisory role {role} has no online GitHub Actions runner" in w for w in report["warnings"])
        assert f"::warning title=Runner health advisory::advisory role {role}" in captured.err
        assert "## Advisory Runner Roles" in out_md.read_text(encoding="utf-8")
        assert f"- `{role}`: `missing (advisory)`" in out_md.read_text(encoding="utf-8")
    if expected_rc == 0 and expected_advisory_missing:
        assert any("inspect offline advisory runner role(s): security" in a for a in report["next_actions"])


def test_runner_health_required_role_ignores_stale_security_queue_but_blocks_stale_general_queue() -> None:
    runners_payload = {
        "total_count": 2,
        "runners": [
            _online_runner(26, "aistock-general", "aistock-ci"),
            {
                "id": 27,
                "name": "aistock-security",
                "os": "Windows",
                "status": "offline",
                "busy": False,
                "labels": [
                    {"name": "self-hosted"},
                    {"name": "Windows"},
                    {"name": "aistock-ci-security"},
                ],
            },
        ],
    }
    runs_payload = {
        "workflow_runs": [
            {"id": 51414778112, "status": "queued", "created_at": "2026-12-23T18:00:00Z"},
        ]
    }
    now = datetime(2026, 12, 23, 19, 0, tzinfo=timezone.utc)

    # Stale queued job belongs to offline security role: must NOT block general-only preflight.
    security_queued = health.build_runner_health_report(
        workflow="nightly.yml",
        required_roles={"general": ["self-hosted", "windows", "aistock-ci"]},
        advisory_roles={"security": ["self-hosted", "windows", "aistock-ci-security"]},
        stale_queued_minutes=30,
        now=now,
        runners_payload=runners_payload,
        runs_payload=runs_payload,
        jobs_payloads={
            "51414778112": {
                "jobs": [
                    {
                        "id": 1001,
                        "name": "Code intelligence daily graph refresh and summary",
                        "status": "queued",
                        "labels": ["self-hosted", "Windows", "aistock-ci-security"],
                    }
                ]
            }
        },
    )
    assert security_queued["workflow_gate"] == "ready"
    assert security_queued["online_but_not_accepting_work"] is False
    assert security_queued["matching_stale_queued_runs"] == []
    assert security_queued["other_role_stale_queued_runs"][0]["run_id"] == 51414778112

    # Stale queued job belongs to online idle general role: MUST still fail closed.
    general_queued = health.build_runner_health_report(
        workflow="nightly.yml",
        required_roles={"general": ["self-hosted", "windows", "aistock-ci"]},
        advisory_roles={"security": ["self-hosted", "windows", "aistock-ci-security"]},
        stale_queued_minutes=30,
        now=now,
        runners_payload=runners_payload,
        runs_payload=runs_payload,
        jobs_payloads={
            "51414778112": {
                "jobs": [
                    {
                        "id": 1002,
                        "name": "DR snapshot prod DB",
                        "status": "queued",
                        "labels": ["self-hosted", "Windows", "aistock-ci"],
                    }
                ]
            }
        },
    )
    assert general_queued["workflow_gate"] == "blocked"
    assert general_queued["online_but_not_accepting_work"] is True


def test_runner_health_warns_when_advisory_role_shares_capacity_with_required_role() -> None:
    payload = health.build_runner_health_report(
        workflow="nightly.yml",
        required_roles={"general": ["self-hosted", "windows", "aistock-ci"]},
        advisory_roles={"security": ["self-hosted", "windows", "aistock-ci-security"]},
        runners_payload={
            "total_count": 1,
            "runners": [_online_runner(11, "aistock-security", "aistock-ci", "aistock-ci-security")],
        },
        runs_payload={"workflow_runs": []},
    )
    assert payload["workflow_gate"] == "ready"
    assert payload["blocking"] == []
    assert any("distinct online capacity" in item for item in payload["warnings"])


def test_runner_health_blocks_general_role_when_only_unrelated_windows_runner_is_online() -> None:
    payload = health.build_runner_health_report(
        workflow="nightly.yml",
        required_roles={"general": ["self-hosted", "windows", "aistock-ci"]},
        advisory_roles={"security": ["self-hosted", "windows", "aistock-ci-security"]},
        runners_payload={
            "total_count": 1,
            "runners": [_online_runner(99, "unrelated-win-runner", "other-role")],
        },
        runs_payload={"workflow_runs": []},
    )
    assert payload["workflow_gate"] == "blocked"
    assert any("no online GitHub Actions runner matches role general" in item for item in payload["blocking"])
    assert any("advisory role security has no online GitHub Actions runner" in item for item in payload["warnings"])


@pytest.mark.parametrize("online", [False, True])
def test_runner_health_reports_available_capacity(online) -> None:
    runners = [_online_runner(10, "aistock-win-runner")] if online else []
    payload = health.build_runner_health_report(
        required_labels=["self-hosted", "windows"],
        runners_payload={"total_count": len(runners), "runners": runners},
        runs_payload={"workflow_runs": []},
    )
    assert payload["schema_version"] == "aistock_runner_health_v1"
    assert payload["production_gates"]["production_ddl_gate"] == "noop"
    assert payload["workflow_gate"] == ("ready" if online else "blocked")
    if online:
        assert payload["online_matching_runners"][0]["name"] == "aistock-win-runner"
        assert payload["blocking"] == []
    else:
        assert not payload["online_matching_runners"]
        assert "no online GitHub Actions runner" in payload["blocking"][0]


@pytest.mark.parametrize("combined", [False, True])
def test_runner_health_requires_distinct_fast_and_security_roles(combined) -> None:
    runners = ([_online_runner(10, "aistock-combined", "aistock-ci", "aistock-ci-security")] if combined else [
        _online_runner(10, "aistock-fast", "aistock-ci"),
        _online_runner(11, "aistock-security", "aistock-ci-security")])
    payload = health.build_runner_health_report(
        required_roles={
            "fast": ["self-hosted", "windows", "aistock-ci"],
            "security": ["self-hosted", "windows", "aistock-ci-security"],
        },
        runners_payload={"total_count": len(runners), "runners": runners},
        runs_payload={"workflow_runs": []},
    )
    assert payload["workflow_gate"] == ("blocked" if combined else "ready")
    if combined:
        assert any("distinct online capacity" in item for item in payload["blocking"])
    else:
        assert payload["runner_roles"]["fast"][0]["name"] == "aistock-fast"
        assert payload["runner_roles"]["security"][0]["name"] == "aistock-security"


def test_runner_health_reports_stale_queued_runs() -> None:
    payload = health.build_runner_health_report(
        required_labels=["self-hosted", "windows"],
        stale_queued_minutes=30,
        now=datetime(2026, 5, 27, 15, 0, tzinfo=timezone.utc),
        runners_payload={"total_count": 0, "runners": []},
        runs_payload={
            "workflow_runs": [
                {
                    "id": 123,
                    "status": "queued",
                    "created_at": "2026-05-27T14:00:00Z",
                    "html_url": "https://github.com/licong01-cloud/AIstock/actions/runs/123",
                    "head_branch": "main",
                    "head_sha": "abc123",
                }
            ]
        },
    )

    assert payload["workflow_gate"] == "blocked"
    assert payload["stale_queued_runs"][0]["run_id"] == 123
    assert payload["stale_queued_runs"][0]["age_minutes"] == 60.0
    assert "queued nightly.yml run" in payload["warnings"][0]


@pytest.mark.parametrize("active", [False, True])
def test_cancel_stale_scheduled_runs_revalidates_identity_and_active_jobs(monkeypatch, active) -> None:
    posts: list[str] = []

    def fake_get(path: str, *, token: str | None, timeout_seconds: int = 30):
        assert token == "token"
        if path.endswith("/runs/123"):
            return {"id": 123, "status": "queued", "event": "schedule", "head_branch": "main"}
        if path.endswith("/runs/123/jobs?per_page=100"):
            return {"jobs": [{"id": 10, "status": "in_progress" if active else "queued"}]}
        raise AssertionError(path)

    monkeypatch.setattr(health, "_github_get", fake_get)
    monkeypatch.setattr(
        health,
        "_github_post",
        lambda path, *, token, timeout_seconds=30: posts.append(path),
    )
    receipt = health.cancel_stale_scheduled_runs(
        repo="licong01-cloud/AIstock",
        workflow="nightly.yml",
        stale_queued_minutes=30,
        current_run_id=999,
        current_event="schedule",
        expected_head_branch="main",
        token="token",
        now=datetime(2026, 9, 13, 3, 0, tzinfo=timezone.utc),
        runs_payload={"workflow_runs": [
            {"id": identifier, "status": "queued", "event": event, "head_branch": "main",
             "created_at": "2026-09-13T01:00:00Z"}
            for identifier, event in [(123, "schedule"), (124, "workflow_dispatch")]]},
    )
    assert receipt["workflow_gate"] == "ready"
    assert receipt["cancelled_run_ids"] == ([] if active else [123])
    assert receipt["skipped"] == ([{"run_id": 123, "reason": "active_job"}] if active else []) + [
        {"run_id": 124, "reason": "identity_mismatch"}]
    assert posts == ([] if active else ["/repos/licong01-cloud/AIstock/actions/runs/123/cancel"])


def test_cancel_stale_scheduled_runs_returns_structured_failure_when_query_fails(monkeypatch) -> None:
    def fail_get(*args, **kwargs):
        raise RuntimeError("EOF")

    monkeypatch.setattr(health, "_github_get", fail_get)
    receipt = health.cancel_stale_scheduled_runs(
        repo="licong01-cloud/AIstock",
        workflow="nightly.yml",
        stale_queued_minutes=30,
        current_run_id=999,
        current_event="schedule",
        expected_head_branch="main",
        token="token",
        now=datetime(2026, 9, 13, 3, 0, tzinfo=timezone.utc),
    )

    assert receipt["workflow_gate"] == "blocked"
    assert receipt["action"] == "query_failed"
    assert receipt["errors"] == [{"run_id": None, "error": "EOF"}]


def test_runner_health_blocks_api_online_idle_runner_that_does_not_accept_work() -> None:
    payload = health.build_runner_health_report(
        workflow="codeql.yml",
        required_labels=["self-hosted", "windows", "aistock-ci-security"],
        stale_queued_minutes=10,
        now=datetime(2026, 9, 3, 4, 20, tzinfo=timezone.utc),
        runners_payload={
            "total_count": 1,
            "runners": [
                {
                    "id": 27,
                    "name": "aistock-security",
                    "os": "Windows",
                    "status": "online",
                    "busy": False,
                    "labels": [
                        {"name": "self-hosted"},
                        {"name": "Windows"},
                        {"name": "aistock-ci-security"},
                    ],
                }
            ],
        },
        runs_payload={
            "workflow_runs": [
                {
                    "id": 33713291574,
                    "status": "queued",
                    "created_at": "2026-09-03T04:07:00Z",
                }
            ]
        },
    )

    assert payload["workflow_gate"] == "blocked"
    assert payload["online_but_not_accepting_work"] is True
    assert any("stuck self-update or listener" in item for item in payload["blocking"])


def test_runner_health_does_not_attribute_other_role_queue_to_idle_runner() -> None:
    payload = health.build_runner_health_report(
        workflow="nightly.yml",
        required_labels=["self-hosted", "windows", "aistock-ci"],
        stale_queued_minutes=30,
        now=datetime(2026, 9, 12, 5, 0, tzinfo=timezone.utc),
        runners_payload={
            "total_count": 2,
            "runners": [
                {
                    "id": 26,
                    "name": "aistock-general",
                    "os": "Windows",
                    "status": "online",
                    "busy": False,
                    "labels": [
                        {"name": "self-hosted"},
                        {"name": "Windows"},
                        {"name": "aistock-ci"},
                    ],
                },
                {
                    "id": 27,
                    "name": "aistock-security",
                    "os": "Windows",
                    "status": "offline",
                    "busy": False,
                    "labels": [
                        {"name": "self-hosted"},
                        {"name": "Windows"},
                        {"name": "aistock-ci-security"},
                    ],
                },
            ],
        },
        runs_payload={
            "workflow_runs": [
                {
                    "id": 34532760217,
                    "status": "queued",
                    "created_at": "2026-09-10T21:32:39Z",
                }
            ]
        },
        jobs_payloads={
            "34532760217": {
                "jobs": [
                    {
                        "id": 103057261263,
                        "name": "Code intelligence daily graph refresh and summary",
                        "status": "queued",
                        "labels": ["self-hosted", "Windows", "aistock-ci-security"],
                    }
                ]
            }
        },
    )

    assert payload["workflow_gate"] == "ready"
    assert payload["online_but_not_accepting_work"] is False
    assert payload["matching_stale_queued_runs"] == []
    assert payload["other_role_stale_queued_runs"][0]["run_id"] == 34532760217
    assert payload["stale_queued_runs"][0]["queued_jobs"][0]["labels"] == [
        "aistock-ci-security",
        "self-hosted",
        "windows",
    ]
    assert any("other runner roles" in item for item in payload["warnings"])


def test_runner_health_does_not_call_busy_runner_false_online() -> None:
    payload = health.build_runner_health_report(
        required_labels=["self-hosted", "windows", "aistock-ci"],
        stale_queued_minutes=10,
        now=datetime(2026, 9, 3, 4, 20, tzinfo=timezone.utc),
        runners_payload={
            "total_count": 1,
            "runners": [
                {
                    "id": 26,
                    "name": "aistock-ci",
                    "os": "Windows",
                    "status": "online",
                    "busy": True,
                    "labels": [
                        {"name": "self-hosted"},
                        {"name": "Windows"},
                        {"name": "aistock-ci"},
                    ],
                }
            ],
        },
        runs_payload={
            "workflow_runs": [
                {"id": 1, "status": "queued", "created_at": "2026-09-03T04:00:00Z"}
            ]
        },
    )

    assert payload["workflow_gate"] == "ready"
    assert payload["online_but_not_accepting_work"] is False


def test_render_markdown_includes_actionable_sections() -> None:
    payload = health.build_runner_health_report(
        runners_payload={"total_count": 0, "runners": []},
        runs_payload={"workflow_runs": []},
    )

    markdown = health.render_markdown(payload)

    assert "# AIstock Runner Health" in markdown
    assert "## Blocking" in markdown
    assert "## Next Actions" in markdown
    assert "production_ddl_gate" in markdown


def test_cli_writes_outputs_and_returns_blocked(tmp_path: Path, capsys, monkeypatch) -> None:
    runners = tmp_path / "runners.json"
    runs = tmp_path / "runs.json"
    output_json = tmp_path / "runner-health.json"
    output_md = tmp_path / "runner-health.md"
    runners.write_text(json.dumps({"total_count": 0, "runners": []}), encoding="utf-8")
    runs.write_text(json.dumps({"workflow_runs": []}), encoding="utf-8")
    monkeypatch.setenv("GITHUB_ACTIONS", "true")

    rc = health.main(
        [
            "doctor",
            "--runners-json",
            str(runners),
            "--runs-json",
            str(runs),
            "--output-json",
            str(output_json),
            "--output-md",
            str(output_md),
        ]
    )

    assert rc == 2
    assert json.loads(output_json.read_text(encoding="utf-8"))["workflow_gate"] == "blocked"
    assert "AIstock Runner Health" in output_md.read_text(encoding="utf-8")
    captured = capsys.readouterr()
    assert json.loads(captured.out)["schema_version"] == "aistock_runner_health_v1"
    assert "::error::no online GitHub Actions runner" in captured.err


def test_resolve_github_token_prefers_env_over_gh(monkeypatch) -> None:
    monkeypatch.setenv("AISTOCK_RUNNER_HEALTH_TOKEN", "runner-token")
    monkeypatch.setenv("GH_TOKEN", "gh-token")

    token, source = health.resolve_github_token()

    assert token == "runner-token"
    assert source == "AISTOCK_RUNNER_HEALTH_TOKEN"


def test_resolve_github_token_uses_gh_auth_fallback(monkeypatch) -> None:
    for name in ("AISTOCK_RUNNER_HEALTH_TOKEN", "GH_TOKEN", "GITHUB_TOKEN"):
        monkeypatch.delenv(name, raising=False)

    class Result:
        returncode = 0
        stdout = "fallback-token\n"

    monkeypatch.setattr(health.subprocess, "run", lambda *args, **kwargs: Result())

    token, source = health.resolve_github_token()

    assert token == "fallback-token"
    assert source == "gh_auth_token"


def test_resolve_github_token_reports_gh_subprocess_failure(monkeypatch) -> None:
    for name in ("AISTOCK_RUNNER_HEALTH_TOKEN", "GH_TOKEN", "GITHUB_TOKEN"):
        monkeypatch.delenv(name, raising=False)

    def raise_timeout(*args, **kwargs):
        raise subprocess.TimeoutExpired("gh", 10)

    monkeypatch.setattr(health.subprocess, "run", raise_timeout)

    token, source = health.resolve_github_token()

    assert token is None
    assert source == "gh_auth_error:TimeoutExpired"


@pytest.mark.parametrize("utc,budget,event,admitted", [
    ("2026-10-12T19:07:00+00:00", 180, "schedule", True),
    ("2026-10-12T21:00:00+00:00", 120, "schedule", True),
    ("2026-10-12T21:00:01+00:00", 120, "schedule", False),
    ("2026-10-13T01:13:43+00:00", 180, "schedule", False),
    ("2026-10-12T15:59:59+00:00", 15, "schedule", False),
    ("2026-10-13T01:13:43+00:00", 180, "workflow_dispatch", True),
])
def test_background_admission_boundaries(utc, budget, event, admitted):
    receipt = health.scheduled_admission(
        event=event, budget_minutes=budget, source_head="a" * 40,
        run_id="123", now=datetime.fromisoformat(utc),
    )
    assert receipt["admitted"] is admitted
    assert receipt["validation_status"] == "not_executed"
    assert receipt["advances_validation_watermark"] is False
    assert receipt["source_head"] == "a" * 40


@pytest.mark.parametrize("field,value", [
    ("event", "pull_request"), ("budget_minutes", 0),
    ("budget_minutes", 421), ("source_head", "main"),
    ("run_id", ""), ("now", datetime(2026, 10, 13)),
])
def test_background_admission_rejects_invalid_context(field, value):
    kwargs = dict(event="schedule", budget_minutes=60, source_head="a" * 40,
                  run_id="123", now=datetime(2026, 10, 13, tzinfo=timezone.utc))
    kwargs[field] = value
    with pytest.raises(ValueError):
        health.scheduled_admission(**kwargs)


def test_background_admission_cli_is_local_and_records_deferral(monkeypatch, tmp_path):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 10, 13, 1, tzinfo=timezone.utc)

    monkeypatch.setattr(health, "datetime", Clock)
    monkeypatch.setattr(health, "resolve_github_token", lambda: pytest.fail("network/auth used"))
    monkeypatch.setenv("GITHUB_SHA", "a" * 40)
    monkeypatch.setenv("GITHUB_RUN_ID", "123")
    monkeypatch.setenv("GITHUB_OUTPUT", str(tmp_path / "outputs"))
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(tmp_path / "summary"))
    output = tmp_path / "receipt.json"
    assert health.main(["scheduled-admission", "--event", "schedule",
                        "--budget-minutes", "420", "--output-json", str(output)]) == 0
    receipt = json.loads(output.read_text(encoding="utf-8"))
    assert receipt["admitted"] is False
    assert "background_admitted=false" in (tmp_path / "outputs").read_text()
    assert "not_executed" in (tmp_path / "summary").read_text()


def test_background_workflows_recheck_and_skip_every_heavy_step():
    import yaml

    root = Path(__file__).resolve().parents[3]
    for filename in ("nightly.yml", "codeql.yml", "code-intelligence-refresh.yml"):
        jobs = yaml.safe_load((root / ".github/workflows" / filename).read_text(encoding="utf-8"))["jobs"]
        preflight = jobs.get("runner-preflight", jobs.get("security-runner-preflight"))
        assert "background_admitted" in preflight["outputs"]
        for job in jobs.values():
            if not isinstance(job["runs-on"], list):
                continue
            steps = job["steps"]
            assert steps[0]["id"] == "background_window"
            assert f'--budget-minutes {job["timeout-minutes"]}' in steps[0]["run"] or filename == "nightly.yml"
            assert "background_admitted == 'true'" in job["if"]
            assert all("steps.background_window.outputs.background_admitted == 'true'" in step["if"]
                       for step in steps[1:])
    nightly = (root / ".github/workflows/nightly.yml").read_text(encoding="utf-8")
    assert "needs.nightly-l3.outputs.background_admitted != 'false'" in nightly
    assert "&& 'deferred' || needs.nightly-l3.result" in nightly


@pytest.mark.parametrize("utc,cycle,expected", [
    ("2026-10-14T19:07:00+00:00", "2026-10-15", True),
    ("2026-10-14T23:14:00+00:00", "2026-10-15", False),
    ("2026-10-14T19:07:00+00:00", "2026-10-14", None),
    ("2026-10-14T19:07:00+00:00", "2026-10-16", None),
    ("2026-10-14T19:07:00+00:00", None, None),
])
def test_local_automatic_dispatch_never_gets_manual_window_exemption(utc, cycle, expected):
    kwargs = dict(event="repository_dispatch", budget_minutes=180, source_head="a" * 40,
                  run_id="123", now=datetime.fromisoformat(utc), cycle_date=cycle)
    if expected is None:
        with pytest.raises(ValueError):
            health.scheduled_admission(**kwargs)
    else:
        assert health.scheduled_admission(**kwargs)["admitted"] is expected


@pytest.mark.parametrize("clock,posts", [
    ("2026-10-14T18:59:00+00:00", 0), ("2026-10-14T19:07:00+00:00", 1),
    ("2026-10-14T20:00:00+00:00", 1), ("2026-10-14T20:00:01+00:00", 0),
    ("2026-10-15T01:00:00+00:00", 0),
])
def test_wall_clock_tick_is_bounded_and_idempotent(monkeypatch, tmp_path, clock, posts):
    monkeypatch.setattr(health, "SCHEDULED_WORKFLOWS", {"nightly.yml": ("aistock_nightly", 3, 7, 180)})
    calls = []
    def request(path, payload=None):
        calls.append((path, payload))
        return {"workflow_runs": []} if payload is None else {}
    kwargs = dict(state_root=tmp_path, now=datetime.fromisoformat(clock), request=request)
    health.dispatch_scheduled_cycle(**kwargs)  # Dry-run does not query auth/network or write.
    assert not calls and not list(tmp_path.iterdir())
    for _ in range(2):
        result = health.dispatch_scheduled_cycle(**kwargs, apply=True)
        assert result["validation_status"] == "not_executed"
    assert sum(payload is not None for _, payload in calls) == posts


@pytest.mark.parametrize("failure", [TimeoutError, RuntimeError])
def test_uncertain_dispatch_is_not_replayed_and_run_reconciliation_is_exact(monkeypatch, tmp_path, failure):
    monkeypatch.setattr(health, "SCHEDULED_WORKFLOWS", {"nightly.yml": ("aistock_nightly", 3, 7, 180)})
    posts, runs = [], []
    def request(path, payload=None):
        if payload is not None:
            posts.append(payload)
            raise failure("transport ambiguity")
        return {"workflow_runs": runs}
    kwargs = dict(state_root=tmp_path, apply=True, now=datetime.fromisoformat("2026-10-14T19:07:00+00:00"),
                  request=request)
    assert health.dispatch_scheduled_cycle(**kwargs)["blocking"]
    assert health.dispatch_scheduled_cycle(**kwargs)["blocking"]
    assert len(posts) == 1
    runs.append(dict(display_title="AIstock schedule nightly.yml 2026-10-15", id=42,
                     event="repository_dispatch", head_branch="main", head_sha="bad", status="queued"))
    assert health.dispatch_scheduled_cycle(**kwargs)["blocking"]
    runs.clear()
    runs.append(dict(display_title="AIstock schedule nightly.yml 2026-10-15", id=42,
                     event="repository_dispatch", head_branch="main", head_sha="a" * 40, status="queued"))
    report = health.dispatch_scheduled_cycle(**kwargs)
    assert not report["blocking"] and report["workflows"][0]["run_id"] == 42
    assert "error_type" not in report["workflows"][0] and "error_phase" not in report["workflows"][0]
    assert report["workflows"][0]["validation_status"] == "not_executed"
    assert len(posts) == 1


def test_wall_clock_workflows_have_single_trigger_authority_and_receipt_reuse():
    import yaml
    root = Path(__file__).resolve().parents[3]
    for filename, (event, *_rest) in health.SCHEDULED_WORKFLOWS.items():
        text = (root / ".github/workflows" / filename).read_text(encoding="utf-8")
        workflow = yaml.safe_load(text)
        triggers = workflow.get("on", workflow.get(True))
        assert "schedule" not in triggers
        assert triggers["repository_dispatch"]["types"] == [event]
        assert "workflow_dispatch" in triggers and f"AIstock schedule {filename}" in workflow["run-name"]
    nightly = (root / ".github/workflows/nightly.yml").read_text(encoding="utf-8")
    assert "--event schedule" not in nightly
    installer = (root / "scripts/configure_aistock_github_runner.ps1").read_text(encoding="utf-8")
    assert "-LogonType Interactive -RunLevel Limited" in installer
    assert "pythonw.exe" in installer and "-MultipleInstances IgnoreNew" in installer


@pytest.mark.parametrize("event,title,expected", [
    ("schedule", "", True),
    ("repository_dispatch", "AIstock schedule nightly.yml 2026-10-15", True),
    ("repository_dispatch", "AIstock schedule nightly.yml 2026-02-31", False),
    ("repository_dispatch", "AIstock schedule codeql.yml 2026-10-15", False),
    ("workflow_dispatch", "AIstock schedule nightly.yml 2026-10-15", False),
])
def test_watchdog_only_recognizes_exact_automatic_cycle(event, title, expected):
    assert health._automatic_run({"event": event, "display_title": title}, "nightly.yml") is expected


def test_dispatch_lock_has_single_owner_and_releases_on_exception(tmp_path):
    with pytest.raises(RuntimeError), health._dispatch_lock(tmp_path):
        with pytest.raises(OSError), health._dispatch_lock(tmp_path):
            pytest.fail("concurrent owner admitted")
        raise RuntimeError("simulated crash")
    with health._dispatch_lock(tmp_path):
        pass


@pytest.mark.parametrize("output,valid", [
    (b"", True), (json.dumps({"title": "夜间任务 ®"}, ensure_ascii=False).encode("utf-8"), True),
    (b"\xff", False), (b"[]", False), (b"{broken", False),
])
def test_dispatch_rest_route_utf8_payload_and_existing_proxy_exclusions(monkeypatch, output, valid):
    calls = []
    monkeypatch.setenv("NO_PROXY", "localhost")
    monkeypatch.setattr(health.subprocess, "run", lambda args, **kwargs:
                        (calls.append((args, kwargs)) or subprocess.CompletedProcess(args, 0, output)))
    if valid:
        assert health._dispatch_api("repos/example/repo/dispatches", {"event_type": "scheduled"}) == (
            {"title": "夜间任务 ®"} if output else {})
    else:
        with pytest.raises(ValueError):
            health._dispatch_api("repos/example/repo/dispatches", {"event_type": "scheduled"})
    args, kwargs = calls[0]
    assert args[-3:] == ["POST", "--input", "-"]
    assert json.loads(kwargs["input"]) == {"event_type": "scheduled"}
    assert "localhost" in kwargs["env"]["NO_PROXY"] and "api.github.com" in kwargs["env"]["NO_PROXY"]
    assert kwargs["timeout"] == 30 and kwargs["capture_output"]
    assert not kwargs.get("text") and "encoding" not in kwargs


@pytest.mark.parametrize("failure", ["decode", "receipt", "shape"])
def test_dispatch_failure_is_durable_and_does_not_starve_later_workflows(monkeypatch, tmp_path, failure):
    monkeypatch.setattr(health, "SCHEDULED_WORKFLOWS", {
        "nightly.yml": ("aistock_nightly", 3, 7, 180), "codeql.yml": ("aistock_codeql", 4, 27, 75)})
    broken = tmp_path / "2026-10-18-nightly.yml.json"
    if failure == "receipt":
        broken.write_text("{broken", encoding="utf-8")
    posts = []
    def request(path, payload=None):
        if payload is not None:
            posts.append(payload)
            return {}
        if "nightly.yml" in path:
            if failure == "decode":
                raise UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid")
            return {"workflow_runs": [None]}
        return {"workflow_runs": []}
    kwargs = dict(state_root=tmp_path, apply=True, now=datetime.fromisoformat("2026-10-18T04:27:00+08:00"),
                  request=request)
    for _ in range(2):
        report = health.dispatch_scheduled_cycle(**kwargs)
        assert report["blocking"] and len(report["workflows"]) == 2
        assert report["validation_status"] == "not_executed"
        assert json.loads((tmp_path / "last-tick.json").read_text())["blocking"] == report["blocking"]
    assert posts == [{"event_type": "aistock_codeql", "client_payload": {"cycle_date": "2026-10-18"}}]
    if failure == "receipt":
        assert broken.read_text() == "{broken"
    else:
        assert json.loads(broken.read_text())["error_phase"] == "query"
    monkeypatch.setattr(health, "dispatch_scheduled_cycle", lambda **_: report)
    assert health.main(["dispatch-scheduled", "--state-root", str(tmp_path), "--apply"]) == 2


@pytest.mark.parametrize("action", ["aistock_nightly", "unknown"])
def test_repository_event_cli_requires_registered_type(monkeypatch, tmp_path, action):
    event = tmp_path / "event.json"
    event.write_text(json.dumps({"action": action, "client_payload": {
        "cycle_date": datetime.now(timezone.utc).astimezone(health.timezone(health.timedelta(hours=8))).date().isoformat()}}))
    monkeypatch.setenv("GITHUB_EVENT_PATH", str(event))
    assert health.main(["scheduled-admission", "--event", "repository_dispatch", "--source-head", "a" * 40,
                        "--run-id", "123", "--budget-minutes", "180"]) == (0 if action == "aistock_nightly" else 2)


@pytest.mark.parametrize("mode", ["ready", "inactive", "apply"])
def test_scheduler_access_check_cannot_dispatch(monkeypatch, tmp_path, mode):
    calls = []
    def request(path, payload=None):
        assert payload is None
        calls.append(path)
        return {"state": "disabled" if mode == "inactive" else "active",
                "path": ".github/workflows/" + path.rsplit("/", 1)[-1]}
    monkeypatch.setattr(health, "_dispatch_api", request)
    args = ["dispatch-scheduled", "--state-root", str(tmp_path), "--check-access"]
    result = health.main(args + (["--apply"] if mode == "apply" else []))
    assert result == (0 if mode == "ready" else 2)
    assert len(calls) == (3 if mode == "ready" else 1 if mode == "inactive" else 0)
    assert not list(tmp_path.iterdir())
