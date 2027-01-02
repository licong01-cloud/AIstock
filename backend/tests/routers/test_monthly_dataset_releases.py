from __future__ import annotations

from datetime import date
import hashlib
import json
import os
from pathlib import Path
import pytest

from fastapi import FastAPI
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

from backend.deps import DatasetReleasePrincipal, require_dataset_release_operator
from backend.routers import monthly_dataset_releases as api
from backend.services.dataset_release.monthly_runtime import MonthlyRuntimeSettings


def _write_active(path: Path) -> None:
    baseline = path.parent / "baseline"
    baseline.mkdir()
    manifest = baseline / "qe_dataset_manifest.json"
    manifest.write_text(
        json.dumps(
            {"dataset_manifest_sha256": "a" * 64},
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n",
        encoding="utf-8",
    )
    manifest_file_sha256 = hashlib.sha256(manifest.read_bytes()).hexdigest()
    path.write_text(
        json.dumps(
            {
                "schema_version": "aistock_active_dataset_profile_v3",
                "generation": "20260920-v14-unified",
                "release_id": "qe_hmm_full_v2_20260831",
                "cutoff": "2026-08-31",
                "controller_paths": {"candidate_root": str(baseline)},
                "components": {
                    "dataset_manifest_sha256": "a" * 64,
                    "dataset_manifest_file_sha256": manifest_file_sha256,
                },
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n",
        encoding="utf-8",
    )


def _client(tmp_path: Path) -> tuple[TestClient, MonthlyRuntimeSettings, FastAPI]:
    active = tmp_path / "active.json"
    _write_active(active)
    roots = {name: tmp_path / name for name in ("state", "releases", "profiles", "artifacts", "authorizations")}
    for root in roots.values():
        root.mkdir()
    settings = MonthlyRuntimeSettings(
        state_root=roots["state"].absolute(),
        active_profile=active.absolute(),
        controller_release_root=roots["releases"].absolute(),
        profile_candidate_root=roots["profiles"].absolute(),
        artifact_root=roots["artifacts"].absolute(),
        wsl_release_root="/mnt/data/releases",
        node1_release_root="/home/data/releases",
        authorization_root=roots["authorizations"].absolute(),
    )
    app = FastAPI()
    app.include_router(api.router, prefix="/api/v1")
    app.dependency_overrides[require_dataset_release_operator] = lambda: DatasetReleasePrincipal(
        principal_id="dataset-operator:test",
        token_file_id="test",
        cursor_signing_key=b"x" * 32,
    )
    app.dependency_overrides[api.get_monthly_release_settings] = lambda: settings
    app.dependency_overrides[api.get_monthly_release_service] = lambda: settings.service(
        cutoff_resolver=lambda: date(2026, 9, 30)
    )
    return TestClient(app), settings, app


def _body() -> dict[str, object]:
    return {
        "schema_version": "aistock_monthly_release_request_v1",
        "target_cutoff": "2026-09-30",
        "product_profile": "qe_hmm_full_v2",
        "activation_mode": "prepare_only",
        "activation_authorization_ref": None,
        "repair_authorization_refs": [],
    }


def _adoption_body(settings: MonthlyRuntimeSettings) -> dict[str, object]:
    candidate = settings.controller_release_root / "v15-candidate"
    reports = candidate / "reports"
    reports.mkdir(parents=True)
    manifest_identity = "b" * 64
    manifest = candidate / "qe_dataset_manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "dataset_manifest_sha256": manifest_identity,
                "cutoff_trade_date": "2026-08-31",
                "release_id": "qe_hmm_full_v2_20260831",
                "revision": "20260928-r8-unified-moneyflow1",
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n",
        encoding="utf-8",
    )
    evidence_values = (
        (
            "moneyflow.json",
            {
                "schema_version": "qe_moneyflow_alias_coverage_receipt_v1",
                "status": "PASS",
                "expected": 120,
                "resolved": 120,
                "provider_absence": 0,
                "unknown": 0,
                "nonfinite": 0,
                "mismatched": 0,
                "database_write": False,
            },
        ),
        (
            "hmm.json",
            {
                "schema_version": "hmm_risk_rotation_l2_input_bundle_v1",
                "status": "PASS",
                "identity": {"manifest_sha256": manifest_identity},
            },
        ),
    )
    evidence_refs = []
    for name, value in evidence_values:
        path = reports / name
        path.write_text(
            json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n",
            encoding="utf-8",
        )
        evidence_refs.append(
            {
                "relative_path": f"reports/{name}",
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                "schema_version": value["schema_version"],
            }
        )
    profile = settings.profile_candidate_root / "profile-v15.json"
    manifest_file_sha256 = hashlib.sha256(manifest.read_bytes()).hexdigest()
    profile.write_text(
        json.dumps(
            {
                "schema_version": "aistock_active_dataset_profile_v3",
                "generation": "20260928-v15-unified-moneyflow1",
                "release_id": "qe_hmm_full_v2_20260831",
                "cutoff": "2026-08-31",
                "controller_paths": {"candidate_root": str(candidate.absolute())},
                "node_bindings": {
                    "wsl2-5080": {
                        "candidate_root": f"{settings.wsl_release_root}/{candidate.name}"
                    },
                    "rdagent-node1": {
                        "candidate_root": f"{settings.node1_release_root}/{candidate.name}"
                    },
                },
                "components": {
                    "dataset_manifest_sha256": manifest_identity,
                    "dataset_manifest_file_sha256": manifest_file_sha256,
                },
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n",
        encoding="utf-8",
    )
    return {
        "schema_version": "aistock_monthly_existing_successor_adoption_v1",
        "target_cutoff": "2026-08-31",
        "product_profile": "qe_hmm_full_v2",
        "candidate_root": str(candidate.absolute()),
        "profile_candidate": str(profile.absolute()),
        "predecessor_profile_sha256": hashlib.sha256(
            settings.active_profile.read_bytes()
        ).hexdigest(),
        "target_profile_sha256": hashlib.sha256(profile.read_bytes()).hexdigest(),
        "dataset_manifest_sha256": manifest_identity,
        "dataset_manifest_file_sha256": manifest_file_sha256,
        "node_manifest_file_sha256": {
            node: manifest_file_sha256
            for node in ("controller", "wsl2-5080", "rdagent-node1")
        },
        "evidence_refs": evidence_refs,
    }


def test_all_routes_require_dataset_release_operator(tmp_path: Path) -> None:
    _, _, app = _client(tmp_path)
    routes = [
        route
        for route in app.routes
        if isinstance(route, APIRoute) and route.path.startswith("/api/v1/qlib/monthly-releases")
    ]
    assert len(routes) == 21
    assert any(route.path.endswith("/factor-repairs") for route in routes)
    assert any(route.path.endswith("/quote-repairs") for route in routes)
    assert any(route.path.endswith("/index-repairs") for route in routes)
    for route in routes:
        dependencies = {dependency.call for dependency in route.dependant.dependencies}
        assert require_dataset_release_operator in dependencies, route.path


@pytest.mark.parametrize("command", ["industry-history", "industry-quotes/refresh"])
def test_history_binding_route_is_authenticated_and_cannot_accept_sql_or_activation(tmp_path, command):
    client, _, app = _client(tmp_path)
    calls = []
    class Service:
        def bind_industry_history(self, operation_id, *, principal, refresh_quotes=False):
            calls.append((operation_id, principal, refresh_quotes))
            return {"status": "BOUND", "projection_sha256": "a" * 64}
    app.dependency_overrides[api.get_monthly_release_service] = lambda: Service()
    operation_id = "dmr_" + "a" * 32
    path = f"/api/v1/qlib/monthly-releases/{operation_id}/{command}"
    for body in ({"sql": "UPDATE forbidden"}, {"activation_authorized": True}):
        assert client.post(path, json=body).status_code == 422
    assert calls == []
    response = client.post(path, json={})
    assert response.status_code == 200 and response.json()["data"]["status"] == "BOUND"
    assert calls == [(operation_id, "dataset-operator:test", command.endswith("refresh"))]


@pytest.mark.parametrize("kind", ["prev_close", "suspension", "minute"])
def test_prev_close_binding_is_preparation_only_and_forwards_exact_inputs(tmp_path, kind):
    client, _, app = _client(tmp_path)
    calls = []
    class Service:
        def bind_prev_close_repairs(self, operation_id, *, inputs, principal):
            calls.append((operation_id, inputs, principal))
            return {"status": "BOUND"}
        def bind_suspension_authority(self, operation_id, *, principal):
            calls.append((operation_id, {}, principal))
            return {"status": "BOUND"}
        def bind_minute_repairs(self, operation_id, *, inputs, principal):
            calls.append((operation_id, inputs, principal))
            return {"status": "BOUND"}
    app.dependency_overrides[api.get_monthly_release_service] = lambda: Service()
    operation = "dmr_" + "a" * 32
    body = {"schema_version": "aistock_monthly_repair_inputs_request_v1", "inputs": {"plan_sha256": "a" * 64}}
    endpoint = {"prev_close": "prev-close-repairs", "suspension": "suspension-authority", "minute": "minute-repairs"}[kind]
    if kind == "suspension":
        body = {}
    assert client.post(f"/api/v1/qlib/monthly-releases/{operation}/{endpoint}", json={**body, "activate": True}).status_code == 422
    assert calls == []
    assert client.post(f"/api/v1/qlib/monthly-releases/{operation}/{endpoint}", json=body).status_code == 200
    assert calls == [(operation, body.get("inputs", {}), "dataset-operator:test")]


def test_repair_binding_route_only_passes_authenticated_preparation_command(tmp_path):
    client, _, app = _client(tmp_path)
    calls = []
    class Service:
        def bind_repair_inputs(self, operation_id, *, inputs, principal):
            calls.append((operation_id, inputs, principal))
            return {"publication_allowed": False}
    app.dependency_overrides[api.get_monthly_release_service] = lambda: Service()
    operation_id = "dmr_" + "a" * 32
    response = client.post(f"/api/v1/qlib/monthly-releases/{operation_id}/repair-inputs", json={
        "schema_version": "aistock_monthly_repair_inputs_request_v1", "inputs": {"field": "pinned"}})
    assert response.status_code == 200
    assert calls == [(operation_id, {"field": "pinned"}, "dataset-operator:test")]
    assert response.json()["data"]["publication_allowed"] is False


def test_source_quality_binding_route_preserves_operator_identity(tmp_path):
    client, _, app = _client(tmp_path)
    calls = []
    class Service:
        def bind_source_quality_inputs(self, operation_id, *, inputs, principal):
            calls.append((operation_id, inputs, principal))
            return {"publication_allowed": False}
    app.dependency_overrides[api.get_monthly_release_service] = lambda: Service()
    operation_id = "dmr_" + "a" * 32
    response = client.post(f"/api/v1/qlib/monthly-releases/{operation_id}/source-quality-inputs", json={
        "schema_version": "aistock_monthly_repair_inputs_request_v1", "inputs": {"field": "exact-observation"}})
    assert response.status_code == 200
    assert calls == [(operation_id, {"field": "exact-observation"}, "dataset-operator:test")]
    assert response.json()["data"]["publication_allowed"] is False


def test_adopt_and_authorize_existing_successor_are_durable_and_separate(
    tmp_path: Path,
    monkeypatch,
) -> None:
    client, settings, _ = _client(tmp_path)
    monkeypatch.setattr(api, "load_qe_profile", lambda _path: object())
    monkeypatch.setattr(api, "validate_controller_snapshot", lambda _profile: None)
    active_before = hashlib.sha256(settings.active_profile.read_bytes()).hexdigest()
    adopted = client.post(
        "/api/v1/qlib/monthly-releases/adopt",
        json=_adoption_body(settings),
        headers={"Idempotency-Key": "adopt-v15"},
    )
    assert adopted.status_code == 201
    operation_id = adopted.json()["data"]["operation_id"]
    assert adopted.json()["data"]["status"] == "READY_TO_ACTIVATE"
    assert hashlib.sha256(settings.active_profile.read_bytes()).hexdigest() == active_before

    authorization = client.post(
        f"/api/v1/qlib/monthly-releases/{operation_id}/authorizations",
        json={
            "schema_version": "aistock_monthly_authorization_issue_request_v1",
            "action": "ACTIVATE",
        },
    )
    assert authorization.status_code == 201
    assert authorization.json()["data"]["authorization_id"].startswith("dsauth_")
    assert list(settings.authorization_root.glob("dsauth_*.json"))


def test_plan_is_read_only_and_submit_is_durable_and_idempotent(tmp_path: Path) -> None:
    client, settings, _ = _client(tmp_path)
    headers = {"Idempotency-Key": "september-2026"}
    plan = client.post("/api/v1/qlib/monthly-releases/plan", json=_body(), headers=headers)
    assert plan.status_code == 200
    assert plan.json()["data"]["active_profile_write"] is False
    assert not any((settings.state_root / "monthly").glob("*"))

    first = client.post("/api/v1/qlib/monthly-releases", json=_body(), headers=headers)
    second = client.post("/api/v1/qlib/monthly-releases", json=_body(), headers=headers)
    assert first.status_code == 202
    assert second.status_code == 202
    operation_id = first.json()["data"]["operation_id"]
    assert second.json()["data"]["operation_id"] == operation_id
    assert first.json()["data"]["status_url"] == (f"/api/v1/qlib/monthly-releases/{operation_id}")
    status = client.get(f"/api/v1/qlib/monthly-releases/{operation_id}")
    assert status.status_code == 200
    assert status.json()["data"]["status"] == "PLANNED"


def test_request_schema_and_idempotency_fail_closed(tmp_path: Path) -> None:
    client, _, _ = _client(tmp_path)
    assert client.post("/api/v1/qlib/monthly-releases", json=_body()).status_code == 422
    body = _body()
    body["unknown"] = True
    invalid = client.post(
        "/api/v1/qlib/monthly-releases",
        json=body,
        headers={"Idempotency-Key": "september-2026"},
    )
    assert invalid.status_code == 422
    assert invalid.json() == {
        "detail": {
            "error_code": "MONTHLY_RELEASE_REQUEST_INVALID",
            "message": "Monthly release request validation failed.",
            "retryable": False,
            "context": {},
        }
    }
    activation = _body()
    activation["activation_mode"] = "activate_when_ready"
    assert (
        client.post(
            "/api/v1/qlib/monthly-releases",
            json=activation,
            headers={"Idempotency-Key": "september-activation"},
        ).status_code
        == 422
    )


def test_cancel_resume_and_receipt_index_use_same_operation(tmp_path: Path) -> None:
    client, settings, _ = _client(tmp_path)
    created = client.post(
        "/api/v1/qlib/monthly-releases",
        json=_body(),
        headers={"Idempotency-Key": "september-2026"},
    ).json()["data"]
    operation_id = created["operation_id"]
    cancelled = client.post(
        f"/api/v1/qlib/monthly-releases/{operation_id}/cancel",
        json={"schema_version": "dataset_release_command_request_v1"},
    )
    assert cancelled.status_code == 202
    assert cancelled.json()["data"]["operation_id"] == operation_id
    assert cancelled.json()["data"]["cancel_requested"] is True

    state_path = settings.state_root / "monthly" / operation_id / "state.json"
    state = json.loads(state_path.read_text(encoding="utf-8"))
    state["status"] = "CANCELLED"
    state_path.write_text(
        json.dumps(state, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    resumed = client.post(
        f"/api/v1/qlib/monthly-releases/{operation_id}/resume",
        json={"schema_version": "dataset_release_command_request_v1"},
    )
    assert resumed.status_code == 202
    assert resumed.json()["data"]["status"] == "PLANNED"
    receipts = client.get(f"/api/v1/qlib/monthly-releases/{operation_id}/receipts")
    assert receipts.status_code == 200
    assert receipts.json()["items"] == []


def test_operation_and_action_inputs_fail_closed(tmp_path: Path) -> None:
    client, _, _ = _client(tmp_path)
    assert client.get("/api/v1/qlib/monthly-releases/not-an-operation").status_code == 409
    response = client.post(
        "/api/v1/qlib/monthly-releases/not-an-operation/activate",
        json={
            "schema_version": "aistock_monthly_release_action_v1",
            "authorization_ref": "invalid",
        },
    )
    assert response.status_code == 422


def test_receipt_index_requires_an_existing_operation_and_is_bounded(tmp_path: Path) -> None:
    client, settings, _ = _client(tmp_path)
    missing = "dmr_" + "f" * 32
    assert client.get(f"/api/v1/qlib/monthly-releases/{missing}/receipts").status_code == 400

    operation_id = client.post(
        "/api/v1/qlib/monthly-releases",
        json=_body(),
        headers={"Idempotency-Key": "september-2026"},
    ).json()["data"]["operation_id"]
    receipts = settings.state_root / "monthly" / operation_id / "receipts"
    for index in range(api.MAX_RECEIPT_FILES + 1):
        (receipts / f"{index:03d}.json").write_text("{}\n", encoding="utf-8")
    response = client.get(f"/api/v1/qlib/monthly-releases/{operation_id}/receipts")
    assert response.status_code == 400
    assert response.json()["detail"]["error_code"] == "MONTHLY_RELEASE_ERROR"


def test_large_receipt_index_streams_metadata_without_loading_payload(tmp_path, monkeypatch):
    path = tmp_path / "build.json"
    payload = b"x" * (33 * 1024 * 1024)
    path.write_bytes(payload)
    expected = hashlib.sha256(payload).hexdigest()
    def no_whole_file_read(_path):
        raise AssertionError("receipt index must not load entire inventory")
    monkeypatch.setattr(Path, "read_bytes", no_whole_file_read)
    assert api._receipt_index(tmp_path) == [{"name": "build.json", "size": len(payload), "sha256": expected}]


def test_receipt_index_rejects_file_changed_during_streaming(tmp_path, monkeypatch):
    path = tmp_path / "build.json"
    path.write_bytes(b"original")
    fstat = os.fstat
    calls = []
    def changed(fd):
        result = fstat(fd)
        calls.append(fd)
        if len(calls) == 2:
            fields = list(result)
            fields[6] += 1
            return os.stat_result(fields)
        return result
    monkeypatch.setattr(os, "fstat", changed)
    with pytest.raises(api.MonthlyReleaseError, match="changed"):
        api._receipt_index(tmp_path)

@pytest.mark.parametrize("incremental", [True, False])
def test_local_scope_is_bound_by_the_route_and_cannot_auto_activate(tmp_path, monkeypatch, incremental):
    from backend.services.trading_calendar_status import TradingCalendarStatusService

    client, settings, _ = _client(tmp_path)
    monkeypatch.setattr(TradingCalendarStatusService, "latest_trading_day_on_or_before",
                        lambda self, day: date(2026, 9, 29))
    headers = {"Idempotency-Key": "local-tail-202609"}
    url = "/api/v1/qlib/monthly-releases"
    body = dict(_body(), candidate_only=True, incremental_only=incremental, deferred_margin_cutoff="2026-09-29")
    for changes in ({"candidate_only": False}, {"incremental_only": "false"}, {"candidate_only": "true"},
                    {"activation_mode": "activate_when_ready", "activation_authorization_ref": "dsauth_" + "a"*32},
                    {"deferred_margin_cutoff": "2026-09-28"}):
        assert client.post(url, json={**body, **changes}, headers=headers).status_code == 422
    submitted = client.post(url, json=body, headers=headers)
    assert submitted.status_code == 202
    operation = submitted.json()["data"]["operation_id"]
    plan = settings.service().store.read_plan(operation)
    assert plan["monthly_repair_inputs"]["deferred_source_dates"] == [
        {"dataset": "margin_detail", "trade_date": "2026-09-30", "reason_code": "USER_DEFERRED_COLLECTION"}]
    assert client.post(url, json={**body, "deferred_margin_cutoff": None}, headers=headers).status_code == 409
