from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.routers.advisory_account_decision import router, program_service, snapshot_repository
from backend.services.advisory_account_decision.contracts import AdvisoryAccountSnapshot
from backend.tests.advisory_account_decision.test_contracts import account_binding, snapshot_data


def client_and_writes():
    program = SimpleNamespace(version=2)
    binding = {
        "binding_version_id": "b2",
        "package_ids": ["pkg_role"],
        "runtime_config_json": {"advisory_account_decision": account_binding().model_dump(mode="json")},
    }
    writes = []
    app = FastAPI()
    app.include_router(router, prefix="/advisory")
    app.dependency_overrides[program_service] = lambda: SimpleNamespace(
        get_program=lambda _: program, active_binding=lambda _: binding
    )
    app.dependency_overrides[snapshot_repository] = lambda: SimpleNamespace(
        publish=lambda value: writes.append(value) or value,
        load=lambda **_: AdvisoryAccountSnapshot.model_validate(snapshot_data()),
    )
    return TestClient(app), writes


def test_public_snapshot_endpoint_roundtrips_all_required_account_facts():
    client, writes = client_and_writes()
    response = client.post(
        "/advisory/programs/p/account-decision-snapshots",
        json={"expected_program_version": 2, "expected_binding_version_id": "b2", "snapshot": snapshot_data()},
    )
    assert response.status_code == 200 and len(writes) == 1
    assert response.json()["data"]["corporate_actions"]["status"] == "RECONCILED"
    assert response.json()["data"]["snapshot_sha256"] == writes[0].snapshot_sha256
    read = client.get(
        "/advisory/programs/p/account-decision-snapshots/2026-12-01",
        params={"data_cutoff": "2026-12-01", "target_trade_date": "2026-12-02"},
    )
    assert read.status_code == 200 and read.json()["data"]["snapshot_sha256"] == writes[0].snapshot_sha256


def test_concurrent_program_binding_change_is_rejected_before_input_write():
    client, writes = client_and_writes()
    response = client.post(
        "/advisory/programs/p/account-decision-snapshots",
        json={"expected_program_version": 1, "expected_binding_version_id": "b1", "snapshot": snapshot_data()},
    )
    assert response.status_code == 409 and not writes
    assert response.json()["detail"]["reason_code"] == "ADVISORY_ACCOUNT_PROGRAM_BINDING_CHANGED"


def test_wrong_account_and_missing_receivables_cannot_be_published():
    client, writes = client_and_writes()
    wrong = {**snapshot_data(), "account_id": "some-other-account"}
    response = client.post(
        "/advisory/programs/p/account-decision-snapshots",
        json={"expected_program_version": 2, "expected_binding_version_id": "b2", "snapshot": wrong},
    )
    assert response.status_code == 409 and not writes
    missing = snapshot_data()
    del missing["corporate_actions"]
    response = client.post(
        "/advisory/programs/p/account-decision-snapshots",
        json={"expected_program_version": 2, "expected_binding_version_id": "b2", "snapshot": missing},
    )
    assert response.status_code == 422 and not writes
