import json
from pathlib import Path, PureWindowsPath
import shutil
from types import SimpleNamespace

import pytest

from backend.services.strategy_package import account_decision_worker as worker
from backend.services.trading_core.errors import DataUnavailableError


@pytest.fixture
def isolated_worker_source(tmp_path, monkeypatch):
    source = Path(worker.__file__).parent
    package = tmp_path / "backend/services/strategy_package"
    package.mkdir(parents=True)
    for path in [*source.glob("account_decision_*.py"), source / "r2719_graph_inputs.py"]:
        shutil.copyfile(path, package / path.name)
    monkeypatch.setattr(worker, "__file__", str(package / "account_decision_worker.py"))

    def create():
        return worker.AccountDecisionWorker(
            temporary_root=SimpleNamespace(resolve=lambda: PureWindowsPath("X:/test-role-identity")),
            asset_store=object(), repo_root=tmp_path,
        )

    return create, package / "account_decision_input_identity.py"


def test_consumed_proof_source_change_invalidates_worker_identity(isolated_worker_source):
    create, proof = isolated_worker_source
    original = create()._code_sha256
    assert create()._code_sha256 == original
    proof.write_bytes(proof.read_bytes() + b"\n# Changed consumed proof source.\n")
    assert create()._code_sha256 != original


def test_missing_consumed_proof_source_fails_closed(isolated_worker_source):
    create, proof = isolated_worker_source
    proof.unlink()
    with pytest.raises(FileNotFoundError):
        create()


def test_frozen_units_contract_source_change_invalidates_worker_identity(isolated_worker_source):
    create, proof = isolated_worker_source
    original = create()._code_sha256
    inference = proof.with_name("account_decision_inference.py")
    inference.write_bytes(inference.read_bytes() + b"\n# Changed the role units contract.\n")
    assert create()._code_sha256 != original


@pytest.mark.parametrize("changed", ["producer_sha256", "source_plan"])
def test_r2719_worker_rejects_cached_output_from_old_producer_or_release(tmp_path, changed):
    request = {"producer_sha256": "old-producer", "source_plan": "old-release"}
    content = {"request_sha256": worker.digest(request), "receipt": {}}
    path = tmp_path / "result.json"
    path.write_text(json.dumps({**content, "result_sha256": worker.digest(content)}), encoding="utf-8")
    assert worker.AccountDecisionWorker._read_output(path, worker.digest(request)) == content
    with pytest.raises(DataUnavailableError, match="receipt identity changed"):
        worker.AccountDecisionWorker._read_output(path, worker.digest({**request, changed: "current"}))
