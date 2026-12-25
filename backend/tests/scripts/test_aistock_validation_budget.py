from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pytest

from scripts import aistock_validation_budget as audit


@dataclass(frozen=True)
class _Ownership:
    primary_module: str | None
    ownership_status: str = "mapped"
    layer: str | None = None


class _Catalog:
    def __init__(self, owners: dict[str, str | tuple[str | None, str] | None]) -> None:
        self.owners = owners

    def match_path(self, path: str) -> _Ownership:
        owner = self.owners.get(path)
        if isinstance(owner, tuple):
            module_id, layer = owner
            return _Ownership(module_id, "mapped" if module_id else "unmapped", layer)
        return _Ownership(owner, "mapped" if owner else "unmapped")


def _write(root: Path, path: str, text: str) -> None:
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding="utf-8")


def test_effective_sloc_ignores_blank_line_comments_and_block_comments() -> None:
    source = """
// line comment
/* block
comment */
const first = 1;

const second = 2; // inline comment still belongs to code
"""

    assert audit._effective_sloc(source, ".ts") == 2


def test_build_audit_counts_tracked_code_once_by_primary_owner(tmp_path: Path, monkeypatch) -> None:
    paths = [
        "backend/services/example.py",
        "backend/tests/test_example.py",
        "backend/tests/helpers/example_fixture.py",
        "backend/tests/test_only.py",
        "support/contract_fixture.py",
        "docs/ignored.py",
        "qlib_src_backup/vendor.py",
    ]
    _write(tmp_path, paths[0], "value = 1\nvalue = 2\nvalue = 3\n")
    _write(tmp_path, paths[1], "def test_one():\n    assert True\n")
    _write(tmp_path, paths[2], "fixture = object()\n")
    _write(tmp_path, paths[3], "assert True\n")
    _write(tmp_path, paths[4], "contract_fixture = True\n")
    _write(tmp_path, paths[5], "document_helper = True\n")
    _write(tmp_path, paths[6], "vendor = True\n")
    catalog = _Catalog(
        {
            paths[0]: "example",
            paths[1]: "example",
            paths[2]: "example",
            paths[3]: "tests.backend",
            paths[4]: ("example", "backend_test_helper"),
            paths[5]: "docs",
        }
    )

    report = audit.build_audit(
        repo_root=tmp_path,
        catalog=catalog,  # type: ignore[arg-type]
        tracked_paths=paths,
        max_ratio=0.30,
        top_files=1,
    )
    rows = {row["module_id"]: row for row in report["modules"]}

    assert rows["example"]["production_sloc"] == 3
    assert rows["example"]["test_sloc"] == 4
    assert rows["example"]["test_to_production_percent"] == 133.33
    assert rows["example"]["over_budget_sloc"] == 4
    assert rows["example"]["largest_test_files"] == [
        {"path": "backend/tests/test_example.py", "sloc": 2}
    ]
    assert rows["tests.backend"]["test_only_bucket"] is True
    assert rows["docs"]["production_sloc"] == 1
    assert report["totals"]["test_only_bucket_count"] == 1
    assert all(row["module_id"] != "__unmapped__" for row in report["modules"])
    read_sloc = audit._read_sloc
    def selected_only(root, path):
        assert catalog.match_path(path).primary_module == "example"
        return read_sloc(root, path)
    monkeypatch.setattr(audit, "_read_sloc", selected_only)
    selected = audit.build_audit(repo_root=tmp_path, catalog=catalog, tracked_paths=paths,
                                module_ids=["example"], top_files=1)
    assert selected["modules"] == [rows["example"]]
    assert selected["totals"]["skipped_unselected_module_files"] == 2
    with pytest.raises(ValueError, match="no executable tracked files"):
        audit.build_audit(repo_root=tmp_path, catalog=catalog, tracked_paths=paths, module_ids=["missing"])
    assert audit.main(["--module", "example", "--fail-test-only-owner", "tests.backend"]) == 2


def test_test_path_detection_covers_helpers_and_language_conventions() -> None:
    assert audit._is_test_path("backend/tests/helpers/factory.py")
    assert audit._is_test_path("tdx-api-main/pkg/router_test.go")
    assert audit._is_test_path("frontend/src/example.spec.ts")
    assert audit._is_test_path("frontend/src/example.test.tsx")
    assert not audit._is_test_path("backend/services/testing_policy.py")


@pytest.mark.parametrize("path,layer,is_test", [
    ("noxfile.py", "test_runner", False),
    ("backend/tests/conftest.py", "test_runner", True),
    ("support/fixture.py", "backend_test_helper", True),
    ("support/new_fixture.py", "future_test_helper", True),
    ("scripts/test_contract.py", "script", True),
])
def test_runner_role_is_not_assertion_code_but_test_paths_and_helpers_still_count(tmp_path, path, layer, is_test):
    _write(tmp_path, path, "value = 1\n")
    report = audit.build_audit(repo_root=tmp_path, catalog=_Catalog({path: ("validation.runner", layer)}), tracked_paths=[path])
    assert report["totals"]["test_sloc"] == int(is_test)
    assert report["totals"]["production_sloc"] == int(not is_test)


def test_operational_role_split_preserves_real_owners_and_dr_fixtures():
    catalog = audit.FileOwnershipCatalog()
    for path in ("scripts/dr_snapshot_prod_db.py", "scripts/dr_cleanup_old_snapshots.py"):
        owner = catalog.match_path(path)
        assert owner.primary_module == "validation.dr" and owner.layer == "script"
    owner = catalog.match_path("backend/tests/dr/conftest.py")
    assert owner.primary_module == "validation.dr" and owner.layer == "backend_test"
    owner = catalog.match_path("noxfile.py")
    assert owner.primary_module == "validation.runner" and owner.layer == "test_runner"


def test_only_github_workflow_yaml_counts_as_executable_source() -> None:
    assert audit._is_executable_source(".github/workflows/test.yml")
    assert audit._is_executable_source(".github/workflows/nightly.yaml")
    assert not audit._is_executable_source("docs/example.yml")


def test_max_ratio_validation_is_fail_closed(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="max_ratio"):
        audit.build_audit(repo_root=tmp_path, catalog=_Catalog({}), tracked_paths=[], max_ratio=0)  # type: ignore[arg-type]


def test_cli_rejects_explicit_forbidden_test_only_owner(tmp_path: Path, monkeypatch, capsys) -> None:
    report = {
        "totals": {
            "production_sloc": 0,
            "test_sloc": 1,
            "test_to_production_percent": None,
            "module_count": 1,
            "over_budget_module_count": 1,
            "test_only_bucket_count": 1,
        },
        "modules": [
            {
                "module_id": "tests.backend",
                "test_only_bucket": False,
                "test_files": 1,
                "over_budget": True,
                "over_budget_sloc": 1,
            }
        ],
    }
    monkeypatch.setattr(audit, "build_audit", lambda **_: report)
    class _Loader:
        def __init__(self, *_args, **_kwargs) -> None:
            pass

        def load(self) -> None:
            pass

    monkeypatch.setattr(audit, "ModuleRegistry", _Loader)
    monkeypatch.setattr(audit, "FileOwnershipCatalog", _Loader)

    result = audit.main(
        ["--repo-root", str(tmp_path), "--json", "--fail-test-only-owner", "tests.backend"]
    )

    assert result == 1
    assert "forbidden test-only owners: tests.backend" in capsys.readouterr().err


@pytest.fixture(scope="module")
def repository_catalog():
    root = audit.REPO_ROOT_FOR_IMPORT
    registry = audit.ModuleRegistry(root / "tests/aistock_validation/catalog/module_registry.yaml")
    catalog = audit.FileOwnershipCatalog(
        root / "tests/aistock_validation/catalog/file_ownership.yaml",
        module_registry=registry,
    )
    registry.load()
    catalog.load()
    return root, catalog


def test_repository_has_no_executable_tests_in_generic_backend_bucket(repository_catalog) -> None:
    root, catalog = repository_catalog

    offenders = [
        path
        for path in audit._git_tracked_paths(root)
        if audit._is_executable_source(path)
        and audit._is_test_path(path)
        and catalog.match_path(path).primary_module == "tests.backend"
    ]

    assert offenders == []


def test_ratchet_allows_slimming_prod_sloc_and_blocks_net_test_bloat(tmp_path: Path, capsys) -> None:
    paths = ["scripts/tool.py", "backend/tests/scripts/test_tool.py"]
    _write(tmp_path, paths[0], "".join(f"x_{i} = {i}\n" for i in range(10)))
    _write(tmp_path, paths[1], "".join(f"def test_{i}(): assert {i} == {i}\n" for i in range(5)))
    catalog = _Catalog({paths[0]: "demo", paths[1]: "demo"})

    # Ratio is 5/10 = 50% > 30%, yet ratchet baseline=5 protects slimming production code.
    report = audit.build_audit(
        repo_root=tmp_path,
        catalog=catalog,  # type: ignore[arg-type]
        tracked_paths=paths,
        max_ratio=0.30,
        ratchet_baselines={"demo": 5},
    )
    row = report["modules"][0]
    assert row["ratio_allowed_test_sloc"] == 3
    assert row["ratchet_baseline_sloc"] == 5
    assert row["effective_allowed_test_sloc"] == 5
    assert row["ratchet_active"] is True
    assert row["over_budget"] is False
    assert report["totals"]["over_budget_module_count"] == 0

    # Adding net test SLOC beyond BOTH 30% ratio (3) and ratchet baseline (5) fails budget.
    _write(tmp_path, paths[1], "".join(f"def test_{i}(): assert {i} == {i}\n" for i in range(6)))
    bloated = audit.build_audit(
        repo_root=tmp_path,
        catalog=catalog,  # type: ignore[arg-type]
        tracked_paths=paths,
        max_ratio=0.30,
        ratchet_baselines={"demo": 5},
    )
    assert bloated["modules"][0]["over_budget"] is True
    assert bloated["modules"][0]["over_budget_sloc"] == 1
    assert bloated["totals"]["over_budget_module_count"] == 1

    # Single oversized test file (> threshold) emits structured warning without failing budget,
    # whereas an unowned test-only bucket ALWAYS fails --fail-over-budget even with a baseline.
    warn_report = audit.build_audit(
        repo_root=tmp_path,
        catalog=catalog,  # type: ignore[arg-type]
        tracked_paths=paths,
        max_ratio=0.30,
        ratchet_baselines={"demo": 10},
        max_test_file_sloc=4,
    )
    assert warn_report["totals"]["over_budget_module_count"] == 0
    assert warn_report["totals"]["oversized_test_file_count"] == 1
    assert warn_report["warnings"][0]["code"] == "OVERSIZED_TEST_FILE"
    assert warn_report["warnings"][0]["excess_sloc"] == 2

    test_only = audit.build_audit(
        repo_root=tmp_path,
        catalog=_Catalog({paths[1]: "orphan.tests"}),  # type: ignore[arg-type]
        tracked_paths=[paths[1]],
        max_ratio=0.30,
        ratchet_baselines={"orphan.tests": 100},
    )
    assert test_only["modules"][0]["test_only_bucket"] is True
    assert test_only["modules"][0]["over_budget"] is True
    assert test_only["totals"]["test_only_bucket_count"] == 1


def test_cli_fail_over_budget_uses_ratchet_and_emits_oversized_warning(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    paths = ["scripts/tool.py", "backend/tests/scripts/test_tool.py"]
    _write(tmp_path, paths[0], "".join(f"v_{i} = {i}\n" for i in range(10)))
    _write(tmp_path, paths[1], "".join(f"assert {i} == {i}\n" for i in range(5)))
    baseline_json = tmp_path / "ratchet.json"
    baseline_json.write_text('{"demo": 5}\n', encoding="utf-8")

    class _Registry:
        def __init__(self, *_a, **_kw) -> None:
            pass

        def load(self) -> None:
            pass

    class _LoadedCatalog(_Catalog):
        def __init__(self, *_a, **_kw) -> None:
            super().__init__({paths[0]: "demo", paths[1]: "demo"})

        def load(self) -> None:
            pass

    monkeypatch.setattr(audit, "ModuleRegistry", _Registry)
    monkeypatch.setattr(audit, "FileOwnershipCatalog", _LoadedCatalog)
    monkeypatch.setattr(audit, "_git_tracked_paths", lambda _root: list(paths))

    rc_ok = audit.main(
        [
            "--repo-root", str(tmp_path),
            "--module", "demo",
            "--ratchet-baseline-json", str(baseline_json),
            "--max-test-file-sloc", "4",
            "--fail-over-budget",
        ]
    )
    out = capsys.readouterr().out
    assert rc_ok == 0
    assert "oversized_files=1" in out
    assert "WARNING[OVERSIZED_TEST_FILE] demo:" in out

    _write(tmp_path, paths[1], "".join(f"assert {i} == {i}\n" for i in range(6)))
    rc_fail = audit.main(
        [
            "--repo-root", str(tmp_path),
            "--module", "demo",
            "--ratchet-baseline-json", str(baseline_json),
            "--fail-over-budget",
        ]
    )
    assert rc_fail == 1


def test_workflow_automation_has_an_honest_production_denominator(repository_catalog) -> None:
    root, catalog = repository_catalog

    assert catalog.match_path("scripts/aistock_issue_workflow.py").primary_module == (
        "validation.workflow_automation"
    )
    assert catalog.match_path("scripts/aistock_guardrail_scan.py").primary_module == (
        "validation.guardrails"
    )
    report = audit.build_audit(
        repo_root=root,
        catalog=catalog,
        tracked_paths=audit._git_tracked_paths(root),
        max_ratio=0.30,
        top_files=1,
        module_ids=["validation.workflow_automation"],
    )
    workflow = next(
        row for row in report["modules"] if row["module_id"] == "validation.workflow_automation"
    )

    assert workflow["production_sloc"] > 0
    assert workflow["test_only_bucket"] is False
    assert workflow["over_budget"] is False
    assert workflow["test_sloc"] <= workflow["effective_allowed_test_sloc"]


def test_repository_eliminates_test_only_buckets(repository_catalog) -> None:
    root, catalog = repository_catalog
    report = audit.build_audit(
        repo_root=root,
        catalog=catalog,
        tracked_paths=audit._git_tracked_paths(root),
        max_ratio=0.30,
        top_files=1,
    )
    test_only = [row["module_id"] for row in report["modules"] if row["test_only_bucket"]]
    assert test_only == []
    assert report["totals"]["test_only_bucket_count"] == 0
