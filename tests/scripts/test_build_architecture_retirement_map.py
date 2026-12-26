import json
import sqlite3
import subprocess
from pathlib import Path

import pytest
import yaml

from scripts import build_architecture_retirement_map as builder

ROOT = Path(__file__).resolve().parents[2]
REGISTRY = ROOT / "docs/architecture/module_registry.yaml"


def test_size():
    for name in ("aistock_issue_workflow.py", "aistock_issue_workflow_closure.py"):
        assert (ROOT / "scripts" / name).stat().st_size < 950_000


@pytest.mark.parametrize("field,value", [
    ("domain_id", "bad"), ("lifecycle", "bad"), ("owner_role", "bad"),
    ("path_globs", []), ("retirement_notes", ""),
])
def test_invalid_registry(tmp_path, field, value):
    data = yaml.safe_load(REGISTRY.read_bytes())
    data["modules"][0][field] = value
    path = tmp_path / "registry.yaml"
    path.write_text(yaml.safe_dump(data))
    with pytest.raises(ValueError):
        builder.registry(path)


def test_graph_and_fallback(tmp_path):
    def git(*args):
        subprocess.run(["git", *args], cwd=tmp_path, check=True)

    git("init", "-q")
    files = {
        "backend/main.py": "import miniqmt_interface\n",
        "miniqmt_interface.py": "from backend.execution_algos.vnpy_style import legacy_adapter",
        "backend/execution_algos/vnpy_style/legacy_adapter.py": "x = 1",
        "scripts/diagnostics/hmm_loop10_unused.py": "x = 2",
        "frontend/src/app/a/page.tsx": "import '@/components/B'",
        "frontend/src/components/B.tsx": "export default 1",
        "misc.txt": "a\n\nb",
    }
    for name, content in files.items():
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    git("add", ".")
    git("-c", "user.name=fixture", "-c", "user.email=test@example.invalid", "commit", "-qm", "fixture")
    db = tmp_path / "codegraph.db"
    args = tmp_path, REGISTRY, db
    fallback = builder.build(*args)
    assert fallback["dependency_source"] == "ast_fallback"
    with sqlite3.connect(db) as conn:
        conn.executescript("CREATE TABLE nodes(id, file_path); CREATE TABLE edges(source, target);")
        conn.executemany("INSERT INTO nodes VALUES (?,?)", enumerate(files))
        conn.executemany("INSERT INTO edges VALUES (?,?)", [(0, 1), (1, 2), (4, 5)])
    db.with_name(".aistock-state.json").write_text(json.dumps({"git_commit": fallback["git_sha"]}))
    result = builder.build(*args)
    assert result["codegraph_meta"]["freshness"] == "fresh"
    assert result["dependency_source"] == "codegraph"
    assert result["edges"] == fallback["edges"]
    assert len(result["edges"]) == 3
    assert builder.build(*args, force_ast=True)["edges"] == result["edges"]
    rows = {m["module_id"]: m for m in result["modules"]}
    assert rows["MOD_QMT_FALLBACK"]["retirement_safety"] == "DECOUPLE_FIRST"
    assert rows["MOD_EXEC_LEGACY"]["in_degree_from_core"] == 1
    assert rows["MOD_EXEC_LEGACY"]["blocking_callers"][0]["caller_module"] == "MOD_QMT_FALLBACK"
    assert rows["MOD_DIAGNOSTICS"]["retirement_safety"] == "SAFE_TO_RETIRE"
    assert rows["MOD_UNASSIGNED"]["loc"] == 2
    assert rows["MOD_UNASSIGNED"]["last_commit_at"]
    assert result["summary"]["unassigned_files"] == 1
    assert result["summary"]["total_files"] == len(files)
