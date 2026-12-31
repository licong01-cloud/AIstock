import importlib.util
import subprocess
from pathlib import Path

import pytest

CHECKER = Path(__file__).resolve().parents[1] / "scripts" / "arch_ratchet_check.py"
spec = importlib.util.spec_from_file_location("arch_ratchet_check", CHECKER)
ratchet = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ratchet)


@pytest.fixture
def baseline():
    return {"line_limits": {}, "existing_routers": [], "datetime_utc": {}}


@pytest.mark.parametrize("path", ["backend/services/a/b.py", "backend/routers/new.py"])
def test_size_limits_count_physical_lines(path, baseline):
    source = b"# comment\r\n" * 1200
    assert not ratchet.check_file(path, source, baseline)
    assert "1201 LOC" in ratchet.check_file(path, source + b"pass", baseline)[0]
    for limit in (1350, 1501):
        baseline["line_limits"][path] = limit
        assert not ratchet.check_file(path, b"\n" * (limit - 1), baseline)
        assert not ratchet.check_file(path, b"\n" * limit, baseline)
        assert ratchet.check_file(path, b"\n" * (limit + 1), baseline)


@pytest.mark.parametrize("code", [
    "import os, psycopg2 as pg",
    "from psycopg2.extras import RealDictCursor",
    "cursor.execute(sql)",
    "self.cursor.execute(sql)",
    "conn.cursor().execute(sql)",
    "cur.execute(sql)",
    'with conn.cursor() as c: c.execute("SELECT 1")',
    'with conn.cursor() as c:\n    c.execute("SELECT 1")',
    'db = conn.cursor()\ndb.execute("SELECT 1")',
])
def test_sql_is_restricted_to_new_routers(code, baseline):
    path = "backend/routers/sub/new.py"
    assert ratchet.check_file(path, code.encode(), baseline)
    baseline["existing_routers"].append(path)
    assert not ratchet.check_file(path, code.encode(), baseline)
    assert not ratchet.check_file("backend/services/db.py", code.encode(), baseline)


def test_router_ast_ignores_text_and_non_cursor_calls(baseline):
    source = b"""
# import psycopg2
message = "cursor.execute()"
with conn.cursor() as c:
    service.execute()
def other(c):
    c.execute()
def handler():
    service = conn.cursor()
    service.close()
    service = get_service()
    service.execute()
def unrelated():
    service.execute()
"""
    assert not ratchet.check_file("backend/routers/new.py", source, baseline)


def test_utc_counts_aliases_and_multiline_imports_per_file(baseline):
    path = "scripts/job.py"
    source = b"from datetime import (\n UTC as zone,\n)\n"
    assert ratchet.check_file(path, source, baseline)
    baseline["datetime_utc"][path] = 1
    assert not ratchet.check_file(path, source, baseline)
    assert ratchet.check_file(path, source * 2, baseline)
    assert not ratchet.check_file(path, b"from datetime import timezone\n# UTC", baseline)
    assert ratchet.check_file(path, b"from datetime import UTC, (", baseline)


def test_worktree_includes_committed_staged_dirty_and_untracked(tmp_path, baseline):
    def git(*args):
        return subprocess.check_output(["git", "-c", "user.name=Test", "-c", "user.email=test@example.org", *args], cwd=tmp_path).decode().strip()

    git("init", "-q")
    git("commit", "-qm", "base", "--allow-empty", "--no-gpg-sign")
    baseline["commit"] = git("rev-parse", "HEAD")
    for state in ("committed", "dirty", "staged", "untracked"):
        path = tmp_path / f"{state}.py"
        path.write_bytes(b"from datetime import UTC\n")
        if state != "untracked":
            git("add", path.name)
        if state == "committed":
            git("commit", "-qm", "new", "--no-gpg-sign")
        if state == "dirty":
            path.write_bytes(b"from datetime import UTC as z\n")
    (tmp_path / "test_example.py").write_bytes(b"from datetime import UTC\n")
    assert len(ratchet.check(tmp_path, baseline)) == 4
    baseline["commit"] = "0" * 40
    assert len(ratchet.check(tmp_path, baseline)) == 4
