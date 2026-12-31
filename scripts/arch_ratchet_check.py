"""Standalone repository ratchet. The checked-in baseline is never updated by a run."""

import ast
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASELINE = "tests/aistock_validation/catalog/arch_ratchet_baseline.json"
ROUTERS = "backend/routers/"
SIZED = (ROUTERS, "backend/services/")


def production(path):
    parts = path.split("/")
    return not (
        {"test", "tests", "__pycache__"}.intersection(parts)
        or parts[-1].startswith("test_")
        or parts[-1].endswith("_test.py")
    )


def python_files(root, base):
    def paths(*args):
        data = subprocess.check_output(["git", *args, "-z", "--", "*.py"], cwd=root)
        return set(data.decode().split("\0")) - {""}

    # Compare the working tree (including staged changes) with the audited tree.
    # Shallow clones can still check all paths using the manifest alone.
    if subprocess.run(["git", "cat-file", "-e", base], cwd=root, stderr=subprocess.DEVNULL).returncode:
        tracked = paths("ls-files", "--cached")
    else:
        tracked = paths("diff", "--name-only", "--no-renames", "--diff-filter=d", base)
    return sorted(tracked | paths("ls-files", "--others", "--exclude-standard"))


def router_violation(node):
    if isinstance(node, ast.Import):
        return any(alias.name.split(".")[0] == "psycopg2" for alias in node.names)
    if isinstance(node, ast.ImportFrom):
        return (node.module or "").split(".")[0] == "psycopg2"
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "execute":
        receiver = node.func.value
        if isinstance(receiver, ast.Call):
            receiver = receiver.func
        if isinstance(receiver, (ast.Name, ast.Attribute)):
            name = receiver.id if isinstance(receiver, ast.Name) else receiver.attr
            return name in {"cur", "cursor"} or name.endswith("_cursor")
    return False


def check_file(path, source, baseline):
    errors = []
    if path.startswith(SIZED):
        lines = source.count(b"\n") + int(bool(source) and not source.endswith(b"\n"))
        limit = baseline["line_limits"].get(path, 1200)
        if lines > limit:
            errors.append(f"{path}: {lines} LOC exceeds {limit}")

    new_router = path.startswith(ROUTERS) and path not in baseline["existing_routers"]
    # Avoid constructing ASTs for thousands of unrelated modules.
    if not new_router and b"UTC" not in source:
        return errors
    try:
        tree = ast.parse(source, filename=path)
    except (SyntaxError, ValueError) as exc:
        return errors + [f"{path}: cannot parse: {exc}"]

    allowed = baseline["datetime_utc"].get(path, 0)
    for node in ast.walk(tree):
        if new_router and router_violation(node):
            errors.append(f"{path}:{node.lineno}: direct router SQL or psycopg2 import")
        if isinstance(node, ast.ImportFrom) and node.module == "datetime" and not node.level:
            for alias in node.names:
                if alias.name == "UTC":
                    allowed -= 1
                    if allowed < 0:
                        errors.append(f"{path}:{node.lineno}: use timezone.utc for Python 3.10")
    return errors


def check(root, baseline):
    errors = []
    for path in python_files(root, baseline["commit"]):
        if not production(path):
            continue
        try:
            source = (root / path).read_bytes()
        except FileNotFoundError:
            # git ls-files also returns unstaged deletions.
            continue
        errors.extend(check_file(path, source, baseline))
    return errors


def main():
    baseline = json.loads((ROOT / BASELINE).read_text(encoding="utf-8"))
    errors = check(ROOT, baseline)
    for error in errors:
        print(error, file=sys.stderr)
    if not errors:
        print("Architecture ratchet passed")
    return int(bool(errors))


if __name__ == "__main__":
    sys.exit(main())
