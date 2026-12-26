"""Build a tracked-file retirement inventory without network or model calls."""
from __future__ import annotations

import argparse
import ast
import json
import os
import re
import sqlite3
import subprocess
import tempfile
import warnings
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

import yaml

STATE = Path(os.getenv("AISTOCK_CODE_INTELLIGENCE_STATE_ROOT", "F:/Dev/AIstock_code_intelligence_state"))
UNASSIGNED = "MOD_UNASSIGNED"
CANDIDATES = {"RETIRE_CANDIDATE", "FREEZE"}
LIFE = CANDIDATES | {"CORE", "KEEP", "RETIRED"}
SAFETY = {"CORE_ACTIVE", "MAINTAINED", "SAFE_TO_RETIRE", "DECOUPLE_FIRST", "RETIRED"}
ROLES = set("ADVISORY LOCALSIM DATA_PREP QE_NODE HMM TIMING PIPELINE FRONTEND".split())
CODE = (".py", ".ts", ".tsx", ".js", ".jsx")
SOURCES = CODE + (".yml", ".yaml", ".json")
REPO_PATH = re.compile(r"""(?<![\w./-])(?:\./)?([\w.-]+(?:/[\w.-]+)+)(?![\w./-])""")


def registry(path):
    data = yaml.safe_load(path.read_bytes())
    if data["schema_version"] != "aistock_module_registry_v1":
        raise ValueError("unknown registry version")
    domains = data["domains"]
    ids = {d["domain_id"] for d in domains}
    if len(ids) != len(domains) or any(not d["name_zh"] or not isinstance(d["order"], int) for d in domains):
        raise ValueError("invalid domains")
    modules = {}
    for m in data["modules"]:
        key = m["module_id"]
        paths = m["path_globs"]
        if (not key or key in modules or m["domain_id"] not in ids
                or m["lifecycle"] not in LIFE or m["owner_role"] not in ROLES
                or not m["name_zh"] or not m["summary_zh"]
                or not isinstance(paths, list) or any(not isinstance(p, str) or not p for p in paths)
                or (not paths and key != UNASSIGNED)
                or (m["lifecycle"] in CANDIDATES and not m["retirement_notes"])):
            raise ValueError(f"invalid module {key}")
        modules[key] = dict(m, file_count=0, loc=0, commits_90d=0, last_commit_at=None,
                            entry_bindings=dict(api_routes=[], ui_pages=[], nightly_jobs=[]),
                            blocking_callers=[], top_files=[])
    if UNASSIGNED not in modules or modules[UNASSIGNED]["path_globs"]:
        raise ValueError("missing explicit catch-all")
    return domains, modules


def git(root, *args):
    return subprocess.check_output(["git", *args], cwd=root).decode("utf8", "surrogateescape")


def history(root, owners, modules, days):
    # Visit each commit once and count each touched module once per commit.
    cutoff = datetime.now(timezone.utc).timestamp() - days * 86400
    log = git(root, "log", "--format=commit:%ct", "--no-renames", "--name-only", "-z")
    seen = set()
    for token in log.split("\0"):
        if token.startswith("commit:") and token[7:].isdigit():
            stamp = int(token[7:])
            seen.clear()
            continue
        key = owners.get(token.lstrip("\n"))
        if key and key not in seen:
            seen.add(key)
            m = modules[key]
            date = datetime.fromtimestamp(stamp, timezone.utc).isoformat()
            m["last_commit_at"] = max(m["last_commit_at"] or "", date)
            m["commits_90d"] += int(stamp >= cutoff)


def imports(path, source):
    parts = path.split("/")[:-1]
    if path.endswith(".py"):
        try:
            with warnings.catch_warnings():
                # Parsing tracked third-party and legacy literals can warn on escapes.
                warnings.filterwarnings("ignore", message=r".*invalid escape sequence", category=SyntaxWarning)
                tree = ast.parse(source, filename=path)
        except (SyntaxError, ValueError):
            return
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    yield alias.name.replace(".", "/")
            elif isinstance(node, ast.ImportFrom):
                prefix = parts[:len(parts) + 1 - node.level] if node.level else []
                base = prefix + (node.module.split(".") if node.module else [])
                yield "/".join(base)
                for alias in node.names:
                    yield "/".join(base + [alias.name])
    else:
        for match in re.finditer(r"""(?:\bfrom\s*|\b(?:import|require)\s*\(?\s*)['"]([^'"]+)['"]""", source):
            import posixpath
            ref = match[1]
            if ref.startswith("."):
                yield posixpath.normpath(posixpath.join(*parts, ref)) if parts else posixpath.normpath(ref)
            elif ref.startswith("@/"):
                yield "frontend/src/" + ref[2:]
            else:
                yield ref


def graph(db, meta, sha, add):
    manifest = db.with_name(".aistock-state.json")
    wal = db.with_name(db.name + "-wal")
    uri = db.as_uri() + "?mode=ro"
    if not wal.exists() or not wal.stat().st_size:
        uri += "&immutable=1"
    with closing(sqlite3.connect(uri, uri=True)) as conn:
        nodes = dict(conn.execute("SELECT id, file_path FROM nodes"))
        if not nodes:
            raise ValueError("empty graph")
        for source, target in conn.execute("SELECT source, target FROM edges"):
            if source in nodes and target in nodes:
                add(nodes[source].replace("\\", "/"), nodes[target].replace("\\", "/"))
    if manifest.exists():
        state = json.loads(manifest.read_bytes())
        if not isinstance(state, dict):
            raise ValueError("invalid CodeGraph manifest")
        meta.update(git_commit=state.get("git_commit"), published_at=state.get("published_at"))
    meta["freshness"] = "fresh" if meta["git_commit"] == sha else "stale"


def build(root, registry_path, db, force_ast=False, days=90):
    domains, modules = registry(registry_path)
    sha = git(root, "rev-parse", "HEAD").strip()
    rules = [(re.compile(re.escape(g).replace(r"\*\*", ".*").replace(r"\*", "[^/]*")), key)
             for key, m in modules.items() for g in m["path_globs"]]
    files = sorted(filter(None, git(root, "ls-files", "-z").split("\0")))
    owners = {p: next((key for pattern, key in rules if pattern.fullmatch(p)), UNASSIGNED) for p in files}
    history(root, owners, modules, days)
    pairs = defaultdict(Counter)

    def add(a, b, prefix="", *, supplement=False):
        x, y = owners.get(a), owners.get(b)
        if x and y and x != y:
            ref = f"{prefix}{a} -> {b}"
            if not supplement or ref not in pairs[x, y]:
                pairs[x, y][ref] += 1

    meta = dict(db_path=db.as_posix(), git_commit=None, published_at=None, freshness="fallback")
    if not force_ast and db.is_file():
        try:
            graph(db, meta, sha, add)
        except (sqlite3.Error, ValueError, OSError) as error:
            print(f"CodeGraph unavailable: {error}")
            pairs.clear()
    meta["ast_supplement_applied"] = meta["freshness"] == "stale"
    scan_imports = meta["freshness"] != "fresh"
    lookup = {}
    for p in files:
        if p.endswith(CODE):
            stem = p.rsplit(".", 1)[0]
            lookup[stem.removesuffix("/__init__").removesuffix("/index")] = p
            lookup[stem] = lookup[p] = p

    for p, key in owners.items():
        m = modules[key]
        path = root / p
        data = path.read_bytes() if not path.is_symlink() and path.is_file() else b""
        loc = sum(bool(line.strip()) for line in data.splitlines()) if b"\0" not in data else 0
        m["file_count"] += 1
        m["loc"] += loc
        m["top_files"].append(dict(path=p, loc=loc))
        bindings = m["entry_bindings"]
        if (p.startswith("backend/routers/") and p.endswith(".py") and not p.endswith("/__init__.py")) or p == "backend/main.py":
            bindings["api_routes"].append(p)
        if re.fullmatch(r"frontend/src/app/(?:.*/)?page\.[jt]sx?", p):
            bindings["ui_pages"].append(p)
        workflow = p in {".github/workflows/nightly.yml", ".github/workflows/code-intelligence-refresh.yml"}
        scan_paths = (p.endswith(SOURCES) and path != registry_path
                      and not {"tests", "test", "__tests__", "docs"}.intersection(p.split("/")[:-1])
                      and not re.search(r"(?:^|/)test_|_test\.py$|\.(?:test|spec)\.[jt]sx?$", p))
        if not workflow and not scan_paths and not (scan_imports and p.endswith(CODE)):
            continue
        source = data.decode("utf-8-sig", "replace")
        if scan_paths:
            for target in sorted(set(REPO_PATH.findall(source))):
                if target in owners and owners[target] != UNASSIGNED:
                    add(p, target, "path_ref: ")
        if workflow:
            for target in sorted(set(re.findall(r"[\w./-]+\.py\b", source))):
                target = target.removeprefix("./")
                if target in owners:
                    modules[owners[target]]["entry_bindings"]["nightly_jobs"].append(f"{p} -> {target}")
                    add(p, target)
        if scan_imports and p.endswith(CODE):
            for ref in set(imports(p, source)):
                target = lookup.get(ref) or lookup.get("backend/" + ref) or lookup.get("scripts/" + ref)
                if target:
                    add(p, target, supplement=True)

    active = {k for k, m in modules.items() if m["lifecycle"] == "CORE" or any(m["entry_bindings"].values())}
    outgoing = defaultdict(set)
    for a, b in pairs:
        outgoing[a].add(b)
    pending = list(active)
    while pending:
        for target in outgoing[pending.pop()] - active:
            active.add(target)
            pending.append(target)
    edges = []
    incoming = Counter()
    for (a, b), counts in sorted(pairs.items()):
        count = sum(counts.values())
        refs = sorted(counts)[:5]
        edges.append(dict(source_module=a, target_module=b, edge_count=count, is_from_core=a in active, sample_refs=refs))
        incoming[b] += int(a in active)
        if a in active or modules[a]["lifecycle"] == "KEEP":
            modules[b]["blocking_callers"].append(dict(caller_module=a, edge_count=count, sample_refs=refs))
    rows = list(modules.values())
    for key, m in modules.items():
        m["top_files"] = sorted(m["top_files"], key=lambda f: -f["loc"])[:10]
        m.update(in_degree_from_core=incoming[key], out_degree=len(outgoing[key]))
        life = m["lifecycle"]
        if life == "RETIRED":
            safety = "RETIRED"
        elif life == "CORE" or any(m["entry_bindings"].values()):
            safety = "CORE_ACTIVE"
        elif life in CANDIDATES:
            safety = "DECOUPLE_FIRST" if incoming[key] or m["blocking_callers"] else "SAFE_TO_RETIRE"
        else:
            safety = "MAINTAINED"
        m["retirement_safety"] = safety
    summary = dict(total_modules=len(rows), total_files=len(files), total_loc=sum(m["loc"] for m in rows),
                   by_lifecycle={k: sum(m["lifecycle"] == k for m in rows) for k in sorted(LIFE)},
                   by_safety={k: sum(m["retirement_safety"] == k for m in rows) for k in sorted(SAFETY)},
                   safe_to_retire_loc=sum(m["loc"] for m in rows if m["retirement_safety"] == "SAFE_TO_RETIRE"),
                   unassigned_files=modules[UNASSIGNED]["file_count"])
    return dict(schema_version="aistock_arch_retirement_map_v1", generated_at=datetime.now(timezone.utc).isoformat(),
                repo_root=root.as_posix(), git_sha=sha,
                dependency_source="ast_fallback" if meta["freshness"] == "fallback" else "codegraph",
                codegraph_meta=meta, summary=summary, domains=domains, modules=rows, edges=edges)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--days", type=int, default=90)
    parser.add_argument("--registry", type=Path)
    parser.add_argument("--codegraph-db", type=Path, default=STATE / ".codegraph/codegraph.db")
    parser.add_argument("--output", type=Path, default=STATE / "architecture_retirement_map.json")
    parser.add_argument("--fallback-ast", dest="force_ast", action="store_true")
    args = parser.parse_args()
    root = args.repo_root.resolve()
    result = build(root, args.registry or root / "docs/architecture/module_registry.yaml",
                   args.codegraph_db.resolve(), args.force_ast, args.days)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", encoding="utf8", dir=args.output.parent, delete=False) as tmp:
        json.dump(result, tmp, ensure_ascii=False, indent=2)
    os.replace(tmp.name, args.output)
    print(result["dependency_source"], result["codegraph_meta"], result["summary"])


if __name__ == "__main__":
    main()
