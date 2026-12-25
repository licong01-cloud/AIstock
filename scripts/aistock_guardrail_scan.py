from __future__ import annotations

import argparse
import ast
import fnmatch
import hashlib
import json
import re
import subprocess
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import yaml


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


DEFAULT_CATALOG = Path("docs/standards/aistock_development_standard_v1.5_20260523.yaml")
SEVERITY_RANK = {"P3": 1, "P2": 2, "P1": 3, "P0": 4, "NONE": 99}
LEGACY_HIGH_SUFFIX_GLOBS = (
    "**/*.py",
    "**/*.ts",
    "**/*.tsx",
    "**/*.js",
    "**/*.jsx",
    "**/*.yaml",
    "**/*.yml",
    "**/*.json",
    "**/*.sql",
    "**/*.ps1",
    "**/*.sh",
)
LEGACY_HIGH_PARITY_EXCLUDES = (
    "backend/tests/**",
    "backend/**/tests/**",
    "tests/**",
    "docs/**",
    ".codex/**",
    "scripts/aistock_guardrail_scan.py",
)


@dataclass(frozen=True)
class CompiledRule:
    rule_id: str
    title: str
    severity: str
    category: str
    effect: str
    checker_type: str
    patterns: tuple[Any, ...]
    checker_options: dict[str, Any]
    include_globs: tuple[str, ...]
    exclude_globs: tuple[str, ...]
    remediation: str
    baseline_policy: str


@dataclass(frozen=True)
class Finding:
    rule_id: str
    title: str
    severity: str
    category: str
    file: str
    line: int
    message: str
    remediation: str
    baseline_policy: str
    fingerprint: str
    effect: str = "block"
    baseline_status: str = "unclassified"
    content_fingerprint: str = ""
    end_line: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_id": self.rule_id,
            "title": self.title,
            "severity": self.severity,
            "category": self.category,
            "effect": self.effect,
            "file": self.file,
            "line": self.line,
            "end_line": self.end_line if self.end_line >= self.line else self.line,
            "message": self.message,
            "remediation": self.remediation,
            "baseline_policy": self.baseline_policy,
            "fingerprint": self.fingerprint,
            "content_fingerprint": self.content_fingerprint,
            "baseline_status": self.baseline_status,
        }


@dataclass(frozen=True)
class BaselineIndex:
    exact_counts: dict[str, int]
    content_counts: dict[str, int]
    exact_to_content: dict[str, tuple[str, ...]]
    legacy_exact_counts: dict[str, int]


def load_catalog(path: Path) -> dict[str, Any]:
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"Guardrail catalog must be a mapping: {path}")
    if data.get("schema_version") != "aistock_development_guardrails_v1":
        raise ValueError(f"Unsupported guardrail catalog schema: {data.get('schema_version')}")
    return data


def _as_tuple(value: Any) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, str):
        return (value,)
    return tuple(str(item) for item in value)


def compile_rules(catalog: dict[str, Any]) -> list[CompiledRule]:
    import re

    compiled: list[CompiledRule] = []
    for raw_rule in catalog.get("rules", []):
        if not raw_rule.get("enabled", True):
            continue
        checker = raw_rule.get("checker") or {}
        checker_type = str(checker.get("type") or "")
        if checker_type not in {"regex", "path_regex", "regex_and_python_loop_contains"}:
            continue
        effect = str(raw_rule.get("effect") or "block").strip().lower()
        if effect not in {"block", "warn", "advisory"}:
            raise ValueError(f"Unsupported effect for {raw_rule.get('rule_id')}: {effect}")
        checker_options: dict[str, Any] = {}
        rule_id = str(raw_rule["rule_id"])
        regex_flags = re.MULTILINE | (
            re.IGNORECASE if rule_id in {"ARCH-WSL-001", "CONFIG-HARDCODE-001"} else 0
        )
        # Preserve legacy verify-aistock-feature HIGH blocking coverage across non-test code/config suffixes.
        if rule_id == "ARCH-WSL-001":
            checker_options["parity_patterns"] = (
                re.compile(r"(?i)\\{2}w[s]l(?:\$|\.localhost)", re.MULTILINE),
            )
            checker_options["parity_include_globs"] = LEGACY_HIGH_SUFFIX_GLOBS
            checker_options["parity_exclude_globs"] = LEGACY_HIGH_PARITY_EXCLUDES
        elif rule_id == "CONFIG-HARDCODE-001":
            checker_options["parity_patterns"] = (
                re.compile(
                    r"(?i)(p[a]ssword|p[a]sswd|s[e]cret|a[p]i[_-]?key|t[o]ken)\s*[:=]\s*['\"][^'\"]{8,}",
                    re.MULTILINE,
                ),
            )
            checker_options["parity_include_globs"] = LEGACY_HIGH_SUFFIX_GLOBS
            checker_options["parity_exclude_globs"] = LEGACY_HIGH_PARITY_EXCLUDES
        elif rule_id in {"ERR-FALLBACK-001", "DEBUG-FAILFAST-001"}:
            checker_options["parity_patterns"] = (
                re.compile(
                    r"ex[c]ept\s+Exception[^\n]*:\s*(?:\n\s*){0,4}re[t]urn\s+(?:\[\]|\{\}|None|True|False|0)(?=\s|;|#|$)",
                    re.MULTILINE,
                ),
            )
            if rule_id == "ERR-FALLBACK-001":
                checker_options["parity_include_globs"] = LEGACY_HIGH_SUFFIX_GLOBS
                checker_options["parity_exclude_globs"] = (
                    *LEGACY_HIGH_PARITY_EXCLUDES,
                    "debug_tools/**",
                    "scripts/**/*debug*.py",
                    "scripts/**/*diagnos*.py",
                )
        elif rule_id == "TRADING-FALLBACK-001":
            checker_options["parity_patterns"] = (
                re.compile(
                    r"(?i)(?:[降]级.{0,100}(?:d[a]ily|[日]频|tw[a]p|def[a]ult|[默]认)|(?:f[a]llback|downgr[a]de).{0,100}(?:d[a]ily|[日]频|tw[a]p|def[a]ult|[默]认))",
                    re.MULTILINE,
                ),
            )
            checker_options["parity_include_globs"] = LEGACY_HIGH_SUFFIX_GLOBS
            checker_options["parity_exclude_globs"] = LEGACY_HIGH_PARITY_EXCLUDES
        if checker_type == "regex_and_python_loop_contains":
            checker_options["loop_patterns"] = tuple(
                re.compile(pattern, re.MULTILINE) for pattern in _as_tuple(checker.get("loop_patterns"))
            )
            checker_options["max_following_lines"] = int(checker.get("max_following_lines") or 8)
        applies_to = raw_rule.get("applies_to") or {}
        compiled.append(
            CompiledRule(
                rule_id=rule_id,
                title=str(raw_rule.get("title") or raw_rule["rule_id"]),
                severity=str(raw_rule.get("severity") or "P3"),
                category=str(raw_rule.get("category") or "general"),
                effect=effect,
                checker_type=checker_type,
                patterns=tuple(re.compile(pattern, regex_flags) for pattern in _as_tuple(checker.get("patterns"))),
                checker_options=checker_options,
                include_globs=_as_tuple(applies_to.get("include_globs") or ["**/*"]),
                exclude_globs=_as_tuple(applies_to.get("exclude_globs")),
                remediation=str(raw_rule.get("remediation") or "Review and fix according to AIstock development standards."),
                baseline_policy=str(raw_rule.get("baseline_policy") or "block_new_only"),
            )
        )
    return compiled


def _path_key(path: Path, root: Path) -> str:
    try:
        return path.resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        return path.as_posix()


def _matches(path_key: str, patterns: Iterable[str]) -> bool:
    for pattern in patterns:
        if fnmatch.fnmatchcase(path_key, pattern):
            return True
        # Treat ** as zero-or-more path segments for repository glob ergonomics.
        if "/**/" in pattern and fnmatch.fnmatchcase(path_key, pattern.replace("/**/", "/")):
            return True
    return False


def _is_text_file(path: Path, suffixes: set[str]) -> bool:
    return path.is_file() and path.suffix.lower() in suffixes


def _skip_path(path: Path, skip_parts: set[str]) -> bool:
    normalized = path.as_posix()
    parts = set(path.parts)
    return any(part in parts or part in normalized for part in skip_parts)


def _indent_width(line: str) -> int:
    return len(line) - len(line.lstrip(" \t"))


def _git_output(args: list[str], root: Path) -> str:
    return subprocess.check_output(
        args,
        cwd=root,
        text=True,
        encoding="utf-8",
        errors="replace",
        stderr=subprocess.DEVNULL,
    )


def _git_output_bytes(args: list[str], root: Path) -> bytes:
    return subprocess.check_output(
        args,
        cwd=root,
        stderr=subprocess.DEVNULL,
    )


def _unquote_git_path(raw: str) -> str:
    if len(raw) >= 2 and raw[0] == '"' and raw[-1] == '"':
        inner = raw[1:-1]
        buf = bytearray()
        i = 0
        escapes = {"a": 7, "b": 8, "t": 9, "n": 10, "v": 11, "f": 12, "r": 13, '"': 34, "\\": 92}
        while i < len(inner):
            ch = inner[i]
            if ch == "\\" and i + 1 < len(inner):
                nxt = inner[i + 1]
                if nxt in escapes:
                    buf.append(escapes[nxt])
                    i += 2
                    continue
                if i + 3 < len(inner) and all(c in "01234567" for c in inner[i + 1 : i + 4]):
                    buf.append(int(inner[i + 1 : i + 4], 8))
                    i += 4
                    continue
            buf.extend(ch.encode("utf-8"))
            i += 1
        return buf.decode("utf-8", errors="replace")
    return raw


def git_tracked_files(root: Path, roots: Iterable[str]) -> list[Path]:
    output = _git_output(["git", "ls-files", *roots], root)
    return [root / line.strip() for line in output.splitlines() if line.strip()]


def git_changed_files(root: Path) -> list[Path]:
    changed = _git_output(["git", "diff", "--name-only", "HEAD"], root)
    untracked = _git_output(["git", "ls-files", "--others", "--exclude-standard"], root)
    names = [_unquote_git_path(line.strip()) for line in (changed + "\n" + untracked).splitlines() if line.strip()]
    return [root / name for name in dict.fromkeys(names)]


def git_staged_files(root: Path) -> list[Path]:
    output = _git_output(["git", "diff", "--cached", "--name-only", "--diff-filter=ACMRT"], root)
    return [root / _unquote_git_path(line.strip()) for line in output.splitlines() if line.strip()]


def iter_files(paths: Iterable[Path], root: Path, suffixes: set[str], skip_parts: set[str]) -> list[Path]:
    files: list[Path] = []
    for path in paths:
        if not path.exists() or _skip_path(path, skip_parts):
            continue
        if _is_text_file(path, suffixes):
            files.append(path)
            continue
        if path.is_dir():
            for child in path.rglob("*"):
                if not _skip_path(child, skip_parts) and _is_text_file(child, suffixes):
                    files.append(child)
    return sorted(set(files), key=lambda item: _path_key(item, root))


def _normalize_source_snippet(snippet: str) -> str:
    return " ".join(snippet.split())


def _content_fingerprint(rule_id: str, path_key: str, snippet: str) -> str:
    normalized = _normalize_source_snippet(snippet)
    return hashlib.sha256(f"{rule_id}:{path_key}:{normalized}".encode("utf-8")).hexdigest()[:16]


def _rule_finding(
    rule: CompiledRule,
    path_key: str,
    line: int,
    *,
    snippet: str = "",
    end_line: int | None = None,
) -> Finding:
    resolved_end = end_line if end_line is not None and end_line >= line else line
    return Finding(
        rule_id=rule.rule_id, title=rule.title, severity=rule.severity, category=rule.category,
        effect=rule.effect, file=path_key, line=line, message=rule.title, remediation=rule.remediation,
        baseline_policy=rule.baseline_policy,
        fingerprint=hashlib.sha256(f"{rule.rule_id}:{path_key}:{line}".encode("utf-8")).hexdigest()[:16],
        content_fingerprint=_content_fingerprint(rule.rule_id, path_key, snippet),
        end_line=resolved_end,
    )


def _scope_nodes(node: ast.AST) -> Iterable[ast.AST]:
    """Keep resource evidence in one lexical scope, excluding obviously dead statements."""
    yield node
    for field, value in ast.iter_fields(node):
        if isinstance(node, ast.If) and isinstance(node.test, ast.Constant):
            if field == ("body" if not node.test.value else "orelse"):
                continue
        for child in value if isinstance(value, list) else [value]:
            if not isinstance(child, ast.AST) or isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
                continue
            yield from _scope_nodes(child)
            if isinstance(child, (ast.Return, ast.Raise, ast.Break, ast.Continue)):
                break


def _explicit_timeout(call: ast.Call) -> bool:
    return any(k.arg == "timeout" and not (isinstance(k.value, ast.Constant) and k.value.value is None) for k in call.keywords)


def _bounded_process(call: ast.Call, nodes: list[ast.AST], parents: dict[ast.AST, ast.AST], helpers: dict[str, ast.FunctionDef]) -> bool:
    assignment = parents.get(call)
    target = assignment.targets[0] if isinstance(assignment, ast.Assign) and len(assignment.targets) == 1 else getattr(assignment, "target", None)
    if not isinstance(target, ast.Name):
        return False
    name = target.id
    if any(isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store) and n.id == name and n.lineno > call.lineno for n in nodes):
        return False  # Do not borrow another process's deadline or cleanup after rebinding.
    waits = [n for n in nodes if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
             and isinstance(n.func.value, ast.Name) and n.func.value.id == name and n.func.attr in {"wait", "communicate"}]
    if not waits or any(not _explicit_timeout(n) for n in waits):
        return False
    for wait in waits:
        parent = parents.get(wait)
        while parent is not None and not isinstance(parent, (ast.If, ast.For, ast.While, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
            if isinstance(parent, ast.Try):
                for handler in parent.handlers:
                    caught = ast.unparse(handler.type) if handler.type else ""
                    if not ("TimeoutExpired" in caught or caught in {"Exception", "BaseException"}):
                        continue
                    handler_calls = [n for n in _scope_nodes(handler) if isinstance(n, ast.Call)]
                    cleanup_lines: list[int] = []
                    for cleanup in handler_calls:
                        if isinstance(cleanup.func, ast.Attribute) and isinstance(cleanup.func.value, ast.Name):
                            if cleanup.func.value.id == name and cleanup.func.attr in {"kill", "terminate"}:
                                cleanup_lines.append(cleanup.lineno)
                        elif isinstance(cleanup.func, ast.Name) and cleanup.func.id in helpers:
                            helper = helpers[cleanup.func.id]
                            if (not cleanup.args or not isinstance(cleanup.args[0], ast.Name) or cleanup.args[0].id != name
                                    or not helper.args.args or any((isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store) and n.id == cleanup.func.id)
                                                                 or (isinstance(n, ast.arg) and n.arg == cleanup.func.id) for n in nodes)):
                                continue
                            param = helper.args.args[0].arg
                            if any(isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
                                   and isinstance(n.func.value, ast.Name) and n.func.value.id == param
                                   and n.func.attr in {"kill", "terminate"} for n in _scope_nodes(helper)):
                                cleanup_lines.append(cleanup.lineno)
                    if any(n in waits and n.lineno > killed for n in handler_calls for killed in cleanup_lines):
                        return True
            parent = parents.get(parent)
    return False


def _resource_timeout_lines(text: str) -> set[int] | None:
    """Recognize explicit local contracts; unprovable source keeps advisory warnings."""
    try:
        tree = ast.parse(text.lstrip("\ufeff"))
    except (SyntaxError, ValueError):
        return None  # Preserve the original regex candidate path on invalid Python.
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    modules = {"requests": "requests", "subprocess": "subprocess"}
    functions: dict[str, tuple[str, str]] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update({a.asname or a.name: a.name for a in node.names if a.name in modules.values()})
        elif isinstance(node, ast.ImportFrom) and node.module in {"requests", "subprocess"}:
            functions.update({a.asname or a.name: (node.module, a.name) for a in node.names})
    helpers = {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef)}
    scopes = [tree, *(n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)))]
    lines: set[int] = set()
    for scope in scopes:
        nodes = list(_scope_nodes(scope))
        for call in (n for n in nodes if isinstance(n, ast.Call)):
            target = (modules.get(call.func.value.id), call.func.attr) if isinstance(call.func, ast.Attribute) and isinstance(call.func.value, ast.Name) else functions.get(getattr(call.func, "id", ""))
            if target and target[0] == "requests" and target[1] in {"get", "post", "put", "delete", "patch"}:
                if not _explicit_timeout(call):
                    lines.add(call.lineno)
            elif target == ("subprocess", "Popen") and not _bounded_process(call, nodes, parents, helpers):
                lines.add(call.lineno)
    return lines


def _scan_text_with_rules(
    path_key: str,
    suffix: str,
    text: str,
    rules: Iterable[CompiledRule],
) -> list[Finding]:
    findings: list[Finding] = []
    lines = text.splitlines()
    for rule in rules:
        in_primary = _matches(path_key, rule.include_globs) and not _matches(path_key, rule.exclude_globs)
        parity_patterns = rule.checker_options.get("parity_patterns") or ()
        parity_includes = rule.checker_options.get("parity_include_globs") or ()
        parity_excludes = rule.checker_options.get("parity_exclude_globs") or ()
        in_parity = bool(parity_patterns) and (
            in_primary
            or (bool(parity_includes) and _matches(path_key, parity_includes) and not _matches(path_key, parity_excludes))
        )
        if not in_primary and not in_parity:
            continue
        if rule.checker_type == "path_regex":
            if in_primary:
                for pattern in rule.patterns:
                    if pattern.search(path_key):
                        findings.append(_rule_finding(rule, path_key, 1, snippet="", end_line=1))
            continue
        if in_primary and rule.rule_id == "RESOURCE-TIMEOUT-001" and rule.checker_type == "regex" and suffix == ".py":
            resource_lines = _resource_timeout_lines(text)
            if resource_lines is not None:
                findings.extend(
                    _rule_finding(
                        rule,
                        path_key,
                        line,
                        snippet=lines[line - 1] if 1 <= line <= len(lines) else "",
                        end_line=line,
                    )
                    for line in sorted(resource_lines)
                )
                continue
        if rule.checker_type in {"regex", "regex_and_python_loop_contains"}:
            matched_lines: set[int] = set()
            if in_primary:
                for pattern in rule.patterns:
                    for match in pattern.finditer(text):
                        line = text.count("\n", 0, match.start()) + 1
                        trimmed = match.group(0).rstrip("\r\n")
                        end_line = line + trimmed.count("\n")
                        snippet = "\n".join(lines[line - 1 : end_line]) if 1 <= line <= len(lines) else trimmed
                        matched_lines.add(line)
                        findings.append(_rule_finding(rule, path_key, line, snippet=snippet, end_line=end_line))
            if in_parity:
                for parity_pattern in parity_patterns:
                    for match in parity_pattern.finditer(text):
                        line = text.count("\n", 0, match.start()) + 1
                        if line in matched_lines:
                            continue
                        trimmed = match.group(0).rstrip("\r\n")
                        end_line = line + trimmed.count("\n")
                        snippet = "\n".join(lines[line - 1 : end_line]) if 1 <= line <= len(lines) else trimmed
                        matched_lines.add(line)
                        findings.append(_rule_finding(rule, path_key, line, snippet=snippet, end_line=end_line))
        if in_primary and rule.checker_type == "regex_and_python_loop_contains":
            max_following_lines = int(rule.checker_options.get("max_following_lines") or 8)
            loop_patterns = rule.checker_options.get("loop_patterns") or ()
            for index, line_text in enumerate(lines):
                stripped = line_text.lstrip(" \t")
                if not stripped.startswith("for "):
                    continue
                loop_indent = _indent_width(line_text)
                end = min(len(lines), index + max_following_lines + 2)
                for inner_index in range(index + 1, end):
                    inner_line = lines[inner_index]
                    if not inner_line.strip():
                        continue
                    if _indent_width(inner_line) <= loop_indent:
                        break
                    if any(pattern.search(inner_line) for pattern in loop_patterns):
                        line = inner_index + 1
                        findings.append(_rule_finding(rule, path_key, line, snippet=inner_line, end_line=line))
                        break
    return findings


def scan_files(files: Iterable[Path], rules: Iterable[CompiledRule], root: Path) -> list[Finding]:
    compiled_rules = list(rules)
    findings: list[Finding] = []
    for file_path in files:
        path_key = _path_key(file_path, root)
        needs_text = False
        for rule in compiled_rules:
            in_primary = _matches(path_key, rule.include_globs) and not _matches(path_key, rule.exclude_globs)
            parity_patterns = rule.checker_options.get("parity_patterns") or ()
            parity_includes = rule.checker_options.get("parity_include_globs") or ()
            parity_excludes = rule.checker_options.get("parity_exclude_globs") or ()
            in_parity = bool(parity_patterns) and (
                in_primary
                or (bool(parity_includes) and _matches(path_key, parity_includes) and not _matches(path_key, parity_excludes))
            )
            if not in_primary and not in_parity:
                continue
            if rule.checker_type == "path_regex":
                if in_primary:
                    for pattern in rule.patterns:
                        if pattern.search(path_key):
                            findings.append(_rule_finding(rule, path_key, 1, snippet="", end_line=1))
                continue
            needs_text = True
        if needs_text:
            text = file_path.read_text(encoding="utf-8", errors="ignore")
            text_rules = [rule for rule in compiled_rules if rule.checker_type != "path_regex"]
            findings.extend(_scan_text_with_rules(path_key, file_path.suffix.lower(), text, text_rules))
    return findings


def _scan_ci_workflow_text_findings(path_key: str, text: str) -> list[Finding]:
    from scripts.ci_workflow_policy_scan import scan_workflow_text

    if not path_key.startswith(".github/workflows/"):
        return []
    findings: list[Finding] = []
    for item in scan_workflow_text(text, path_key):
        database_violation = any(
            token in item["reason"]
            for token in ("database", "postgres", "timescale", "services", "container")
        )
        rule_id = "CI-DATABASE-SAFETY-001" if database_violation else "CI-ENVIRONMENT-PARITY-001"
        title = (
            "CI workflow must not create an independent database service"
            if database_violation
            else "CI workflow must use prebuilt Windows tooling without installation"
        )
        remediation = (
            "Route database validation to the existing DEV database; do not declare services or start a database container."
            if database_violation
            else "Use the prebuilt Windows AIstock-CI runner and remove setup or dependency installation commands."
        )
        fingerprint = hashlib.sha256(
            f"{rule_id}:{path_key}:{item['line']}".encode("utf-8")
        ).hexdigest()[:16]
        findings.append(
            Finding(
                rule_id=rule_id,
                title=title,
                severity="P0",
                category="ci_workflow",
                file=path_key,
                line=int(item["line"]),
                message=item["reason"],
                remediation=remediation,
                baseline_policy="block_new_only",
                fingerprint=fingerprint,
                content_fingerprint=_content_fingerprint(rule_id, path_key, item["text"]),
                end_line=int(item["line"]),
            )
        )
    return findings


def scan_ci_workflow_policy(files: Iterable[Path], root: Path) -> list[Finding]:
    """Adapt the stdlib workflow denylist into normal guardrail findings."""
    findings: list[Finding] = []
    for file_path in files:
        path_key = _path_key(file_path, root)
        if not path_key.startswith(".github/workflows/"):
            continue
        findings.extend(_scan_ci_workflow_text_findings(path_key, file_path.read_text(encoding="utf-8", errors="ignore")))
    return findings


def scan_standard_digest_consistency(
    files: Iterable[Path],
    *,
    root: Path,
    catalog: dict[str, Any],
    catalog_path: Path,
) -> list[Finding]:
    """Surface the existing sole-standard digest contract in changed-files scans."""

    standard_rel = str(catalog.get("source_standard") or "").strip()
    catalog_rel = _path_key(catalog_path, root)
    selected = {_path_key(path, root) for path in files}
    if not standard_rel or not ({standard_rel, catalog_rel} & selected):
        return []
    if not bool((catalog.get("rule_sync_policy") or {}).get("source_digest_required")):
        return []
    standard_path = root / standard_rel
    if not standard_path.is_file():
        return []
    normalized = standard_path.read_text(encoding="utf-8").replace("\r\n", "\n").replace("\r", "\n")
    expected = hashlib.sha256(normalized.encode("utf-8")).hexdigest()
    actual = str(catalog.get("source_sha256") or "").strip().lower()
    if actual == expected:
        return []
    catalog_text = catalog_path.read_text(encoding="utf-8")
    line = next(
        (index for index, value in enumerate(catalog_text.splitlines(), start=1) if value.startswith("source_sha256:")),
        1,
    )
    rule_id = "STANDARD-SOURCE-DIGEST"
    return [
        Finding(
            rule_id=rule_id,
            title="Machine catalog must match the sole human-readable standard",
            severity="P1",
            category="development_standard",
            effect="block",
            file=catalog_rel,
            line=line,
            message=f"source_sha256 is stale: actual={actual or 'missing'} expected={expected}",
            remediation=(
                f"After completing Markdown edits, set source_sha256 to {expected}; "
                "do not copy or replace the human-readable authority."
            ),
            baseline_policy="block_new_and_changed_standard",
            fingerprint=hashlib.sha256(f"{rule_id}:{catalog_rel}:{expected}".encode("utf-8")).hexdigest()[:16],
        )
    ]


def _resolve_diff_base(root: Path, diff_base: str) -> str:
    try:
        commit = _git_output(["git", "rev-parse", "--verify", f"{diff_base}^{{commit}}"], root).strip()
    except subprocess.CalledProcessError as exc:
        raise RuntimeError(f"Invalid --diff-base ref: {diff_base}") from exc
    try:
        merge_base = _git_output(["git", "merge-base", commit, "HEAD"], root).strip()
        if merge_base:
            return merge_base
    except subprocess.CalledProcessError:
        pass
    return commit


def _untracked_file_keys(root: Path, paths: Iterable[Path]) -> set[str]:
    keys = [_path_key(path, root) for path in paths]
    if not keys:
        return set()
    raw = _git_output_bytes(["git", "ls-files", "-z", "--others", "--exclude-standard", "--", *keys], root)
    return {
        chunk.decode("utf-8", errors="replace").replace("\\", "/")
        for chunk in raw.split(b"\0")
        if chunk
    }


def _git_added_or_renamed_files(
    root: Path,
    paths: Iterable[Path],
    *,
    staged: bool,
    diff_base: str | None = None,
) -> set[str]:
    keys = [_path_key(path, root) for path in paths]
    if not keys:
        return set()
    args = ["git", "diff", "--name-status", "-z", "--diff-filter=ARC"]
    if staged:
        args.append("--cached")
    elif diff_base:
        args.append(diff_base)
    args.append("--")
    args.extend(keys)
    raw = _git_output_bytes(args, root)
    tokens = [chunk.decode("utf-8", errors="replace").replace("\\", "/") for chunk in raw.split(b"\0") if chunk]
    result: set[str] = set()
    idx = 0
    while idx < len(tokens):
        status = tokens[idx]
        if status.startswith(("R", "C")) and idx + 2 < len(tokens):
            result.add(tokens[idx + 2])
            idx += 3
        elif status.startswith("A") and idx + 1 < len(tokens):
            result.add(tokens[idx + 1])
            idx += 2
        else:
            idx += 2
    return result


def _parse_diff_changed_lines(output: str) -> tuple[dict[str, set[int]], set[str]]:
    changed: dict[str, set[int]] = {}
    new_files: set[str] = set()
    current_file: str | None = None
    pending_new_file = False
    in_header = True
    new_line = 0
    for raw_line in output.splitlines():
        if raw_line.startswith("diff --git "):
            current_file = None
            pending_new_file = False
            in_header = True
            continue
        if in_header and raw_line.startswith("--- "):
            pending_new_file = raw_line == "--- /dev/null"
            continue
        if in_header and raw_line.startswith("+++ "):
            target = _unquote_git_path(raw_line[4:])
            if target == "/dev/null":
                current_file = None
                pending_new_file = False
                continue
            if target.startswith("b/"):
                target = target[2:]
            current_file = target.replace("\\", "/")
            changed.setdefault(current_file, set())
            if pending_new_file:
                new_files.add(current_file)
            pending_new_file = False
            continue
        if raw_line.startswith("@@"):
            match = re.search(r"\+(\d+)(?:,(\d+))?", raw_line)
            if match:
                in_header = False
                start = int(match.group(1))
                span = int(match.group(2)) if match.group(2) is not None else 1
                if span == 0 and current_file is not None:
                    # Pure deletion joins lines around start/start+1 (catches collapsed except blocks).
                    changed.setdefault(current_file, set()).update({max(1, start), start + 1})
                new_line = start + (1 if span == 0 else 0)
            continue
        if current_file is None or in_header:
            continue
        if raw_line.startswith("+"):
            changed.setdefault(current_file, set()).add(new_line)
            new_line += 1
        elif raw_line.startswith("-"):
            continue
        else:
            new_line += 1
    return changed, new_files


def _changed_line_numbers(
    root: Path,
    paths: Iterable[Path],
    *,
    staged: bool,
    diff_base: str | None = None,
) -> dict[str, set[int]]:
    args = ["git", "diff", "--unified=0"]
    if staged:
        args.append("--cached")
    elif diff_base:
        args.append(diff_base)
    args.append("--")
    args.extend(_path_key(path, root) for path in paths)
    changed, _ = _parse_diff_changed_lines(_git_output(args, root))
    return changed


def _diff_scope(
    root: Path,
    paths: Iterable[Path],
    *,
    staged: bool,
    diff_base: str | None = None,
) -> tuple[dict[str, set[int]], set[str]]:
    path_list = list(paths)
    if not path_list:
        return {}, set()
    args = ["git", "-c", "core.quotepath=false", "diff", "--unified=0"]
    if staged:
        args.append("--cached")
    elif diff_base:
        args.append(diff_base)
    args.append("--")
    args.extend(_path_key(path, root) for path in path_list)
    changed, new_files = _parse_diff_changed_lines(_git_output(args, root))
    full_files = set(new_files)
    full_files.update(_git_added_or_renamed_files(root, path_list, staged=staged, diff_base=diff_base))
    if not staged:
        full_files.update(_untracked_file_keys(root, path_list))
    return changed, full_files


def _finding_matches_diff_scope(
    finding: Finding,
    changed_lines_by_file: dict[str, set[int]],
    full_files: set[str],
    *,
    strict_empty: bool,
) -> bool:
    if finding.file in full_files:
        return True
    changed_lines = changed_lines_by_file.get(finding.file)
    if changed_lines is None:
        return False
    if not changed_lines:
        return not strict_empty
    end_line = finding.end_line if finding.end_line >= finding.line else finding.line
    return any(ln in changed_lines for ln in range(finding.line, end_line + 1))


def filter_findings_to_changed_lines(
    findings: list[Finding],
    changed_lines_by_file: dict[str, set[int]],
    *,
    full_files: set[str] | None = None,
    strict_empty: bool = False,
) -> list[Finding]:
    full = full_files or set()
    if not strict_empty and not changed_lines_by_file and not full:
        return findings
    return [
        finding
        for finding in findings
        if _finding_matches_diff_scope(finding, changed_lines_by_file, full, strict_empty=strict_empty)
    ]


def _verified_base_content_counts(
    root: Path,
    compare_ref: str,
    file_keys: Iterable[str],
    rules: Iterable[CompiledRule],
) -> dict[str, int]:
    """Scan base revision content for files with legacy line-only baseline entries."""
    compiled_rules = list(rules)
    counts: dict[str, int] = {}
    for path_key in sorted(set(file_keys)):
        try:
            base_text = _git_output(["git", "show", f"{compare_ref}:{path_key}"], root)
        except subprocess.CalledProcessError:
            continue
        base_findings = _scan_text_with_rules(path_key, Path(path_key).suffix.lower(), base_text, compiled_rules)
        base_findings.extend(_scan_ci_workflow_text_findings(path_key, base_text))
        for item in base_findings:
            if item.content_fingerprint:
                counts[item.content_fingerprint] = counts.get(item.content_fingerprint, 0) + 1
    return counts


def load_baseline_index(path: Path | None) -> BaselineIndex:
    if path is None or not path.exists():
        return BaselineIndex(exact_counts={}, content_counts={}, exact_to_content={}, legacy_exact_counts={})
    payload = json.loads(path.read_text(encoding="utf-8"))
    findings = payload.get("findings") if isinstance(payload, dict) else None
    if not isinstance(findings, list):
        raise ValueError(f"Baseline JSON must contain a findings list: {path}")
    exact_counts: dict[str, int] = {}
    content_counts: dict[str, int] = {}
    exact_to_content_lists: dict[str, list[str]] = {}
    legacy_exact_counts: dict[str, int] = {}
    for finding in findings:
        if not isinstance(finding, dict):
            continue
        fp = str(finding.get("fingerprint") or "")
        cf = str(finding.get("content_fingerprint") or "")
        if fp:
            exact_counts[fp] = exact_counts.get(fp, 0) + 1
            if cf:
                exact_to_content_lists.setdefault(fp, []).append(cf)
            else:
                legacy_exact_counts[fp] = legacy_exact_counts.get(fp, 0) + 1
        if cf:
            content_counts[cf] = content_counts.get(cf, 0) + 1
    return BaselineIndex(
        exact_counts=exact_counts,
        content_counts=content_counts,
        exact_to_content={k: tuple(v) for k, v in exact_to_content_lists.items()},
        legacy_exact_counts=legacy_exact_counts,
    )


def load_baseline_fingerprints(path: Path | None) -> set[str]:
    return set(load_baseline_index(path).exact_counts)


def _with_baseline_status(finding: Finding, status: str) -> Finding:
    return Finding(
        rule_id=finding.rule_id,
        title=finding.title,
        severity=finding.severity,
        category=finding.category,
        effect=finding.effect,
        file=finding.file,
        line=finding.line,
        message=finding.message,
        remediation=finding.remediation,
        baseline_policy=finding.baseline_policy,
        fingerprint=finding.fingerprint,
        baseline_status=status,
        content_fingerprint=finding.content_fingerprint,
        end_line=finding.end_line,
    )


def apply_baseline_status(
    findings: list[Finding],
    baseline_fingerprints: set[str] | frozenset[str] | BaselineIndex,
    *,
    changed_indices: set[int] | None = None,
    verified_legacy_content_counts: dict[str, int] | None = None,
) -> list[Finding]:
    if isinstance(baseline_fingerprints, (set, frozenset)):
        if not baseline_fingerprints:
            return [_with_baseline_status(finding, "new") for finding in findings]
        return [
            _with_baseline_status(
                finding,
                "baseline" if finding.fingerprint in baseline_fingerprints else "new",
            )
            for finding in findings
        ]

    if not baseline_fingerprints.exact_counts and not baseline_fingerprints.content_counts:
        return [_with_baseline_status(finding, "new") for finding in findings]

    rem_exact = dict(baseline_fingerprints.exact_counts)
    rem_content = dict(baseline_fingerprints.content_counts)
    rem_exact_to_content = {k: list(v) for k, v in baseline_fingerprints.exact_to_content.items()}
    rem_legacy_exact = dict(baseline_fingerprints.legacy_exact_counts)
    rem_verified_legacy = (
        dict(verified_legacy_content_counts) if verified_legacy_content_counts is not None else None
    )
    statuses = ["new"] * len(findings)

    def _classify_group(indices: list[int], *, is_changed_group: bool) -> None:
        # Pass 1: exact line fingerprint matches consume baseline budget first.
        for index in indices:
            finding = findings[index]
            fp = finding.fingerprint
            cf = finding.content_fingerprint
            if rem_exact.get(fp, 0) <= 0:
                continue
            known_cfs = rem_exact_to_content.get(fp)
            if known_cfs:
                if cf and cf in known_cfs:
                    known_cfs.remove(cf)
                    rem_exact[fp] -= 1
                    if rem_content.get(cf, 0) > 0:
                        rem_content[cf] -= 1
                    statuses[index] = "baseline"
                    continue
            if rem_legacy_exact.get(fp, 0) <= 0:
                continue
            if is_changed_group and rem_verified_legacy is not None:
                # Never exempt a changed finding via a legacy line-only entry without verified base content.
                if not cf or rem_verified_legacy.get(cf, 0) <= 0:
                    continue
                rem_verified_legacy[cf] -= 1
            elif not is_changed_group and rem_verified_legacy is not None and cf and rem_verified_legacy.get(cf, 0) > 0:
                rem_verified_legacy[cf] -= 1
            rem_legacy_exact[fp] -= 1
            rem_exact[fp] -= 1
            statuses[index] = "baseline"

        # Pass 2: content-anchored multiset match tolerates pure line-number drift.
        for index in indices:
            if statuses[index] == "baseline":
                continue
            cf = findings[index].content_fingerprint
            if cf and rem_content.get(cf, 0) > 0:
                rem_content[cf] -= 1
                statuses[index] = "baseline"
            elif not is_changed_group and rem_verified_legacy is not None and cf and rem_verified_legacy.get(cf, 0) > 0:
                # Reserve verified base content slots for untouched shifted legacy occurrences before changed lines run.
                rem_verified_legacy[cf] -= 1
                statuses[index] = "baseline"

    if changed_indices is not None:
        unchanged_group = [i for i in range(len(findings)) if i not in changed_indices]
        changed_group = [i for i in range(len(findings)) if i in changed_indices]
        _classify_group(unchanged_group, is_changed_group=False)
        _classify_group(changed_group, is_changed_group=True)
    else:
        _classify_group(list(range(len(findings))), is_changed_group=False)

    return [_with_baseline_status(finding, statuses[index]) for index, finding in enumerate(findings)]


def _finding_scope(file_path: str) -> str:
    path_key = file_path.replace("\\", "/").lstrip("/")
    if path_key.startswith("./"):
        path_key = path_key[2:]
    lower_path = path_key.lower()

    if "/catalog/" in lower_path or lower_path.startswith("catalog/"):
        return "config_or_metadata"
    if lower_path.startswith(("backend/tests/", "frontend/tests/", "tests/")):
        return "test_or_validation"
    if lower_path == "noxfile.py" or lower_path.startswith(("scripts/", ".github/workflows/")):
        return "runtime_or_pipeline"
    if lower_path.startswith("frontend/src/"):
        return "frontend_runtime"
    if lower_path.startswith("backend/"):
        return "runtime_or_pipeline"
    if lower_path.startswith("docs/") or lower_path.endswith(".md"):
        return "docs_or_historical"
    if lower_path.startswith(".github/") or lower_path.endswith((".json", ".yaml", ".yml", ".toml")):
        return "config_or_metadata"
    return "other"


def _scope_summary(findings: list[Finding]) -> dict[str, Any]:
    by_scope: dict[str, int] = {}
    by_scope_and_severity: dict[str, dict[str, int]] = {}
    runtime_rules: dict[str, int] = {}
    for finding in findings:
        scope = _finding_scope(finding.file)
        by_scope[scope] = by_scope.get(scope, 0) + 1
        severity_counts = by_scope_and_severity.setdefault(scope, {})
        severity_counts[finding.severity] = severity_counts.get(finding.severity, 0) + 1
        if scope == "runtime_or_pipeline":
            runtime_rules[finding.rule_id] = runtime_rules.get(finding.rule_id, 0) + 1
    return {
        "by_scope": dict(sorted(by_scope.items())),
        "by_scope_and_severity": {
            scope: dict(sorted(counts.items(), key=lambda item: item[0]))
            for scope, counts in sorted(by_scope_and_severity.items())
        },
        "top_runtime_or_pipeline_rules": [
            {"rule_id": rule_id, "count": count}
            for rule_id, count in sorted(runtime_rules.items(), key=lambda item: (-item[1], item[0]))[:10]
        ],
    }


def summarize(findings: list[Finding]) -> dict[str, Any]:
    by_severity: dict[str, int] = {}
    by_effect: dict[str, int] = {}
    by_rule: dict[str, int] = {}
    by_category: dict[str, int] = {}
    by_baseline_status: dict[str, int] = {}
    for finding in findings:
        by_severity[finding.severity] = by_severity.get(finding.severity, 0) + 1
        by_effect[finding.effect] = by_effect.get(finding.effect, 0) + 1
        by_rule[finding.rule_id] = by_rule.get(finding.rule_id, 0) + 1
        by_category[finding.category] = by_category.get(finding.category, 0) + 1
        by_baseline_status[finding.baseline_status] = by_baseline_status.get(finding.baseline_status, 0) + 1
    scope_summary = _scope_summary(findings)
    return {
        "total_findings": len(findings),
        "by_severity": dict(sorted(by_severity.items(), key=lambda item: item[0])),
        "by_effect": dict(sorted(by_effect.items())),
        "by_rule": dict(sorted(by_rule.items())),
        "by_category": dict(sorted(by_category.items())),
        "by_baseline_status": dict(sorted(by_baseline_status.items())),
        "by_scope": scope_summary["by_scope"],
        "by_scope_and_severity": scope_summary["by_scope_and_severity"],
        "top_runtime_or_pipeline_rules": scope_summary["top_runtime_or_pipeline_rules"],
    }


def blocking_findings(findings: list[Finding], fail_on_severity: str, *, fail_new_only: bool) -> list[Finding]:
    if fail_on_severity == "NONE":
        return []
    fail_rank = SEVERITY_RANK[fail_on_severity]
    return [
        finding
        for finding in findings
        if finding.effect == "block"
        and SEVERITY_RANK.get(finding.severity, 0) >= fail_rank
        and (not fail_new_only or finding.baseline_status != "baseline")
    ]


def write_json(
    path: Path,
    findings: list[Finding],
    files_scanned: int,
    mode: str,
    *,
    baseline_json: str | None = None,
    fail_on_severity: str = "NONE",
    fail_new_only: bool = False,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    blocked = blocking_findings(findings, fail_on_severity, fail_new_only=fail_new_only)
    payload = {
        "schema_version": "aistock_guardrail_scan_result_v1",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "mode": mode,
        "files_scanned": files_scanned,
        "baseline": {
            "baseline_json": baseline_json,
            "fail_new_only": fail_new_only,
        },
        "gate": {
            "fail_on_severity": fail_on_severity,
            "blocking_count": len(blocked),
            "status": "failed" if blocked else "passed",
        },
        "summary": summarize(findings),
        "findings": [finding.to_dict() for finding in findings],
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def write_summary_md(path: Path, findings: list[Finding], files_scanned: int, mode: str, max_findings: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    summary = summarize(findings)
    lines = [
        "# AIstock Guardrail Baseline Scan",
        "",
        f"- Generated at: {datetime.now(timezone.utc).isoformat()}",
        f"- Mode: `{mode}`",
        f"- Files scanned: {files_scanned}",
        f"- Total findings: {summary['total_findings']}",
        "",
        "## Summary By Baseline Status",
        "",
        "| Status | Count |",
        "|---|---:|",
    ]
    for status, count in summary["by_baseline_status"].items():
        lines.append(f"| `{status}` | {count} |")
    lines.extend(
        [
            "",
            "## Summary By Effect",
            "",
            "| Effect | Count |",
            "|---|---:|",
        ]
    )
    for effect in ("block", "warn", "advisory"):
        lines.append(f"| `{effect}` | {summary['by_effect'].get(effect, 0)} |")
    lines.extend(
        [
            "",
            "## Summary By Severity",
            "",
            "| Severity | Count |",
            "|---|---:|",
        ]
    )
    for severity in ("P0", "P1", "P2", "P3"):
        lines.append(f"| {severity} | {summary['by_severity'].get(severity, 0)} |")
    lines.extend(
        [
            "",
            "## Summary By Scope",
            "",
            "| Scope | Count | P0 | P1 | P2 | P3 |",
            "|---|---:|---:|---:|---:|---:|",
        ]
    )
    for scope, count in summary["by_scope"].items():
        severity_counts = summary["by_scope_and_severity"].get(scope, {})
        lines.append(
            f"| `{scope}` | {count} | "
            f"{severity_counts.get('P0', 0)} | {severity_counts.get('P1', 0)} | "
            f"{severity_counts.get('P2', 0)} | {severity_counts.get('P3', 0)} |"
        )
    if summary["top_runtime_or_pipeline_rules"]:
        lines.extend(["", "## Top Runtime Or Pipeline Rules", "", "| Rule | Count |", "|---|---:|"])
        for item in summary["top_runtime_or_pipeline_rules"]:
            lines.append(f"| `{item['rule_id']}` | {item['count']} |")
    lines.extend(["", "## Summary By Rule", "", "| Rule | Count |", "|---|---:|"])
    for rule_id, count in summary["by_rule"].items():
        lines.append(f"| `{rule_id}` | {count} |")
    lines.extend(
        [
            "",
            "## Interpretation",
            "",
            "This is a read-only baseline report. It does not mean all historical findings must be fixed immediately.",
            "New or changed P0/P1 findings should be blocked after the changed-files gate is enabled.",
            "Historical findings should be triaged by module and burned down with regression tests.",
            "",
            f"## First {min(max_findings, len(findings))} Findings",
            "",
            "| Severity | Effect | Status | Rule | File | Line | Remediation |",
            "|---|---|---|---|---|---:|---|",
        ]
    )
    for finding in findings[:max_findings]:
        remediation = finding.remediation.replace("|", "/")
        lines.append(
            f"| {finding.severity} | `{finding.effect}` | `{finding.baseline_status}` | `{finding.rule_id}` | `{finding.file}` | {finding.line} | {remediation} |"
        )
    if len(findings) > max_findings:
        lines.append("")
        lines.append(f"Report truncated to {max_findings} findings. See JSON output for full machine-readable details.")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _format_finding_line(finding: Finding) -> str:
    return (
        f"{finding.severity} {finding.effect} {finding.baseline_status} "
        f"{finding.rule_id} {finding.file}:{finding.line} - {finding.title}"
    )


def _artifact_refs(*, output_json: str | None, summary_md: str | None) -> str:
    refs = [item for item in (output_json, summary_md) if item]
    return f", details={','.join(refs)}" if refs else ""


def print_stdout_summary(
    *,
    findings: list[Finding],
    blocked: list[Finding],
    files_scanned: int,
    mode: str,
    output_json: str | None,
    summary_md: str | None,
    verbose_findings: bool,
    max_stdout_findings: int,
) -> None:
    """Keep passing validation output compact while preserving failure details."""
    if verbose_findings:
        visible = findings[:max_stdout_findings]
        for finding in visible:
            print(_format_finding_line(finding))
        if len(findings) > len(visible):
            print(f"... omitted {len(findings) - len(visible)} finding(s); see artifact output for full details.")
    elif blocked:
        visible = blocked[:max_stdout_findings]
        for finding in visible:
            print(_format_finding_line(finding))
        if len(blocked) > len(visible):
            print(f"... omitted {len(blocked) - len(visible)} blocking finding(s); see artifact output for full details.")

    print(
        "Guardrail scan completed: "
        f"mode={mode}, files={files_scanned}, findings={len(findings)}, blocking={len(blocked)}"
        f"{_artifact_refs(output_json=output_json, summary_md=summary_md)}"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Scan AIstock development guardrails.")
    parser.add_argument("paths", nargs="*", help="Files or directories to scan. Defaults to catalog roots.")
    parser.add_argument("--catalog", default=str(DEFAULT_CATALOG), help="Path to the machine-readable development standard YAML.")
    parser.add_argument("--baseline", action="store_true", help="Scan tracked files under catalog roots.")
    parser.add_argument("--changed-only", action="store_true", help="Scan changed and untracked files only.")
    parser.add_argument("--staged-only", action="store_true", help="Scan staged files only; useful before committing in a dirty workspace.")
    parser.add_argument("--baseline-json", help="Existing guardrail JSON whose fingerprints are treated as historical baseline.")
    parser.add_argument("--diff-base", help="Git ref/SHA to diff against in paths mode; scopes findings to changed hunks and new files.")
    parser.add_argument("--fail-new-only", action="store_true", help="Do not fail on findings whose fingerprint exists in --baseline-json.")
    parser.add_argument("--output-json", help="Write machine-readable result JSON.")
    parser.add_argument("--summary-md", help="Write human-readable summary Markdown.")
    parser.add_argument("--max-findings-md", type=int, default=200, help="Maximum findings to include in Markdown.")
    parser.add_argument(
        "--verbose-findings",
        action="store_true",
        help="Print findings to stdout even when the gate passes. Default success output is compact.",
    )
    parser.add_argument(
        "--max-stdout-findings",
        type=int,
        default=80,
        help="Maximum findings to print to stdout on failure or with --verbose-findings.",
    )
    parser.add_argument("--fail-on-severity", choices=["P0", "P1", "P2", "P3", "NONE"], default="P0")
    args = parser.parse_args()

    root = Path.cwd()
    catalog = load_catalog(root / args.catalog)
    rules = compile_rules(catalog)
    scan_config = catalog.get("scan") or {}
    suffixes = set(str(item).lower() for item in scan_config.get("text_suffixes", []))
    skip_parts = set(str(item) for item in scan_config.get("skip_parts", []))
    roots = [str(item) for item in scan_config.get("default_roots", [])]

    selected_modes = sum(bool(value) for value in (args.changed_only, args.staged_only, args.baseline, bool(args.paths)))
    if selected_modes > 1:
        raise SystemExit("Choose only one scan mode: paths, --baseline, --changed-only, or --staged-only.")
    if args.diff_base and not args.paths:
        raise SystemExit("--diff-base requires explicit paths mode.")

    if args.changed_only:
        mode = "changed_only"
        candidate_paths = git_changed_files(root)
    elif args.staged_only:
        mode = "staged_only"
        candidate_paths = git_staged_files(root)
    elif args.baseline:
        mode = "baseline_tracked"
        candidate_paths = git_tracked_files(root, roots)
    elif args.paths:
        mode = "paths"
        candidate_paths = [root / item for item in args.paths]
    else:
        mode = "default_roots"
        candidate_paths = [root / item for item in roots]

    files = iter_files(candidate_paths, root=root, suffixes=suffixes, skip_parts=skip_parts)
    findings = scan_files(files, rules=rules, root=root)
    findings.extend(scan_ci_workflow_policy(files, root))

    baseline_path = root / args.baseline_json if args.baseline_json else None
    baseline_index = load_baseline_index(baseline_path)

    diff_mode = bool(args.changed_only or args.staged_only or args.diff_base)
    if diff_mode:
        if args.diff_base:
            compare_ref = _resolve_diff_base(root, args.diff_base)
            changed_lines, full_files = _diff_scope(root, files, staged=False, diff_base=compare_ref)
            strict_empty = True
        else:
            compare_ref = "HEAD"
            changed_lines, full_files = _diff_scope(root, files, staged=args.staged_only)
            strict_empty = False
        if not strict_empty and not changed_lines and not full_files:
            changed_indices = set(range(len(findings)))
        else:
            changed_indices = {
                idx
                for idx, finding in enumerate(findings)
                if _finding_matches_diff_scope(finding, changed_lines, full_files, strict_empty=strict_empty)
            }
        legacy_files = {
            findings[idx].file
            for idx in changed_indices
            if baseline_index.legacy_exact_counts.get(findings[idx].fingerprint, 0) > 0
        }
        verified_legacy = (
            _verified_base_content_counts(root, compare_ref, legacy_files, rules)
            if legacy_files
            else ({} if baseline_index.legacy_exact_counts else None)
        )
        findings = apply_baseline_status(
            findings,
            baseline_index,
            changed_indices=changed_indices,
            verified_legacy_content_counts=verified_legacy,
        )
        findings = [finding for idx, finding in enumerate(findings) if idx in changed_indices]
    else:
        findings = apply_baseline_status(findings, baseline_index)

    digest_findings = scan_standard_digest_consistency(
        files,
        root=root,
        catalog=catalog,
        catalog_path=root / args.catalog,
    )
    if digest_findings:
        findings.extend(apply_baseline_status(digest_findings, baseline_index))
    blocked = blocking_findings(findings, args.fail_on_severity, fail_new_only=args.fail_new_only)

    if args.output_json:
        write_json(
            root / args.output_json,
            findings=findings,
            files_scanned=len(files),
            mode=mode,
            baseline_json=args.baseline_json,
            fail_on_severity=args.fail_on_severity,
            fail_new_only=args.fail_new_only,
        )
    if args.summary_md:
        write_summary_md(root / args.summary_md, findings=findings, files_scanned=len(files), mode=mode, max_findings=args.max_findings_md)
    print_stdout_summary(
        findings=findings,
        blocked=blocked,
        files_scanned=len(files),
        mode=mode,
        output_json=args.output_json,
        summary_md=args.summary_md,
        verbose_findings=args.verbose_findings,
        max_stdout_findings=args.max_stdout_findings,
    )

    return 1 if blocked else 0


if __name__ == "__main__":
    raise SystemExit(main())
