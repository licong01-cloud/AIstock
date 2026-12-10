"""Lifecycle of disposable forecast panels. Committed replay inputs live outside it."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import re

from .inference_session import inference_output_lease


MANAGED_PREFIX = "profile-panels-v1-"
PANEL_FILES = {"panel.parquet", "manifest.json"}
_SHA = re.compile(r"[0-9a-f]{64}")


def cache_profile_arguments() -> list[str]:
    """Use the controller's active profile locator, independently of the frozen request."""
    profile = os.environ.get("AISTOCK_ACTIVE_DATASET_PROFILE_PATH")
    if not profile:
        return []
    from backend.infra.wsl_qlib_runner import win_to_wsl_path

    return ["--feature-store-profile", win_to_wsl_path(profile)]


def _plain_dir(path: Path) -> bool:
    return not path.is_symlink() and path.resolve() == path and path.is_dir()


def _plain_file(path: Path) -> bool:
    return not path.is_symlink() and path.resolve() == path and path.is_file()


def generation_root(root: Path, generation: str) -> Path:
    if not _SHA.fullmatch(generation):
        raise ValueError("invalid feature cache profile digest")
    # Keep the same directory depth so older concurrent workers count these bytes.
    path = root / (MANAGED_PREFIX + generation)
    if path.resolve() != path:
        raise ValueError("feature cache profile directory is redirected")
    return path


def _active_generation(path: Path) -> str:
    if not path.is_absolute():
        raise ValueError("active profile locator must be absolute")
    payload = path.read_bytes()
    profile = json.loads(payload.decode("utf-8-sig"))
    if (profile.get("schema_version") not in {"aistock_active_dataset_profile_v3", "aistock_active_dataset_profile_v4"}
            or not profile.get("release_id")
            or not _SHA.fullmatch(profile.get("components", {}).get("dataset_manifest_file_sha256", ""))):
        raise ValueError("active profile does not identify a dataset release")
    return sha256(payload).hexdigest()


@contextmanager
def generation_lease(root: Path, generation: str, *, retire: bool = False):
    """All managed cache writers/readers use the same WSL flock domain."""
    import fcntl

    generation_root(root, generation)
    locks = root / ".profile-panel-leases"
    if locks.resolve() != locks:
        raise ValueError("feature cache lease directory is redirected")
    locks.mkdir(parents=True, exist_ok=True)
    path = locks / generation
    if path.resolve() != path:
        raise ValueError("feature cache lease file is redirected")
    with path.open("ab") as handle:
        try:
            mode = fcntl.LOCK_EX if retire else fcntl.LOCK_SH
            fcntl.flock(handle, mode | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
        else:
            yield True


def _owned_entry(entry: Path, generation: str) -> bool:
    if (not _plain_dir(entry) or not _SHA.fullmatch(entry.name)
            or entry.parent.name != MANAGED_PREFIX + generation):
        return False
    files = {item.name: item for item in entry.iterdir()}
    if "manifest.json" not in files or not files.keys() <= PANEL_FILES or not all(map(_plain_file, files.values())):
        return False
    try:
        record = json.loads(files["manifest.json"].read_bytes())
    except (OSError, ValueError):
        return False
    return (isinstance(record, dict) and record.get("schema") == 2 and record.get("key") == entry.name
            and record.get("cache_profile_sha256") == generation)


def _remove_empty(path: Path) -> None:
    if not any(path.iterdir()):
        path.rmdir()


def _retire_generation(path: Path, still_active, result: dict) -> None:
    for entry in path.iterdir():
        if not still_active():
            result["state"] = "profile_changed"
            return
        if not _owned_entry(entry, path.name.removeprefix(MANAGED_PREFIX)):
            result["unclassified_entries"] += 1
            continue
        panel = entry / "panel.parquet"
        if panel.exists():
            entry_stat = panel.stat()
            if entry_stat.st_nlink != 1:
                result["unclassified_entries"] += 1
                continue
            panel.unlink()
            result["reclaimed_bytes"] += entry_stat.st_size
        (entry / "manifest.json").unlink()
        entry.rmdir()
        result["reclaimed_entries"] += 1
    _remove_empty(path)


def sweep_retired_profiles(root: Path, profile: Path, generation: str) -> dict:
    """Reclaim obsolete disposable panels when a current-profile replay starts."""
    result = {"state": "complete", "reclaimed_entries": 0, "reclaimed_bytes": 0,
              "busy_generations": 0, "unclassified_entries": 0}
    try:
        if _active_generation(profile) != generation:
            return {**result, "state": "inactive_frozen_profile"}
        snapshot = profile.stat()

        def still_active():
            current = profile.stat()
            return (current.st_ino, current.st_size, current.st_mtime_ns) == (
                snapshot.st_ino, snapshot.st_size, snapshot.st_mtime_ns)

        retired = [(path, path.name.removeprefix(MANAGED_PREFIX)) for path in root.iterdir()
                   if path.name.startswith(MANAGED_PREFIX) and _plain_dir(path)]
        retired = [(path, owner) for path, owner in retired if owner != generation and _SHA.fullmatch(owner)]
        if not retired:
            return result
        with inference_output_lease(root / "publication"):
            if not still_active() or _active_generation(profile) != generation:
                return {**result, "state": "profile_changed"}
            for path, owner in retired:
                with generation_lease(root, owner, retire=True) as available:
                    if not available:
                        result["busy_generations"] += 1
                        continue
                    if not _plain_dir(path):
                        continue
                    _retire_generation(path, still_active, result)
                    if result["state"] == "profile_changed":
                        break
    except (OSError, RuntimeError, ValueError, AttributeError, TypeError) as exc:
        result.update(state="maintenance_unavailable", error_type=type(exc).__name__)
    return result


def inventory_panels(root: Path):
    """Read-only inventory. Classification does not authorize deletion."""
    root = root.resolve()
    for pattern, classification in (("*/*/panel.parquet", "legacy_unversioned"),
                                    ("replay-inputs-v1/*/replay-panel.parquet", "retry_evidence_retained")):
        for panel in root.glob(pattern):
            if not _plain_file(panel):
                continue
            item = {"path": panel.relative_to(root).as_posix(), "bytes": panel.stat().st_size,
                    "classification": classification}
            if classification == "legacy_unversioned" and panel.parents[1].name.startswith(MANAGED_PREFIX):
                generation = panel.parents[1].name.removeprefix(MANAGED_PREFIX)
                if _SHA.fullmatch(generation) and _owned_entry(panel.parent, generation):
                    item["classification"] = "managed"
                    item["profile_sha256"] = generation
                else:
                    item["classification"] = "unclassified"
            yield item


def main() -> None:
    parser = argparse.ArgumentParser(description="Read-only shared replay feature-cache inventory")
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    for row in inventory_panels(args.root):
        print(json.dumps(row, separators=(",", ":")))


if __name__ == "__main__":
    main()
