"""Worker-only, read-only orphan evidence. Never returns a raw task, path or command."""
import hashlib
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import sys
import time


def sha(data):
    return hashlib.sha256(data).hexdigest()


def restored_and_idle():
    unit = 'rdagent-qe-api.service'
    props = subprocess.check_output(['systemctl', 'show', unit, '-p', 'MainPID,ActiveState,ControlGroup'],text=True)
    values = dict(line.split('=', 1) for line in props.splitlines())
    pid = int(values['MainPID'])
    group = '/qe.slice/qe-control.slice/' + unit
    if pid <= 1 or values['ActiveState'] != 'active' or values['ControlGroup'] != group:
        raise RuntimeError('API identity unavailable')
    proc = Path('/proc')
    start = (proc / str(pid) / 'stat').read_text().rsplit(')', 1)[1].split()[19]
    boot = int(next(row.split()[1] for row in (proc / 'stat').read_text().splitlines() if row.startswith('btime ')))
    if boot + int(start) / os.sysconf('SC_CLK_TCK') <= 1798439970:
        raise RuntimeError('old API incarnation')
    if (proc / '330208').exists():
        raise RuntimeError('incident PID still present or reused')
    for item in proc.glob('[0-9]*'):
        if item.name == str(os.getpid()):
            continue
        try:
            cmd = (item / 'cmdline').read_bytes()
            group_path = (item / 'cgroup').read_text()
        except (FileNotFoundError, ProcessLookupError):
            continue
        if (b'run_official_' in cmd or b'run_correlation_compute_wsl' in cmd
                or '/qe-training.slice/qe-job-' in group_path or (group in group_path and item.name != str(pid))):
            raise RuntimeError('compute state not idle')
    return pid


def orphan_record(state, incident, status="running"):
    """Read both persisted scheduler ledgers. Called only after owner restores the API."""
    remote = incident["remote"]
    log = state / "logs" / (remote + ".log")
    pid = state / "logs" / "_pids" / (remote + ".pid.json")
    rows = [line for line in (state / "data/tasks.jsonl").read_bytes().splitlines()
            if str(json.loads(line)["id"]) == remote]
    if len(rows) != 1 or log.is_symlink() or sha(log.read_bytes()) != incident["log"]:
        raise ValueError("scheduler evidence changed")
    row = json.loads(rows[0])
    if (status not in ("running", "fail") or row["status"] != status
            or pid.exists() or pid.is_symlink() or not remote.isdecimal()):
        raise ValueError("native attempt may still be live")
    original = rows[0]
    if status == "fail":
        # Deployed update_task_status rewrites exactly these two fields with json.dumps.
        if datetime.fromisoformat(row["updated_at"]) <= datetime.fromisoformat(incident["updated_at"]):
            raise ValueError("invalid failure timestamp")
        original = json.dumps(dict(row, status="running", updated_at=incident["updated_at"])).encode()
    if sha(original) != incident["native"]:
        raise ValueError("original scheduler task changed")
    # Legacy structured results could also have overwritten the native key.
    if any(str(json.loads(line)["task_id"]) in (remote, incident["worker"])
           for line in (state / "data/results.jsonl").read_bytes().splitlines()):
        raise ValueError("result exists")
    return row


def scheduler_state(requested):
    # Artifact 14 records the Windows volume identity. Resolve the actual mount
    # inside the worker for both initial reconciliation and later retry checks.
    path = subprocess.check_output(
        ["wslpath", "-u", r"F:\Dev\RD-Agent-state\scheduler"], text=True, timeout=3,
    ).strip()
    root = Path(path)
    if not root.is_absolute() or (requested is not None and Path(requested) != root):
        raise ValueError("unexpected scheduler state root")
    return root


def inspect(state, incident, status):
    if os.name != "posix":
        raise RuntimeError("requires native scheduler state on Linux")
    state = scheduler_state(state)
    pid = restored_and_idle()
    manifest = dict(remote=incident["remote"], restored_pid=pid, observed=time.time())
    row = orphan_record(state, incident, status)
    manifest.update(native=incident["native"], log=incident["log"], payload=sha(
        json.dumps(row["payload"], sort_keys=True, separators=(",", ":")).encode()),
        name=row["name"], task_type=row["task_type"], status=status, updated_at=row["updated_at"])
    if restored_and_idle() != pid or row != orphan_record(state, incident, status):
        raise RuntimeError("API or ledger changed during observation")
    return manifest


if __name__ == "__main__":
    request = json.load(sys.stdin)
    print(json.dumps(inspect(request["state"], request["incident"], request["status"])))
