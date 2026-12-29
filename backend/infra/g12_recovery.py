"""Local G12 incident evidence. No business DB, remote control or release operation."""
from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Annotated, Literal
from urllib.parse import urlsplit

from filelock import FileLock
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StrictBool, StrictInt, model_validator

NODE = "wsl2-5080"
IDENTITY = ("instance_id", "invocation_id", "boot_id", "admission_epoch")
FLAGS = ("recovery_read_only", "admission_held")
MAX_EVENTS = 4096
logger = logging.getLogger(__name__)
Token = Annotated[str, Field(pattern=r"^[A-Za-z0-9_.:-]{1,160}$")]
Count = Annotated[StrictInt, Field(ge=0, le=2**63 - 1)]
Kind = Literal["HISTORY_PROTECTED", "LIVE_OBSERVED", "ORPHAN_CANDIDATE", "UNKNOWN", "CONFLICT"]


def target(node_id=None, url=None) -> bool:
    if isinstance(node_id, str) and node_id.strip().casefold() == NODE:
        return True
    if not isinstance(url, str):
        return False
    parsed = urlsplit(url)
    return parsed.hostname in {"127.0.0.1", "localhost", "::1"} and parsed.port == 9000


def digest(value) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


class Held(RuntimeError):
    def __init__(self, reason: str):
        self.reason = reason
        self.detail = dict(node_id=NODE, observation="UNKNOWN", admission="RECOVERY_HELD", reason=reason)
        super().__init__(f"RECOVERY_HELD {NODE} {reason}")


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    node_id: Literal["wsl2-5080"]
    unit: Literal["rdagent-qe-api.service"]
    boot_id: Token | None
    invocation_id: Token | None
    new_invocation_id: Token | None = None
    source_cursor: Token
    event_type: Literal["DOWN", "DEGRADED", "UNREACHABLE", "API_RECOVERED_READ_ONLY"]
    event_id: str = Field(pattern=r"^[0-9a-f]{64}$")
    incident_id: Token
    seq: Count
    observed_at: AwareDatetime
    reason: Literal["OOM_KILL", "EXIT", "LIMIT_HIT", "MOUNT_MISSING", "DEPENDENCY_FAILED",
                    "HEALTH_TIMEOUT", "UNREACHABLE", "UNKNOWN", "READ_ONLY", "INSTANCE_DRIFT"]
    severity: Literal["INFO", "WARNING", "ERROR", "CRITICAL"]
    admission: Literal["HELD"]
    result: Token | None = None
    exit_code: StrictInt | None = None
    restarts: Count | None = None
    oom_delta: Count | None = None
    health: StrictBool | None = None
    resources_ok: StrictBool | None = None
    mounts_ok: StrictBool | None = None
    counts: dict[Kind, Count] | None = None
    evidence_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def check_identity(self):
        if self.event_id != digest([self.node_id, self.unit, self.boot_id, self.invocation_id,
                                    self.source_cursor, self.event_type]):
            raise ValueError("event_id does not match source identity")
        return self


class Ledger:
    """A bounded journal shared by backend processes. Restarting the observer never releases a hold."""

    def __init__(self, path: Path):
        self.path = path
        self.lock = FileLock(str(path) + ".lock", timeout=3)
        self.failed = False
        # An interrupted replace must be visible to every reader, including after restart.
        self.pending = path.with_suffix(path.suffix + ".pending")

    @contextmanager
    def _state(self):
        if self.failed:
            raise Held("JOURNAL_UNAVAILABLE")
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self.lock:
                if self.pending.exists():
                    raise OSError("incomplete G12 journal write")
                if self.path.exists():
                    state = json.loads(self.path.read_text(encoding="utf-8"))
                    if not isinstance(state, dict):
                        raise ValueError("invalid journal")
                    state.setdefault("capabilities", [])
                    if (set(state) != {"identity", "events", "reason", "latest", "capabilities"}
                            or not isinstance(state["capabilities"], list)
                            or not isinstance(state["events"], list)
                            or bool(state["events"]) != bool(state["reason"])):
                        raise ValueError("invalid journal")
                else:
                    state = dict(identity=None, events=[], reason=None, latest=None, capabilities=[])
                yield state
        except (OSError, ValueError, KeyError, TypeError) as exc:
            self.failed = True
            logger.exception("G12 journal unavailable, admission held")
            raise Held("JOURNAL_UNAVAILABLE") from exc

    def _save(self, state):
        with self.pending.open("xb") as marker:
            marker.write(b"pending")
            marker.flush()
            os.fsync(marker.fileno())
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=self.path.parent,
                                         delete=False, prefix=".g12-") as handle:
            json.dump(state, handle, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(handle.name, self.path)
        self.pending.unlink()

    def view(self, after=0, limit=100):
        with self._state() as state:
            events = state["events"]
            if after < 0 or after > len(events):
                raise Held("CURSOR_GAP")
            page = events[after:after + limit]
            return dict(events=page, cursor=after + len(page), has_more=after + len(page) < len(events),
                        latest=state["latest"], reason=state["reason"], identity=state["identity"],
                        admission="RECOVERY_HELD" if state["reason"] else "NO_INCIDENT")

    def receive(self, event: Event):
        item = event.model_dump(mode="json")
        with self._state() as state:
            events = state["events"]
            for index, previous in enumerate(events, 1):
                if previous["event_id"] == event.event_id:
                    if item != previous:
                        raise Held("EVENT_ID_CONFLICT")
                    return dict(cursor=index, duplicate=True)
            if len(events) >= MAX_EVENTS:
                logger.error("G12 JOURNAL_FULL")
                raise Held("JOURNAL_FULL")
            latest = state["latest"]
            recovery = event.event_type == "API_RECOVERED_READ_ONLY"
            highest = max((e["seq"] for e in events if e["incident_id"] == event.incident_id), default=-1)
            if latest is None or (
                event.seq > highest
                and event.observed_at >= datetime.fromisoformat(latest["observed_at"].replace("Z", "+00:00"))
                and ((event.incident_id == latest["incident_id"] and event.seq > latest["seq"])
                     or (not recovery and event.incident_id != latest["incident_id"]))
            ):
                state["latest"] = item
                if not recovery:
                    state["reason"] = event.reason
            state["reason"] = state["reason"] or event.reason
            events.append(item)
            self._save(state)
            logger.warning("G12 RECOVERY_HELD event_id=%s reason=%s", event.event_id, event.reason)
            return dict(cursor=len(events), duplicate=False)

    def observe(self, identity=None, reason=None, *, capabilities=None):
        with self._state() as state:
            if state["reason"]:
                return state["reason"]
            previous = state["capabilities"]
            current = previous if capabilities is None else sorted(capabilities)
            if reason is None and state["identity"] is not None and state["identity"] != identity:
                reason = "INSTANCE_DRIFT"
            if reason is None and not set(previous).issubset(current):
                reason = "RECOVERY_CONTRACT_LOST"
            if reason:
                now = datetime.now(timezone.utc).isoformat()
                incident = digest([NODE, now, reason])
                item = dict(event_id=digest([NODE, incident, "UNREACHABLE"]), incident_id=incident,
                            node_id=NODE, observed_at=now, seq=0, reason=reason, admission="HELD",
                            event_type="UNREACHABLE" if reason in {"UNREACHABLE", "HEALTH_TIMEOUT"} else "DEGRADED",
                            severity="ERROR", source="dispatch_observer", identity=identity)
                state.update(reason=reason, latest=item)
                state["events"].append(item)
                logger.error("G12 RECOVERY_HELD incident=%s reason=%s", incident, reason)
            elif state["identity"] == identity and previous == current:
                return None
            else:
                state.update(identity=identity, capabilities=current)
            self._save(state)
            return reason

    @contextmanager
    def dispatch_slot(self):
        # Per-attempt lock object, never thread-reentrant across coroutines.
        lock = FileLock(str(self.path) + ".submit.lock", timeout=0)
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            lock.acquire()
        except OSError as exc:
            raise Held("DISPATCH_BUSY_OR_UNAVAILABLE") from exc
        try:
            yield
        finally:
            lock.release()

    @contextmanager
    def fence(self, node_id, url=None):
        if not target(node_id, url):
            yield
            return
        # Do not treat an exception in the caller's transaction as journal corruption.
        try:
            self.lock.acquire()
        except OSError as exc:
            self.failed = True
            raise Held("JOURNAL_UNAVAILABLE") from exc
        try:
            with self._state() as state:
                reason = state["reason"]
            if reason:
                raise Held(reason)
            yield
        finally:
            self.lock.release()


ledger = Ledger(Path(os.environ.get("AISTOCK_G12_DIR") or Path.home() / ".aistock" / "g12") / "incidents.json")


def require(node_id, url=None):
    with ledger.fence(node_id, url):
        return


def blocked(node_id, url=None):
    try:
        require(node_id, url)
    except Held as exc:
        logger.warning("%s", exc)
        return True
    return False


def hold(reason):
    raise Held(ledger.observe(reason=reason) or reason)


def check_protection(body, identity):
    if not isinstance(body, dict):
        return
    if any(body.get(key, False) is not False for key in FLAGS):
        hold("READ_ONLY")
    if identity is not None and any(body[key] != identity.get(key) for key in IDENTITY if key in body):
        hold("INSTANCE_DRIFT")
    if "observed_at" in body:
        try:
            when = datetime.fromisoformat(body["observed_at"].replace("Z", "+00:00"))
            age = (datetime.now(timezone.utc) - when).total_seconds()
        except (ValueError, TypeError, AttributeError, OverflowError):
            hold("INVALID_OBSERVATION_TIME")
        if not -2 <= age <= 30:
            hold("STALE_OBSERVATION")
    reason = str(body.get("reason_code") or "").upper()
    if any(code in reason for code in ("RECOVERY", "READ_ONLY", "INSTANCE_DRIFT", "ADMISSION_HELD",
                                       "INSTANCE_CONFLICT", "GENERATION_CONFLICT", "STALE_GENERATION",
                                       "ADMISSION_EPOCH", "STATE_UNKNOWN")):
        hold("RECOVERY_CONFLICT")
    if isinstance(body.get("detail"), dict):
        check_protection(body["detail"], identity)


def check_response(body, *, remote_id=None, identity=None):
    check_protection(body, identity)
    if not isinstance(body, dict) or not body or body.get("error"):
        hold("INVALID_RESPONSE")
    if remote_id is not None:
        for key in ("remote_task_id", "task_id", "id"):
            if key in body and str(body[key]) != str(remote_id):
                hold("TASK_ID_CONFLICT")


def check_loop_response(body, task_id, loop_id, *, metrics=False):
    check_response(body, identity=ledger.view(limit=0)["identity"])
    if (body.get("task_id", task_id) != task_id
            or body.get("loop_id", loop_id) not in (loop_id, loop_id.removeprefix(task_id + "_"))):
        hold("LOOP_BINDING_CONFLICT")
    if not metrics:
        return
    if body.get("status", "completed") not in ("completed", "ok", "success") or body.get("detail"):
        hold("INVALID_METRICS")
    # Legacy /metrics returns the summary itself. Identity fields are optional there.
    values = [value for key, value in body.items() if value is not None and (
        key in ("IC", "ICIR", "Rank IC", "Rank ICIR") or key.startswith("1day.excess_return_"))]
    if not values or not all(type(x) in (int, float) and math.isfinite(x) for x in values):
        hold("INVALID_METRICS")


def check_mirror(bundle, task, job_id):
    identity = ledger.view(limit=0)["identity"]
    check_response(bundle, identity=identity)
    for key in ("task_id", "remote_task_id", "node_id", "status", "updated_at"):
        if key in bundle and bundle[key] != task.get(key):
            hold("RESULT_BINDING_CHANGED")
    item = bundle.get("latest_result")
    check_results({"items": [item]}, task)
    if item.get("worker_task_id") not in (None, job_id):
        hold("RESULT_WORKER_CONFLICT")


def check_results(body, task):
    identity = ledger.view(limit=0)["identity"]
    remote_id = task["remote_task_id"]
    check_response(body, remote_id=remote_id, identity=identity)
    if not isinstance(body.get("items"), list):
        hold("INVALID_RESULTS")
    for item in body["items"]:
        check_response(item, remote_id=remote_id, identity=identity)
        if str(item.get("task_id")) != str(remote_id) or type(item.get("success")) is not bool:
            hold("INVALID_RESULT_ITEM")
        if item.get("dispatch_task_id", task["task_id"]) != task["task_id"]:
            hold("TASK_ID_CONFLICT")
        if (task.get("worker_task_id") is not None and "worker_task_id" in item
                and item["worker_task_id"] != task["worker_task_id"]):
            hold("RESULT_WORKER_CONFLICT")
    return body["items"]


LIVE = ("process_match", "scope_populated", "descendants", "lease", "inflight", "external_job")
BINDING = ("node_id", "boot_id", "invocation_id", "instance_id", "generation", "admission_epoch",
           "remote_task_id", "worker", "attempt", "binding")


def classify_pair(first: dict, second: dict) -> str:
    """Compare independent immutable samples. A missing negative proof never implies death."""
    pair = (first, second)
    if any(row.get("status") in {"success", "fail", "failed", "completed", "canceled", "cancelled",
                                  "FAILED_ARCHIVED", "timeout", "interrupted", "stopped"}
           or any(row.get(k) is True for k in ("archived", "settled", "published", "terminal")) for row in pair):
        return "HISTORY_PROTECTED"
    keys = ("node_id", "boot_id", "invocation_id", "task_id", "remote_task_id",
            "worker", "attempt", "binding", "evidence_sha256")
    if any(type(row.get(k)) not in (str, int) or not str(row[k]).strip() for row in pair for k in keys):
        return "UNKNOWN"
    if any(not re.fullmatch("[0-9a-f]{64}", str(row["evidence_sha256"])) for row in pair):
        return "UNKNOWN"
    if any(first.get(k) != second.get(k) for k in (*keys, *BINDING)) or any(
        row.get("conflict") or row.get("pid_reused") or row.get("unique") is False for row in pair
    ):
        return "CONFLICT"
    if any(row.get("complete") is not True or row.get("unique") is not True
           or row.get("status") not in {"running", "queued", "pending", "paused"} for row in pair):
        return "UNKNOWN"
    live = LIVE
    if any(row.get(k) is True for row in pair for k in live):
        return "LIVE_OBSERVED"
    if (first.get("sample_id") and second.get("sample_id") and first["sample_id"] != second["sample_id"]
            and first["status"] == second["status"]
            and all(type(first.get(k)) is int and first[k] > 0 and first[k] == second.get(k)
                    for k in ("original_pid", "start_ticks"))
            and all(row.get("original_process_gone") is True and row.get("scope_verified") is True
                    and all(row.get(k) is False for k in (*live, "result", "published", "writer"))
                    for row in pair)):
        return "ORPHAN_CANDIDATE"
    return "UNKNOWN"


def reconcile(incident_id: str, pairs):
    """Never truncate or key anonymous records by name. Preserve duplicate conflicts."""
    pairs = list(pairs)
    bindings = {}
    owners = {}
    for first, second in pairs:
        for row in (first, second):
            if row.get("task_id"):
                binding = digest([row.get(k) for k in BINDING])
                bindings.setdefault(row["task_id"], set()).add(binding)
                if row.get("remote_task_id") is not None:
                    owners.setdefault(binding, set()).add(row["task_id"])
    output = []
    seen = set()
    for first, second in pairs:
        identity = first.get("task_id")
        evidence = [{k: v for k, v in item.items() if k not in {"observed_at", "sample_id"}}
                    for item in (first, second)]
        kind = classify_pair(first, second)
        mappings = bindings.get(identity, ())
        multiple = len(mappings) > 1 or any(len(owners.get(key, ())) > 1 for key in mappings)
        if multiple and kind not in {"HISTORY_PROTECTED", "LIVE_OBSERVED"}:
            kind = "CONFLICT"
        conflict = multiple or kind == "CONFLICT" or (kind == "HISTORY_PROTECTED" and (
            any(first.get(k) != second.get(k) for k in ("task_id", "status", "evidence_sha256", *BINDING))
            or any(row.get("status") in {"running", "queued", "pending", "paused"} or row.get("conflict")
                   or any(row.get(k) for k in (*LIVE, "writer", "pid_reused")) for row in (first, second))))
        key = digest([incident_id, identity, evidence, kind, conflict, "g12-v1"])
        if key not in seen:
            seen.add(key)
            output.append(dict(key=key, task_id=identity, classification=kind, conflict=conflict))
    return sorted(output, key=lambda row: (str(row["task_id"]), row["key"]))
