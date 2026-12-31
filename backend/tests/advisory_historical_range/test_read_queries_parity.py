"""Offline differential transcript for the 3-A1 read boundary."""

import dataclasses
import functools
import enum
import hashlib
import importlib.abc
import inspect
import json
import os
import re
import runpy
import socket
import subprocess
import sys
from contextlib import ExitStack
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

BASE = "2f748ce0248a5c2d0552bc3029ec0f811a0db01b"
BLOB = "102912ca4a9cdd9b28d802d9c820ce4021e468db354b115503345e0a20bec3bf"
ROOT = Path(__file__).resolve().parents[3]
PACKAGE = "backend.services.advisory_historical_range"
SOURCE = "backend/services/advisory_historical_range/repository.py"
METHODS = """
find_existing_source_planning_batch load_continuation_parent assert_continuation_siblings_available
load_catalog_planning_state load_execution_batch list_execution_runs list_all_execution_runs
load_predecessor_state load_episode_entry_sequences load_completed_candidate_prefix load_reusable_candidate_ref
load_cancellation_day_contexts load_cancelled_day_results list_bridge_successful_days list_bridge_candidate_outcomes
list_due_outcomes _iter_summary_latest_rows _aggregate_subject_sql _aggregate_member_roster require_aggregate_children
load_aggregate_child_groups list_child_outcomes_for_aggregate list_child_outcomes_for_identity load_latest_summary
find_summary_by_input load_run_resolved_request_hash _outcome_fact_from_row _summary_fact_from_row
""".split()


class Baseline(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def __init__(self, source):
        self.source = source

    def find_spec(self, fullname, path, target=None):
        if fullname == PACKAGE + ".read_queries":
            raise AssertionError("candidate leaked into BASE")
        if fullname == PACKAGE + ".repository":
            return importlib.util.spec_from_loader(fullname, self)

    def exec_module(self, module):
        module.__file__ = str(ROOT / SOURCE)
        exec(compile(self.source, module.__file__, "exec"), vars(module))


class ReadSession:
    """Script one result set per SELECT, including streaming cursor lifetime."""

    def __init__(self, events):
        self.events = events
        self.statements = []

    def __enter__(self):
        self.events.append("enter")
        return self

    def __exit__(self, exc, *_):
        self.events.append(("exit", exc and exc.__name__))

    def set_session(self, **kwargs):
        self.events.append(("session", kwargs))

    def rollback(self):
        self.events.append("rollback")

    def cursor(self, *, cursor_factory=None, name=None):
        self.events.append(("cursor", name, cursor_factory and cursor_factory.__name__))
        return self

    def execute(self, sql, params=None):
        self.statements.append((sql, params))
        self.events.append(("execute", sql, params, getattr(self, "itersize", None)))
        if sql.startswith("SET LOCAL"):
            return
        assert sql.lstrip().startswith(("SELECT", "WITH"))
        self.rows = next(self.pages)

    def fetchone(self):
        self.events.append("one")
        return next(iter(self.rows), None)

    def fetchall(self):
        self.events.append("all")
        return self.rows

    def __iter__(self):
        for row in self.rows:
            self.events.append("next")
            if row is None:
                raise ValueError("cursor failed")
            yield row


def encode(value, seen=None):
    if isinstance(value, enum.Enum):
        return [type(value).__name__, value.value]
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, date):
        return ["date", value.isoformat()]
    if seen is None:
        seen = {}
    if id(value) in seen:
        return ["ref", seen[id(value)][0]]
    seen[id(value)] = (len(seen), value)
    if hasattr(value, "model_dump"):
        return [type(value).__name__, sorted(value.model_fields_set), encode(value.model_dump(mode="python"), seen)]
    if dataclasses.is_dataclass(value):
        return [type(value).__name__, encode(vars(value), seen)]
    if isinstance(value, SimpleNamespace):
        return ["namespace", encode({k: v for k, v in vars(value).items() if k != "semantic_payload"})]
    if isinstance(value, dict):
        return ["dict", [[encode(k, seen), encode(v, seen)] for k, v in value.items()]]
    if isinstance(value, (tuple, list, set)):
        items = [encode(item, seen) for item in value]
        return [type(value).__name__, sorted(items) if isinstance(value, set) else items]
    raise TypeError(type(value))


def transcript():
    from backend.services.advisory_historical_range import models, repository

    owner = repository.PostgresHistoricalRangeRepository
    events = []
    db = ReadSession(events)
    store = SimpleNamespace()
    repo = owner(conn_factory=lambda: db, artifact_store=store)
    results = {}
    covered = set()
    for name in METHODS:
        descriptor = vars(owner)[name]
        try:
            getattr(repo, name)(unexpected=True)
        except TypeError as exc:
            failure = str(exc)
        else:
            raise AssertionError(name)
        results[name] = [failure, type(descriptor).__name__, str(inspect.signature(getattr(owner, name))),
                         str(inspect.signature(getattr(repo, name))), inspect.isgeneratorfunction(getattr(repo, name))]

    def tracked(name):
        original = getattr(repo, name)

        @functools.wraps(original)
        def invoke(*args, **kwargs):
            events.append(("facade", name, args, kwargs))
            return original(*args, **kwargs)

        return invoke

    def case(name, *args, pages=(), error=None, action="all", **kwargs):
        events.clear()
        db.pages = iter(pages)
        db.itersize = None
        key = f"{len(results)} {name} {action}"
        try:
            result = getattr(repo, name)(*args, **kwargs)
            if inspect.isgenerator(result):
                assert not events
                stream = result
                try:
                    if action == "all":
                        result = list(stream)
                    else:
                        result = next(stream)
                        events.append("first")
                        if action == "throw":
                            stream.throw(ValueError("consumer"))
                finally:
                    stream.close()
        except (ValueError, RuntimeError, TypeError, FileNotFoundError) as exc:
            assert error and isinstance(exc, error), (key, exc)
            result = (type(exc).__qualname__, exc.args, str(exc), vars(exc), exc.__cause__ is None,
                      exc.__context__ is None, exc.__suppress_context__)
        else:
            assert error is None, key
        results[key] = encode((args, kwargs, result, events))
        covered.add(name)
        return result

    conflict = repository.HistoricalRangeContractError
    digest = "a" * 64
    day = date(2025, 1, 2)
    ref = dict(artifact_kind="REQUEST", relative_path="request.json", producer_contract_version="1",
               payload_schema_version="1", semantic_content_hash=digest, payload_sha256=digest, file_sha256=digest)
    request = SimpleNamespace(user_request_semantic_hash=digest, client_idempotency_key="k",
                              selection_input_source_mode="FILE_THEN_DATABASE")
    case("find_existing_source_planning_batch", request=request, pages=[[]])
    request.semantic_payload = dict
    case("find_existing_source_planning_batch", request=request, accept_previous_database_default=True,
         pages=[[dict(user_request_semantic_hash="b" * 64)]], error=conflict)
    del request.semantic_payload
    batch = dict(status="PARTIAL", finished_at=day, recoverable_program_count=0, request_artifact_ref=ref)
    prefix = dict(ordinals=[1], receipt_hash=digest, list_hash=digest, range_run_id="r", research_program_id="p")
    case("load_continuation_parent", batch_id="b", pages=[[]], error=conflict)
    case("load_continuation_parent", batch_id="b", pages=[[batch], [prefix]])
    case("load_continuation_parent", batch_id="b", pages=[[batch], [dict(prefix, ordinals=[2])]], error=conflict)
    for rows in ([], [("p",), ("q",)]):
        case("assert_continuation_siblings_available", batch_id="b", research_program_ids={"q", "p"},
             pages=[rows], error=conflict if rows else None)
    case("load_catalog_planning_state", operation_id="op", pages=[[]], error=conflict)

    def missing(ref):
        events.append(("load_planning", ref))
        raise FileNotFoundError("missing plan")

    store.load_planning = missing
    op = dict(operation_type="BUILD_SOURCE_CATALOG", batch_id="b")
    case("load_catalog_planning_state", operation_id="op", pages=[[op], [dict(requirement_plan_ref=ref)]],
         error=FileNotFoundError)
    case("load_catalog_planning_state", operation_id="op", pages=[[dict(operation_type="OTHER")]], error=ValueError)
    case("load_execution_batch", batch_id="b", pages=[[]], error=conflict)
    sealed = dict(batch_id="b", status="QUEUED", row_version=1, request_payload_sha256=digest,
                  request_artifact_ref=ref, date_plan_ref=dict(ref, artifact_kind="DATE_PLAN"),
                  artifact_root_identity_hash=digest)
    case("load_execution_batch", batch_id="b", pages=[[sealed]])
    case("load_execution_batch", batch_id="b", pages=[[dict(request_payload_sha256=None)]], error=conflict)
    case("list_execution_runs", batch_id="b", pages=[[]])
    case("list_execution_runs", batch_id="b", limit=0, error=ValueError)

    def run(index):
        return dict(batch_id="b", range_run_id="r", research_program_id=f"p{index:03}", status="QUEUED",
                    row_version=1, materialized_day_count=0, day_plan_cursor_ordinal=0,
                    final_receipt_ref=None, final_receipt_hash=None)

    page = [run(i) for i in range(500)]
    assert len(case("list_all_execution_runs", batch_id="b", pages=[page, [run(500)]])) == 501
    case("list_all_execution_runs", batch_id="b", pages=[page, page], error=conflict)
    case("load_predecessor_state", day_run_id="d", pages=[[dict(previous_day_run_id=None)]])
    case("load_predecessor_state", day_run_id="d", pages=[[dict(previous_day_run_id="x")], []], error=conflict)
    case("load_episode_entry_sequences", range_run_id="r", pages=[[dict(symbol="A", entry_sequence="3")]])
    candidate = dict(ordinal=1, candidate_artifact_ref=ref, candidate_artifact_hash=digest, decision_trade_date=day)
    case("load_completed_candidate_prefix", range_run_id="r", completed_days=1, pages=[[candidate]])
    case("load_completed_candidate_prefix", range_run_id="r", completed_days=2, pages=[[candidate]], error=conflict)
    case("load_reusable_candidate_ref", day_run_id="d", pages=[[dict(day_status="RUNNING", candidate_artifact_ref=None)]])
    case("load_reusable_candidate_ref", day_run_id="d", pages=[[dict(day_status="FAILED")]], error=conflict)
    context = dict(range_run_id="r", research_program_id="p", day_run_id="d", ordinal=1, row_version=1,
                   status="RUNNING", attempt_no=1, request_payload_sha256=digest, request_artifact_ref=ref,
                   previous_list_hash=None, previous_day_receipt_ref=None)
    case("load_cancellation_day_contexts", batch_id="b", pages=[[context]])
    case("load_reusable_candidate_ref", day_run_id="d", pages=[[dict(day_status="RUNNING", candidate_artifact_ref=ref)]])
    case("load_completed_candidate_prefix", range_run_id="r", completed_days=1,
         pages=[[dict(candidate, candidate_artifact_hash="b" * 64)]], error=conflict)
    case("load_cancelled_day_results", batch_id="b", pages=[[]])
    stale = dict(day_run_id="d", attempt_receipt_ref=ref, receipt_attempt_no=1, attempt_no=1,
                 receipt_fencing_token=1, current_fencing_token=2)
    case("load_cancelled_day_results", batch_id="b", pages=[[stale]], error=conflict)
    case("list_bridge_successful_days", day_receipt_hashes=[])
    case("list_bridge_successful_days", day_receipt_hashes=[digest, digest], pages=[[dict(day_receipt_hash=digest)]])
    case("list_bridge_candidate_outcomes", outcome_artifact_hashes=[])
    case("list_bridge_candidate_outcomes", outcome_artifact_hashes=[digest], pages=[[]], error=conflict)
    due = dict(range_run_ids=["r"], label_as_of_trade_date=day, after_key=("r", "a", 1), limit=1)
    case("list_due_outcomes", **due, pages=[[]])
    case("list_due_outcomes", **dict(due, limit=0), error=ValueError)
    row = dict(max_subject_match_count=1)
    for size in (1, 256):
        for identity in (False, True):
            for compact in (False, True):
                case("_iter_summary_latest_rows", "r", day, size, identity_only=identity, digest_only=compact,
                     pages=[[row, row]])
                assert events[-2] == "rollback"
                assert [event[2] for event in events if event[0] == "execute"][-1] == ("r",) * 5 + (day,)
    for action in ("close", "throw"):
        case("_iter_summary_latest_rows", "r", day, 1, pages=[[row, row]], action=action,
             error=ValueError if action == "throw" else None)
    for rows in ([], [None], [dict(max_subject_match_count=2)]):
        case("_iter_summary_latest_rows", "r", day, 1, pages=[rows], error=ValueError if rows else None)
    summary = dict(range_run_id="r", label_as_of_trade_date=day, compact=True)
    case("iter_outcomes_for_summary", **summary, page_size=0, error=ValueError)
    store.has_compact_outcomes = lambda: True
    store.compact_roster_digest = lambda **kw: ([SimpleNamespace(outcome_artifact_ref=ref)], digest)
    store.compact_outcome_from_identity = lambda *a, **kw: None
    proof = dict(unambiguous=True, record_count=1, roster_sha256=digest)
    store.consume_compact_outcome = lambda item: events.append(("consume", item))
    for valid in (False, True):
        store.verified_typed_root = lambda *a, **kw: valid
        case("iter_outcomes_for_summary", **summary, pages=[[proof]], error=None if valid else ValueError)
    case("iter_outcomes_for_summary", **summary, pages=[[dict(proof, roster_sha256="bad")], [row], []])
    subject = models.HistoricalRangeOutcomeSubjectType
    case("_aggregate_subject_sql", subject.RANGE)
    case("_aggregate_subject_sql", subject.CANDIDATE, error=ValueError)
    member = dict(parent_subject_id="r", expected_count=1, active_item_id="a",
                  child_subject_type="LIST_MEMBER", child_subject_id="i")
    roster = case("_aggregate_member_roster", [member])
    case("_aggregate_member_roster", [member, member], error=RuntimeError)
    case("require_aggregate_children", roster, "r", (), error=RuntimeError)
    case("require_aggregate_children", roster, "r", (SimpleNamespace(subject_type=subject.LIST_MEMBER, subject_id="i"),))
    group = dict(range_run_id="r", subject_type=subject.RANGE, policy_bundle_hash=digest, label_as_of_trade_date=day)
    case("load_aggregate_child_groups", **group, pages=[[member], []])
    item = dict(group, subject_id="r", projection=models.HistoricalRangeOutcomeProjection.RECOMMENDATION,
                evaluation_window_type=models.HistoricalRangeEvaluationWindowType.FIXED_HORIZON,
                horizon_trade_days=1)
    case("list_child_outcomes_for_identity", **item, pages=[[], []], error=RuntimeError)
    case("list_child_outcomes_for_aggregate", work_item=SimpleNamespace(**item), pages=[[member], []], error=RuntimeError)
    case("load_aggregate_child_groups", **group, pages=[[member], [member]])
    case("list_child_outcomes_for_identity", **item, pages=[[member], []], error=RuntimeError)
    case("load_latest_summary", range_run_id="r", pages=[[]])
    case("find_summary_by_input", range_run_id="r", summary_input_hash=digest, pages=[[]])
    case("load_run_resolved_request_hash", range_run_id="r", pages=[[dict(range_run_id="r", request_payload_sha256=digest)]])
    from backend.tests.advisory_historical_range.test_outcome_optimization import _fact, _ref

    store.publish_payload = lambda **kw: SimpleNamespace(ref=_ref(kw["artifact_kind"], "a"))
    fact = _fact(store)
    payload = fact.model_dump(mode="json")
    store.restore_outcome_payload = lambda ref, data: data
    case("_outcome_fact_from_row", dict(outcome_artifact_ref={}), error=ValueError)
    case("list_due_outcomes", **due, pages=[[payload]])
    case("list_bridge_candidate_outcomes", outcome_artifact_hashes=[digest, digest],
         pages=[[dict(payload, outcome_artifact_hash=digest, bridge_range_run_id="r")]])
    case("iter_outcomes_for_summary", **dict(summary, compact=False), pages=[[dict(payload, **row)]])
    case("list_due_outcomes", **due, pages=[[dict(payload, outcome_content_hash="b" * 64)]], error=ValueError)
    case("list_child_outcomes_for_identity", **item, pages=[[member], [payload]], error=RuntimeError)
    case("_summary_fact_from_row", dict(summary_id="s", range_run_id="r", summary_version="invalid"), error=ValueError)
    cached = repo.list_all_execution_runs
    for sentinel in ("one", "two"):
        with patch.object(repo, "list_execution_runs", return_value=()) as patched:
            assert cached(batch_id=sentinel) == ()
            patched.assert_called_once_with(batch_id=sentinel, stable_after_research_program_id=None, limit=500)
    assert repo.list_execution_runs.__func__ is owner.list_execution_runs
    # Replay cross-method calls through the original patch anchors with warm references.
    with ExitStack() as patches:
        for method in METHODS:
            patches.enter_context(patch.object(repo, method, tracked(method)))
        case("list_all_execution_runs", batch_id="b", pages=[[run(1)]])
        case("list_child_outcomes_for_aggregate", work_item=SimpleNamespace(**item), pages=[[member], [payload]], error=RuntimeError)
        case("list_due_outcomes", **due, pages=[[payload]])
        case("iter_outcomes_for_summary", **dict(summary, compact=False), pages=[[dict(payload, **row)]])
        case("load_aggregate_child_groups", **group, pages=[[member], []])
    assert set(METHODS) <= covered and len(METHODS) == 28
    sql = encode(db.statements)
    results["sql"] = hashlib.sha256(json.dumps(sql, separators=(",", ":")).encode()).hexdigest()
    return results


def child():
    mode = sys.argv[1]
    sys.path.insert(0, str(ROOT))
    if mode == "base":
        source = sys.stdin.buffer.read()
        assert hashlib.sha256(source).hexdigest() == BLOB
        finder = Baseline(source)
        sys.meta_path.insert(0, finder)
    else:
        source = (ROOT / SOURCE).read_bytes()
    with patch.object(socket.socket, "connect", side_effect=AssertionError("network")):
        module = importlib.import_module(PACKAGE + ".repository")
        if mode == "base":
            assert module.__loader__ is finder and not hasattr(module, "_read_queries")
        else:
            assert Path(module.__file__).resolve() == ROOT / SOURCE
            assert module.__loader__.get_data(module.__file__) == source
            assert module._read_queries.__name__ == PACKAGE + ".read_queries"
            assert Path(module._read_queries.__file__).resolve() == (ROOT / SOURCE).with_name("read_queries.py")
        cases = runpy.run_path(__file__, run_name="parity")["transcript"]()
    sys.stdout.buffer.write(json.dumps(cases, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode())


def test_read_queries_parity():
    def capture(mode, source=b""):
        return subprocess.check_output(
            [sys.executable, "-B", "-X", "utf8", __file__, mode], cwd=ROOT, input=source,
            env=dict(os.environ, PYTHONHASHSEED="0", TZ="UTC"),
        )

    shallow = subprocess.check_output(["git", "rev-parse", "--is-shallow-repository"], cwd=ROOT).strip()
    if shallow == b"true" and not os.environ.get("BASE") and subprocess.run(
        ["git", "cat-file", "-e", f"{BASE}:{SOURCE}"], cwd=ROOT, stderr=subprocess.DEVNULL,
        env=dict(os.environ, GIT_NO_LAZY_FETCH="1"),
    ).returncode:
        expected = None
    else:
        expected = capture("base", subprocess.check_output(["git", "show", f"{BASE}:{SOURCE}"], cwd=ROOT))
    actual = capture("head")
    if expected is None:
        # Pydantic embeds its minor version in validation error documentation links.
        frozen_trace = re.sub(
            rb"https://errors\.pydantic\.dev/2\.[0-9]+/v/",
            b"https://errors.pydantic.dev/<ver>/v/",
            actual,
        )
        assert hashlib.sha256(frozen_trace).hexdigest() == "1a31c312a44515f11b257d5431ba92c0ba0d6624d638d10e9af1eb05ac3a2e2c"
    else:
        observed = json.loads(actual)
        for key, value in json.loads(expected).items():
            assert value == observed[key], key
        assert expected == actual
    mutated = actual.replace(b"label_as_of_trade_date <= %s", b"label_as_of_trade_date < %s")
    assert mutated != actual and mutated != expected
    print(len(actual), hashlib.sha256(actual).hexdigest())


if __name__ == "__main__":
    child()
