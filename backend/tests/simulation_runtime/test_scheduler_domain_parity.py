"""Offline 3-B1 oracle. Shallow checkouts still exercise every facade."""

from __future__ import annotations

import ast
import hashlib
import importlib.abc
import importlib.util
import json
import os
import struct
import subprocess
import sys
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from pathlib import Path
from types import SimpleNamespace as Facts
from unittest.mock import patch

import pytest

ROOT = Path(__file__).resolve().parents[3]
PATH = "backend/services/simulation_runtime/scheduler.py"
MODULE = "backend.services.simulation_runtime.scheduler"
BASE = "2f748ce0248a5c2d0552bc3029ec0f811a0db01b"
DIGEST = "e93a4fb9fd341aa8b9bb83cfcf03dbdd60c855fadfa20000aee7d2ec94a27d47"
# Frozen full-history trace, also enforced when CI provides only a shallow checkout.
EXPECTED = "2ff62605e82bbbca7dd81fd0d27bb80ecae9c2c4424a16727ec47f28b9331c53"
STARTS = {
    225,
    640,
    932,
    1551,
    2364,
    2757,
    4652,
    4708,
    5633,
    5651,
    5725,
    5742,
    5832,
    5850,
    5887,
    5910,
    5915,
    5925,
    5951,
    5965,
    5977,
    5988,
    5999,
    8236,
    12242,
    12255,
    13053,
    13156,
    13233,
    13358,
    13377,
    13470,
    13794,
    13942,
    13959,
    14297,
    14318,
    16937,
    16964,
}


def baseline():
    raw = subprocess.check_output(["git", "show", f"{BASE}:{PATH}"], cwd=ROOT)
    assert hashlib.sha256(raw).hexdigest() == DIGEST
    return raw


def definitions(tree):
    for item in tree.body:
        if isinstance(item, ast.ClassDef):
            for method in item.body:
                if isinstance(method, ast.FunctionDef):
                    yield (item.name, method.name), method
        elif isinstance(item, ast.FunctionDef):
            yield ("", item.name), item


class Unqualify(ast.NodeTransformer):
    def visit_Attribute(self, node):
        if isinstance(node.value, ast.Name) and node.value.id == "_origin":
            assert isinstance(node.ctx, ast.Load)
            return ast.Name(id=node.attr, ctx=ast.Load())
        return self.generic_visit(node)


def check_structure():
    original = ast.parse(baseline())
    spec = importlib.util.spec_from_file_location("projection_oracle", Path(__file__).with_name("test_scheduler_projections.py"))
    oracle = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(oracle)
    facade = oracle.restore_projections(ast.parse((ROOT / PATH).read_bytes()))
    domain = ast.parse((ROOT / PATH).with_name("scheduler_domain.py").read_bytes())
    wrappers = dict(definitions(facade))
    impls = dict(definitions(domain))
    assert len(impls) == 39
    for key, old in definitions(original):
        if old.lineno not in STARTS:
            continue
        wrapper = wrappers[key]
        impl = impls.pop(("", "_impl_" + old.name))
        args = old.args
        expected = ["_sys.modules[__name__]", *(a.arg for a in args.args)]
        expected.extend(f"{a.arg}={a.arg}" for a in args.kwonlyargs)
        statement = ast.parse(f"return _scheduler_domain.{impl.name}({', '.join(expected)})").body[0]
        assert len(wrapper.body) == 1 + bool(ast.get_docstring(old))
        assert ast.dump(wrapper.body[-1]) == ast.dump(statement)
        assert [a.arg for a in impl.args.posonlyargs] == ["_origin"]
        assert [a.arg for a in impl.args.args] == [a.arg for a in args.args]
        assert [a.arg for a in impl.args.kwonlyargs] == [a.arg for a in args.kwonlyargs]
        Unqualify().visit(impl)
        if ast.get_docstring(old):
            assert ast.get_docstring(old) == ast.get_docstring(wrapper)
            old.body.pop(0)
        assert ast.dump(ast.Module(body=old.body, type_ignores=[])) == ast.dump(
            ast.Module(body=impl.body, type_ignores=[])
        )
        old.body = wrapper.body
    assert not impls
    facade.body = [
        node
        for node in facade.body
        if not (
            isinstance(node, (ast.Import, ast.ImportFrom)) and node.names[0].asname in {"_sys", "_scheduler_domain"}
        )
    ]
    for node in facade.body:
        if isinstance(node, ast.ImportFrom):
            for alias in node.names:
                if alias.asname == alias.name:
                    alias.asname = None
    assert ast.dump(original) == ast.dump(facade)


class FrozenScheduler(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def __init__(self, raw):
        self.raw = raw

    def find_spec(self, fullname, path, target=None):
        if fullname == MODULE + "_domain":
            raise AssertionError("baseline resolved the candidate domain")
        if fullname == MODULE:
            return importlib.util.spec_from_loader(fullname, self)

    def exec_module(self, module):
        module.__file__ = str(ROOT / PATH)
        exec(compile(self.raw, module.__file__, "exec"), module.__dict__)


def tagged(value, seen):
    if isinstance(value, Enum):
        return ["enum", type(value).__qualname__, tagged(value.value, seen)]
    if isinstance(value, float):
        return ["float", struct.pack(">d", value).hex()]
    if isinstance(value, Decimal):
        return ["decimal", value.as_tuple()]
    if isinstance(value, (date, datetime)):
        return [type(value).__name__, value.isoformat(), getattr(value, "fold", 0)]
    if value is None or type(value) in (str, int, bool):
        return value
    if id(value) in seen:
        return ["ref", seen[id(value)]]
    seen[id(value)] = len(seen)
    if isinstance(value, dict):
        return ["dict", [[tagged(k, seen), tagged(v, seen)] for k, v in value.items()]]
    if isinstance(value, bytes):
        return ["bytes", value.hex()]
    if isinstance(value, (tuple, list)):
        return [type(value).__name__, [tagged(v, seen) for v in value]]
    if hasattr(value, "model_dump"):
        return [type(value).__qualname__, sorted(value.model_fields_set), tagged(value.model_dump(mode="python"), seen)]
    if isinstance(value, Facts):
        return ["facts", tagged(vars(value), seen)]
    if isinstance(value, BaseException):
        return [
            type(value).__module__,
            type(value).__qualname__,
            tagged(value.args, seen),
            str(value),
            tagged(getattr(value, "context", None), seen),
            tagged(value.__cause__, seen),
            tagged(value.__context__, seen),
            value.__suppress_context__,
        ]
    raise TypeError(type(value))


def matrix(s):
    from backend.services.simulation_runtime import lifecycle
    from backend.services.simulation_execution.localsim.suspension import NATIVE_PRE_CLOSE_KEY, REFERENCE_KEY

    provider = s.ProductionSimulationRunContextProvider
    cls = s.SimulationLifecycleScheduler
    instance = object.__new__(cls)
    day = date(2026, 1, 5)
    stamp = datetime(2026, 1, 5, 9, 30, tzinfo=s.SCHEDULER_TZ)
    backend = s.SimulationBrokerBackend.LOCAL_SIM
    status = s.SimulationDailyRunStatus
    identity = dict(
        strategy_id="s",
        package_id="p",
        binding_id="b",
        binding_hash="bh",
        release_id="r",
        release_hash="rh",
        account_group_id="g",
        strategy_slot_id=None,
    )
    binding = Facts(
        **identity, binding_config_json={}, broker_backend=backend, capital_allocation=1, manifest_sha256="m"
    )
    plan = Facts(**identity, intents=(), trading_rule_decisions=(), plan_id="p", plan_hash="ph", target_trade_date=day)
    check = {"status": "BLOCKED", "name": "x", "context": {"missing_relative_paths": ["a"]}}
    context = {"preflight": {"checks": [check]}, "cause_code": "LOCAL_SIM_BOARD_LOT_VIOLATION"}
    diagnostic = {"context": context, "broker_called": False, "first_observed_at": "second"}
    payload = {
        "pre_run_failure": {"first_observed_at": "first", "observed_count": 2},
        s.SIMULATION_SCHEDULER_RETRY_CLAIMS_PAYLOAD_KEY: {"claim": 1},
    }
    run = Facts(
        **identity,
        run_id="id",
        trade_date=day,
        run_payload_json=payload,
        status=status.CREATED,
        broker_backend=backend,
        manifest_sha256="m",
        execution_plan_id="p",
        execution_plan_hash="ph",
    )
    execution = Facts(run=run, execution_plan=plan)
    exc = s.BrokerRejectedError("bad", context=context)
    transcript = []
    hits = set()

    def call(fn, *args, **kwargs):
        hits.add(fn.__name__)
        try:
            result = fn(*args, **kwargs)
        except (s.DataUnavailableError, s.RuntimeConfigInvalidError, s.BrokerRejectedError, ValueError) as error:
            result = error
        transcript.append(tagged((fn.__qualname__, args, kwargs, result), {}))
        return result

    for price in (None, 0, float("nan"), float("inf"), 12.5):
        call(
            s._build_dynamic_target_equity_basis,
            binding=binding,
            cash=10,
            frozen_cash=0,
            positions={"X": Facts(quantity=2), "Y": Facts(quantity=0)},
            prices={"X": price},
            source="fixture",
        )
    for cash in (0, -1):
        call(
            s._build_dynamic_target_equity_basis,
            binding=binding,
            cash=cash,
            frozen_cash=0,
            positions={},
            prices={},
            source="fixture",
        )
    call(provider._frozen_pre_trade_tradability, plan)
    decision = Facts(symbol="X", reason_code="", decision_id="d", price_limit_rule={"pre_trade_tradability": 3})
    call(provider._frozen_pre_trade_tradability, Facts(trading_rule_decisions=(decision,), plan_id="p"))
    lot = s.PositionLot(
        portfolio_id="s", symbol="X", quantity=100, available_quantity=0, avg_cost=2, trade_date=day.replace(day=2)
    )
    for trade_day in (day, lot.trade_date):
        positions, _ = call(
            provider._settle_local_sim_positions_for_trade_date,
            positions={"X": lot},
            trade_date=trade_day,
            strategy_id="s",
            binding_id="b",
        )
        assert positions["X"].available_quantity == (100 if trade_day == day else 0)
        assert lot.available_quantity == 0
    call(provider._pre_trade_tradability_diagnostics, {"X": {"is_tradable": False}})
    for carrier in ({"daily_trading_context": {"context": {}, "sha256": "stale"}}, {"is_tradable": False}):
        decision.price_limit_rule["pre_trade_tradability"] = carrier
        duplicate = Facts(
            symbol="X", decision_id="other", price_limit_rule={"pre_trade_tradability": {"is_tradable": True}}
        )
        call(provider._frozen_pre_trade_tradability, Facts(trading_rule_decisions=(decision, duplicate), plan_id="p"))
    for manifest in (None, Facts(package_id="other")):
        call(provider._validate_manifest_identity, manifest=manifest, runtime_release=binding, binding=binding)
    preview = s._json_safe_preview
    assert call(preview, {1: (day, Decimal("0.30"))}) == {"1": ["2026-01-05", "0.30"]}
    for key in ("other", s._SIMULATION_BINDING_RETRY_KEY, s._SIMULATION_RECOVERY_RETRY_KEY_PREFIX + "x"):
        call(cls._simulation_retry_source_fingerprint, run=run, retry_key=key)
    with patch.object(s, "canonical_json_sha256", wraps=s.canonical_json_sha256) as digest:
        call(cls._simulation_retry_source_fingerprint, run=run, retry_key="other")
        assert s.SIMULATION_SCHEDULER_RETRY_CLAIMS_PAYLOAD_KEY not in digest.call_args.args[0]["run_payload_json"]
        assert s.SIMULATION_SCHEDULER_RETRY_CLAIMS_PAYLOAD_KEY in payload
        transcript.append(tagged(digest.call_args.args, {}))
    call(cls._simulation_retry_error_evidence, exc=exc, failure_stage="submit")
    call(cls._pre_run_failure_diagnostic_with_unknown_side_effect, diagnostic)
    call(
        cls._preplan_unknown_failure_evidence,
        binding=binding,
        diagnostic={"context": {"ordered_failures": [{"binding_id": "b", "index": i} for i in range(32)]}},
    )
    call(cls._is_pre_run_failure_run, run)
    call(cls._simulation_daily_run_identity, runtime_release=binding, binding=binding, trade_date=day)
    call(cls._with_pre_run_failure_observation, run, diagnostic)
    call(cls._pre_run_failure_error_payload, run, exc=exc)
    call(cls._flatten_pre_run_failure_context, context)
    for malformed in (None, 1, {"reason_code": None, "stage": []}):
        with patch.object(exc, "context", malformed):
            call(cls._exception_context, exc)
            call(cls._pre_run_failure_reason_code, exc, {})
            call(cls._pre_run_failure_stage, exc, {})
    call(cls._exception_context, exc)
    call(cls._pre_run_failure_reason_code, exc, context)
    call(cls._pre_run_failure_stage, exc, context)
    call(cls._pre_run_failure_blocked_check, context)
    call(cls._pre_run_failure_blocked_check_context, context)
    call(cls._pre_run_failure_blocked_check_payload, context)
    call(cls._pre_run_failure_missing_relative_paths, context, blocked_context=check["context"])
    call(cls._string_list, [None, " a ", "", 0])
    assert (
        call(
            cls._validate_historical_localsim_recovery_identity,
            run=run,
            plan=plan,
            binding=binding,
            runtime_release=binding,
        )
        is None
    )
    for field in ("binding_id", "account_group_id", "manifest_sha256", "execution_plan_id", "release_hash"):
        with patch.object(run, field, "foreign"):
            call(
                cls._validate_historical_localsim_recovery_identity,
                run=run,
                plan=plan,
                binding=binding,
                runtime_release=binding,
            )
    for count in ("bad", None, 3):
        payload["pre_run_failure"]["observed_count"] = count
        observed = call(cls._with_pre_run_failure_observation, run, diagnostic)
        assert observed["first_observed_at"] == "first"
    with patch.object(cls, "_flatten_pre_run_failure_context", return_value={"trace": 1}) as flatten:
        call(cls._pre_run_failure_error_payload, run)
        flatten.assert_called_once_with(payload["pre_run_failure"])
    with patch.object(
        cls, "_pre_run_failure_blocked_check_context", return_value={"reason_code": "patched"}
    ) as blocked:
        assert call(cls._pre_run_failure_reason_code, exc, context) == "patched"
        blocked.assert_called_once_with(context)
    with patch.object(cls, "_pre_run_failure_blocked_check_payload", return_value=check) as lookup:
        call(cls._pre_run_failure_blocked_check, context)
        call(cls._pre_run_failure_blocked_check_context, context)
        assert lookup.call_count == 2
    with patch.object(cls, "_string_list", return_value=["sentinel"]) as strings:
        assert call(cls._pre_run_failure_missing_relative_paths, context) == ["sentinel"]
        strings.assert_called_once_with(None)
    with patch(MODULE + "._json_safe_preview", return_value="sentinel") as recursive:
        assert call(preview, [1]) == ["sentinel"]
        recursive.assert_called_once_with(1)
        assert call(cls._exception_context, exc) == "sentinel"
        recursive.assert_called_with(context)
    call(cls._is_deterministic_localsim_submit_failure, exc)
    call(cls._deterministic_localsim_submit_reason_code, context)
    exc.__cause__ = s.DataUnavailableError("missing", context={"reason_code": "LOCALSIM_MARK_PRICE_MISSING"})
    assert call(cls._local_sim_mark_failure_allows_valuation_pending, exc) is True
    exc.__cause__ = exc
    assert call(cls._local_sim_mark_failure_allows_valuation_pending, exc) is False
    for orders in ((), (Facts(intent_id="foreign", order_id="o"),)):
        call(
            cls._filter_local_sim_snapshot_by_plan,
            execution=execution,
            orders=orders,
            fills=(),
            events=(),
            cash_entries=(),
        )
        call(cls._validate_local_sim_snapshot_for_progress, run=run, execution=execution, orders=orders)
    call(cls._validate_local_sim_execution_states, binding=binding, run=run, execution=execution, orders=(), states=())
    trade = dict(intent_id="i", symbol="X", side="BUY")
    active_plan = Facts(plan_id="p", portfolio_id="portfolio", intents=(Facts(**trade, order_quantity=10),))
    active = Facts(execution_plan=active_plan, run=run)
    order = Facts(**trade, order_id="o", quantity=10, filled_quantity=0, remaining_quantity=10, status="NEW")
    state = Facts(
        **trade,
        state_id="state",
        order_id="o",
        portfolio_id="portfolio",
        total_quantity=10,
        filled_quantity=0,
        remaining_quantity=10,
        order_status="NEW",
        run_id="id",
        binding_id="b",
        plan_id="p",
        trade_date=day,
    )
    validate_states = cls._validate_local_sim_execution_states
    facts = dict(binding=binding, run=run, execution=active, orders=(order,), states=(state,))
    assert call(validate_states, **facts) is None
    for key, value in (
        ("symbol", "Y"),
        ("total_quantity", 9),
        ("side", "SELL"),
        ("run_id", "other"),
        ("binding_id", "other"),
        ("plan_id", "other"),
        ("intent_id", "other"),
    ):
        with patch.object(state, key, value):
            failure = call(validate_states, **facts)
            assert failure.context["reason_code"].startswith("LOCALSIM_DURABLE_")
            if key in ("symbol", "total_quantity", "side"):
                assert failure.context["reason_code"] == "LOCALSIM_DURABLE_ACTION_CHAIN_CONFLICT"
    for states in ((), (state, state)):
        call(validate_states, **dict(facts, states=states))
    for orders in ((), (order, order)):
        call(validate_states, **dict(facts, orders=orders))
    call(cls._local_sim_historical_residual_payload, run=run, orders=())
    for count in (True, -1, 0, 1):
        payload["local_sim_cash_fit"] = {
            "schema_version": "localsim_capital_dependency_v1",
            "prepared_intent_count": count,
        }
        call(cls._local_sim_historical_residual_payload, run=run, orders=())
    del payload["local_sim_cash_fit"]
    validate = instance._validate_local_sim_snapshot_for_success
    fill = Facts(trade_time=stamp)
    snapshot = dict(run=run, execution=execution, orders=(), fills=(fill,), cash_entries=())
    mismatch = call(validate, **snapshot)
    assert (
        isinstance(mismatch, s.DataUnavailableError)
        and mismatch.context["reason_code"] == "LOCALSIM_PERSISTENCE_FILL_CASH_MISMATCH"
    ), "fills require cash"
    with patch.object(instance, "_local_sim_historical_residual_payload", return_value={}) as residual:
        assert call(validate, **dict(snapshot, fills=())) is None
        residual.assert_called_once_with(run=run, orders=())
    call(validate, **dict(snapshot, fills=()))
    assert call(validate, **dict(snapshot, cash_entries=(Facts(cash_after=0),))) is None
    for flag in (True, False):
        for evidence in (
            {},
            {NATIVE_PRE_CLOSE_KEY: {}, REFERENCE_KEY: {}},
            {REFERENCE_KEY: {}},
            {NATIVE_PRE_CLOSE_KEY: {}},
        ):
            call(
                cls._validate_local_sim_historical_suspended_mark,
                record=Facts(symbol="X", price=1),
                tradability=evidence,
                trade_date=day,
                snapshot_time=stamp,
                source=s.MinuteDataSource.DB_HISTORICAL.value,
                historical_terminalization=flag,
            )
    assert call(cls._cash_after_local_sim, (Facts(cash_after=0),), Facts(cash=42)) == 0
    for cash in (None, 0, 1):
        call(cls._cash_after_local_sim, (), Facts(cash=cash))
    for fills, events, clock in (
        ((fill,), (Facts(event_time=stamp.replace(hour=10)),), None),
        ((), (Facts(event_time=stamp),), None),
        ((), (), stamp),
        ((), (), stamp.replace(day=4)),
        ((), (), None),
    ):
        call(
            cls._local_sim_snapshot_time,
            fills=fills,
            events=events,
            run=run,
            local_broker=Facts(scheduler_as_of_time=clock),
            market_data_source=s.MinuteDataSource.TDX_REALTIME.value,
        )
    with patch.object(s, "scheduler_now", return_value=stamp) as clock:
        assert instance._scheduler_now() == stamp
        clock.assert_called_once_with()
    with patch.object(lifecycle, "scheduler_now", return_value=day):
        assert s.scheduler_now is not lifecycle.scheduler_now
    bad_plan = Facts(plan_id="bad", execution_policy_version_id="legacy", plan_payload_json={})
    with pytest.raises(s.RuntimeConfigInvalidError) as rejected:
        cls._assert_local_sim_plan_uses_twap(binding=binding, plan=bad_plan)
    assert rejected.value.context["broker_call_attempted"] is False
    for submit in (False, True):
        call(
            cls._should_mark_existing_no_rebalance,
            run=run,
            plan=Facts(intents=(), trading_rule_decisions=(decision,)),
            submit=submit,
        )
    predicate = cls._should_mark_existing_no_rebalance
    assert call(cls._execution_plan_has_pre_trade_blocks, plan) is False
    assert call(predicate, run=run, plan=plan, submit=True) is True
    with pytest.MonkeyPatch.context() as mp:
        calls = []
        mp.setattr(cls, "_execution_plan_has_pre_trade_blocks", staticmethod(lambda p: calls.append(p) or True))
        assert call(predicate, run=run, plan=plan, submit=True) is False
        assert calls == [plan]
    assert call(predicate, run=run, plan=plan, submit=True) is True
    for item in status:
        run.status = item
        call(predicate, run=run, plan=plan, submit=True)
    for submit_status in ("SUBMITTED", "FAILED", "RECOVERED"):
        for gate in ("SUCCEEDED", "PENDING", "FAILED", None):
            for tail in (None, {"success": True}, {"success": False}):
                call(
                    cls._result_status_after_post_submit,
                    submit_status,
                    tail_result=tail,
                    reconciliation={"submit_result_gate": {"status": gate}, "run": {"status": "SUCCEEDED"}},
                )
    run.status = status.FAILED_TERMINAL
    for count in (0, 1):
        payload["local_sim_capacity_residual_terminalization"] = {"schedule_residual_count": count}
        call(cls._local_sim_terminal_capacity_residual_status, run, fallback="fallback")
    assert len(hits) == 39
    return transcript


def child():
    import socket
    import threading

    def deny(*args, **kwargs):
        raise AssertionError("domain oracle attempted I/O or worker startup")

    socket.socket.connect = socket.socket.connect_ex = threading.Thread.start = deny
    import psycopg2

    psycopg2.connect = psycopg2._connect = deny
    sys.path.insert(0, str(ROOT))
    assert MODULE not in sys.modules
    frozen = sys.argv[1] == "base"
    if frozen:
        sys.meta_path.insert(0, FrozenScheduler(baseline()))
    s = importlib.import_module(MODULE)
    assert Path(s.__file__).resolve() == ROOT / PATH
    assert hasattr(s, "_scheduler_domain") == (not frozen)
    if not frozen:
        assert s._scheduler_domain.__file__ == str((ROOT / PATH).with_name("scheduler_domain.py"))
    transcript = matrix(s)
    if not frozen:
        # In-memory negative control. Inverting the predicate must break the fixture.
        domain = s._scheduler_domain
        name = "_impl__validate_local_sim_snapshot_for_success"
        source = Path(domain.__file__).read_text(encoding="utf-8")
        assert source.count("if fills and not cash_entries:") == 1
        source = source.replace("if fills and not cash_entries:", "if fills and cash_entries:")
        mutated = {}
        exec(compile(source, domain.__file__, "exec"), mutated)
        with patch.object(domain, name, mutated[name]), pytest.raises(AssertionError, match="fills require cash"):
            matrix(s)
    print("TRACE=" + json.dumps(transcript, ensure_ascii=False, separators=(",", ":"), allow_nan=False))


def trace(side):
    output = subprocess.check_output(
        [sys.executable, "-B", __file__, side],
        cwd=ROOT,
        stderr=subprocess.STDOUT,
        env=dict(os.environ, PYTHONHASHSEED="0", PYTHONUTF8="1", TZ="UTC"),
    )
    records = [line for line in output.splitlines() if line.startswith(b"TRACE=")]
    assert len(records) == 1, output[-1000:]
    return records[0]


def test_scheduler_domain_parity():
    shallow = subprocess.check_output(["git", "rev-parse", "--is-shallow-repository"], cwd=ROOT).strip()
    if shallow == b"true" and not os.getenv("BASE"):
        print("shallow repository: comparing candidate to frozen trace digest")
        assert hashlib.sha256(trace("candidate")).hexdigest() == EXPECTED
        return
    assert os.environ.get("BASE", BASE) == BASE
    check_structure()
    before = trace("base")
    after = trace("candidate")
    if before != after:
        for index, (left, right) in enumerate(zip(json.loads(before[6:]), json.loads(after[6:]), strict=True)):
            assert left == right, (index, left, right)
    assert before == after
    assert hashlib.sha256(before).hexdigest() == EXPECTED
    print(f"{len(json.loads(after[6:]))} cases, {len(after)} bytes, SHA256 {hashlib.sha256(after).hexdigest()}")


if __name__ == "__main__":
    child()
