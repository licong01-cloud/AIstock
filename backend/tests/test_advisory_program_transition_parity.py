import hashlib
import importlib.util
import inspect
import json
import os
import runpy
import struct
import subprocess
import sys
from dataclasses import fields, is_dataclass, replace
from datetime import date, datetime, timezone
from enum import Enum
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

_BASE = "2f748ce0248a5c2d0552bc3029ec0f811a0db01b"
_SOURCE = "backend/services/advisory_program.py"
_MODULE = "backend.services.advisory_program"
_DIGEST = "08b4d3f1fee081dfa72db7c38b0d29fc967d06029dbfb7d8eab89cdd2387e89c"
_TRACE_SHA256 = "5d71c83e8e492e2b849220e3b250fdf54b5fe5612bc7ea62005374d6da079f7c"


def _snapshot_child():
    # Install before any backend imports, including transitive package imports.
    root = Path(__file__).resolve().parents[2]
    sys.path.insert(0, str(root))
    baseline = sys.argv[1] == "baseline"
    if baseline:
        source = subprocess.check_output(["git", "show", f"{_BASE}:{_SOURCE}"], cwd=root)
        assert hashlib.sha256(source).hexdigest() == _DIGEST
    else:
        source = (root / _SOURCE).read_bytes()

    class BaselineLoader:
        def find_spec(self, fullname, path, target=None):
            if fullname == _MODULE + "_snapshots":
                raise AssertionError(fullname)
            if fullname == _MODULE:
                return importlib.util.spec_from_loader(fullname, self)

        def create_module(self, spec):
            return None

        def exec_module(self, module):
            module.__file__ = str(root / _SOURCE)
            exec(compile(source, module.__file__, "exec"), module.__dict__)

    def offline(event, args):
        if event in {"socket.connect", "socket.getaddrinfo"}:
            raise AssertionError(event)

    sys.addaudithook(offline)
    if baseline:
        sys.meta_path.insert(0, BaselineLoader())
    with patch("psycopg2.connect", side_effect=AssertionError("database access")) as connect:
        suite = runpy.run_path(__file__)
        facade = sys.modules[_MODULE]
        assert Path(facade.__file__).resolve() == root / _SOURCE
        assert hasattr(facade, "_program_snapshots") == (not baseline)
        if not baseline:
            assert b"import advisory_program_snapshots" in source
        trace = suite["_snapshot_trace"]()
        connect.assert_not_called()
    sys.stdout.buffer.write(b"\nSNAPSHOT=" + trace)


if __name__ == "__main__":
    _snapshot_child()
    sys.exit(0)


from backend.services.advisory_list_transition import (  # noqa: E402
    AdvisoryListTransitionEngine,
    AdvisoryTransitionCandidateV1,
    AdvisoryTransitionEpisodeV1,
    AdvisoryTransitionPolicyV1,
    AdvisoryTransitionRankObservationV1,
)
from backend.services.advisory_program import (  # noqa: E402
    DEFAULT_REVIEW_POLICY,
    PRICE_BASIS_SIGNAL_CLOSE,
    AdvisoryCandidate,
    AdvisoryEpisode,
    AdvisoryProgram,
    AdvisoryProgramService,
)
from backend.services.advisory_historical_range.canonical import canonical_json_sha256  # noqa: E402


_DAY = date(2026, 7, 22)


def _program() -> AdvisoryProgram:
    review_policy = dict(DEFAULT_REVIEW_POLICY)
    return AdvisoryProgram(
        program_id="advp-parity",
        program_name="parity",
        status="ACTIVE",
        target_count=1,
        package_mode="SINGLE_PACKAGE",
        package_ids=["pkg-parity"],
        package_weights={"pkg-parity": 1.0},
        fusion_method=None,
        package_set_hash=canonical_json_sha256(["pkg-parity"]),
        fusion_policy_sha256=None,
        review_policy=review_policy,
        review_policy_sha256=canonical_json_sha256(review_policy),
        entry_price_basis=PRICE_BASIS_SIGNAL_CLOSE,
        exit_price_basis=PRICE_BASIS_SIGNAL_CLOSE,
        review_schedule={},
    )


def _episode() -> AdvisoryEpisode:
    return AdvisoryEpisode(
        episode_id="episode-parity",
        program_id="advp-parity",
        program_version=1,
        symbol="000001.SZ",
        status="ACTIVE",
        signal_date=date(2026, 7, 18),
        effective_entry_date=date(2026, 7, 18),
        entry_price=10.0,
        entry_price_basis=PRICE_BASIS_SIGNAL_CLOSE,
        entry_rank=1,
        entry_score=0.9,
        current_rank=1,
        current_score=0.9,
        holding_trading_days=2,
        still_active_mark_price=10.0,
    )


@pytest.mark.parametrize(("mark", "expected_action"), ((10.5, "HOLD"), (9.0, "EXIT")))
def test_current_wrapper_matches_shared_lifecycle_engine(mark: float, expected_action: str) -> None:
    program = _program()
    episode = _episode()
    candidate = AdvisoryCandidate(
        symbol=episode.symbol,
        rank=1,
        score=0.95,
        signal_close=mark,
    )
    service = AdvisoryProgramService(
        repository=SimpleNamespace(),
        selection_service=SimpleNamespace(),
        calendar_provider=SimpleNamespace(),
        symbol_name_resolver=SimpleNamespace(),
    )
    current = service._evaluate_review(
        program=program,
        trade_date=_DAY,
        candidates=[candidate],
        market_by_symbol={},
        active_episodes=[episode],
        preview=False,
    )
    policy = AdvisoryTransitionPolicyV1(target_count=1, **program.review_policy)
    direct = AdvisoryListTransitionEngine().transition(
        policy=policy,
        decision_trade_date=_DAY,
        candidates=(
            AdvisoryTransitionCandidateV1(
                symbol=episode.symbol,
                rank=1,
                score=0.95,
                entry_mark=mark,
                exit_mark=mark,
            ),
        ),
        active_episodes=(
            AdvisoryTransitionEpisodeV1(
                episode_id=episode.episode_id,
                symbol=episode.symbol,
                entry_signal_date=episode.signal_date,
                effective_entry_date=episode.effective_entry_date,
                entry_price=episode.entry_price,
                entry_rank=episode.entry_rank,
                entry_score=episode.entry_score,
                current_rank=episode.current_rank,
                current_score=episode.current_score,
                holding_trading_days=episode.holding_trading_days,
                still_active_mark_price=episode.still_active_mark_price,
            ),
        ),
        rank_observation=AdvisoryTransitionRankObservationV1(
            status="COMPLETE",
            observed_max_selection_rank=1,
            active_rank_by_symbol={episode.symbol: 1},
        ),
        episode_identity_allocator=lambda _candidate: "unused",
        effective_entry_date=lambda _candidate: _DAY,
        effective_exit_date=lambda _episode: _DAY,
        defer_stop_before_effective_entry=True,
        historical_mode=False,
        entry_mark_unavailable_action="WAITING",
    )
    assert [item.action for item in current.decisions] == [expected_action]
    assert [item.action for item in direct.decisions if item.action != "WATCH"] == [expected_action]


def _wire(value):
    """Preserve field order, SQL JSON bytes, aliases and exact binary floats."""
    from psycopg2.extras import Json

    seen = {}

    def encode(obj):
        if isinstance(obj, Enum):
            return [type(obj).__qualname__, encode(obj.value)]
        if isinstance(obj, float):
            return ["float", struct.pack(">d", obj).hex()]
        if isinstance(obj, date):
            return [type(obj).__name__, obj.isoformat(), getattr(obj, "fold", 0)]
        if obj is None or isinstance(obj, (str, int, bool)):
            return obj
        if id(obj) in seen:
            return ["ref", seen[id(obj)]]
        seen[id(obj)] = len(seen)
        if isinstance(obj, SimpleNamespace):
            return ["namespace", encode(vars(obj))]
        if isinstance(obj, Json):
            return ["Json", encode(obj.adapted), obj.getquoted().hex()]
        if is_dataclass(obj):
            return [type(obj).__name__, [[f.name, encode(getattr(obj, f.name))] for f in fields(obj)]]
        if isinstance(obj, dict):
            return ["dict", [[encode(k), encode(v)] for k, v in obj.items()]]
        if isinstance(obj, (tuple, list)):
            return [type(obj).__name__, [encode(v) for v in obj]]
        raise TypeError(type(obj))

    return json.dumps(encode(value), ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()


def _snapshot_trace():
    from backend.services import advisory_program as ap

    now = datetime(2026, 7, 22, 8, tzinfo=timezone.utc)
    program = replace(_program(), package_mode=ap.PACKAGE_MODE_SINGLE, created_at=now, updated_at=now)
    episode = replace(_episode(), entry_price=100.0, created_at=now, updated_at=now)
    symbol = episode.symbol
    repo = ap.InMemoryAdvisoryProgramRepository()
    repo.create_program(program)
    repo.episode_snapshots.append(episode)
    service = AdvisoryProgramService(
        repository=repo,
        selection_service=SimpleNamespace(),
        calendar_provider=SimpleNamespace(),
        symbol_name_resolver=SimpleNamespace(resolve=lambda symbols: {s: "平安" for s in symbols}),
        now_provider=lambda: now,
    )
    binding = ap.AdvisoryStrategyBindingVersion(
        "b",
        program.program_id,
        1,
        program.package_mode,
        program.package_ids,
        program.package_weights,
        None,
        program.package_set_hash,
        None,
        created_at=now,
    )
    run = ap.AdvisoryReviewRun("r", program.program_id, "b", _DAY, "DAILY", "OK", "fixture", started_at=now)
    version = ap.AdvisoryRecommendationListVersion(
        "v",
        program.program_id,
        "b",
        "r",
        _DAY,
        None,
        "ACTIVE",
        1,
        1,
        1,
        0,
        0,
        0,
        1,
        1.0,
        None,
        created_at=now,
    )
    item = ap.AdvisoryRecommendationListItem(
        "i",
        "v",
        program.program_id,
        "b",
        symbol,
        "ACTIVE",
        "ENTER",
        "TOP",
        created_at=now,
    )
    decision = ap.AdvisoryReviewDecision(program.program_id, 1, _DAY, symbol, "HOLD", "TOP", "OK", created_at=now)
    result = ap.AdvisoryReviewResult(program, _DAY, "OK", [decision], [episode], {"日期": _DAY}, list_items=[item])
    candidate = AdvisoryCandidate(symbol, 1, signal_close=110.0)
    trace = []
    covered = set()

    def record(fn, *args, **kwargs):
        covered.add(fn.__qualname__)
        value = fn(*args, **kwargs)
        trace.append(_wire((fn.__qualname__, args, kwargs, value)))

    def invalid(fn, *args, **kwargs):
        with pytest.raises((ValueError, ap.RuntimeConfigInvalidError)) as failure:
            fn(*args, **kwargs)
        exc = failure.value
        trace.append(_wire((fn.__name__, type(exc).__name__, exc.args, str(exc), getattr(exc, "context", None))))

    for count in (0, 1, 100, 101):
        (record if 1 <= count <= 100 else invalid)(ap.normalize_advisory_review_policy, {}, target_count=count)
    record(service._normalize_review_policy, None, target_count=1)
    record(service._normalize_price_basis, PRICE_BASIS_SIGNAL_CLOSE)
    record(service._normalize_weights, ["pkg-parity"], None)
    record(service._normalize_universe_selection, None)
    record(service._review_runtime_config, program, {})
    invalid(service._review_runtime_config, program, {"runtime_profile": "bad"})
    config = {"selection_artifact": {"标签": [0, None]}}
    before = _wire(config)
    for cutoff in (None, date(2026, 7, 21), _DAY, date(2026, 7, 23)):
        check = invalid if cutoff and cutoff >= _DAY else record
        check(service._with_advisory_date_context, config, target_trade_date=_DAY, selection_as_of_trade_date=cutoff)
    assert _wire(config) == before
    with patch.object(service, "_normalize_universe_selection", side_effect=lambda value: value) as normalize:
        for manual in (False, True):
            record(service._runtime_config_for_binding, binding, {"universe_selection": None}, manual_review=manual)
        invalid(service._runtime_config_for_binding, binding, {"universe_selection": {"id": 1}})
        assert normalize.call_count == 6
        trace.append(_wire([call.args for call in normalize.call_args_list]))
    for order in ("enabled_since", "win_rate", "unknown"):
        key = service._leaderboard_key(order)
        covered.add(service._leaderboard_key.__qualname__)
        trace.append(_wire([key({"program_id": code, "win_rate": 0.5}) for code in ("b", "a")]))

    key = service._leaderboard_key("win_rate")
    with patch(f"{_MODULE}._sort_number", return_value=37) as sort:
        assert key({"program_id": "a", "win_rate": 0.5}) == (-37, "a")
        sort.assert_called_once_with(0.5)

    selection = SimpleNamespace(
        symbol=symbol,
        rank=1,
        score=0.0,
        reference_price=100,
        previous_close=99,
        selection_entry_price=None,
        current_price=110,
        component_scores={},
        stock_name="平安",
        selection_entry_price_time=now.isoformat(),
    )
    record(
        ap.candidates_from_selection_run,
        SimpleNamespace(
            run_id="s",
            aggregate_results=[selection],
            trade_date=_DAY,
            runtime_config={},
        ),
    )
    record(ap._candidate_reference_trade_date_from_selection, selection, _DAY, runtime_config={})
    row = {
        "symbol": symbol,
        "rank": 1,
        "score": "0",
        "selection_entry_price_time": now.isoformat(),
        "component_scores": {"stock_name": "平安"},
    }
    record(ap._candidate_from_mapping, row)
    nested = {"selection_result_display": {"reference_price_trade_date": "2026-07-20", "stock_name": "平安"}}
    record(ap._candidate_from_mapping, {**row, "component_scores": nested})
    record(ap._display_stock_name, {"metadata": nested["selection_result_display"]})
    record(ap._display_stock_name, {"component_scores": nested})
    for bad in ({}, {"symbol": symbol, "rank": 0}):
        invalid(ap._candidate_from_mapping, bad)
    record(ap._candidate_reference_trade_date_from_mapping, row)
    record(ap._market_from_mapping, symbol, row, trade_date=_DAY)
    record(ap._candidate_evidence, candidate, program)
    for source in ("stock_name", "symbol_name", "evidence", "component_scores"):
        record(ap._display_stock_name, {source: "中文" if source.endswith("name") else {"symbol_name": "中文"}})

    for price in (90, 100, 110):
        mark = ap.AdvisoryMetricMarketMark(episode.episode_id, symbol, _DAY, price, 112, 88, 5)
        marked = ap._episode_with_metric_mark(episode, mark, program=program)
        assert marked.return_bps == (float(price) / 100 - 1.0) * 10000.0
        record(ap._episode_with_metric_mark, episode, mark, program=program)
        record(ap._exit_reason, marked, evidence=candidate, program=program)
    for bps in (-801, -800, -799):
        record(ap._metric_exit_reason, return_bps=bps, max_runup_bps=0, holding_days=2, program=program)
    record(ap._not_in_current_topk_candidate, episode, rank=2, trade_date=_DAY, candidate_count=1)
    record(ap._not_in_current_topk_rank, [candidate])
    record(ap._hold_reason, candidate)
    record(ap._candidate_reason_code, candidate)
    record(ap._li_price, 0)
    record(ap._li_price, 100000)
    record(ap._forward_episode_id, program_id=program.program_id, target_trade_date=_DAY, symbol=symbol)
    record(ap._price_for_basis, None, candidate, PRICE_BASIS_SIGNAL_CLOSE)
    record(ap._candidate_reference_date, candidate)
    record(ap._date_from_candidate_time, now.isoformat())
    record(ap._latest_by_episode_id, [episode, replace(episode, current_rank=2)])
    for state in ("PAUSED", "EXIT_PENDING"):
        tracked = replace(episode, status="EXITED", evidence_json={"advisory_signal_tracking": {"state": state}})
        assert ap._recommendation_tracking_episodes([tracked, episode]) == [tracked]
        record(ap._recommendation_tracking_episodes, [tracked, episode])
    for mode in (
        ap.PACKAGE_MODE_SINGLE,
        ap.PACKAGE_MODE_FUSION,
        ap.PACKAGE_MODE_WEIGHTED_RANK_FUSION,
        ap.PACKAGE_MODE_UNION,
        ap.PACKAGE_MODE_INTERSECTION,
    ):
        record(ap._selection_mode_for_package_mode, mode)
    invalid(ap._selection_mode_for_package_mode, "unknown")
    record(ap._program_with_binding, program, binding)
    for action in ("ENTER", "HOLD", "EXIT", "WAITING"):
        record(
            ap._operation_advice,
            action=action,
            reason_code="TOP",
            trade_date=_DAY,
            price_basis=PRICE_BASIS_SIGNAL_CLOSE,
            effective_trade_date=None,
            rank=1,
            score=0.0,
            entry_price=100.0,
            exit_price=None,
        )

    record(ap.review_result_to_dict, result)
    record(ap.decision_to_dict, decision)
    record(ap._list_version_advisory_date_context, version)
    record(ap.binding_to_dict, binding)
    for name, obj in (
        ("binding", binding),
        ("review_run", run),
        ("list_version", version),
        ("list_item", item),
        ("program", program),
        ("episode", episode),
    ):
        serializer = name + "_to_dict" if name in {"program", "episode"} else f"_{name}_payload"
        sql = getattr(ap, f"_{name}_sql_params")
        record(getattr(ap, serializer), obj)
        record(sql, obj)
        original = getattr(ap, serializer)
        for token in ("甲", "乙"):
            with patch.object(ap, serializer, return_value={"patch": token}) as spy:
                params = sql(obj)
                spy.assert_called_once_with(obj)
                assert any(getattr(param, "adapted", None) == {"patch": token} for param in params)
                trace.append(_wire(params))
            assert getattr(ap, serializer) is original
    original_episode = ap.episode_to_dict
    # Negative control: a serializer cached before patching bypasses the sentinel.
    with patch.object(ap, "episode_to_dict", return_value={"wrong": True}) as sentinel:
        assert original_episode(episode) != {"wrong": True}
        sentinel.assert_not_called()
    record(ap.list_item_to_dict, item)
    record(ap.list_version_to_dict, version)
    record(ap._json_ready, {"日期": [_DAY, now]})
    record(ap._canonical_sha256, {"乙": None, "甲": [0, -0.0]})
    record(ap._deep_merge_dicts, {"a": config}, {"a": {"b": None}})
    for value in (None, "", "bad", -0.0, "inf", "nan"):
        record(ap._optional_float, value)
        record(ap._optional_int, value)
        record(ap._sort_number, value)
        record(ap._sort_none_last, value)
    record(ap._coalesce_float, 0, 1)
    for parse in (ap._parse_date, ap._parse_datetime):
        record(parse, None)
        record(parse, "")
        invalid(parse, "bad")
    record(ap._parse_date, _DAY.isoformat())
    record(ap._parse_datetime, now.isoformat())
    for name in sorted(covered):
        owner = AdvisoryProgramService if "." in name else ap
        fn = inspect.getattr_static(owner, name.split(".")[-1])
        static = isinstance(fn, staticmethod)
        func = fn.__func__ if static else fn
        trace.append(_wire((name, static, func.__module__, str(inspect.signature(func)), hasattr(func, "__wrapped__"))))
    assert len(covered) == 61, sorted(covered)
    snapshot = service.return_snapshot(program.program_id)
    assert snapshot["returns"][0]["stock_name"] == "平安"
    assert snapshot["returns"][0]["episode_id"] == episode.episode_id
    assert snapshot["returns"][0]["entry_price"] == 100.0
    trace.append(_wire(snapshot))

    return b"\n".join(trace)


def test_program_snapshot_bytes():
    root = Path(__file__).resolve().parents[2]
    env = dict(os.environ, PYTHONHASHSEED="0", PYTHONUTF8="1", TZ="UTC")

    def capture(version):
        output = subprocess.check_output([sys.executable, "-B", __file__, version], cwd=root, env=env)
        prefix, marker, data = output.partition(b"SNAPSHOT=")
        assert marker and data, prefix
        return data

    # Shallow CI without the pinned object checks the entire ordered trace against its frozen digest.
    shallow = subprocess.check_output(["git", "rev-parse", "--is-shallow-repository"], cwd=root).strip()
    if os.environ.get("BASE") or shallow == b"false":
        expected = capture("baseline")
        actual = capture("candidate")
        for index, (left, right) in enumerate(zip(expected.splitlines(), actual.splitlines(), strict=True)):
            assert left == right, f"snapshot case {index}"
        assert actual == expected
        print(f"snapshot bytes={len(actual)} sha256={hashlib.sha256(actual).hexdigest()}")
    else:
        assert hashlib.sha256(capture("candidate")).hexdigest() == _TRACE_SHA256
