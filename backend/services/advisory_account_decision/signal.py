"""R2719 recommendation signals from Advisory's own previous membership.

No cash, share quantity, fills, or simulated account are read or invented.
The frozen models and the native dropout/role comparisons are reused; this
is a separately versioned recommendation policy, not an account backtest.
"""
from dataclasses import asdict, dataclass
from math import isfinite

from backend.services.advisory_historical_range.canonical import canonical_json_sha256, canonicalize
from backend.services.advisory_list_transition import SIGNAL_RECOMMENDATION_POLICY
from backend.services.advisory_signal_policy import is_tracking
from backend.services.strategy_package.r2719_policy import (
    GraphPair, R2719_BUY_START, choose_last_buy, replace_voluntary_sell,
)
from backend.services.strategy_package.runtime_variant import canonical_json_sha256 as role_payload_sha256
from backend.services.trading_core.errors import DataUnavailableError


@dataclass(frozen=True)
class SignalSnapshot:
    account_id: str
    package_id: str
    manifest_sha256: str
    source_snapshot_id: str
    decision_date: str
    data_cutoff: str
    target_trade_date: str
    holdings: dict
    prior_episodes: tuple
    market: dict
    program_id: str | None = None
    previous_list_version_id: str | None = None
    strategy_binding_version_id: str | None = None
    source_kind: str = "RECOMMENDATION_STATE"
    owner_scope: str = "ADVISORY"

    @property
    def snapshot_sha256(self):
        return canonical_json_sha256(asdict(self))

    def model_dump(self, **_):
        return canonicalize({**asdict(self), "snapshot_sha256": self.snapshot_sha256})


@dataclass(frozen=True)
class SignalPlan:
    selected_symbols: tuple
    ranked_top: tuple
    candidate_pool: tuple
    voluntary_sells: tuple
    sell_pair: tuple | None
    buy_candidates: tuple
    orders: tuple = ()


def snapshot_from_state(*, binding, clocks, episodes, market, source_id,
                        program_id=None, previous_list_version_id=None, strategy_binding_version_id=None):
    if len({e.symbol for e in episodes}) != len(episodes):
        raise DataUnavailableError("Advisory recommendation predecessor contains duplicate symbols")
    prior = tuple(canonicalize(asdict(e)) for e in episodes)
    holdings = {e.symbol: {"rank": e.current_rank, "score": e.current_score}
                for e in episodes if not is_tracking(e) and not market.get(e.symbol, {}).get("suspended")}
    return SignalSnapshot(binding.account_id, binding.package_id, binding.manifest_sha256,
                          source_id, str(clocks.decision_date), str(clocks.data_cutoff),
                          str(clocks.target_trade_date), holdings, prior, canonicalize(market),
                          program_id, previous_list_version_id, strategy_binding_version_id)


def select_signals(*, scores, last_buy_scores, previous_symbols, blocked_symbols,
                   signal_date, params, graph_pair):
    """Use native one-seat role changes on a bounded recommendation set."""
    from backend.services.strategy_package.r2719_account_decision import _dropout

    ranking = tuple(sorted(scores, key=lambda s: (-scores[s], s)))
    eligible = tuple(s for s in ranking if s not in blocked_symbols)
    topk = int(params["topk"])
    top = eligible[:topk]
    # _dropout reads only the mapping keys, not account quantities. Passing
    # presence values preserves that function without synthetic share lots.
    previous = set(previous_symbols) & scores.keys() - set(blocked_symbols)
    candidates, sells, buys = _dropout(ranked_top=top, scores=scores,
                                      holdings=dict.fromkeys(sorted(previous)), topk=topk, params=params)
    chosen = set(sells)
    alternate = set(candidates) - chosen
    pair = ((min(chosen, key=lambda s: (-scores[s], s)), min(alternate, key=lambda s: (scores[s], s)))
            if chosen and alternate else None)
    voluntary = replace_voluntary_sell(sells, pair, signal_date=signal_date,
                                       pair_features=graph_pair(pair) if pair else None)
    buys = list(buys)
    if signal_date >= R2719_BUY_START and buys:
        replacement = next((s for s in top if s not in previous and s not in buys), None)
        if replacement is not None:
            buys[-1] = choose_last_buy(buys[-1], replacement, last_buy_scores)
    selected = (previous - set(voluntary)) | set(buys)
    # Pauses and existing deficits are refilled without using extra voluntary
    # exits. The selector never relies on proceeds from an assumed sale.
    for symbol in eligible:
        if len(selected) >= topk:
            break
        if symbol not in voluntary:
            selected.add(symbol)
    if len(selected) > topk:
        raise DataUnavailableError("Advisory recommendation predecessor exceeds its frozen target")
    return SignalPlan(tuple(s for s in ranking if s in selected), top,
                      tuple(dict.fromkeys((*eligible[:max(50, topk)], *sorted(previous_symbols)))),
                      tuple(voluntary), pair, tuple(buys))


def decide_signal(service, *, manifest, variant, binding, snapshot, source_plan, clocks, prepared=None):
    from .service import AdvisoryAccountDecision

    result = prepared if prepared is not None else service.prepare(manifest=manifest, source_plan=source_plan,
                                                                   clocks=(clocks,))
    prediction = result["advisory_prediction_binding"]
    if (prediction["manifest_sha256"] != manifest.manifest_sha256
            or prediction["source_plan_sha256"] != source_plan["plan_hash"]
            or clocks.to_dict() not in prediction["clocks"]
            or prediction["worker_result_sha256"] != role_payload_sha256(
                {k: v for k, v in result.items() if k != "advisory_prediction_binding"})):
        raise DataUnavailableError("Advisory recommendation roles differ from their frozen prediction binding")
    day = result["days"][str(clocks.decision_date)]
    main, last = day["main_lstm_2026"], day["last_buy_lstm_2024"]
    members = result["receipt"]["source_members"][str(clocks.data_cutoff)]
    if not main or any(not isfinite(v) for v in main.values()) or not set(main) <= set(members):
        raise DataUnavailableError("Advisory recommendation scores lack valid dated PIT membership")
    graph_receipt = None

    def graph(pair):
        nonlocal graph_receipt
        observed = service.worker.run_roles(manifest=manifest, plan=source_plan, clocks=(clocks,), graph_pair=pair)
        service._verify_input_receipt(observed, source_plan, (clocks,), phase="graph")
        before, after = result["receipt"], observed["receipt"]
        if (observed.get("pair") != list(pair) or before["source"] != after["source"]
                or before["source"] == "DATABASE" and (
                    before.get("database_revision") is None
                    or before["database_revision"] != after.get("database_revision"))):
            raise DataUnavailableError("Advisory graph comparison changed pair or source revision")
        graph_receipt = {"request_sha256": observed["request_sha256"], "pair": list(pair),
                         "input_receipt": {k: v for k, v in after.items() if k != "source_members"},
                         "graph": observed["graph"]}
        value = observed["graph"]
        return GraphPair(tuple(tuple(x) for x in value["residuals"]),
                         tuple(value["breadth"]) if value["breadth"] is not None else None) if value else None

    blocked = {s for s in main if snapshot.market.get(s, {}).get("suspended")
               or not snapshot.market.get(s, {}).get("close")}
    params = {**variant.variant_config["strategy_config"]["params"],
              "topk": variant.variant_config["portfolio_policy"]["topk"]}
    top = sorted(main, key=lambda s: (-main[s], s))[:params["topk"]]
    missing = [s for s in top if not snapshot.market.get(s, {}).get("suspended")
               and not snapshot.market.get(s, {}).get("close")]
    if missing:
        raise DataUnavailableError("Advisory role recommendation lacks verified close/suspension facts",
                                   context={"reason_code": "ADVISORY_SIGNAL_MARKET_INPUT_MISSING", "symbols": missing})
    native = select_signals(scores=main, last_buy_scores=last, previous_symbols=set(snapshot.holdings),
                            blocked_symbols=blocked, signal_date=clocks.data_cutoff, params=params, graph_pair=graph)
    receipt = {
        "schema_version": "advisory_account_decision_receipt_v1",
        "recommendation_policy_version": SIGNAL_RECOMMENDATION_POLICY,
        "decision_method": "r2719_role_separated", "package_id": manifest.package_id,
        "manifest_sha256": manifest.manifest_sha256, "binding": binding.model_dump(mode="json"),
        "snapshot": snapshot.model_dump(), "clocks": clocks.to_dict(), "source_plan_sha256": source_plan["plan_hash"],
        "role_request_sha256": result["request_sha256"], "role_scores_sha256": role_payload_sha256(day),
        "source_receipt": {k: v for k, v in result["receipt"].items() if k != "source_members"},
        "pit_universe_count": len(members), "pit_universe_sha256": canonical_json_sha256(sorted(members)),
        "graph_lookup": graph_receipt, "plan": asdict(native),
        "execution_evidence_level": "RECOMMENDATION_SIGNAL_ONLY_NO_ACCOUNT_ORDERS",
    }
    receipt["receipt_sha256"] = canonical_json_sha256(receipt)
    return AdvisoryAccountDecision(snapshot, native, dict(main), dict(last), receipt)


def verify_signal_snapshot(receipt, binding, clocks):
    raw = dict(receipt["snapshot"])
    digest = raw.pop("snapshot_sha256")
    if digest != canonical_json_sha256(raw):
        raise DataUnavailableError("Advisory recommendation snapshot hash changed")
    snapshot = SignalSnapshot(**raw)
    if snapshot.program_id and not snapshot.strategy_binding_version_id:
        raise DataUnavailableError("Live recommendation snapshot lacks its strategy binding identity")
    if ((snapshot.account_id, snapshot.package_id, snapshot.manifest_sha256)
            != (binding.account_id, binding.package_id, binding.manifest_sha256)
            or (snapshot.decision_date, snapshot.data_cutoff, snapshot.target_trade_date)
            != (str(clocks.decision_date), str(clocks.data_cutoff), str(clocks.target_trade_date))
            or snapshot.owner_scope != "ADVISORY" or snapshot.source_kind != "RECOMMENDATION_STATE"):
        raise DataUnavailableError("Advisory recommendation snapshot belongs to another binding or clock")
    return snapshot


def live_predecessor(program, target_date, strategy_binding_version_id):
    from backend.services.advisory_program import AdvisoryProgramService
    from backend.services.advisory_signal_policy import previous_signal_episodes
    reader = AdvisoryProgramService()
    previous = next((v for v in reader.repository.list_versions(program.program_id, limit=100, offset=0)
                     if v.version_status == "PUBLISHED" and v.trade_date < target_date
                     and v.binding_version_id == strategy_binding_version_id), None)
    items = reader.repository.list_version_items(previous.list_version_id) if previous else []
    episodes = previous_signal_episodes(previous, items, reader.active_episode_objects(program.program_id))
    return reader, previous, episodes


def ensure_live_signal_binding(*, manifest, config, repository, program_id, target_count):
    if config.get("advisory_account_decision"):
        return dict(config)
    from .replay_config import freeze_replay_account_config, REPLAY_KEY
    # Reuse the existing exact signed-profile/variant lookup, then retain only
    # the model identity. A signal stream has no initial cash or share book.
    bound = freeze_replay_account_config(manifest=manifest, config=config, repository=repository,
        identity=["LIVE_ADVISORY_SIGNAL", program_id, manifest.manifest_sha256], target_count=target_count)
    stream = "advsig_" + canonical_json_sha256([program_id, manifest.manifest_sha256])[:32]
    bound["advisory_account_decision"].update(account_id=stream, snapshot_stream_id=stream)
    bound.pop(REPLAY_KEY, None)
    bound["advisory_recommendation_policy_version"] = SIGNAL_RECOMMENDATION_POLICY
    return bound


def live_snapshot(*, reader, program, binding, clocks, previous, episodes, prepared, strategy_binding_version_id):
    scores = prepared["days"][str(clocks.decision_date)]["main_lstm_2026"]
    symbols = set(sorted(scores, key=lambda s: (-scores[s], s))[:max(50, program.target_count)]) | {e.symbol for e in episodes}
    marks = reader.load_forward_market_marks(symbols=sorted(symbols), target_trade_date=clocks.data_cutoff,
                                             signal_policy=True)
    market = {s: {"close": m.signal_close, "suspended": m.suspended} for s, m in marks.items()}
    return snapshot_from_state(binding=binding, clocks=clocks, episodes=episodes, market=market,
        source_id="sigsrc_" + canonical_json_sha256([program.program_id, str(clocks.target_trade_date),
            previous.list_version_id if previous else None])[:32], program_id=program.program_id,
        previous_list_version_id=previous.list_version_id if previous else None,
        strategy_binding_version_id=strategy_binding_version_id)
