from datetime import date
from types import SimpleNamespace

import pytest

from backend.services.advisory_account_decision.signal import select_signals
from backend.services.strategy_package.r2719_policy import GraphPair


def parameters():
    return {"topk": 10, "max_n_drop": 5, "min_n_drop": 0, "enable_dynamic_ndrop": True,
            "threshold_method": "fixed", "min_improvement": 0.01}


def test_role_membership_uses_no_cash_or_share_inputs_and_never_inherits_paused_residual():
    scores = {f"{i:06d}.SZ": 1 - i / 100 for i in range(1, 31)}
    previous = {f"{i:06d}.SZ" for i in range(6, 16)}
    plan = select_signals(scores=scores, last_buy_scores=scores, previous_symbols=previous,
        blocked_symbols={"000006.SZ"}, signal_date=date(2026, 2, 5), params=parameters(), graph_pair=lambda pair: None)
    assert len(plan.selected_symbols) == 10
    assert "000006.SZ" not in plan.selected_symbols
    assert len(plan.voluntary_sells) <= 5
    assert plan.orders == ()


def test_last_buy_model_and_graph_sell_votes_are_preserved():
    scores = {f"{i:06d}.SZ": 1 - i / 100 for i in range(1, 31)}
    previous = {f"{i:06d}.SZ" for i in range(6, 16)}
    params = {**parameters(), "max_n_drop": 2, "enable_dynamic_ndrop": False}
    # Ten ranked names, five unheld names, two buy seats: the second model
    # compares the last natural seat against the next eligible top candidate.
    last = {**scores, "000002.SZ": -1, "000003.SZ": 2}
    plain = select_signals(scores=scores, last_buy_scores=last, previous_symbols=previous,
        blocked_symbols=set(), signal_date=date(2026, 2, 5), params=params, graph_pair=lambda pair: None)
    graph = select_signals(scores=scores, last_buy_scores=last, previous_symbols=previous,
        blocked_symbols=set(), signal_date=date(2026, 2, 5), params=params,
        graph_pair=lambda pair: GraphPair(((1, 0), (1, 0), (1, 0)), None))
    assert "000003.SZ" in plain.buy_candidates and "000002.SZ" not in plain.buy_candidates
    assert plain.sell_pair is not None
    assert plain.sell_pair[0] in plain.voluntary_sells
    assert plain.sell_pair[1] in graph.voluntary_sells
    assert len(graph.selected_symbols) == len(plain.selected_symbols) == 10


def test_empty_logical_book_can_fill_ten_and_exact_retry_is_deterministic():
    scores = {f"{i:06d}.SZ": 1 / i for i in range(1, 21)}
    args = dict(scores=scores, last_buy_scores=scores, previous_symbols=set(), blocked_symbols=set(),
                signal_date=date(2026, 2, 5), params=parameters(), graph_pair=lambda pair: None)
    first, retry = select_signals(**args), select_signals(**args)
    assert first == retry
    assert len(first.selected_symbols) == 10


@pytest.mark.parametrize("changed", [None, "partition", "pit", "missing_proof", "pair"])
def test_native_signal_entry_uses_proven_identity_across_role_phases(monkeypatch, changed):
    from backend.services.advisory_account_decision.service import AdvisoryAccountDecisionService
    from backend.services.advisory_account_decision.signal import snapshot_from_state
    from backend.services.advisory_historical_range import input_source_plan as sources
    from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
    from backend.services.advisory_list_transition import AdvisoryTransitionEpisodeV1
    from backend.services.strategy_package.account_decision_input_identity import KEY
    from backend.services.trading_core.errors import DataUnavailableError
    from backend.tests.advisory_account_decision.test_contracts import account_binding
    from backend.tests.strategy_package.test_account_decision_input_identity import receipt

    binding = account_binding()
    clock = SelectionSignalDayV1(date(2026, 12, 2), date(2026, 12, 2), date(2026, 12, 2))
    route = {"source": "DATABASE", "file_binding_hash": None}
    monkeypatch.setattr(sources, "resolve_prediction_source", lambda *_: route)
    hashes = {"source_routes_sha256": sources.digest([route])}
    scores = {f"{i:06d}.SZ": 1-i/100 for i in range(1, 31)}
    before = {**receipt(**hashes), "phase": "lstm", "file_binding_hash": None,
              "source_members": {"2026-12-02": list(scores)}}
    after = {**receipt(revision="b"*64, **hashes), "phase": "graph", "file_binding_hash": None}
    if changed == "partition":
        after[KEY]["partition_versions"][-1]["data_revision"] += 1
    elif changed == "pit":
        after[KEY]["universe_window_sha256"] = "5"*64
    elif changed == "missing_proof":
        after.pop(KEY)

    class Worker:
        def run_roles(self, *, graph_pair=None, **kwargs):
            if graph_pair is None:
                return {"request_sha256": "7"*64, "receipt": before,
                        "days": {"2026-12-02": {"main_lstm_2026": scores, "last_buy_lstm_2024": scores}}}
            return {"request_sha256": "8"*64, "receipt": after,
                    "pair": list(reversed(graph_pair)) if changed == "pair" else list(graph_pair),
                    "graph": {"residuals": [[1, 0]]*3, "breadth": None}}

    service = AdvisoryAccountDecisionService(package_repository=object(), snapshots=object(), worker=Worker())
    manifest = SimpleNamespace(package_id=binding.package_id, manifest_sha256=binding.manifest_sha256)
    variant = SimpleNamespace(variant_config={"portfolio_policy": {"topk": 10},
        "strategy_config": {"params": {**parameters(), "enable_dynamic_ndrop": False, "max_n_drop": 2}}})
    service.resolve = lambda **kwargs: (manifest, variant, binding)
    episodes = [AdvisoryTransitionEpisodeV1(episode_id=f"episode-{i}", symbol=f"{i:06d}.SZ",
        entry_signal_date=date(2026, 11, 20), effective_entry_date=date(2026, 11, 23),
        entry_price=10, entry_rank=i) for i in range(6, 16)]
    snapshot = snapshot_from_state(binding=binding, clocks=clock, episodes=episodes,
        market={s: {"close": 10, "suspended": False} for s in scores}, source_id="own-recommendations")
    plan = {"plan_hash": "6"*64}
    prepared = service.prepare(manifest=manifest, source_plan=plan, clocks=(clock,))
    args = dict(package_id=binding.package_id,
        config={"advisory_recommendation_policy_version": "advisory_recommendation_signal_v1"},
        source_plan=plan, clocks=clock, target_count=10, prepared=prepared, recommendation_snapshot=snapshot)
    if changed:
        with pytest.raises(DataUnavailableError):
            service.decide(**args)
    else:
        decision = service.decide(**args)
        assert len(decision.plan.selected_symbols) == 10 and decision.plan.orders == ()
        service.verify_receipt(decision.receipt)
