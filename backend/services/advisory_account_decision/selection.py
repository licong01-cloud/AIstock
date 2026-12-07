"""Persist role decisions through the existing Selection run storage contract."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date

from backend.services.selection_center.models import SelectionCandidate, SelectionMode, SelectionRun
from backend.services.selection_center.repository import SelectionCenterRepository
from backend.services.strategy_package.runtime_variant import canonical_json_sha256
from backend.services.trading_core.errors import DataUnavailableError
from .service import AdvisoryAccountDecisionService, DECISION_KEY
from .source_plan import live_source_plan


def run_account_selection(
    *, package_id, program, trade_date: date, data_source, config, selection_service, decision_service=None
):
    from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
    from .contracts import require_account_binding

    service = decision_service or AdvisoryAccountDecisionService(
        package_repository=selection_service.package_repository
    )
    signal_policy = config.get("advisory_recommendation_policy_version") == "advisory_recommendation_signal_v1"
    if signal_policy:
        from .signal import ensure_live_signal_binding
        config = ensure_live_signal_binding(manifest=service.packages.get(package_id).current_manifest(),
            config=config, repository=service.packages, program_id=program.program_id, target_count=program.target_count)
    manifest, _, binding = service.resolve(package_id=package_id, config=config, target_count=program.target_count)
    dates = config["advisory_date_context"]
    cutoff = date.fromisoformat(dates["selection_as_of_trade_date"])
    clocks = SelectionSignalDayV1(cutoff, cutoff, trade_date)
    if signal_policy:
        from .signal import live_predecessor, live_snapshot
        strategy_binding_id = config["advisory_strategy_binding_version_id"]
        reader, previous, episodes = live_predecessor(program, clocks.target_trade_date, strategy_binding_id)
        snapshot_identity = canonical_json_sha256([previous.list_version_id if previous else None,
                                                   program.recommendation_policy_version, strategy_binding_id])
    else:
        snapshot = service.snapshots.load(binding=binding, clocks=clocks)
        snapshot_identity = snapshot.snapshot_sha256
    source_plan = live_source_plan(manifest=manifest, clocks=clocks, config=config)
    run_id = (
        "sel_adva_"
        + canonical_json_sha256(
            {
                "program": program.program_id,
                "snapshot": snapshot_identity,
                "binding": require_account_binding(config).model_dump(mode="json"),
                "source": source_plan["plan_hash"],
            }
        )[:32]
    )
    repository = selection_service.repository
    conn_factory = getattr(repository, "_conn_factory", None)
    if conn_factory is None:
        raise DataUnavailableError("Native role selections require the configured Selection transaction repository")
    with conn_factory() as conn, conn.cursor() as cur:
        cur.execute("SELECT 1 FROM selection.run WHERE run_id=%s", (run_id,))
        existing = cur.fetchone() is not None
    if existing:
        run = repository.get_run(run_id)
        if run.status.value != "SUCCEEDED" or DECISION_KEY not in run.runtime_config:
            raise DataUnavailableError(
                "Stored Advisory role selection is incomplete",
                context={"reason_code": "ADVISORY_ACCOUNT_SELECTION_INCOMPLETE"},
            )
        service.verify_receipt(run.runtime_config[DECISION_KEY])
        return run
    extra = {}
    if signal_policy:
        prepared = service.prepare(manifest=manifest, source_plan=source_plan, clocks=(clocks,))
        snapshot = live_snapshot(reader=reader, program=program, binding=binding, clocks=clocks,
                                 previous=previous, episodes=episodes, prepared=prepared,
                                 strategy_binding_version_id=strategy_binding_id)
        extra = {"prepared": prepared, "recommendation_snapshot": snapshot}
    decision = service.decide(package_id=package_id, config=config, source_plan=source_plan, clocks=clocks,
                              target_count=program.target_count, **extra)
    ranking = sorted(decision.main_scores, key=lambda s: (-decision.main_scores[s], s))
    ranks = {symbol: i for i, symbol in enumerate(ranking, 1)}
    scope = (set(decision.plan.candidate_pool) if signal_policy else
             set(decision.plan.ranked_top) | (set(snapshot.holdings) & set(ranking)))
    rows = [
        SelectionCandidate(
            symbol=s,
            rank=ranks[s],
            score=decision.main_scores[s],
            component_scores={
                "main_lstm_2026": decision.main_scores[s],
                "last_buy_lstm_2024": decision.last_buy_scores.get(s),
            },
            reason="ROLE_SEPARATED_ACCOUNT_DECISION",
        )
        for s in ranking
        if s in scope
    ]
    run = SelectionRun(
        run_id=run_id,
        mode=SelectionMode.SINGLE_PACKAGE,
        trade_date=trade_date,
        data_source=data_source,
        package_ids=[package_id],
        runtime_config={**config, DECISION_KEY: decision.receipt},
        package_results={package_id: rows},
        aggregate_results=rows,
        excluded_results={package_id: []},
        manifest_sha256_by_package={package_id: manifest.manifest_sha256},
    )
    # The model work is outside the transaction. Only the short write/readback
    # is serialized; exact concurrent requests do not append duplicate rows.
    with conn_factory() as conn:

        @contextmanager
        def same_transaction():
            yield conn

        native = SelectionCenterRepository(conn_factory=same_transaction)
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (run_id,))
            cur.execute("SELECT runtime_config FROM selection.run WHERE run_id=%s", (run_id,))
            found = cur.fetchone()
        if found is not None:
            if found[0].get(DECISION_KEY, {}).get("receipt_sha256") != decision.receipt["receipt_sha256"]:
                raise DataUnavailableError(
                    "Concurrent Advisory role selection produced a different decision",
                    context={"reason_code": "ADVISORY_ACCOUNT_DECISION_CONFLICT"},
                )
            return native.get_run(run_id)
        native.create_run(run)
        return native.complete_run(run)
