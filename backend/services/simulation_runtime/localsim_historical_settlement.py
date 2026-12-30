"""Close status metadata only, never advance or reproject a crossed LocalSIM day."""

from dataclasses import asdict, is_dataclass
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP

import psycopg2.extras

from backend.services.simulation_execution.localsim.economic import canonical_local_sim_json_value
from backend.services.trading_core.errors import DataUnavailableError
from backend.services.trading_core.models import Fill, RunStatus

from .models import LocalSimProjectionOutboxStatus, SimulationDailyRunStatus, canonical_json_sha256


CARRIER = "localsim_historical_settlement_v1"


def conflict(run, detail):
    return DataUnavailableError(
        "Historical LocalSIM settlement proof is incomplete or changed",
        context={"reason_code": "LOCALSIM_HISTORICAL_SUCCESSOR_CONFLICT", "run_id": run.run_id, "detail": detail},
    )


def has_settlement(run):
    raw = run.run_payload_json.get(CARRIER)
    if not isinstance(raw, dict):
        return False
    body = dict(raw)
    digest = body.pop("audit_sha256", None)
    original = body.get("original")
    return (
        body.get("schema_version") == CARRIER
        and isinstance(original, dict)
        and original.get("run_id") == run.run_id
        and body.get("status") == run.status.value
        and digest == canonical_json_sha256(body)
    )


def projection_proof(run, plan, outbox, *, terminal: bool):
    payload = outbox.projection_payload
    persistence = run.run_payload_json.get("local_sim_persistence")
    snapshot = payload.get("account_snapshot")
    if (
        outbox.status != LocalSimProjectionOutboxStatus.PROJECTED
        or outbox.run_id != run.run_id
        or outbox.plan_id != plan.plan_id
        or not isinstance(persistence, dict)
        or persistence.get("terminal") is not terminal
        or payload.get("local_sim_persistence") != persistence
        or not isinstance(snapshot, dict)
        or snapshot.get("portfolio_id") != plan.portfolio_id
        or payload.get("portfolio_id") != plan.portfolio_id
        or payload.get("strategy_id") != run.strategy_id
        or payload.get("binding_id") != run.binding_id
        or payload.get("trade_date") != run.trade_date.isoformat()
        or payload.get("run_id") != run.run_id
        or payload.get("plan_id") != plan.plan_id
        or payload.get("economic_hash") != outbox.economic_hash
        or payload.get("final_paper_status") != ("SUCCEEDED" if terminal else "RUNNING")
        or payload.get("final_simulation_status") != ("SUCCEEDED" if terminal else "INTRADAY_RUNNING")
    ):
        raise conflict(run, "projection")
    return {
        "run_id": run.run_id,
        "trade_date": run.trade_date.isoformat(),
        "plan_id": plan.plan_id,
        "generation": outbox.generation,
        "outbox_id": outbox.outbox_id,
        "receipt_id": outbox.receipt_id,
        "economic_hash": outbox.economic_hash,
        "projection_payload_hash": outbox.projection_payload_hash,
        "snapshot_time": snapshot["snapshot_time"],
        "terminal": terminal,
    }


def _locked_facts(paper, cur, run):
    if cur is None:
        # The in-memory writer stores PositionLots (lot date), keyed by
        # run_id, without the SQL projection's separate session/mark columns.
        positions = [item.model_dump(mode="json") for item in paper.positions.get(run.run_id, ())]
        fills = [{"run_id": run.run_id, **row} for row in paper.list_fills_for_run(run.run_id)]
        cash = [{"run_id": run.run_id, **(asdict(item) if is_dataclass(item) else vars(item))}
                for item in paper.cash_entries.get(run.run_id, ())]
        return positions, fills, cash

    # The parent run is already locked FOR UPDATE, excluding new FK
    # references. Lock existing rows too, without filtering out wrong owners.
    cur.execute(
        """SELECT run_id, portfolio_id, trade_date, symbol, quantity, available_quantity,
                  avg_cost, market_price, market_value, metadata
           FROM paper_v2.positions WHERE run_id = %s ORDER BY symbol FOR UPDATE""", (run.run_id,),
    )
    positions = cur.fetchall()
    cur.execute(
        """SELECT run_id, fill_id, order_id, symbol, side, quantity, price, trade_time,
                  bar_time, reason, metadata, intended_price, fill_market_context
           FROM paper_v2.fills WHERE run_id = %s ORDER BY fill_id FOR UPDATE""", (run.run_id,),
    )
    fills = cur.fetchall()
    cur.execute(
        """SELECT run_id, portfolio_id, trade_date, fill_id, symbol, side, notional, fee, cash_delta, cash_after
           FROM paper_v2.cash_ledger WHERE run_id = %s AND fill_id IS NOT NULL ORDER BY fill_id FOR UPDATE""",
        (run.run_id,),
    )
    return positions, fills, cur.fetchall()


def _receipt_facts(run, proof):
    # Recovered workers persist deltas. The latest receipt alone need not
    # contain any of the fills already committed earlier in the session.
    receipts = run.run_payload_json["local_sim_economic_receipts_v1"]
    fills, cash = {}, {}
    for receipt in receipts.values():
        facts = receipt["economic_facts"]
        if (not receipt["receipt_hash"] or receipt["run_id"] != run.run_id or receipt["binding_id"] != run.binding_id
                or receipt["trade_date"] != run.trade_date.isoformat()
                or receipt["generation"] > proof["generation"]
                or any(facts[key] != receipt[key] for key in ("run_id", "binding_id", "trade_date", "plan_id"))):
            raise conflict(run, "economic receipt owner")
        for field, expected in (("fill_hashes", fills), ("cash_entry_hashes", cash)):
            for key, digest in facts[field].items():
                if not key or expected.setdefault(key, digest) != digest:
                    raise conflict(run, "conflicting economic receipts")
    if fills.keys() != cash.keys():
        raise conflict(run, "unpaired fill receipts")
    return receipts[proof["receipt_id"]]["economic_facts"]["position_hashes"], fills, cash


def _verify_positions(run, portfolio_id, payload, positions, hashes, *, sql):
    projected = {row["symbol"]: row for row in payload["positions"]}
    marks = {row["symbol"]: row["price"] for row in payload["marks"]}
    if (len(projected) != len(payload["positions"]) or len(positions) != len(projected)
            or projected.keys() != hashes.keys()):
        raise conflict(run, "position set")
    quantities = {}
    for row in positions:
        symbol, quantity = row["symbol"], row["quantity"]
        if symbol in quantities or symbol not in projected or type(quantity) is not int or quantity <= 0:
            raise conflict(run, "position identity or quantity")
        lot_date = row["trade_date"]
        if sql:
            price = marks[symbol]
            if (row["run_id"] != run.run_id or row["trade_date"] != run.trade_date
                    or row["market_price"] != price or row["market_value"] != quantity * price):
                raise conflict(run, "position owner, date or mark")
            lot_date = row["metadata"]["position_trade_date"]
        lot = {k: row[k] for k in ("portfolio_id", "symbol", "quantity", "available_quantity", "avg_cost")}
        lot["trade_date"] = lot_date
        if (row["portfolio_id"] != portfolio_id or lot != projected[symbol]
                or canonical_json_sha256(lot) != hashes[symbol]):
            raise conflict(run, "position projection")
        quantities[symbol] = quantity
    return quantities


def _matches_fill(row, digest, *, sql):
    fact = {key: row[key] for key in Fill.model_fields}
    if sql and (row["intended_price"] != fact["metadata"].get("intended_price")
                or row["fill_market_context"] != fact["metadata"].get("fill_market_context")):
        return False
    for key in ("trade_time", "bar_time"):
        if isinstance(fact[key], str):
            fact[key] = datetime.fromisoformat(fact[key])
    if canonical_json_sha256(canonical_local_sim_json_value(fact)) == digest:
        return True
    # TIMESTAMPTZ preserves the instant but not the writer's formatting.
    # The native minute clock can be Shanghai wall time or offset-aware.
    if sql and fact["trade_time"].tzinfo is not None:
        shanghai = timezone(timedelta(hours=8))
        for zone in (shanghai, UTC, None):
            converted = dict(fact)
            for key in ("trade_time", "bar_time"):
                if fact[key] is not None:
                    converted[key] = fact[key].astimezone(zone or shanghai).replace(tzinfo=zone)
            if canonical_json_sha256(canonical_local_sim_json_value(converted)) == digest:
                return True
    return False


def _verify_details(paper, cur, run, portfolio_id, proof):
    try:
        positions, fills, cash = _locked_facts(paper, cur, run)
        sql = cur is not None
        payload = run.run_payload_json["local_sim_projection_outbox_v1"]["projection_payload"]
        lots, fill_hashes, cash_hashes = _receipt_facts(run, proof)
        quantities = _verify_positions(run, portfolio_id, payload, positions, lots, sql=sql)
        ledger = {row["fill_id"]: row for row in cash}
        if (len(ledger) != len(cash) or len(fills) != len(ledger) or ledger.keys() != fill_hashes.keys()
                or {row["fill_id"] for row in fills} != ledger.keys()):
            raise conflict(run, "fill or cash set")
        for row in fills:
            key = row["fill_id"]
            entry = ledger[key]
            if (row["run_id"] != run.run_id or ("portfolio_id" in row and row["portfolio_id"] != portfolio_id)
                    or entry["run_id"] != run.run_id or entry["portfolio_id"] != portfolio_id
                    or entry["trade_date"] != run.trade_date or entry["symbol"] != row["symbol"]
                    or entry["side"] != row["side"] or not _matches_fill(row, fill_hashes[key], sql=sql)):
                raise conflict(run, "fill owner or economic content")
            fact = {k: entry[k] for k in ("portfolio_id", "trade_date", "fill_id", "symbol", "side")}
            for field in ("notional", "fee", "cash_delta", "cash_after"):
                amount = Decimal(str(entry[field]))
                fact[field] = amount.quantize(Decimal("0.01"))
                if fact[field] != amount:
                    raise conflict(run, "cash precision")
            notional = (Decimal(str(row["price"])) * row["quantity"]).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            if (fact["notional"] != notional
                    or canonical_json_sha256(canonical_local_sim_json_value(fact)) != cash_hashes[key]):
                raise conflict(run, "fill amount or cash receipt")
        proof["economic_details_sha256"] = canonical_json_sha256([lots, fill_hashes, cash_hashes])
        proof["verified_fill_count"] = len(fills)
        return quantities, fills
    except (ArithmeticError, AttributeError, KeyError, TypeError, ValueError) as exc:
        raise conflict(run, "invalid economic detail") from exc


def verify_carry(run, successor, portfolio_id, opening, closing, fills):
    prior = run.run_payload_json["local_sim_persistence"]
    basis = successor.run_payload_json.get("target_equity_basis")
    if (
        successor.status != SimulationDailyRunStatus.SUCCEEDED
        or successor.trade_date <= run.trade_date
        or (successor.strategy_id, successor.package_id, successor.manifest_sha256, successor.strategy_slot_id)
        != (run.strategy_id, run.package_id, run.manifest_sha256, run.strategy_slot_id)
        or not isinstance(basis, dict)
        or basis.get("strategy_id") != run.strategy_id
        or basis.get("binding_id") != successor.binding_id
        or basis.get("broker_backend") != "local_sim"
        or basis.get("source") != "paper_v2_portfolio_dynamic_equity"
        or basis.get("position_count") != prior.get("position_count")
        or basis.get("frozen_cash") != 0
        or basis.get("cash") is None
        or Decimal(str(basis["cash"])) != Decimal(str(prior["cash"]))
    ):
        raise conflict(run, "successor account or opening basis")
    expected = opening.copy()
    seen = set()
    for fill in fills:
        symbol, side, quantity = fill["symbol"], fill["side"], fill["quantity"]
        if fill["fill_id"] in seen or side not in ("BUY", "SELL") or type(quantity) is not int or quantity <= 0:
            raise conflict(run, "successor fills")
        seen.add(fill["fill_id"])
        expected[symbol] = expected.get(symbol, 0) + (quantity if side == "BUY" else -quantity)
    if len(opening) != prior["position_count"] or {k: v for k, v in expected.items() if v} != closing:
        raise conflict(run, "successor position bridge")
    return {
        "portfolio_id": portfolio_id,
        "cash": prior["cash"],
        "position_count": prior["position_count"],
        "opening_quantities_sha256": canonical_json_sha256(opening),
        "successor_fill_count": len(seen),
        "successor_basis_sha256": canonical_json_sha256(basis),
    }


def _check_locked_row(run, current, paper, proof, portfolio_id, expected_status):
    if (
        current != run
        or paper["portfolio_id"] != portfolio_id
        or paper["trade_date"] != run.trade_date
        or paper["status"] != expected_status.value
    ):
        raise conflict(run, "concurrent run change")
    snapshot = run.run_payload_json["local_sim_projection_outbox_v1"]["projection_payload"]["account_snapshot"]
    if paper["snapshot_time"] != datetime.fromisoformat(snapshot["snapshot_time"]) or any(
        Decimal(str(paper[k])) != Decimal(str(snapshot[k])) for k in ("cash", "market_value", "nav")
    ):
        raise conflict(run, "snapshot values")
    metadata = paper["metadata"]
    if (
        metadata.get("local_sim_outbox_id") != proof["outbox_id"]
        or metadata.get("local_sim_generation") != proof["generation"]
        or metadata.get("local_sim_economic_hash") != proof["economic_hash"]
        or metadata.get("projection_payload_hash") != proof["projection_payload_hash"]
        or metadata.get("terminal") is not proof["terminal"]
    ):
        raise conflict(run, "snapshot")


def commit_status(repository, paper, *, run, portfolio_id, evidence, successor=None):
    """Use the economic writer lock and one transaction for both status changes."""
    sealed = successor is not None
    status = SimulationDailyRunStatus.FAILED_TERMINAL if sealed else SimulationDailyRunStatus.SUCCEEDED
    paper_status = RunStatus.FAILED if sealed else RunStatus.SUCCEEDED
    evidence = {**evidence, "status": status.value, "paper_status": paper_status.value}
    checks = [(run, evidence["original"], RunStatus.RUNNING)]
    if sealed:
        checks.append((successor, evidence["successor"], RunStatus.SUCCEEDED))

    def verified_patch(cur):
        opening, _ = _verify_details(paper, cur, run, portfolio_id, evidence["original"])
        if sealed:
            closing, fills = _verify_details(paper, cur, successor, portfolio_id, evidence["successor"])
            evidence["carry"] = verify_carry(run, successor, portfolio_id, opening, closing, fills)
        evidence["audit_sha256"] = canonical_json_sha256(evidence)
        return {CARRIER: evidence, "last_stage": status.value}, evidence if sealed else None

    with repository.local_sim_economic_transaction_scope(), paper.local_sim_economic_transaction(run.run_id) as conn:
        if conn is None:
            for expected, proof, expected_status in checks:
                row = paper.get_run(expected.run_id).model_dump(mode="python")
                row.update(paper.snapshots[expected.run_id].model_dump(mode="python"))
                row["metadata"] = paper.snapshot_metadata.get((portfolio_id, expected.trade_date), {})
                _check_locked_row(
                    expected,
                    repository.get_simulation_daily_run(expected.run_id),
                    row,
                    proof,
                    portfolio_id,
                    expected_status,
                )
            patch, error = verified_patch(None)
            paper.update_run_status(paper.get_run(run.run_id), paper_status, error=error)
            repository.update_simulation_daily_run(
                run.run_id, status=status, payload_patch=patch, payload_unset=None if sealed else ("submit_failure",)
            )
        else:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                for expected, proof, expected_status in checks:
                    cur.execute(
                        """SELECT d.*, r.portfolio_id, r.status AS paper_status, s.metadata,
                                  s.cash, s.market_value, s.nav, s.snapshot_time
                           FROM paper_v2.simulation_daily_run d JOIN paper_v2.run r USING (run_id, trade_date)
                           JOIN paper_v2.daily_snapshots s USING (run_id, trade_date, portfolio_id)
                           WHERE d.run_id = %s FOR UPDATE OF d, r, s""",
                        (expected.run_id,),
                    )
                    row = cur.fetchone()
                    if not row:
                        raise conflict(expected, "missing economic projection")
                    _check_locked_row(
                        expected,
                        repository._daily_run_from_row(row),
                        {**row, "status": row["paper_status"]},
                        proof,
                        portfolio_id,
                        expected_status,
                    )
                patch, error = verified_patch(cur)
                cur.execute(
                    """UPDATE paper_v2.run SET status = %s, completed_at = now(), error_json = %s
                       WHERE run_id = %s AND status = 'RUNNING'""",
                    (paper_status.value, psycopg2.extras.Json(error) if error else None, run.run_id),
                )
                if cur.rowcount != 1:
                    raise conflict(run, "paper CAS")
                cur.execute(
                    """UPDATE paper_v2.simulation_daily_run SET status = %s, updated_at = now(),
                       run_payload_json = (run_payload_json - %s::text[]) || %s::jsonb
                       WHERE run_id = %s AND status = %s""",
                    (
                        status.value,
                        [] if sealed else ["submit_failure"],
                        psycopg2.extras.Json(patch),
                        run.run_id,
                        run.status.value,
                    ),
                )
                if cur.rowcount != 1:
                    raise conflict(run, "simulation CAS")
    return {
        "run_id": run.run_id,
        "trade_date": run.trade_date.isoformat(),
        "strategy_id": run.strategy_id,
        "broker_backend": run.broker_backend.value,
        "previous_status": run.status.value,
        "status": status.value,
        "reason_code": evidence["reason_code"],
        "cross_day_terminalization": True,
        "durable_generation_readback": True,
        "durable_minute_loop_advanced": False,
    }
