"""Shared deterministic static fixtures for manual_offline_sim tests (zero live/DB contact)."""

from __future__ import annotations

from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Mapping

from backend.services.manual_offline_sim.contracts import BaseRuleContractV1
from backend.services.manual_offline_sim.data_pit_adapter import ObservedMinuteBar
from backend.services.manual_offline_sim.security_identity import (
    SecurityRegistryEntry,
    TradeDateSecurityRegistry,
)
from backend.services.manual_offline_sim.shared_capacity_matcher import MatcherOrder
from backend.services.qe_archive.models import RunSourceRecord, sha256_json
from backend.services.qe_archive.payload_extractor import QEArchivePayloadExtractor
from backend.services.qe_archive.verified_readback import (
    manual_records,
    committed_readback_sha256,
    verify_committed_archive,
)
from backend.services.trading_core.models import OrderSide


CST = timezone(timedelta(hours=8))


def make_base_contract(
    *,
    contract_id: str = "BASE_ROOT_R2719_QE_HMM_V2_20261130_V1",
    date_start: date = date(2026, 1, 6),
    date_end: date = date(2026, 11, 30),
) -> BaseRuleContractV1:
    return BaseRuleContractV1(
        contract_id=contract_id,
        dataset_release="qe_hmm_full_v2_20261130",
        dataset_manifest_sha256="f003224d" + "0" * 56,
        upstream_selection_sha256="1" * 64,
        date_start=date_start,
        date_end=date_end,
        security_registry_sha256="2" * 64,
        corporate_action_asset_sha256="3" * 64,
    )


def make_registry() -> TradeDateSecurityRegistry:
    return TradeDateSecurityRegistry(
        [
            SecurityRegistryEntry(symbol="002840.SZ", exchange="SZ", list_date=date(2017, 1, 1)),
            SecurityRegistryEntry(symbol="002591.SZ", exchange="SZ", list_date=date(2011, 1, 1)),
            SecurityRegistryEntry(symbol="600519.SH", exchange="SH", list_date=date(2001, 8, 27)),
            SecurityRegistryEntry(symbol="688001.SH", exchange="SH", list_date=date(2019, 7, 22)),
        ]
    )


def make_bar(
    day: date,
    hh: int,
    mm: int,
    *,
    symbol: str = "002840.SZ",
    low: str = "10.00",
    high: str = "10.40",
    close: str = "10.20",
    volume: int = 100_000,
    amount: str | None = None,
    up_limit: str = "11.00",
    down_limit: str = "9.00",
    source_id: str = "frozen_static_fixture_v1",
    receipt_offset_sec: int = 2,
    avail_offset_sec: int = 2,
    is_suspended: bool = False,
) -> ObservedMinuteBar:
    start = datetime(day.year, day.month, day.day, hh, mm, 0, tzinfo=CST)
    end = start + timedelta(minutes=1)
    amt = Decimal(amount) if amount is not None else Decimal(close) * Decimal(volume)
    return ObservedMinuteBar(
        symbol=symbol, trade_date=day, bar_start=start, bar_end=end,
        open=Decimal(close), high=Decimal(high), low=Decimal(low), close=Decimal(close),
        volume=volume, amount=amt, up_limit=Decimal(up_limit), down_limit=Decimal(down_limit),
        actual_receipt_at=end + timedelta(seconds=receipt_offset_sec),
        source_available_at=end + timedelta(seconds=avail_offset_sec),
        agreed_delay_sec=5, source_id=source_id,
        raw_bin_ref=f"fixture://{symbol}/{hh:02d}{mm:02d}", is_suspended=is_suspended,
    )


def make_order(
    order_id: str,
    *,
    account_id: str = "ACC_02",
    symbol: str = "002840.SZ",
    side: OrderSide = OrderSide.BUY,
    qty: int = 500,
    remaining_qty: int | None = None,
    limit_price: str = "10.20",
    effective_at: datetime,
    plan_order: int = 1,
    is_early_board: bool = False,
    is_recovered: bool = False,
    unreconciled_competing: bool = False,
    competing_deduction: int = 0,
) -> MatcherOrder:
    return MatcherOrder(
        order_id=order_id, parent_order_id=f"p_{order_id}", account_id=account_id,
        symbol=symbol, side=side, original_qty=qty,
        remaining_qty=qty if remaining_qty is None else remaining_qty,
        limit_price=Decimal(limit_price), order_effective_at=effective_at,
        frozen_plan_order=plan_order, is_early_board_order=is_early_board,
        is_recovered_order=is_recovered,
        unreconciled_competing_blocks_order=unreconciled_competing,
        competing_reconciled_deduction_qty=competing_deduction,
    )


class InMemoryQEArchiveRepo:
    """In-memory repository double (ZERO DB/TRUNCATE contact) exercising real verified_readback logic."""

    def __init__(self, database_name: str = "aistock_dev") -> None:
        self.database_name = database_name
        self.runs: dict[tuple[str, str, str, str | None], dict[str, Any]] = {}
        self.readback_hashes: dict[str, str] = {}
        self.terminals: dict[tuple[str, str, str, str | None], dict[str, Any]] = {}

    @staticmethod
    def terminal_history_id(source: RunSourceRecord) -> str:
        return "qear_hist_" + sha256_json(
            ["terminal-v1", source.source_system, source.source_type, source.source_id, source.source_sub_id]
        )[:24]

    def store_completed(self, raw_payload: Mapping[str, Any]) -> dict[str, Any]:
        ex = QEArchivePayloadExtractor().extract(raw_payload)
        observed = {
            "logical_experiment_id": ex.run.logical_experiment_id, "status": ex.run.status,
            "research_valid": ex.run.research_valid, "archived_at": datetime(2026, 5, 12, 16, 0, 0, tzinfo=CST),
            "task_id": ex.run.task_id, "source_metadata": dict(ex.source.metadata or {}),
            "database_name": self.database_name, "observed_at": datetime(2026, 5, 12, 16, 0, 1, tzinfo=CST),
            "factor_count": ex.run.factor_count, "config_capture_complete": ex.config.config_capture_complete,
            "config_sha256": ex.config.config_sha256, "canonical_config": dict(ex.config.canonical_config),
            "factor_list": list(ex.config.factor_list or []),
            "manual_records": {table: [row] for table, row in manual_records(ex).items()},
            "metrics": [
                {
                    "metric_key": m.metric_key, "metric_scope": m.metric_scope,
                    "period_start": m.period_start, "period_end": m.period_end,
                    "horizon": m.horizon, "freq": m.freq, "value_num": m.value_num,
                    "value_text": m.value_text, "value_json": m.value_json,
                }
                for m in ex.metrics
            ],
            "raw_payloads": [
                {
                    "payload_type": p.payload_type,
                    "payload_sha256": p.payload_sha256 or sha256_json(p.payload_json),
                    "payload_json": deepcopy(p.payload_json), "payload_text": p.payload_text,
                }
                for p in ex.raw_payloads
            ],
        }
        ver = verify_committed_archive(ex, observed)
        assert ver["passed"], f"verify_committed_archive failed: {ver}"
        key = (ex.source.source_system, ex.source.source_type, ex.source.source_id, ex.source.source_sub_id)
        self.runs[key] = observed
        self.readback_hashes[ex.run.run_id] = committed_readback_sha256(observed)
        return {"run_id": ex.run.run_id, "source": ex.source, "observed": observed}

    def store_terminal(self, raw_payload: Mapping[str, Any]) -> RunSourceRecord:
        ex = QEArchivePayloadExtractor().extract(raw_payload)
        hid = self.terminal_history_id(ex.source)
        src = RunSourceRecord(hid, ex.source.source_system, ex.source.source_type, ex.source.source_id, ex.source.source_sub_id)
        self.terminals[(src.source_system, src.source_type, src.source_id, src.source_sub_id)] = {
            "record_id": hid, "database_name": self.database_name,
            "observed_at": datetime(2026, 5, 12, 16, 5, 0, tzinfo=CST),
            "status": raw_payload["status"], "task_id": raw_payload["task_id"],
            "result_fingerprint": sha256_json(raw_payload),
            "raw_payloads": [
                {"payload_type": "qe_completion_payload", "payload_json": deepcopy(raw_payload)},
                {"payload_type": "qe_metrics_payload", "payload_json": deepcopy(raw_payload["metrics"])},
            ],
        }
        return src

    def get_committed_run_readback(self, source: RunSourceRecord) -> dict[str, Any] | None:
        return self.runs.get((source.source_system, source.source_type, source.source_id, source.source_sub_id))

    def get_terminal_event(self, source: RunSourceRecord) -> dict[str, Any] | None:
        return self.terminals.get((source.source_system, source.source_type, source.source_id, source.source_sub_id))

    def get_verified_readback_sha256(self, run_id: str) -> str | None:
        return self.readback_hashes.get(run_id)
