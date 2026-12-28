from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from typing import Any, Iterable, Mapping, Optional, Sequence

import numpy as np
import pandas as pd
import psycopg2.extras as pgx

from ...db.pg_pool import get_conn
from ..canonical_equity_pit import CANONICAL_PIT_UNIVERSE_KEY
from ..canonical_equity_pit import require_canonical_rolling_universe_key
from ..canonical_pit_dataset_consumer import FormalDatasetUsage
from ..dataset_release.pit import (
    FrozenPitSnapshot,
    frozen_pit_snapshot_from_mapping,
)
from ..stock_universe_pit_service import (
    DEFAULT_ST_PIT_RULE_VERSION,
    DEFAULT_ST_PIT_REFRESH_POLICY,
    StockUniversePitService,
    require_qe_immutable_st_pit_universe_key,
)
from .qe_dataset_contract import (
    QE_DATASET_SIGNAL_END_DATE,
    QE_DATASET_START_DATE,
    QE_ST_PIT_UNIVERSE_KEY,
    QEFormalDatasetBinding,
    require_qe_dataset_window,
    require_qe_formal_dataset_binding,
    require_qe_formal_dataset_window,
)


OFFICIAL_FACTOR_UNIVERSE_KEY = QE_ST_PIT_UNIVERSE_KEY
OFFICIAL_FACTOR_UNIVERSE_RULE_VERSION = DEFAULT_ST_PIT_RULE_VERSION
OFFICIAL_FACTOR_SNAPSHOT_UNIVERSE_MODE = "st_pit_window_union_v1"
OFFICIAL_FACTOR_INDEX_POLICY = "st_pit_buy_eligible_reindexed_v1"
OFFICIAL_FACTOR_COVERAGE_SEMANTICS = "st_pit_buy_eligible_suspend_excluded_non_warmup_v1"
QE_BACKTEST_FRESHNESS_PROFILE = "qe_backtest_coverage"
PAPER_LIVE_FRESHNESS_PROFILE = "paper_live_latest"


def _require_factor_universe_key(universe_key: str) -> str:
    """Accept the legacy dataset snapshot or the canonical direct-v2 universe."""

    normalized = str(universe_key or "").strip()
    if normalized == CANONICAL_PIT_UNIVERSE_KEY:
        return require_canonical_rolling_universe_key(normalized)
    return require_qe_immutable_st_pit_universe_key(normalized)


def _as_date(value: str | dt.date | pd.Timestamp | None) -> dt.date:
    if value is None:
        raise ValueError("date value is required")
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    return pd.Timestamp(value).date()


def _normalize_instrument(value: Any) -> str:
    text = str(value).strip().upper()
    if "." in text:
        return text
    if len(text) >= 8 and text[:2] in {"SH", "SZ", "BJ"}:
        return f"{text[2:]}.{text[:2]}"
    return text


@dataclass(frozen=True)
class FactorUniverseMetadata:
    universe_key: str
    universe_rule_version: str
    universe_scope: str | None
    universe_fingerprint_sha256: str
    stock_universe_mode: str
    snapshot_universe_mode: str
    index_policy: str
    coverage_semantics: str
    universe_start_date: str | None
    universe_end_date: str | None
    universe_generated_at: str | None

    def as_dict(self) -> dict[str, Any]:
        return {
            "universe_key": self.universe_key,
            "universe_rule_version": self.universe_rule_version,
            "universe_scope": self.universe_scope,
            "universe_fingerprint_sha256": self.universe_fingerprint_sha256,
            "stock_universe_mode": self.stock_universe_mode,
            "snapshot_universe_mode": self.snapshot_universe_mode,
            "index_policy": self.index_policy,
            "coverage_semantics": self.coverage_semantics,
            "universe_start_date": self.universe_start_date,
            "universe_end_date": self.universe_end_date,
            "universe_generated_at": self.universe_generated_at,
        }


class FactorUniverseMaskService:
    """Use frozen canonical membership spans for formal monthly metrics and caches."""

    def __init__(
        self,
        pit_service: Optional[StockUniversePitService] = None,
        *,
        formal_binding: QEFormalDatasetBinding | None = None,
        frozen_snapshot: FrozenPitSnapshot | None = None,
    ) -> None:
        if (formal_binding is None) != (frozen_snapshot is None):
            raise ValueError("formal_binding and frozen_snapshot must be supplied together")
        self._formal_binding = formal_binding
        self._frozen_snapshot = frozen_snapshot
        self._pit_service = None if formal_binding is not None else (pit_service or StockUniversePitService())
        if formal_binding is not None and frozen_snapshot is not None:
            self._validate_formal_snapshot(formal_binding, frozen_snapshot)

    @property
    def frozen_spans_digest(self) -> str:
        if self._frozen_snapshot is None:
            raise ValueError("expected frozen canonical PIT")
        return self._frozen_snapshot.spans_sha256

    @classmethod
    def from_formal_release(
        cls,
        *,
        release_manifest: Mapping[str, Any],
        expected_manifest_digest: str,
        usage_mode: FormalDatasetUsage | str,
        frozen_snapshot: FrozenPitSnapshot | Mapping[str, Any],
    ) -> "FactorUniverseMaskService":
        binding = require_qe_formal_dataset_binding(
            release_manifest,
            usage_mode=usage_mode,
            expected_manifest_digest=expected_manifest_digest,
        )
        snapshot = (
            frozen_snapshot
            if isinstance(frozen_snapshot, FrozenPitSnapshot)
            else frozen_pit_snapshot_from_mapping(frozen_snapshot)
        )
        return cls(formal_binding=binding, frozen_snapshot=snapshot)

    @staticmethod
    def _validate_formal_snapshot(
        binding: QEFormalDatasetBinding,
        snapshot: FrozenPitSnapshot,
    ) -> None:
        mismatches: list[str] = []
        if snapshot.universe_key != CANONICAL_PIT_UNIVERSE_KEY:
            mismatches.append("universe_key")
        if snapshot.rule_version != binding.rule_version:
            mismatches.append("rule_version")
        if snapshot.parameter_hash != binding.rule_parameters_digest:
            mismatches.append("rule_parameters_digest")
        if snapshot.cutoff != binding.cutoff:
            mismatches.append("cutoff")
        if snapshot.spans_sha256 != binding.frozen_snapshot_digest:
            mismatches.append("frozen_snapshot_digest")
        if mismatches:
            raise ValueError(
                "formal QE frozen PIT artifact differs from release binding: "
                + ",".join(mismatches)
            )

    @property
    def is_formal_frozen(self) -> bool:
        return self._formal_binding is not None

    def _formal_state(self) -> dict[str, Any]:
        if self._formal_binding is None or self._frozen_snapshot is None:
            raise RuntimeError("formal frozen PIT state is not configured")
        return {
            "status": "ready",
            "dirty": False,
            "scope": "full",
            "universe_key": self._formal_binding.frozen_universe_key,
            "rule_version": self._formal_binding.rule_version,
            "rule_parameters_digest": self._formal_binding.rule_parameters_digest,
            "source_fingerprint_sha256": self._formal_binding.frozen_snapshot_digest,
            "start_date": self._frozen_snapshot.scope_start.isoformat(),
            "end_date": self._formal_binding.cutoff.isoformat(),
            "generated_at": None,
            "release_id": self._formal_binding.release_id,
            "release_manifest_digest": self._formal_binding.manifest_digest,
            "formal_usage_mode": self._formal_binding.usage_mode,
        }

    def _require_formal_window(
        self,
        *,
        start_date: dt.date,
        end_date: dt.date,
        universe_key: str,
    ) -> None:
        if universe_key != OFFICIAL_FACTOR_UNIVERSE_KEY:
            raise ValueError("formal frozen PIT does not accept a universe_key override")
        if self._formal_binding is None or self._frozen_snapshot is None:
            raise RuntimeError("formal frozen PIT state is not configured")
        require_qe_formal_dataset_window(
            self._formal_binding,
            start_date=start_date,
            end_date=end_date,
        )
        if start_date < self._frozen_snapshot.scope_start:
            raise ValueError("QE request starts before the formal frozen PIT scope")

    def ensure_ready(
        self,
        *,
        start_date: str | dt.date,
        end_date: str | dt.date,
        universe_key: str = OFFICIAL_FACTOR_UNIVERSE_KEY,
        strict: bool = True,
        refresh_policy: str = DEFAULT_ST_PIT_REFRESH_POLICY,
    ) -> dict[str, Any]:
        start = _as_date(start_date)
        end = _as_date(end_date)
        if self.is_formal_frozen:
            self._require_formal_window(
                start_date=start,
                end_date=end,
                universe_key=universe_key,
            )
            return {"state": self._formal_state(), "action": "read_frozen_artifact"}
        universe_key = _require_factor_universe_key(universe_key)
        assert self._pit_service is not None
        if universe_key == CANONICAL_PIT_UNIVERSE_KEY:
            state = self._pit_service.get_status_readonly(universe_key=universe_key)
            return {
                "universe_key": universe_key,
                "status": state.get("status"),
                "rebuilt": False,
                "action": "read_canonical_state",
                "state": state,
            }
        if universe_key == OFFICIAL_FACTOR_UNIVERSE_KEY:
            require_qe_dataset_window(start_date=start, end_date=end)
            return self._pit_service.ensure_immutable_dataset_snapshot(
                universe_key=universe_key,
                start_date=QE_DATASET_START_DATE,
                end_date=QE_DATASET_SIGNAL_END_DATE,
                rule_version=OFFICIAL_FACTOR_UNIVERSE_RULE_VERSION,
                bootstrap_if_missing=True,
            )
        return self._pit_service.ensure_immutable_dataset_snapshot(
            universe_key=universe_key,
            start_date=start,
            end_date=end,
            rule_version=OFFICIAL_FACTOR_UNIVERSE_RULE_VERSION,
            bootstrap_if_missing=True,
        )

    def get_state(
        self,
        *,
        universe_key: str = OFFICIAL_FACTOR_UNIVERSE_KEY,
    ) -> dict[str, Any]:
        if self.is_formal_frozen:
            if universe_key != OFFICIAL_FACTOR_UNIVERSE_KEY:
                raise ValueError("formal frozen PIT does not accept a universe_key override")
            return self._formal_state()
        universe_key = _require_factor_universe_key(universe_key)
        assert self._pit_service is not None
        if universe_key == CANONICAL_PIT_UNIVERSE_KEY:
            return self._pit_service.get_status_readonly(universe_key=universe_key)
        return self._pit_service.get_status(universe_key=universe_key)

    def metadata(
        self,
        *,
        start_date: str | dt.date,
        end_date: str | dt.date,
        universe_key: str = OFFICIAL_FACTOR_UNIVERSE_KEY,
        ensure: bool = True,
        refresh_policy: str = DEFAULT_ST_PIT_REFRESH_POLICY,
    ) -> dict[str, Any]:
        start = _as_date(start_date)
        end = _as_date(end_date)
        if self.is_formal_frozen:
            self._require_formal_window(
                start_date=start,
                end_date=end,
                universe_key=universe_key,
            )
            state = self._formal_state()
            assert self._formal_binding is not None
            meta = FactorUniverseMetadata(
                universe_key=self._formal_binding.frozen_universe_key,
                universe_rule_version=self._formal_binding.rule_version,
                universe_scope="full",
                universe_fingerprint_sha256=self._formal_binding.frozen_snapshot_digest,
                stock_universe_mode="pit_spans",
                snapshot_universe_mode="canonical_frozen_release_v1",
                index_policy=OFFICIAL_FACTOR_INDEX_POLICY,
                coverage_semantics=OFFICIAL_FACTOR_COVERAGE_SEMANTICS,
                universe_start_date=state["start_date"],
                universe_end_date=state["end_date"],
                universe_generated_at=None,
            ).as_dict()
            meta.update(
                {
                    "authority_id": self._formal_binding.authority_id,
                    "rule_parameters_digest": self._formal_binding.rule_parameters_digest,
                    "release_id": self._formal_binding.release_id,
                    "release_cutoff": self._formal_binding.cutoff.isoformat(),
                    "release_manifest_digest": self._formal_binding.manifest_digest,
                    "formal_usage_mode": self._formal_binding.usage_mode,
                }
            )
            return meta
        universe_key = _require_factor_universe_key(universe_key)
        ensure_result: dict[str, Any] | None = None
        if ensure:
            ensure_result = self.ensure_ready(
                start_date=start,
                end_date=end,
                universe_key=universe_key,
                refresh_policy=refresh_policy,
            )
        state = (
            ensure_result.get("state")
            if isinstance(ensure_result, dict) and isinstance(ensure_result.get("state"), dict)
            else self.get_state(universe_key=universe_key)
        )
        if not self._metadata_state_is_usable(
            state,
            start_date=start,
            end_date=end,
            refresh_policy=refresh_policy,
            immutable=True,
        ):
            raise RuntimeError(f"ST PIT universe is not ready: {state}")
        meta = FactorUniverseMetadata(
            universe_key=universe_key,
            universe_rule_version=str(state.get("rule_version") or OFFICIAL_FACTOR_UNIVERSE_RULE_VERSION),
            universe_scope=state.get("scope"),
            universe_fingerprint_sha256=str(state.get("source_fingerprint_sha256") or ""),
            stock_universe_mode="pit_spans",
            snapshot_universe_mode=OFFICIAL_FACTOR_SNAPSHOT_UNIVERSE_MODE,
            index_policy=OFFICIAL_FACTOR_INDEX_POLICY,
            coverage_semantics=OFFICIAL_FACTOR_COVERAGE_SEMANTICS,
            universe_start_date=str(state.get("start_date")) if state.get("start_date") else None,
            universe_end_date=str(state.get("end_date")) if state.get("end_date") else None,
            universe_generated_at=str(state.get("generated_at")) if state.get("generated_at") else None,
        )
        return meta.as_dict()

    @staticmethod
    def _metadata_state_is_usable(
        state: dict[str, Any],
        *,
        start_date: dt.date,
        end_date: dt.date,
        refresh_policy: str,
        immutable: bool = False,
    ) -> bool:
        status = state.get("status")
        if immutable or refresh_policy == "source_fingerprint":
            if status != "ready" or bool(state.get("dirty")):
                return False
        elif status not in {"ready", "dirty"}:
            return False

        try:
            state_start = _as_date(state.get("start_date"))
            state_end = _as_date(state.get("end_date"))
        except (TypeError, ValueError):
            return False
        if state_start > start_date or state_end < end_date:
            return False

        summary = state.get("last_build_summary") or {}
        validation = summary.get("validation") if isinstance(summary, dict) else {}
        if not isinstance(validation, dict):
            return True
        return not any(
            int(validation.get(key, 0) or 0) > 0
            for key in [
                "invalid_span_count",
                "overlap_error_count",
                "event_action_violation_count",
                "terminal_reentry_violation_count",
            ]
        )

    def get_window_union_instruments(
        self,
        *,
        start_date: str | dt.date,
        end_date: str | dt.date,
        universe_key: str = OFFICIAL_FACTOR_UNIVERSE_KEY,
        ensure: bool = True,
    ) -> list[str]:
        start = _as_date(start_date)
        end = _as_date(end_date)
        if self.is_formal_frozen:
            self._require_formal_window(
                start_date=start,
                end_date=end,
                universe_key=universe_key,
            )
            assert self._frozen_snapshot is not None
            return sorted(
                {
                    span.ts_code
                    for span in self._frozen_snapshot.spans
                    if span.eligible_start <= end and span.eligible_end >= start
                }
            )
        universe_key = _require_factor_universe_key(universe_key)
        if ensure:
            self.ensure_ready(start_date=start, end_date=end, universe_key=universe_key)
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT DISTINCT ts_code
                      FROM market.stock_universe_pit_spans
                     WHERE universe_key = %s
                       AND eligible_start <= %s
                       AND eligible_end >= %s
                     ORDER BY ts_code
                    """,
                    (universe_key, end, start),
                )
                return [str(row[0]) for row in cur.fetchall()]

    def load_spans(
        self,
        *,
        start_date: str | dt.date,
        end_date: str | dt.date,
        universe_key: str = OFFICIAL_FACTOR_UNIVERSE_KEY,
        instruments: Optional[Iterable[str]] = None,
        ensure: bool = True,
    ) -> list[dict[str, Any]]:
        start = _as_date(start_date)
        end = _as_date(end_date)
        if self.is_formal_frozen:
            self._require_formal_window(
                start_date=start,
                end_date=end,
                universe_key=universe_key,
            )
            wanted = (
                None
                if instruments is None
                else {_normalize_instrument(inst) for inst in instruments}
            )
            assert self._frozen_snapshot is not None
            assert self._formal_binding is not None
            rows: list[dict[str, Any]] = []
            for span in self._frozen_snapshot.spans:
                if span.eligible_start > end or span.eligible_end < start:
                    continue
                if wanted is not None and span.ts_code not in wanted:
                    continue
                rows.append(
                    {
                        **span.as_dict(),
                        "entry_event_date": None,
                        "exit_event_date": None,
                        "terminal_exit": None,
                        "rule_version": self._formal_binding.rule_version,
                    }
                )
            return rows
        universe_key = _require_factor_universe_key(universe_key)
        if ensure:
            self.ensure_ready(start_date=start, end_date=end, universe_key=universe_key)
        params: list[Any] = [universe_key, end, start]
        inst_sql = ""
        if instruments is not None:
            normalized = sorted({_normalize_instrument(inst) for inst in instruments})
            if not normalized:
                return []
            inst_sql = " AND ts_code = ANY(%s)"
            params.append(normalized)
        with get_conn() as conn:
            with conn.cursor(cursor_factory=pgx.RealDictCursor) as cur:
                cur.execute(
                    f"""
                    SELECT ts_code, eligible_start, eligible_end,
                           entry_reason, exit_reason, entry_event_date,
                           exit_event_date, terminal_exit, rule_version
                      FROM market.stock_universe_pit_spans
                     WHERE universe_key = %s
                       AND eligible_start <= %s
                       AND eligible_end >= %s
                       {inst_sql}
                     ORDER BY ts_code, eligible_start, eligible_end
                    """,
                    params,
                )
                return [dict(row) for row in cur.fetchall()]

    def build_eligible_mask(
        self,
        dates: Sequence[Any] | pd.DatetimeIndex,
        instruments: Sequence[Any],
        *,
        start_date: str | dt.date | None = None,
        end_date: str | dt.date | None = None,
        universe_key: str = OFFICIAL_FACTOR_UNIVERSE_KEY,
        ensure: bool = True,
    ) -> np.ndarray:
        if self.is_formal_frozen:
            if universe_key != OFFICIAL_FACTOR_UNIVERSE_KEY:
                raise ValueError("formal PIT universe override")
        else:
            universe_key = _require_factor_universe_key(universe_key)
        date_index = pd.DatetimeIndex(dates).normalize()
        inst_list = [_normalize_instrument(inst) for inst in instruments]
        mask = np.zeros((len(date_index), len(inst_list)), dtype=bool)
        if len(date_index) == 0 or not inst_list:
            return mask

        start = _as_date(start_date) if start_date is not None else date_index.min().date()
        end = _as_date(end_date) if end_date is not None else date_index.max().date()
        col_by_inst = {inst: i for i, inst in enumerate(inst_list)}
        spans = self.load_spans(
            start_date=start,
            end_date=end,
            universe_key=universe_key,
            instruments=inst_list,
            ensure=ensure,
        )
        for span in spans:
            col = col_by_inst.get(_normalize_instrument(span["ts_code"]))
            if col is None:
                continue
            s = pd.Timestamp(max(_as_date(span["eligible_start"]), start))
            e = pd.Timestamp(min(_as_date(span["eligible_end"]), end))
            row_mask = (date_index >= s) & (date_index <= e)
            if row_mask.any():
                mask[row_mask, col] = True
        return mask

    def build_eligible_index(
        self,
        *,
        start_date: str | dt.date,
        end_date: str | dt.date,
        universe_key: str = OFFICIAL_FACTOR_UNIVERSE_KEY,
        instruments: Optional[Iterable[str]] = None,
        ensure: bool = True,
        trading_dates: Sequence[Any] | pd.DatetimeIndex | None = None,
    ) -> pd.MultiIndex:
        start = _as_date(start_date)
        end = _as_date(end_date)
        if self.is_formal_frozen:
            self._require_formal_window(
                start_date=start,
                end_date=end,
                universe_key=universe_key,
            )
            if trading_dates is None:
                raise ValueError(
                    "formal frozen PIT eligible index requires explicit frozen trading_dates"
                )
            date_index = pd.DatetimeIndex(trading_dates).normalize()
            date_index = date_index[
                (date_index >= pd.Timestamp(start)) & (date_index <= pd.Timestamp(end))
            ].drop_duplicates().sort_values()
            if len(date_index) == 0:
                return pd.MultiIndex.from_arrays(
                    [[], []], names=["datetime", "instrument"]
                )
            selected = (
                self.get_window_union_instruments(
                    start_date=start,
                    end_date=end,
                    ensure=ensure,
                )
                if instruments is None
                else sorted({_normalize_instrument(inst) for inst in instruments})
            )
            mask = self.build_eligible_mask(
                date_index,
                selected,
                start_date=start,
                end_date=end,
                ensure=ensure,
            )
            rows = [
                (date_index[row], selected[col])
                for row, col in zip(*np.nonzero(mask))
            ]
            if not rows:
                return pd.MultiIndex.from_arrays(
                    [[], []], names=["datetime", "instrument"]
                )
            return pd.MultiIndex.from_tuples(
                rows,
                names=["datetime", "instrument"],
            )
        universe_key = _require_factor_universe_key(universe_key)
        if ensure:
            self.ensure_ready(start_date=start, end_date=end, universe_key=universe_key)
        params: list[Any] = [universe_key, start, end]
        inst_sql = ""
        if instruments is not None:
            normalized = sorted({_normalize_instrument(inst) for inst in instruments})
            if not normalized:
                return pd.MultiIndex.from_arrays([[], []], names=["datetime", "instrument"])
            inst_sql = " AND s.ts_code = ANY(%s)"
            params.append(normalized)
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT c.cal_date::date AS trade_date, s.ts_code
                      FROM market.trading_calendar c
                      JOIN market.stock_universe_pit_spans s
                        ON c.cal_date BETWEEN s.eligible_start AND s.eligible_end
                     WHERE s.universe_key = %s
                       AND c.is_trading = TRUE
                       AND c.cal_date BETWEEN %s AND %s
                       {inst_sql}
                     ORDER BY c.cal_date, s.ts_code
                    """,
                    params,
                )
                rows = cur.fetchall()
        if not rows:
            return pd.MultiIndex.from_arrays([[], []], names=["datetime", "instrument"])
        return pd.MultiIndex.from_arrays(
            [
                pd.to_datetime([row[0] for row in rows]),
                [str(row[1]) for row in rows],
            ],
            names=["datetime", "instrument"],
        )


def normalize_factor_universe_metadata(meta: Optional[dict[str, Any]]) -> dict[str, Any]:
    meta = dict(meta or {})
    normalized = {
        "universe_key": meta.get("universe_key") or OFFICIAL_FACTOR_UNIVERSE_KEY,
        "universe_rule_version": meta.get("universe_rule_version") or OFFICIAL_FACTOR_UNIVERSE_RULE_VERSION,
        "universe_fingerprint_sha256": meta.get("universe_fingerprint_sha256") or "",
        "index_policy": meta.get("index_policy") or OFFICIAL_FACTOR_INDEX_POLICY,
        "coverage_semantics": meta.get("coverage_semantics") or OFFICIAL_FACTOR_COVERAGE_SEMANTICS,
    }
    for key in (
        "authority_id",
        "rule_parameters_digest",
        "release_id",
        "release_cutoff",
        "release_manifest_digest",
        "formal_usage_mode",
    ):
        if meta.get(key) is not None:
            normalized[key] = meta[key]
    return normalized
