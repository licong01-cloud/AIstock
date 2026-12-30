from __future__ import annotations

import logging
import hashlib
import os
from dataclasses import replace
from datetime import date, datetime, time
from typing import Any, Mapping
from zoneinfo import ZoneInfo

from backend.services.advisory_forward.models import (
    AdvisoryForwardModelObservationV1,
    AdvisoryForwardRunV1,
    utcnow,
)
from backend.services.advisory_forward.evaluation import (
    REASON_MARKET_UNAVAILABLE,
    REASON_SEQUENCE_INCOMPLETE,
    AdvisoryForwardEvaluationMarketSource,
    build_forward_model_evaluation,
)
from backend.services.advisory_forward.rank_recovery import recover_rank_contexts
from backend.services.advisory_forward.repository import (
    OPEN_PASSED,
    RETRYABLE_MODEL_OBSERVATION_REASON_CODES,
    AdvisoryForwardPGRepository,
    is_retryable_model_observation,
    publication_timing,
)
from backend.services.advisory_model_first.model_binding_resolution import (
    META_LABEL_MODEL_ROLE,
    AdvisoryModelBindingResolver,
)
from backend.services.advisory_model_first.model_inference import AdvisoryModelShadowService
from backend.services.advisory_program import (
    ACTION_HOLD,
    ACTION_WAITING,
    LIST_VERSION_STATUS_PUBLISHED,
    PROGRAM_STATUS_ENABLED,
    REVIEW_RUN_STATUS_WAITING_DATA,
    REVIEW_RUN_TYPE_RUN,
    AdvisoryCandidate,
    AdvisoryProgram,
    AdvisoryProgramService,
    AdvisoryRecommendationListItem,
    AdvisoryRecommendationListVersion,
    AdvisoryReviewRun,
    advisory_phase2_position_controls,
    candidates_from_selection_run,
    compute_program_metrics,
    decision_to_dict,
    episode_to_dict,
    list_item_to_dict,
    program_to_dict,
)
from backend.services.strategy_package.runtime_variant import canonical_json_sha256
from backend.services.trading_calendar_status import TradingCalendarStatusService
from backend.services.trading_core.errors import DataUnavailableError


LOGGER = logging.getLogger(__name__)
SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
ACTION_WATCH = "WATCH"


class _TargetOpenPassed(DataUnavailableError):
    error_code = OPEN_PASSED


class AdvisoryForwardService:
    def __init__(
        self,
        *,
        repository: AdvisoryForwardPGRepository | Any | None = None,
        program_service: AdvisoryProgramService | Any | None = None,
        model_service: AdvisoryModelShadowService | Any | None = None,
        model_resolver: AdvisoryModelBindingResolver | Any | None = None,
        calendar: TradingCalendarStatusService | Any | None = None,
        now_provider: Any | None = None,
        after_close_hour: int | None = None,
        after_close_minute: int | None = None,
        evaluation_market_source: AdvisoryForwardEvaluationMarketSource | Any | None = None,
        entry_price_service: Any | None = None,
        entry_value_service: Any | None = None,
        lstm_shadow_service: Any | None = None,
        input_readiness: Any | None = None,
        sector_price_service: Any | None = None,
    ) -> None:
        self.repository = repository or AdvisoryForwardPGRepository()
        self.program_service = program_service or AdvisoryProgramService()
        self.model_service = model_service or AdvisoryModelShadowService()
        self.model_resolver = model_resolver or AdvisoryModelBindingResolver()
        self.calendar = calendar or TradingCalendarStatusService()
        self.evaluation_market_source = evaluation_market_source or AdvisoryForwardEvaluationMarketSource()
        from backend.services.advisory_model_first.entry_price_daily_service import AdvisoryEntryPriceDailyService
        self.entry_price_service = entry_price_service or AdvisoryEntryPriceDailyService(now_provider=now_provider)
        self.entry_value_service = entry_value_service
        self.lstm_shadow_service = lstm_shadow_service
        from .input_readiness import AdvisoryInputReadiness
        self.input_readiness = input_readiness or AdvisoryInputReadiness()
        self.sector_price_service = sector_price_service
        self.now_provider = now_provider or (lambda: datetime.now(SHANGHAI_TZ))
        if after_close_hour is None and after_close_minute is None:
            self.after_close_hour, self.after_close_minute = _after_close_time()
        elif after_close_hour is None or after_close_minute is None:
            raise ValueError("after_close_hour and after_close_minute must be supplied together")
        else:
            self.after_close_hour, self.after_close_minute = _validate_after_close_parts(
                after_close_hour,
                after_close_minute,
            )

    def status(self) -> dict[str, Any]:
        now = self.now_provider().astimezone(SHANGHAI_TZ)
        return {
            "schema_version": "advisory_forward_status_v1",
            "now": now.isoformat(),
            "is_trading_day": self.calendar.is_trading_day(now.date()),
            "after_close_time": f"{self.after_close_hour:02d}:{self.after_close_minute:02d}:00",
            "run_count": len(self.repository.list_runs(limit=100)),
        }

    def run_once(self) -> dict[str, Any]:
        with self.repository.cycle_lock() as acquired:
            if not acquired:
                return {"status": "ALREADY_RUNNING", "publication_due": False, "results": []}
            return self._run_once()

    def _run_once(self) -> dict[str, Any]:
        now = self.now_provider().astimezone(SHANGHAI_TZ)
        results: list[dict[str, Any]] = []
        blocked_program_ids: set[str] = set()
        for pending in self.repository.pending_settlements(on_or_before=now.date()):
            pending_program_id = str(pending["program_id"])
            if pending_program_id in blocked_program_ids:
                results.append(
                    {
                        "program_id": pending_program_id,
                        "forward_run_id": pending.get("forward_run_id"),
                        "status": "SKIPPED_PREVIOUS_SETTLEMENT_PENDING",
                        "stage": "TARGET_OPEN_SETTLE",
                        "reason_code": "ADVISORY_FORWARD_PREVIOUS_SETTLEMENT_PENDING",
                        "target_trade_date": pending["target_trade_date"].isoformat(),
                    }
                )
                continue
            try:
                settlement = self._settle(pending)
                results.append(settlement)
                if settlement.get("status") in {"WAITING_DATA", "FAILED"}:
                    blocked_program_ids.add(pending_program_id)
            except Exception as exc:
                results.append(self._visible_failure(pending, stage="TARGET_OPEN_SETTLE", exc=exc))
                blocked_program_ids.add(pending_program_id)
        self._recover_pending_publications(now, results, blocked_program_ids)
        self._evaluate_mature_model_observations(results, on_or_before=now.date())
        if not self._publication_due(now):
            self._retry_one_model_observation(results)
            return {
                "schema_version": "advisory_forward_run_once_v1",
                "decision_as_of_trade_date": None,
                "publication_due": False,
                "results": results,
                "entry_price": self._entry_price_after_baseline(),
                "entry_value": self._entry_value_after_baseline(),
                "lstm_spo_shadow": self._lstm_shadow_after_baseline(),
                "sector_price": self._sector_price_after_baseline(),
            }
        decision_date = now.date()
        target_date = self.calendar.next_trading_day(decision_date, inclusive=False)
        programs = self.program_service.list_programs(include_archived=False)
        for program in programs:
            if not _scheduled(program):
                continue
            if (program.program_id in blocked_program_ids
                    and program.recommendation_policy_version != "advisory_recommendation_signal_v1"):
                results.append(
                    {
                        "program_id": program.program_id,
                        "status": "WAITING_DATA",
                        "stage": "AFTER_CLOSE_PUBLISH",
                        "reason_code": "ADVISORY_FORWARD_PREVIOUS_SETTLEMENT_PENDING",
                        "target_trade_date": target_date.isoformat(),
                    }
                )
                continue
            try:
                results.append(self._publish(program.program_id, decision_date=decision_date, target_date=target_date,
                                             require_before_open=True))
            except Exception as exc:
                placeholder = {
                    "program_id": program.program_id,
                    "decision_as_of_trade_date": decision_date,
                    "target_trade_date": target_date,
                }
                results.append(self._visible_failure(placeholder, stage="AFTER_CLOSE_PUBLISH", exc=exc))
        self._retry_one_model_observation(results)
        return {
            "schema_version": "advisory_forward_run_once_v1",
            "decision_as_of_trade_date": decision_date.isoformat(),
            "target_trade_date": target_date.isoformat(),
            "publication_due": True,
            "results": results,
            "entry_price": self._entry_price_after_baseline(),
            "entry_value": self._entry_value_after_baseline(),
            "lstm_spo_shadow": self._lstm_shadow_after_baseline(),
            "sector_price": self._sector_price_after_baseline(),
        }

    def recover_pending_publications(self, *, through: date, program_ids: list[str]) -> dict[str, Any]:
        """Explicit bounded recovery using the same path as the daily scheduler."""
        now = self.now_provider().astimezone(SHANGHAI_TZ)
        if through >= now.date() or not program_ids or len(set(program_ids)) != len(program_ids):
            raise ValueError("recovery requires a past decision date and distinct explicit programs")
        for pid in program_ids:
            if not _scheduled(self.program_service.get_program(pid)):
                raise ValueError("recovery requires enabled daily programs")
        with self.repository.cycle_lock() as acquired:
            if not acquired:
                return {"status": "ALREADY_RUNNING", "results": []}
            results: list[dict[str, Any]] = []
            blocked: set[str] = set()
            # Close already-published prior work before changing that program's
            # recommendation sequence. Other programs remain independent.
            for pending in self.repository.pending_settlements(on_or_before=now.date()):
                pid = str(pending["program_id"])
                if pid not in program_ids or pid in blocked or pending["decision_as_of_trade_date"] > through:
                    continue
                try:
                    result = self._settle(pending)
                except Exception as exc:
                    result = self._visible_failure(pending, stage="TARGET_OPEN_SETTLE", exc=exc)
                results.append(result)
                if result.get("status") in {"WAITING_DATA", "FAILED"}:
                    blocked.add(pid)
            self._recover_pending_publications(now, results, blocked, through=through, program_ids=program_ids)
            return {"status": "BLOCKED" if blocked else "COMPLETE", "through": through.isoformat(),
                    "results": results, "blocked_program_ids": sorted(blocked)}

    def _recover_pending_publications(
        self, now: datetime, results: list[dict[str, Any]], blocked: set[str], *,
        through: date | None = None, program_ids: list[str] | None = None,
    ) -> None:
        pending_rows = self.repository.pending_publications(before=now.date(), program_ids=program_ids)
        for pending in sorted(pending_rows, key=lambda row: (row["decision_as_of_trade_date"], row["program_id"])):
            pid = str(pending["program_id"])
            decision = pending["decision_as_of_trade_date"]
            if through is not None and decision > through:
                continue
            if pending.get("newer_published"):
                results.append({"program_id": pid, "forward_run_id": pending["forward_run_id"],
                                "status": "SKIPPED_SUPERSEDED_BY_PUBLISHED", "stage": "CROSS_DAY_RECOVERY",
                                "decision_as_of_trade_date": decision.isoformat()})
                continue
            # Only an explicitly bounded historical reconstruction may produce
            # a late NOT_ENTERED list. Expired live work must not block today.
            if through is None and not publication_timing(now, pending["target_trade_date"])["execution_eligible"]:
                results.append({"program_id": pid, "forward_run_id": pending["forward_run_id"],
                                "status": OPEN_PASSED, "stage": "CROSS_DAY_RECOVERY",
                                "decision_as_of_trade_date": decision.isoformat(),
                                "target_trade_date": pending["target_trade_date"].isoformat()})
                continue
            if pid in blocked:
                results.append({"program_id": pid, "forward_run_id": pending["forward_run_id"],
                                "status": "SKIPPED_PREVIOUS_PUBLICATION_PENDING", "stage": "CROSS_DAY_RECOVERY"})
                continue
            try:
                program = self.program_service.get_program(pid)
                if not _scheduled(program):
                    raise DataUnavailableError("pending publication program is no longer enabled for daily review")
                binding = self.program_service.active_binding(pid)
                if (program.version != pending["program_version"]
                        or binding["binding_version_id"] != pending["binding_version_id"]):
                    raise DataUnavailableError("historical pending publication binding differs from the active binding")
                target = self.calendar.next_trading_day(decision, inclusive=False)
                if target != pending["target_trade_date"]:
                    raise DataUnavailableError("historical pending target date differs from the trading calendar")
                result = self._publish(
                    pid, decision_date=decision, target_date=target,
                    require_before_open=through is None or publication_timing(now, target)["execution_eligible"],
                )
                results.append({**result, "stage": "CROSS_DAY_RECOVERY", "decision_as_of_trade_date": decision.isoformat()})
                if result.get("status") not in {"PUBLISHED", "IDEMPOTENT_REPLAY"}:
                    blocked.add(pid)
                    continue
                committed = self.repository.get(str(pending["forward_run_id"]))["forward_run"]
                if (committed["settlement_status"] not in {"SETTLED", "NOT_ENTERED"}
                        and now >= datetime.combine(target, time(9, 30), SHANGHAI_TZ)):
                    try:
                        settlement = self._settle(committed)
                    except Exception as exc:
                        settlement = self._visible_failure(committed, stage="TARGET_OPEN_SETTLE", exc=exc)
                    results.append(settlement)
                    if settlement.get("status") in {"WAITING_DATA", "FAILED"}:
                        blocked.add(pid)
            except Exception as exc:
                results.append(self._visible_failure(pending, stage="CROSS_DAY_RECOVERY", exc=exc))
                blocked.add(pid)

    def _lstm_shadow_after_baseline(self) -> dict[str, Any]:
        try:
            from backend.services.advisory_model_first.lstm_spo_shadow_v1 import LstmSpoShadowService
            service = self.lstm_shadow_service or LstmSpoShadowService(now=self.now_provider)
            return service.run_once()
        except Exception as exc:
            LOGGER.exception("LSTM shadow observation failed after native actions")
            return {"status": "FAILED", "error_type": type(exc).__name__, "message": str(exc)}

    def _sector_price_after_baseline(self) -> dict[str, Any]:
        try:
            from backend.services.advisory_model_first.economic_sector_snapshot_service_v1 import AdvisorySectorSnapshotService
            service = self.sector_price_service or AdvisorySectorSnapshotService(now=self.now_provider)
            return service.run_once()
        except Exception as exc:
            # A navigation snapshot cannot invalidate committed baseline/notification facts.
            return {"status": "FAILED", "error_type": type(exc).__name__}

    def _entry_value_after_baseline(self) -> dict[str, Any]:
        try:
            from backend.services.advisory_model_first.economic_entry_daily_service import build_environment_economic_entry_daily_service_v1
            service = self.entry_value_service or build_environment_economic_entry_daily_service_v1()
            return service.run_once()
        except Exception as exc:
            return {"status": "FAILED", "reason_code": getattr(exc, "reason_code", "ADVISORY_ENTRY_VALUE_INPUT_UNAVAILABLE"),
                    "error_type": type(exc).__name__}

    def _entry_price_after_baseline(self) -> dict[str, Any]:
        try:
            return self.entry_price_service.run_once()
        except Exception as exc:
            # Optional price collection must not invalidate already completed baseline actions.
            return {"status": "FAILED", "reason_code": getattr(exc, "reason_code", "ADVISORY_ENTRY_DAILY_UNAVAILABLE"),
                    "error_type": type(exc).__name__}

    def detail(self, forward_run_id: str) -> dict[str, Any]:
        return self.repository.get(forward_run_id)

    def list_runs(self, *, program_id: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        return self.repository.list_runs(program_id=program_id, limit=limit)

    def model_metrics(self, program_id: str) -> dict[str, Any]:
        now = self.now_provider().astimezone(SHANGHAI_TZ)
        return self.repository.model_metrics(program_id, as_of_date=now.date())

    def _evaluate_mature_model_observations(
        self,
        results: list[dict[str, Any]],
        *,
        on_or_before: date,
    ) -> None:
        processed_program_ids: set[str] = set()
        try:
            pending_observations = self.repository.pending_mature_model_observations(
                on_or_before=on_or_before,
                limit=20,
            )
        except Exception as exc:
            reason_code = str(
                getattr(exc, "error_code", None)
                or getattr(exc, "reason_code", None)
                or "ADVISORY_FORWARD_MODEL_EVALUATION_DISCOVERY_FAILED"
            )
            LOGGER.exception(
                "advisory forward model evaluation discovery failed reason_code=%s",
                reason_code,
            )
            results.append(
                {
                    "program_id": None,
                    "status": "FAILED",
                    "stage": "MODEL_EVALUATION_DISCOVERY",
                    "reason_code": reason_code,
                }
            )
            return
        for pending in pending_observations:
            program_id = str(pending["program_id"])
            if program_id in processed_program_ids:
                continue
            processed_program_ids.add(program_id)
            try:
                results.append(self._evaluate_model_epoch(pending, on_or_before=on_or_before))
            except Exception as exc:
                reason_code = str(
                    getattr(exc, "error_code", None)
                    or getattr(exc, "reason_code", None)
                    or "ADVISORY_FORWARD_MODEL_EVALUATION_FAILED"
                )
                waiting_data = reason_code in {REASON_MARKET_UNAVAILABLE, REASON_SEQUENCE_INCOMPLETE}
                LOGGER.exception(
                    "advisory forward model evaluation failed observation_id=%s reason_code=%s",
                    pending.get("observation_id"),
                    reason_code,
                )
                failure_recorded = True
                try:
                    self.repository.mark_model_evaluation_failure(
                        observation_id=str(pending["observation_id"]),
                        reason_code=reason_code,
                        error={"message": str(exc), "context": dict(getattr(exc, "context", {}) or {})},
                        waiting_data=waiting_data,
                    )
                except Exception:
                    failure_recorded = False
                    LOGGER.exception(
                        "advisory forward model evaluation failure state could not be persisted observation_id=%s",
                        pending.get("observation_id"),
                    )
                results.append(
                    {
                        "program_id": program_id,
                        "forward_run_id": pending.get("forward_run_id"),
                        "observation_id": pending.get("observation_id"),
                        "status": "WAITING_DATA" if waiting_data else "FAILED",
                        "stage": "MODEL_EVALUATION",
                        "reason_code": reason_code,
                        "failure_recorded": failure_recorded,
                    }
                )

    def _evaluate_model_epoch(
        self,
        pending: Mapping[str, Any],
        *,
        on_or_before: date,
    ) -> dict[str, Any]:
        prediction = dict(pending.get("prediction_payload_json") or {})
        program_id = str(pending["program_id"])
        descriptor = str(pending.get("model_descriptor_sha256") or "")
        bundle_id = str(pending.get("bundle_id") or "")
        shadow_policy_sha256 = str(prediction.get("shadow_policy_sha256") or "")
        cost_policy_sha256 = str(prediction.get("cost_policy_sha256") or "")
        timeline = self.repository.model_forward_timeline(
            program_id=program_id,
            on_or_before=on_or_before,
        )
        anchor_index = next(
            (
                index
                for index, row in enumerate(timeline)
                if str(row.get("observation_id") or "") == str(pending["observation_id"])
            ),
            None,
        )
        if anchor_index is None:
            raise RuntimeError("mature model evaluation observation is absent from the Program timeline")
        epoch_identity = (descriptor, bundle_id, shadow_policy_sha256, cost_policy_sha256)
        epoch_start = anchor_index
        while epoch_start > 0 and _model_evaluation_epoch_identity(timeline[epoch_start - 1]) == epoch_identity:
            epoch_start -= 1
        epoch_end = anchor_index + 1
        while epoch_end < len(timeline) and _model_evaluation_epoch_identity(timeline[epoch_end]) == epoch_identity:
            epoch_end += 1
        observations = timeline[epoch_start:epoch_end]
        rank_contexts = timeline[epoch_start:]
        if not observations or not rank_contexts:
            raise RuntimeError("mature model evaluation epoch has no observations or rank context")
        evaluation_as_of = rank_contexts[-1]["target_trade_date"]
        existing = self.repository.get_model_evaluation(
            program_id=program_id,
            model_descriptor_sha256=descriptor,
            first_observation_id=str(observations[0]["observation_id"]),
            as_of_trade_date=evaluation_as_of,
            include_rank_history=True,
        )
        if existing is not None and existing.get("evaluation_id"):
            return {
                "program_id": program_id,
                "observation_id": pending["observation_id"],
                "evaluation_id": existing["evaluation_id"],
                "status": "MODEL_EVALUATION_IDEMPOTENT_REPLAY",
                "stage": "MODEL_EVALUATION",
                "as_of_trade_date": evaluation_as_of.isoformat(),
            }
        history = existing["rank_history"] if existing is not None else ()
        selection_runs = {
            str(row["selection_run_id"]): self.program_service.selection_service.get_run(
                str(row["selection_run_id"])
            )
            for row in rank_contexts
        }
        rank_contexts = recover_rank_contexts(
            contexts=rank_contexts,
            selection_runs=selection_runs,
            repository=self.repository,
            get_run=self.program_service.selection_service.get_run,
            history=history,
        )
        symbols = sorted(
            {
                str(item.symbol).strip().upper()
                for run in selection_runs.values()
                for item in run.aggregate_results
                if int(item.rank) <= 40
            }
        )
        cost_policy = prediction.get("cost_policy")
        benchmark = str(cost_policy.get("benchmark_instrument") or "") if isinstance(cost_policy, Mapping) else ""
        market = self.evaluation_market_source.load(
            symbols=symbols,
            benchmark_instrument=benchmark,
            start_trade_date=observations[0]["target_trade_date"],
            end_trade_date=evaluation_as_of,
        )
        existing_outcome_ids = self.repository.model_outcome_observation_ids(
            observation_ids=[str(row["observation_id"]) for row in observations],
        )
        built = build_forward_model_evaluation(
            observations=observations,
            rank_contexts=rank_contexts,
            selection_runs=selection_runs,
            market=market,
            as_of_trade_date=evaluation_as_of,
            existing_outcome_observation_ids=existing_outcome_ids,
            existing_outcome_count=len(existing_outcome_ids),
            rank_history=history,
        )
        committed = self.repository.commit_model_evaluation(
            evaluation=built.evaluation,
            outcomes=built.new_outcomes,
            unresolved_observation_ids=built.unresolved_observation_ids,
        )
        return {
            "program_id": program_id,
            "observation_id": pending["observation_id"],
            "evaluation_id": committed["evaluation_id"],
            "status": "MODEL_EVALUATION_READY",
            "stage": "MODEL_EVALUATION",
            "as_of_trade_date": evaluation_as_of.isoformat(),
            "new_outcome_count": len(built.new_outcomes),
            "unresolved_outcome_count": len(built.unresolved_observation_ids),
        }

    def _publication_due(self, now: datetime) -> bool:
        return self.calendar.is_trading_day(now.date()) and (
            now.hour,
            now.minute,
        ) >= (self.after_close_hour, self.after_close_minute)

    def _retry_one_model_observation(self, results: list[dict[str, Any]]) -> None:
        for persisted in self.repository.retryable_model_observations(limit=1):
            try:
                retry_result = self._resume_published_observation(persisted)
            except Exception as exc:
                LOGGER.exception(
                    "advisory forward bounded model observation retry failed forward_run_id=%s",
                    persisted.get("forward_run_id"),
                )
                results.append(
                    {
                        "program_id": persisted.get("program_id"),
                        "forward_run_id": persisted.get("forward_run_id"),
                        "status": "FAILED",
                        "stage": "MODEL_OBSERVATION_RETRY",
                        "reason_code": str(
                            getattr(exc, "reason_code", None)
                            or getattr(exc, "error_code", None)
                            or "ADVISORY_FORWARD_MODEL_OBSERVATION_RETRY_FAILED"
                        ),
                    }
                )
                continue
            results.append({**retry_result, "stage": "MODEL_OBSERVATION_RETRY"})

    def _publish(self, program_id: str, *, decision_date: date, target_date: date,
                 require_before_open: bool = False) -> dict[str, Any]:
        from backend.services.data_integrity.inputs import InputReadinessError

        initial_program = self.program_service.get_program(program_id)
        initial_binding = self.program_service.active_binding(program_id)
        run = AdvisoryForwardRunV1(
            program_id=initial_program.program_id,
            program_version=initial_program.version,
            binding_version_id=str(initial_binding["binding_version_id"]),
            decision_as_of_trade_date=decision_date,
            target_trade_date=target_date,
        )
        persisted = self.repository.publication_for_target(run)
        stable_identity = {
            "program_id": run.program_id,
            "decision_as_of_trade_date": run.decision_as_of_trade_date,
            "target_trade_date": run.target_trade_date,
        }
        if persisted and {key: persisted.get(key) for key in stable_identity} != stable_identity:
            raise RuntimeError(
                "advisory forward attempt identity differs from the current Program/date context"
            )
        if persisted and persisted["publication_status"] == "PUBLISHED":
            return self._resume_published_observation(persisted)
        # A successor can be activated between the two reads. Reject a torn
        # read early; _store_run also checks under lock after the preflight.
        binding_version = initial_binding.get("program_version")
        if (binding_version is not None and binding_version > run.program_version) or decision_date >= target_date:
            raise DataUnavailableError("Advisory Program binding or dates changed before registration")
        expected_attempt_identity = {
            **stable_identity,
            "program_version": run.program_version,
            "binding_version_id": run.binding_version_id,
        }
        if persisted and any(persisted.get(k) != v for k, v in expected_attempt_identity.items()):
            raise DataUnavailableError(
                "unpublished advisory forward attempt identity differs from the current Program binding"
            )
        signal_inputs = {}
        options = {}
        if initial_program.recommendation_policy_version == "advisory_recommendation_signal_v1":
            options["signal_inputs"] = signal_inputs
        if (persisted and persisted["publication_status"] == "WAITING_DATA"
                and persisted.get("last_reason_code") == InputReadinessError.error_code
                and (persisted.get("last_error_json") or {}).get("context", {}).get("wait_probe")):
            options["previous_wait"] = persisted["last_error_json"]
        try:
            input_bindings = self.input_readiness.prepare(initial_binding["package_ids"], decision_date, **options)
            if not input_bindings or set(input_bindings) != set(initial_binding["package_ids"]):
                raise InputReadinessError("策略包输入绑定不完整")
        except InputReadinessError as exc:
            error = {"message": str(exc), "context": exc.context}
            if (not persisted or persisted["publication_status"] != "WAITING_DATA"
                    or persisted.get("last_reason_code") != exc.error_code or persisted.get("last_error_json") != error):
                persisted = self.repository.wait_for_inputs(run, reason_code=exc.error_code, error=error)
            return {"program_id": program_id, "forward_run_id": persisted["forward_run_id"],
                    "status": "WAITING_DATA", "stage": "INPUT_READINESS", "reason_code": exc.error_code,
                    "decision_as_of_trade_date": decision_date.isoformat(), "target_trade_date": target_date.isoformat(),
                    **error}

        def check_open():
            if require_before_open and not publication_timing(self.now_provider(), target_date)["execution_eligible"]:
                raise _TargetOpenPassed("目标交易日已开盘，跳过选股",
                    context={"target_trade_date": target_date.isoformat(),
                             "decision_as_of_trade_date": decision_date.isoformat()})

        try:
            check_open()
        except _TargetOpenPassed as exc:
            return {"program_id": program_id, "status": OPEN_PASSED, **exc.context}
        persisted = self.repository.begin_attempt(run)
        if any(persisted.get(k) != v for k, v in expected_attempt_identity.items()):
            raise RuntimeError("advisory forward attempt identity differs from the gated Program/date context")
        publication_payload: dict[str, Any] | None = None
        try:
            check_open()
            program, binding, selection_run, runtime_config = self.program_service.prepare_forward_selection(
                program_id,
                decision_as_of_trade_date=decision_date,
                target_trade_date=target_date,
                expected_program_version=run.program_version,
                expected_binding_version_id=run.binding_version_id,
                input_bindings=input_bindings,
                before_selection=check_open,
            )
            if (
                program.version != initial_program.version
                or binding.binding_version_id != initial_binding["binding_version_id"]
            ):
                raise DataUnavailableError(
                    "Advisory Program binding changed before forward Selection completed",
                    context={"program_id": program_id, "target_trade_date": target_date.isoformat()},
                )
            active_episodes = self.program_service.active_episode_objects(program_id)
            previous_list = next(
                (
                    item
                    for item in self.program_service.repository.list_versions(program_id, limit=100, offset=0)
                    if item.version_status == LIST_VERSION_STATUS_PUBLISHED and item.trade_date < target_date
                ),
                None,
            )
            previous_items = self.program_service.repository.list_version_items(previous_list.list_version_id) if previous_list else []
            candidates = candidates_from_selection_run(selection_run)
            signal_market = None
            signal_previous = ()
            if program.recommendation_policy_version == "advisory_recommendation_signal_v1":
                from backend.services.advisory_signal_policy import previous_signal_episodes
                signal_previous = previous_signal_episodes(previous_list, previous_items, active_episodes)
                signal_market = self.program_service.load_forward_market_marks(
                    symbols=sorted({c.symbol for c in candidates} | {e.symbol for e in signal_previous}),
                    target_trade_date=decision_date, signal_policy=True, suspension_pin=signal_inputs["suspend_d"])
                if not signal_market:
                    raise DataUnavailableError("recommendation close/suspension inputs are unavailable")
            account_receipt = runtime_config.get("advisory_account_decision_receipt")
            if account_receipt is not None:
                universe = runtime_config.get("universe_selection") or {}
                if universe.get("mode", "stock_universe") != "stock_universe" or universe.get("pool_ids"):
                    raise DataUnavailableError("Account role decisions require their complete native PIT pool",
                        context={"reason_code":"ADVISORY_ACCOUNT_UNIVERSE_CONFLICT"})
            else:
                candidates, runtime_config = self.program_service.apply_universe_admission(
                    candidates,
                    trade_date=target_date,
                    runtime_config=runtime_config,
                )
            position_controls = advisory_phase2_position_controls(
                config=runtime_config, package_id=binding.package_ids[0], target_date=target_date,
                cutoff=decision_date, holding_symbols={episode.symbol for episode in [*active_episodes, *signal_previous]},
            )
            review_run_id = _stable_id(
                "advrun",
                program.program_id,
                binding.binding_version_id,
                target_date.isoformat(),
                selection_run.run_id,
            )
            list_version, items = _build_publication_list(
                program=program,
                binding_version_id=binding.binding_version_id,
                review_run_id=review_run_id,
                target_trade_date=target_date,
                decision_as_of_trade_date=decision_date,
                selection_run_id=selection_run.run_id,
                candidates=candidates,
                active_episodes=active_episodes,
                previous_list=previous_list,
                previous_items=previous_items,
                universe_receipt=runtime_config.get("advisory_universe_receipt"),
                account_decision_receipt=account_receipt,
                signal_market=signal_market,
                position_controls=position_controls,
            )
            if signal_inputs:
                runtime_config = {**runtime_config, "signal_inputs": signal_inputs}
                list_version.summary_json["signal_inputs"] = signal_inputs
            review_run = AdvisoryReviewRun(
                review_run_id=review_run_id,
                program_id=program.program_id,
                binding_version_id=binding.binding_version_id,
                trade_date=target_date,
                run_type=REVIEW_RUN_TYPE_RUN,
                status=REVIEW_RUN_STATUS_WAITING_DATA,
                data_source=selection_run.data_source,
                selection_run_id=selection_run.run_id,
                selection_run_ids=[selection_run.run_id],
                runtime_config_json=runtime_config,
                finished_at=None,
                created_by="advisory_forward",
            )
            from .input_readiness import summaries
            list_version.summary_json["input_readiness"] = summaries(input_bindings)
            try:
                model_resolution = self._freeze_model_resolution(
                    program=program,
                    active_binding={
                        "binding_version_id": binding.binding_version_id,
                        "package_ids": list(binding.package_ids),
                    },
                    selection_run=selection_run,
                )
            except Exception as exc:
                LOGGER.exception(
                    "advisory forward model resolution failed program_id=%s target=%s",
                    program.program_id,
                    target_date.isoformat(),
                )
                model_resolution = {
                    "status": "FAILED",
                    "reason_code": str(
                        getattr(exc, "reason_code", None)
                        or getattr(exc, "error_code", None)
                        or "ADVISORY_MODEL_PROGRAM_DESCRIPTOR_INVALID"
                    ),
                    "message": str(exc),
                    "error_type": type(exc).__name__,
                }
            publication_payload = {
                "schema_version": "advisory_forward_publication_v1",
                "program_id": program.program_id,
                "program_version": program.version,
                "binding_version_id": binding.binding_version_id,
                "decision_as_of_trade_date": decision_date.isoformat(),
                "target_trade_date": target_date.isoformat(),
                "selection_run_id": selection_run.run_id,
                "list_version_id": list_version.list_version_id,
                "active_episode_state_hash": _active_episode_state_hash(active_episodes),
                "program_snapshot": program_to_dict(program),
                "items": [list_item_to_dict(item) for item in items],
                "input_readiness": summaries(input_bindings),
            }
            if signal_inputs:
                publication_payload["signal_inputs"] = signal_inputs
            if account_receipt is not None:
                publication_payload["advisory_account_decision_receipt"] = account_receipt
            if position_controls is not None:
                publication_payload["phase2_position_controls"] = position_controls
                publication_payload["phase2_position_controls_sha256"] = canonical_json_sha256(position_controls)
            committed = self.repository.commit_publication(
                forward_run_id=str(persisted["forward_run_id"]),
                expected_program_version=program.version,
                expected_binding_version_id=binding.binding_version_id,
                review_run=review_run,
                list_version=list_version,
                items=items,
                model_resolution=model_resolution,
                publication_payload=publication_payload,
                require_before_open=require_before_open,
            )
        except Exception as exc:
            if input_bindings and not isinstance(exc, DataUnavailableError):
                try:
                    self.input_readiness.recheck(input_bindings)
                except InputReadinessError as changed:
                    # A remote inference wrapper may report a generic provider
                    # failure when a writer invalidated the captured version.
                    exc = changed
                except Exception:
                    LOGGER.exception("input recheck failed while recording forward publication failure")
            failed = self.repository.mark_failure(
                forward_run_id=str(persisted["forward_run_id"]),
                stage="AFTER_CLOSE_PUBLISH",
                reason_code=str(
                    getattr(exc, "error_code", None)
                    or getattr(exc, "reason_code", None)
                    or "ADVISORY_FORWARD_PUBLICATION_FAILED"
                ),
                error={"message": str(exc), "context": dict(getattr(exc, "context", {}) or {})},
                waiting_data=isinstance(exc, DataUnavailableError) and not isinstance(exc, _TargetOpenPassed),
            )
            if _published_publication_matches(failed, publication_payload):
                return self._resume_published_observation(failed)
            if isinstance(exc, _TargetOpenPassed):
                return {"program_id": program_id, "forward_run_id": persisted["forward_run_id"],
                        "status": OPEN_PASSED, "reason_code": exc.error_code, **exc.context}
            raise exc
        try:
            observation = self._model_observation(
                forward_run_id=str(committed["forward_run_id"]),
                program=program,
                binding_version_id=binding.binding_version_id,
                decision_date=decision_date,
                target_date=target_date,
                frozen_resolution=dict(committed.get("model_resolution_json") or model_resolution),
                selection_run_id=str(committed["selection_run_id"]),
                review_run_id=str(committed["review_run_id"]),
                list_version_id=str(committed["list_version_id"]),
            )
        except Exception as exc:
            LOGGER.exception(
                "advisory forward model observation failed program_id=%s target=%s",
                program.program_id,
                target_date.isoformat(),
            )
            observation = AdvisoryForwardModelObservationV1(
                observation_id=_stable_id("advobs", str(committed["forward_run_id"])),
                forward_run_id=str(committed["forward_run_id"]),
                program_id=program.program_id,
                binding_version_id=binding.binding_version_id,
                decision_as_of_trade_date=decision_date,
                target_trade_date=target_date,
                status="FAILED",
                reason_code="ADVISORY_FORWARD_MODEL_OBSERVATION_FAILED",
                message=f"unexpected model observation failure: {type(exc).__name__}",
                package_id=model_resolution.get("package_id"),
                manifest_sha256=model_resolution.get("manifest_sha256"),
                style_profile_id=model_resolution.get("style_profile_id"),
                style_profile_hash=model_resolution.get("style_profile_hash"),
                model_descriptor_sha256=model_resolution.get("descriptor_sha256"),
                bundle_id=model_resolution.get("bundle_id"),
            )
        self._save_observation_visible(observation)
        return {
            "program_id": program.program_id,
            "forward_run_id": committed["forward_run_id"],
            "status": "PUBLISHED",
            "target_trade_date": target_date.isoformat(),
            "model_status": observation.status,
            "model_reason_code": observation.reason_code,
            "settlement_status": committed.get("settlement_status"),
            "publication_timing": (committed.get("run_payload_json") or {}).get("publication_timing"),
        }

    def _resume_published_observation(self, persisted: Mapping[str, Any]) -> dict[str, Any]:
        detail = self.repository.get(str(persisted["forward_run_id"]))
        existing = detail.get("model_observation")
        if existing is not None and not is_retryable_model_observation(existing):
            return {
                "program_id": persisted["program_id"],
                "forward_run_id": persisted["forward_run_id"],
                "status": "IDEMPOTENT_REPLAY",
                "target_trade_date": persisted["target_trade_date"].isoformat(),
                "model_status": existing["status"],
                "model_reason_code": existing.get("reason_code"),
            }
        current_program = self.program_service.get_program(str(persisted["program_id"]))
        run_payload = dict(persisted.get("run_payload_json") or {})
        program = _frozen_program(current_program, run_payload.get("program_snapshot"))
        try:
            observation = self._model_observation(
                forward_run_id=str(persisted["forward_run_id"]),
                program=program,
                binding_version_id=str(persisted["binding_version_id"]),
                decision_date=persisted["decision_as_of_trade_date"],
                target_date=persisted["target_trade_date"],
                frozen_resolution=dict(persisted.get("model_resolution_json") or {}),
                selection_run_id=str(persisted["selection_run_id"]),
                review_run_id=str(persisted["review_run_id"]),
                list_version_id=str(persisted["list_version_id"]),
            )
        except Exception as exc:
            LOGGER.exception(
                "advisory forward model observation retry failed program_id=%s target=%s",
                program.program_id,
                persisted["target_trade_date"].isoformat(),
            )
            observation = AdvisoryForwardModelObservationV1(
                observation_id=_stable_id("advobs", str(persisted["forward_run_id"])),
                forward_run_id=str(persisted["forward_run_id"]),
                program_id=program.program_id,
                binding_version_id=str(persisted["binding_version_id"]),
                decision_as_of_trade_date=persisted["decision_as_of_trade_date"],
                target_trade_date=persisted["target_trade_date"],
                status="FAILED",
                reason_code="ADVISORY_FORWARD_MODEL_OBSERVATION_FAILED",
                message=f"unexpected model observation failure: {type(exc).__name__}",
                package_id=(persisted.get("model_resolution_json") or {}).get("package_id"),
                manifest_sha256=(persisted.get("model_resolution_json") or {}).get("manifest_sha256"),
                model_descriptor_sha256=(persisted.get("model_resolution_json") or {}).get("descriptor_sha256"),
                bundle_id=(persisted.get("model_resolution_json") or {}).get("bundle_id"),
            )
        self._save_observation_visible(observation)
        return {
            "program_id": persisted["program_id"],
            "forward_run_id": persisted["forward_run_id"],
            "status": "IDEMPOTENT_REPLAY",
            "target_trade_date": persisted["target_trade_date"].isoformat(),
            "model_status": observation.status,
            "model_reason_code": observation.reason_code,
        }

    def _save_observation_visible(self, observation: AdvisoryForwardModelObservationV1) -> None:
        try:
            self.repository.save_observation(observation)
        except Exception as exc:
            LOGGER.exception(
                "advisory forward model observation persistence failed forward_run_id=%s",
                observation.forward_run_id,
            )
            reason_code = "ADVISORY_FORWARD_MODEL_OBSERVATION_PERSIST_FAILED"
            self.repository.mark_observation_failure(
                forward_run_id=observation.forward_run_id,
                reason_code=reason_code,
                error={"message": str(exc), "error_type": type(exc).__name__},
            )
            raise

    def _freeze_model_resolution(
        self,
        *,
        program: AdvisoryProgram,
        active_binding: Mapping[str, Any],
        selection_run: Any,
    ) -> dict[str, Any]:
        model_root = self.model_service.model_root()
        binding_version_id = str(active_binding["binding_version_id"])
        if not model_root or not self.model_resolver.is_configured(
            model_root=model_root,
            program_id=program.program_id,
            binding_version_id=binding_version_id,
        ):
            return {
                "status": "UNAVAILABLE",
                "reason_code": "ADVISORY_MODEL_BUNDLE_NOT_AVAILABLE_FOR_PACKAGE",
            }
        resolution = self.model_resolver.resolve(
            model_root=model_root,
            program=program,
            active_binding=active_binding,
            selection_run=selection_run,
        )
        return {
            "status": "CONFIGURED",
            "program_id": resolution.program_id,
            "binding_version_id": resolution.binding_version_id,
            "package_id": resolution.package_id,
            "manifest_sha256": resolution.manifest_sha256,
            "style_profile_id": resolution.style_profile_id,
            "style_profile_hash": resolution.style_profile_hash,
            "bundle_id": resolution.bundle_id,
            "bundle_manifest_sha256": resolution.bundle_manifest_sha256,
            "model_role": resolution.model_role,
            "shadow_policy_sha256": resolution.shadow_policy_sha256,
            "selection_runtime_semantics_hash": resolution.selection_runtime_semantics_hash,
            "feature_schema_version": resolution.feature_schema_version,
            "feature_schema_hash": resolution.feature_schema_hash,
            "component_roles": dict(resolution.component_roles),
            "terminal_weights": dict(resolution.terminal_weights),
            "descriptor_sha256": resolution.descriptor_sha256,
        }

    def _model_observation(
        self,
        *,
        forward_run_id: str,
        program: AdvisoryProgram,
        binding_version_id: str,
        decision_date: date,
        target_date: date,
        frozen_resolution: Mapping[str, Any],
        selection_run_id: str,
        review_run_id: str,
        list_version_id: str,
    ) -> AdvisoryForwardModelObservationV1:
        if frozen_resolution.get("status") != "CONFIGURED":
            resolution_status = str(frozen_resolution.get("status") or "UNAVAILABLE")
            return AdvisoryForwardModelObservationV1(
                observation_id=_stable_id("advobs", forward_run_id),
                forward_run_id=forward_run_id,
                program_id=program.program_id,
                binding_version_id=binding_version_id,
                decision_as_of_trade_date=decision_date,
                target_trade_date=target_date,
                status="FAILED" if resolution_status == "FAILED" else "UNAVAILABLE",
                reason_code=str(
                    frozen_resolution.get("reason_code")
                    or "ADVISORY_MODEL_BUNDLE_NOT_AVAILABLE_FOR_PACKAGE"
                ),
                message=str(
                    frozen_resolution.get("message")
                    or (
                        "model descriptor resolution failed at publication time"
                        if resolution_status == "FAILED"
                        else "no exact model descriptor was configured at publication time"
                    )
                ),
            )
        prediction = self.model_service.model_shadow_for_forward(
            program=program,
            binding_version_id=binding_version_id,
            target_trade_date=target_date,
            list_version_id=list_version_id,
            review_run_id=review_run_id,
            selection_run_id=selection_run_id,
        )
        effective_descriptor_sha256 = (
            prediction.get("model_descriptor_sha256") or frozen_resolution.get("descriptor_sha256")
        )
        effective_bundle_id = prediction.get("bundle_id") or frozen_resolution.get("bundle_id")
        if frozen_resolution.get("status") == "CONFIGURED" and (
            effective_descriptor_sha256 != frozen_resolution.get("descriptor_sha256")
            or effective_bundle_id != frozen_resolution.get("bundle_id")
        ):
            raise RuntimeError("model inference identity differs from the publication-frozen descriptor")
        outcome = prediction.get("outcome") if isinstance(prediction.get("outcome"), Mapping) else {}
        price_range = prediction.get("price_range") if isinstance(prediction.get("price_range"), Mapping) else {}
        reason_code = (
            prediction.get("reason_code")
            or outcome.get("reason_code")
            or price_range.get("reason_code")
        )
        status = str(prediction.get("status") or "FAILED")
        if status == "EXPERIMENTAL_SHADOW":
            observation_status = "EXPERIMENTAL_SHADOW"
        elif str(reason_code or "") in RETRYABLE_MODEL_OBSERVATION_REASON_CODES:
            observation_status = "FAILED"
        else:
            observation_status = "UNAVAILABLE"
        maturity_horizons = list(outcome.get("horizons") or [])
        if frozen_resolution.get("model_role") == META_LABEL_MODEL_ROLE:
            if prediction.get("model_role") != META_LABEL_MODEL_ROLE:
                raise RuntimeError("model inference role differs from the publication-frozen descriptor")
            if prediction.get("shadow_policy_sha256") != frozen_resolution.get("shadow_policy_sha256"):
                raise RuntimeError("model inference policy differs from the publication-frozen descriptor")
            policy_horizon = prediction.get("shadow_policy_maturity_horizon_days")
            if not isinstance(policy_horizon, int) or isinstance(policy_horizon, bool) or policy_horizon <= 0:
                raise RuntimeError("meta-label model inference is missing policy maturity")
            maturity_horizons.append(policy_horizon)
        for candidate in outcome.get("candidates") or []:
            if not isinstance(candidate, Mapping):
                raise RuntimeError("model outcome candidate is not an object")
            holding = candidate.get("holding_period")
            if not isinstance(holding, Mapping) or "range_high_days" not in holding:
                raise RuntimeError("model outcome candidate is missing holding-period maturity")
            maturity_horizons.append(holding["range_high_days"])
        maturity = _maturity_date(
            target_date,
            horizons=maturity_horizons,
            calendar=self.calendar,
        )
        return AdvisoryForwardModelObservationV1(
            observation_id=_stable_id("advobs", forward_run_id),
            forward_run_id=forward_run_id,
            program_id=program.program_id,
            binding_version_id=binding_version_id,
            decision_as_of_trade_date=decision_date,
            target_trade_date=target_date,
            status=observation_status,
            reason_code=reason_code,
            message=(
                prediction.get("message")
                or outcome.get("message")
                or price_range.get("message")
            ),
            package_id=prediction.get("package_id") or frozen_resolution.get("package_id"),
            manifest_sha256=prediction.get("manifest_sha256") or frozen_resolution.get("manifest_sha256"),
            style_profile_id=prediction.get("style_profile_id") or frozen_resolution.get("style_profile_id"),
            style_profile_hash=prediction.get("style_profile_hash") or frozen_resolution.get("style_profile_hash"),
            model_descriptor_sha256=effective_descriptor_sha256,
            bundle_id=effective_bundle_id,
            outcome_bundle_id=outcome.get("outcome_bundle_id"),
            price_range_bundle_id=price_range.get("price_range_bundle_id"),
            feature_schema_version=prediction.get("feature_schema_version"),
            candidate_count=int(prediction.get("candidate_count") or 0),
            shortlist_count=int(prediction.get("shortlist_count") or 0),
            maturity_trade_date=maturity,
            prediction_payload_json={
                **prediction,
                "child_status": {
                    "outcome": outcome.get("status") or "OUTCOME_UNAVAILABLE",
                    "price_range": price_range.get("status") or "PRICE_RANGE_UNAVAILABLE",
                },
            },
        )

    def _settle(self, persisted: Mapping[str, Any]) -> dict[str, Any]:
        program_id = str(persisted["program_id"])
        terminal = self._terminal_settlement(str(persisted["forward_run_id"]))
        if terminal is not None:
            return terminal
        current_program = self.program_service.get_program(program_id)
        publication_payload = dict(persisted.get("run_payload_json") or {})
        program = _frozen_program(current_program, publication_payload.get("program_snapshot"))
        selection_run = self.program_service.selection_service.get_run(str(persisted["selection_run_id"]))
        candidates = [
            replace(candidate, next_open_executable=None, next_close=None)
            for candidate in candidates_from_selection_run(selection_run)
        ]
        candidates = _publication_candidate_projection(
            candidates,
            publication_payload.get("items"),
        )
        account_receipt = publication_payload.get("advisory_account_decision_receipt")
        position_controls = publication_payload.get("phase2_position_controls")
        if position_controls is not None and (
            canonical_json_sha256(position_controls) != publication_payload.get("phase2_position_controls_sha256")
            or position_controls.get("cutoff") != persisted["decision_as_of_trade_date"].isoformat()
        ):
            raise DataUnavailableError("frozen forward position controls differ from publication evidence")
        if account_receipt is not None:
            observed = {item.symbol for item in candidates}
            for symbol in set(account_receipt["snapshot"]["holdings"]) - observed:
                candidates.append(AdvisoryCandidate(symbol=symbol,
                    rank=max((item.rank for item in candidates),default=0)+1,
                    component_scores={"rank_status":"UNKNOWN_UNSCORED_ACCOUNT_HOLDING"}))
        active_episodes = self.program_service.active_episode_objects(program_id)
        active_hash = _active_episode_state_hash(active_episodes)
        terminal = self._terminal_settlement(str(persisted["forward_run_id"]))
        if terminal is not None:
            return terminal
        symbols = sorted({candidate.symbol for candidate in candidates} | {episode.symbol for episode in active_episodes})
        marks = self.program_service.load_forward_market_marks(
            symbols=symbols,
            target_trade_date=persisted["target_trade_date"],
        )
        if not marks:
            raise DataUnavailableError(
                "target-open market rows are unavailable",
                context={"target_trade_date": persisted["target_trade_date"].isoformat()},
            )
        result = self.program_service.evaluate_forward_settlement(
            program=program,
            target_trade_date=persisted["target_trade_date"],
            candidates=candidates,
            market_by_symbol=marks,
            active_episodes=active_episodes,
            **({"account_decision_receipt":account_receipt} if account_receipt is not None else {}),
            **({"position_controls": position_controls} if position_controls is not None else {}),
        )
        if result.review_status == "WAITING_DATA":
            waiting_symbols = sorted(
                decision.symbol for decision in result.decisions if decision.action == "WAITING"
            )
            waiting = self.repository.mark_failure(
                forward_run_id=str(persisted["forward_run_id"]),
                stage="TARGET_OPEN_SETTLE",
                reason_code="ADVISORY_FORWARD_TARGET_OPEN_WAITING_DATA",
                error={
                    "message": "target-open settlement is waiting for authoritative price data",
                    "context": {
                        "target_trade_date": persisted["target_trade_date"].isoformat(),
                        "symbols": waiting_symbols,
                    },
                },
                waiting_data=True,
            )
            return {
                "program_id": program_id,
                "forward_run_id": waiting["forward_run_id"],
                "status": "WAITING_DATA",
                "target_trade_date": persisted["target_trade_date"].isoformat(),
                "reason_code": "ADVISORY_FORWARD_TARGET_OPEN_WAITING_DATA",
                "waiting_symbols": waiting_symbols,
            }
        enriched_decisions = [
            replace(
                decision,
                binding_version_id=str(persisted["binding_version_id"]),
                review_run_id=str(persisted["review_run_id"]),
                list_version_id=str(persisted["list_version_id"]),
            )
            for decision in result.decisions
        ]
        updated_program = replace(
            current_program,
            status=current_program.status,
            last_review_status=result.review_status,
            latest_review_trade_date=persisted["target_trade_date"],
            updated_at=utcnow(),
        )
        metrics = compute_program_metrics(updated_program, result.active_pool)
        result = replace(result, program=updated_program, decisions=enriched_decisions, metrics=metrics)
        settlement_payload = _settlement_payload(
            program_id=program_id,
            target_trade_date=persisted["target_trade_date"],
            review_status=result.review_status,
            decisions=enriched_decisions,
            active_pool=result.active_pool,
        )
        committed = self.repository.commit_settlement(
            forward_run_id=str(persisted["forward_run_id"]),
            expected_active_episode_state_hash=active_hash,
            expected_program_version=current_program.version,
            expected_program_status=current_program.status,
            result=result,
            decisions=enriched_decisions,
            program=updated_program,
            settlement_payload=settlement_payload,
        )
        return {
            "program_id": program_id,
            "forward_run_id": committed["forward_run_id"],
            "status": committed["settlement_status"],
            "target_trade_date": persisted["target_trade_date"].isoformat(),
        }

    def _terminal_settlement(self, forward_run_id: str) -> dict[str, Any] | None:
        detail = self.repository.get(forward_run_id)
        forward = dict(detail["forward_run"])
        status = str(forward.get("settlement_status") or "")
        if status not in {"SETTLED", "NOT_ENTERED"}:
            return None
        return {
            "program_id": str(forward["program_id"]),
            "forward_run_id": str(forward["forward_run_id"]),
            "status": status,
            "target_trade_date": forward["target_trade_date"].isoformat(),
            "idempotent_replay": True,
        }

    def _visible_failure(self, payload: Mapping[str, Any], *, stage: str, exc: Exception) -> dict[str, Any]:
        reason_code = getattr(exc, "error_code", None) or getattr(exc, "reason_code", None) or f"ADVISORY_FORWARD_{stage}_FAILED"
        context = dict(getattr(exc, "context", {}) or {})
        LOGGER.exception(
            "advisory forward stage failed program_id=%s decision=%s target=%s stage=%s reason_code=%s context=%s",
            payload.get("program_id"),
            payload.get("decision_as_of_trade_date"),
            payload.get("target_trade_date"),
            stage,
            reason_code,
            context,
        )
        forward_run_id = payload.get("forward_run_id")
        if forward_run_id:
            self.repository.mark_failure(
                forward_run_id=str(forward_run_id),
                stage=stage,
                reason_code=str(reason_code),
                error={"message": str(exc), "context": context},
                waiting_data=isinstance(exc, DataUnavailableError),
            )
        return {
            "program_id": payload.get("program_id"),
            "forward_run_id": forward_run_id,
            "status": "WAITING_DATA" if isinstance(exc, DataUnavailableError) else "FAILED",
            "stage": stage,
            "reason_code": reason_code,
            "message": str(exc),
            "context": context,
        }


def _scheduled(program: AdvisoryProgram) -> bool:
    schedule = dict(program.review_schedule or {})
    return program.status == PROGRAM_STATUS_ENABLED and schedule.get("frequency") == "daily_after_close"


def _model_evaluation_epoch_identity(row: Mapping[str, Any]) -> tuple[str, str, str, str] | None:
    prediction = row.get("prediction_payload_json")
    if (
        row.get("status") != "EXPERIMENTAL_SHADOW"
        or not isinstance(prediction, Mapping)
        or prediction.get("model_role") != META_LABEL_MODEL_ROLE
        or prediction.get("evaluation_contract_version") != "advisory_forward_model_evaluation_v1"
    ):
        return None
    identity = (
        str(row.get("model_descriptor_sha256") or ""),
        str(row.get("bundle_id") or ""),
        str(prediction.get("shadow_policy_sha256") or ""),
        str(prediction.get("cost_policy_sha256") or ""),
    )
    return identity if all(identity) else None


def _after_close_time() -> tuple[int, int]:
    raw = (os.getenv("AISTOCK_ADVISORY_FORWARD_AFTER_CLOSE_TIME") or "16:30:00").strip()
    parts = raw.split(":")
    if len(parts) not in {2, 3} or any(not part.isdigit() for part in parts):
        raise ValueError("AISTOCK_ADVISORY_FORWARD_AFTER_CLOSE_TIME must be HH:MM or HH:MM:SS")
    hour, minute = int(parts[0]), int(parts[1])
    second = int(parts[2]) if len(parts) == 3 else 0
    if second != 0:
        raise ValueError("AISTOCK_ADVISORY_FORWARD_AFTER_CLOSE_TIME seconds must be 00")
    return _validate_after_close_parts(hour, minute)


def _validate_after_close_parts(hour: int, minute: int) -> tuple[int, int]:
    if not 0 <= int(hour) <= 23 or not 0 <= int(minute) <= 59:
        raise ValueError("Advisory forward after-close time is outside the valid clock range")
    return int(hour), int(minute)


def _active_episode_state_hash(episodes: list[Any]) -> str:
    return canonical_json_sha256(sorted((episode_to_dict(item) for item in episodes), key=lambda row: row["episode_id"]))


def _build_publication_list(
    *,
    program: AdvisoryProgram,
    binding_version_id: str,
    review_run_id: str,
    target_trade_date: date,
    decision_as_of_trade_date: date,
    selection_run_id: str,
    candidates: list[AdvisoryCandidate],
    active_episodes: list[Any],
    previous_list: AdvisoryRecommendationListVersion | None,
    previous_items: list[AdvisoryRecommendationListItem],
    universe_receipt: Mapping[str, Any] | None = None,
    account_decision_receipt: Mapping[str, Any] | None = None,
    signal_market: Mapping[str, Any] | None = None,
    position_controls: Mapping[str, Any] | None = None,
) -> tuple[AdvisoryRecommendationListVersion, list[AdvisoryRecommendationListItem]]:
    if program.recommendation_policy_version == "advisory_recommendation_signal_v1":
        if signal_market is None:
            raise DataUnavailableError("signal publication requires a frozen batch of decision-day market facts")
        from backend.services.advisory_signal_policy import build_signal_publication
        return build_signal_publication(program=program, binding_version_id=binding_version_id,
            review_run_id=review_run_id, target_trade_date=target_trade_date,
            decision_as_of_trade_date=decision_as_of_trade_date, selection_run_id=selection_run_id,
            candidates=candidates, active_episodes=active_episodes, previous_list=previous_list,
            previous_items=previous_items, signal_market=signal_market, universe_receipt=universe_receipt,
            account_decision_receipt=account_decision_receipt, position_controls=position_controls)
    if account_decision_receipt is not None:
        from backend.services.advisory_account_decision.forward import build_forward_account_list
        return build_forward_account_list(receipt=dict(account_decision_receipt),program=program,
            binding_version_id=binding_version_id,review_run_id=review_run_id,target_trade_date=target_trade_date,
            decision_as_of_trade_date=decision_as_of_trade_date,selection_run_id=selection_run_id,candidates=candidates,
            active_episodes=active_episodes,previous_list=previous_list,previous_items=previous_items,
            universe_receipt=universe_receipt)
    previous_by_symbol = {item.symbol: item for item in previous_items}
    active_by_symbol = {item.symbol: item for item in active_episodes}
    manual_blocks = (position_controls or {}).get("manual_buy_blocks", {})
    st_exits = (position_controls or {}).get("st_exit_suggestions", {})
    list_version_id = _stable_id(
        "advlv",
        program.program_id,
        binding_version_id,
        target_trade_date.isoformat(),
        selection_run_id,
    )
    items: list[AdvisoryRecommendationListItem] = []
    for candidate in sorted(candidates, key=lambda row: (row.rank, row.symbol)):
        previous = previous_by_symbol.get(candidate.symbol)
        episode = active_by_symbol.get(candidate.symbol)
        if episode is not None:
            action = ACTION_HOLD
            state = "ACTIVE"
            reason = "PENDING_TARGET_OPEN_REVIEW"
        else:
            action = ACTION_WATCH
            state = "WATCH"
            reason = "PENDING_TARGET_OPEN_ENTRY" if candidate.rank <= int(program.review_policy["rank_enter_threshold"]) else "OUTSIDE_ENTRY_THRESHOLD"
            if candidate.symbol in manual_blocks:
                reason = "MANUAL_BUY_BLACKLIST_ACTIVE"
        if candidate.symbol in st_exits:
            reason = "ST_FORCE_EXIT_CONFIRMED"
        evidence = {
            "schema_version": "advisory_forward_publication_item_v1",
            "source_run_id": selection_run_id,
            "decision_as_of_trade_date": decision_as_of_trade_date.isoformat(),
            "target_trade_date": target_trade_date.isoformat(),
            "review_policy_sha256": program.review_policy_sha256,
            "component_scores": candidate.component_scores,
            **({"manual_buy_blacklist": manual_blocks[candidate.symbol]} if candidate.symbol in manual_blocks else {}),
            **({"st_force_exit": {"status": "EXIT_RECOMMENDED", "evidence": st_exits[candidate.symbol]}}
               if candidate.symbol in st_exits else {}),
        }
        items.append(
            AdvisoryRecommendationListItem(
                list_item_id=_stable_id("advli", list_version_id, candidate.symbol),
                list_version_id=list_version_id,
                program_id=program.program_id,
                binding_version_id=binding_version_id,
                symbol=candidate.symbol,
                item_state=state,
                action=action,
                reason_code=reason,
                stock_name=candidate.stock_name,
                episode_id=episode.episode_id if episode else None,
                previous_action=previous.action if previous else None,
                rank=candidate.rank,
                score=candidate.score,
                previous_rank=previous.rank if previous else None,
                previous_score=previous.score if previous else None,
                price_basis=program.entry_price_basis,
                effective_trade_date=target_trade_date,
                component_scores_json=candidate.component_scores,
                evidence_json=evidence,
                operation_advice_json={
                    **({"manual_buy_blacklist": manual_blocks[candidate.symbol]} if candidate.symbol in manual_blocks else {}),
                    **({"st_force_exit": evidence["st_force_exit"]} if candidate.symbol in st_exits else {}),
                    "action": action,
                    "reason_code": reason,
                    "effective_trade_date": target_trade_date.isoformat(),
                    "price_basis": program.entry_price_basis,
                },
            )
        )
    candidate_symbols = {candidate.symbol for candidate in candidates}
    for episode in sorted(active_episodes, key=lambda row: (row.symbol, row.episode_id)):
        if episode.symbol in candidate_symbols:
            continue
        previous = previous_by_symbol.get(episode.symbol)
        reason = "ST_FORCE_EXIT_CONFIRMED" if episode.symbol in st_exits else "PENDING_TARGET_OPEN_REVIEW"
        evidence = {
            "schema_version": "advisory_forward_publication_item_v1",
            "source_run_id": selection_run_id,
            "decision_as_of_trade_date": decision_as_of_trade_date.isoformat(),
            "target_trade_date": target_trade_date.isoformat(),
            "review_policy_sha256": program.review_policy_sha256,
            "component_scores": {},
            **({"st_force_exit": {"status": "EXIT_RECOMMENDED", "evidence": st_exits[episode.symbol]}}
               if episode.symbol in st_exits else {}),
        }
        items.append(
            AdvisoryRecommendationListItem(
                list_item_id=_stable_id("advli", list_version_id, episode.symbol),
                list_version_id=list_version_id,
                program_id=program.program_id,
                binding_version_id=binding_version_id,
                symbol=episode.symbol,
                item_state="WAITING",
                action=ACTION_WAITING,
                reason_code=reason,
                stock_name=episode.stock_name,
                episode_id=episode.episode_id,
                previous_action=previous.action if previous else None,
                previous_rank=previous.rank if previous else episode.current_rank,
                previous_score=previous.score if previous else episode.current_score,
                price_basis=program.exit_price_basis,
                effective_trade_date=target_trade_date,
                evidence_json=evidence,
                operation_advice_json={
                    **({"st_force_exit": evidence["st_force_exit"]} if episode.symbol in st_exits else {}),
                    "action": ACTION_WAITING,
                    "reason_code": reason,
                    "effective_trade_date": target_trade_date.isoformat(),
                    "price_basis": program.exit_price_basis,
                },
            )
        )
    active_count = sum(item.item_state == "ACTIVE" for item in items)
    summary = {
        "schema_version": "advisory_forward_publication_summary_v1",
        "advisory_date_context": {
            "decision_as_of_trade_date": decision_as_of_trade_date.isoformat(),
            "selection_as_of_trade_date": decision_as_of_trade_date.isoformat(),
            "target_trade_date": target_trade_date.isoformat(),
        },
        "selection_run_id": selection_run_id,
        "publication_stage": "AFTER_CLOSE_PUBLISH",
        "active_count": active_count,
        "watch_count": sum(item.action == ACTION_WATCH for item in items),
        "manual_gate": False,
    }
    if universe_receipt:
        summary["advisory_universe_receipt"] = dict(universe_receipt)
    return (
        AdvisoryRecommendationListVersion(
            list_version_id=list_version_id,
            program_id=program.program_id,
            binding_version_id=binding_version_id,
            review_run_id=review_run_id,
            trade_date=target_trade_date,
            previous_list_version_id=previous_list.list_version_id if previous_list else None,
            version_status=LIST_VERSION_STATUS_PUBLISHED,
            target_count=program.target_count,
            active_count=active_count,
            entered_count=0,
            held_count=sum(item.action == ACTION_HOLD for item in items),
            exited_count=0,
            waiting_count=sum(item.action == ACTION_WAITING for item in items),
            changed_count=sum(item.action != item.previous_action for item in items),
            turnover_rate=0.0,
            overlap_rate=None,
            summary_json=summary,
        ),
        items,
    )


def _publication_candidate_projection(
    candidates: list[AdvisoryCandidate],
    raw_items: Any,
) -> list[AdvisoryCandidate]:
    """Restore the exact candidate subset and ranks frozen at publication."""

    if not isinstance(raw_items, list):
        return candidates
    rank_by_symbol: dict[str, int] = {}
    component_scores_by_symbol: dict[str, dict[str, Any]] = {}
    for raw in raw_items:
        if not isinstance(raw, Mapping) or str(raw.get("action") or "").upper() == "EXIT":
            continue
        symbol = str(raw.get("symbol") or "").strip().upper()
        rank = raw.get("rank")
        if not symbol or not isinstance(rank, int) or isinstance(rank, bool) or rank <= 0:
            continue
        rank_by_symbol[symbol] = rank
        component_scores = raw.get("component_scores_json")
        if isinstance(component_scores, Mapping):
            component_scores_by_symbol[symbol] = dict(component_scores)
    projected = [
        replace(
            candidate,
            rank=rank_by_symbol[candidate.symbol],
            component_scores=component_scores_by_symbol.get(candidate.symbol, candidate.component_scores),
        )
        for candidate in candidates
        if candidate.symbol in rank_by_symbol
    ]
    return sorted(projected, key=lambda row: (row.rank, row.symbol))


def _maturity_date(target_date: date, *, horizons: list[Any], calendar: Any) -> date | None:
    parsed = [int(value) for value in horizons if int(value) > 0]
    if not parsed:
        return None
    current = target_date
    for _ in range(max(parsed)):
        current = calendar.next_trading_day(current, inclusive=False)
    return current


def _stable_id(prefix: str, *parts: str) -> str:
    digest = hashlib.sha256("\x1f".join(parts).encode("utf-8")).hexdigest()[:32]
    return f"{prefix}_{digest}"


def _settlement_decision_identity(decision: Any) -> dict[str, Any]:
    payload = decision_to_dict(decision)
    payload.pop("created_at", None)
    return payload


def _published_publication_matches(
    persisted: Mapping[str, Any],
    publication_payload: Mapping[str, Any] | None,
) -> bool:
    if persisted.get("publication_status") != "PUBLISHED" or publication_payload is None:
        return False
    return str(persisted.get("publication_payload_sha256") or "") == canonical_json_sha256(
        publication_payload
    )


def _settlement_payload(
    *,
    program_id: str,
    target_trade_date: date,
    review_status: str,
    decisions: list[Any],
    active_pool: list[Any],
) -> dict[str, Any]:
    ordered_decisions = sorted(decisions, key=lambda row: (row.symbol, row.action))
    ordered_episodes = sorted(active_pool, key=lambda row: row.episode_id)
    return {
        "schema_version": "advisory_forward_settlement_v1",
        "program_id": program_id,
        "target_trade_date": target_trade_date.isoformat(),
        "review_status": review_status,
        "entered_count": sum(item.action == "ENTER" for item in ordered_decisions),
        "held_count": sum(item.action == "HOLD" for item in ordered_decisions),
        "exited_count": sum(item.action == "EXIT" for item in ordered_decisions),
        "waiting_count": sum(item.action == "WAITING" for item in ordered_decisions),
        "episode_ids": [episode.episode_id for episode in ordered_episodes],
        "decisions": [_settlement_decision_identity(item) for item in ordered_decisions],
        "active_pool": [_settlement_episode_identity(item) for item in ordered_episodes],
    }


def _settlement_episode_identity(episode: Any) -> dict[str, Any]:
    payload = episode_to_dict(episode)
    payload.pop("created_at", None)
    payload.pop("updated_at", None)
    return payload


def _frozen_program(current: AdvisoryProgram, payload: Any) -> AdvisoryProgram:
    if not isinstance(payload, Mapping):
        raise RuntimeError("forward publication is missing its frozen Program snapshot")
    required = {
        "program_id",
        "version",
        "target_count",
        "package_mode",
        "package_ids",
        "package_weights",
        "package_set_hash",
        "review_policy",
        "review_policy_sha256",
        "entry_price_basis",
        "exit_price_basis",
        "review_schedule",
    }
    if not required.issubset(payload) or payload["program_id"] != current.program_id:
        raise RuntimeError("forward publication Program snapshot is incomplete or mismatched")
    return replace(
        current,
        version=int(payload["version"]),
        target_count=int(payload["target_count"]),
        package_mode=str(payload["package_mode"]),
        package_ids=list(payload["package_ids"]),
        package_weights={str(key): float(value) for key, value in dict(payload["package_weights"]).items()},
        fusion_method=payload.get("fusion_method"),
        package_set_hash=str(payload["package_set_hash"]),
        fusion_policy_sha256=payload.get("fusion_policy_sha256"),
        review_policy=dict(payload["review_policy"]),
        review_policy_sha256=str(payload["review_policy_sha256"]),
        entry_price_basis=str(payload["entry_price_basis"]),
        exit_price_basis=str(payload["exit_price_basis"]),
        review_schedule=dict(payload["review_schedule"]),
        recommendation_policy_version=str(payload.get("recommendation_policy_version") or "advisory_recommendation_legacy_v1"),
    )
