"""Best-effort realtime QE archive ingestion hooks.

Formal QE completion paths capture a durable outbox event by default after
their own DB transaction succeeds.  Operators can explicitly disable capture;
archive failures never change the QE loop or experiment compute status.
"""

from __future__ import annotations

import logging
import os
from dataclasses import replace
from typing import Any

from .backfill_service import QEArchiveBackfillService
from .archive_service import is_reference_or_terminal
from .asset_lifecycle import QEValueClass, attach_lifecycle, classify_qe_result, has_lifecycle_evidence
from .event_capture import QEArchiveEventCapture
from .ingest_history import record_decision_skip, record_ingest_history
from .policy import resolve_archive_policy
from .skip_registry import record_policy_skip
from .source_assembler import QEArchiveSourceAssembler


QE_ARCHIVE_REALTIME_ENABLED_ENV = "QE_ARCHIVE_REALTIME_ENABLED"
QE_ARCHIVE_REALTIME_MODE_ENV = "QE_ARCHIVE_REALTIME_MODE"
REALTIME_MODE_OUTBOX = "outbox"
REALTIME_MODE_DIRECT = "direct"
logger = logging.getLogger("aistock.qe_archive.realtime_ingestion")


def _env_truthy(value: str | None) -> bool:
    return (value or "").strip().lower() in {"1", "true", "yes", "y", "on"}


def _env_enabled_by_default(value: str | None) -> bool:
    if value is None or not value.strip():
        return True
    return _env_truthy(value)


class QEArchiveRealtimeIngestion:
    """Small facade for completion-time archive ingestion.

    The safe default for enabled runtime hooks is durable outbox capture. Direct
    archive writes remain available only for explicit rollback/diagnostic use.
    """

    def __init__(
        self,
        *,
        service: QEArchiveBackfillService | None = None,
        event_capture: QEArchiveEventCapture | None = None,
        assembler: QEArchiveSourceAssembler | None = None,
        enabled: bool | None = None,
        mode: str | None = None,
    ) -> None:
        self._service = service or QEArchiveBackfillService()
        self._event_capture = event_capture or QEArchiveEventCapture(enabled=True)
        self._assembler = assembler or QEArchiveSourceAssembler()
        self._enabled = enabled
        self._mode = mode

    @property
    def enabled(self) -> bool:
        if self._enabled is not None:
            return self._enabled
        return _env_enabled_by_default(os.getenv(QE_ARCHIVE_REALTIME_ENABLED_ENV))

    @property
    def mode(self) -> str:
        value = self._mode if self._mode is not None else os.getenv(QE_ARCHIVE_REALTIME_MODE_ENV)
        normalized = (value or REALTIME_MODE_OUTBOX).strip().lower()
        if normalized in {REALTIME_MODE_OUTBOX, REALTIME_MODE_DIRECT}:
            return normalized
        return REALTIME_MODE_OUTBOX

    def archive_loop_completed(
        self,
        *,
        task_id: str,
        loop_id: str,
        loop_index: int | None = None,
    ) -> dict[str, Any]:
        if not self.enabled:
            return {"archived": False, "skipped_reason": "disabled"}
        assembled = True
        try:
            payload = self._assembler.assemble_loop_payload(loop_id=loop_id, task_id=task_id, loop_index=loop_index)
        except Exception as exc:
            assembled = False
            logger.warning("QE archive loop policy payload assembly failed, using minimal payload: %s", exc)
            payload = {
                "source_system": "qe_evolution",
                "source_id": task_id,
                "source_sub_id": loop_id,
                "task_id": task_id,
                "loop_id": loop_id,
                "loop_index": loop_index,
            }
        decision = resolve_archive_policy(
            source_system=str(payload.get("source_system") or "qe_evolution"),
            source_type="loop",
            source_id=task_id,
            source_sub_id=loop_id,
            payload=payload,
            runtime_config=payload.get("config") if isinstance(payload.get("config"), dict) else {},
        )
        lifecycle = (
            classify_qe_result(payload)
            if assembled and has_lifecycle_evidence(payload)
            else None
        )
        if lifecycle is not None:
            payload = attach_lifecycle(payload, lifecycle)
        if (
            lifecycle is not None
            and not lifecycle.archive_eligible
            and lifecycle.value_class is not QEValueClass.CLASSIFICATION_PENDING
        ):
            decision = replace(
                decision,
                archive_policy="SKIP",
                archive_policy_source="qe_asset_lifecycle",
                reason=lifecycle.reason_code,
            )
        if is_reference_or_terminal(payload):
            if self.mode != REALTIME_MODE_OUTBOX:
                return self._service.archive_loop_completed(task_id=task_id, loop_id=loop_id, loop_index=loop_index)
            decision = replace(decision, archive_policy="AUTO", archive_policy_source="qe_terminal_event")
        if not decision.should_archive and not (lifecycle and lifecycle.archive_eligible):
            skip_id = record_policy_skip(decision, event_type="qe.loop.completed", trigger_reason="realtime")
            history_id = record_decision_skip(decision, trigger_reason="realtime")
            return {
                "archived": False,
                "queued": False,
                "skipped_reason": decision.archive_policy,
                "skip_id": skip_id,
                "history_id": history_id,
                "archive_policy_source": decision.archive_policy_source,
                "reason": decision.reason,
            }
        if self.mode == REALTIME_MODE_OUTBOX:
            result = self._event_capture.enqueue_loop_completed_result(
                task_id=task_id,
                loop_id=loop_id,
                loop_index=loop_index,
                payload={**payload, "capture_reason": "qe_loop_completed_hook"},
                archive_policy=decision.archive_policy,
                archive_policy_source=decision.archive_policy_source,
                trigger_reason="realtime",
                payload_sha256=decision.payload_sha256,
                runtime_config_sha256=decision.runtime_config_sha256,
            )
            if result.get("inserted"):
                try:
                    record_ingest_history(
                        source_system=decision.source_system,
                        source_type="loop",
                        source_id=task_id,
                        source_sub_id=loop_id,
                        trigger_reason="realtime",
                        archive_policy=decision.archive_policy,
                        ingest_status="queued",
                        event_id=result.get("event_id"),
                        payload_sha256=decision.payload_sha256,
                        runtime_config_sha256=decision.runtime_config_sha256,
                        created_by="qe_archive_realtime",
                    )
                except Exception as exc:
                    logger.warning("QE archive loop ingest-history write failed: %s", exc, exc_info=True)
            return {"archived": False, "queued": bool(result.get("inserted")), "mode": self.mode, **result}
        return self._service.archive_loop_completed(
            task_id=task_id,
            loop_id=loop_id,
            loop_index=loop_index,
        )

    def archive_experiment_completed(self, *, experiment_id: str) -> dict[str, Any]:
        if not self.enabled:
            return {"archived": False, "skipped_reason": "disabled"}
        assembled = True
        try:
            payload = self._assembler.assemble_experiment_payload(experiment_id)
        except Exception as exc:
            assembled = False
            logger.warning("QE archive experiment policy payload assembly failed, using minimal payload: %s", exc)
            payload = {
                "source_system": "qe",
                "source_id": experiment_id,
                "experiment_id": experiment_id,
            }
        decision = resolve_archive_policy(
            source_system=str(payload.get("source_system") or "qe"),
            source_type="experiment",
            source_id=experiment_id,
            payload=payload,
            runtime_config=payload.get("config") if isinstance(payload.get("config"), dict) else {},
        )
        lifecycle = (
            classify_qe_result(payload)
            if assembled and has_lifecycle_evidence(payload)
            else None
        )
        if lifecycle is not None:
            payload = attach_lifecycle(payload, lifecycle)
        if (
            lifecycle is not None
            and not lifecycle.archive_eligible
            and lifecycle.value_class is not QEValueClass.CLASSIFICATION_PENDING
        ):
            decision = replace(
                decision,
                archive_policy="SKIP",
                archive_policy_source="qe_asset_lifecycle",
                reason=lifecycle.reason_code,
            )
        if is_reference_or_terminal(payload):
            if self.mode != REALTIME_MODE_OUTBOX:
                return self._service.archive_experiment_completed(experiment_id=experiment_id)
            decision = replace(decision, archive_policy="AUTO", archive_policy_source="qe_terminal_event")
        if not decision.should_archive and not (lifecycle and lifecycle.archive_eligible):
            skip_id = record_policy_skip(decision, event_type="qe.experiment.completed", trigger_reason="realtime")
            history_id = record_decision_skip(decision, trigger_reason="realtime")
            return {
                "archived": False,
                "queued": False,
                "skipped_reason": decision.archive_policy,
                "skip_id": skip_id,
                "history_id": history_id,
                "archive_policy_source": decision.archive_policy_source,
                "reason": decision.reason,
            }
        if self.mode == REALTIME_MODE_OUTBOX:
            result = self._event_capture.enqueue_experiment_completed_result(
                experiment_id=experiment_id,
                payload={**payload, "capture_reason": "qe_experiment_completed_hook"},
                archive_policy=decision.archive_policy,
                archive_policy_source=decision.archive_policy_source,
                trigger_reason="realtime",
                payload_sha256=decision.payload_sha256,
                runtime_config_sha256=decision.runtime_config_sha256,
            )
            if result.get("inserted"):
                try:
                    record_ingest_history(
                        source_system=decision.source_system,
                        source_type="experiment",
                        source_id=experiment_id,
                        trigger_reason="realtime",
                        archive_policy=decision.archive_policy,
                        ingest_status="queued",
                        event_id=result.get("event_id"),
                        payload_sha256=decision.payload_sha256,
                        runtime_config_sha256=decision.runtime_config_sha256,
                        created_by="qe_archive_realtime",
                    )
                except Exception as exc:
                    logger.warning("QE archive experiment ingest-history write failed: %s", exc, exc_info=True)
            return {"archived": False, "queued": bool(result.get("inserted")), "mode": self.mode, **result}
        return self._service.archive_experiment_completed(experiment_id=experiment_id)


def safe_archive_loop_completed(
    *,
    task_id: str,
    loop_id: str,
    loop_index: int | None = None,
) -> dict[str, Any]:
    """Archive one completed loop without raising into the QE runtime path."""

    try:
        result = QEArchiveRealtimeIngestion().archive_loop_completed(
            task_id=task_id,
            loop_id=loop_id,
            loop_index=loop_index,
        )
        if result.get("skipped_reason") != "disabled":
            logger.info("QE archive realtime loop ingestion result: %s", result)
        return result
    except Exception as exc:  # pragma: no cover - runtime protection path.
        logger.warning(
            "QE archive realtime loop ingestion failed: task=%s loop=%s error=%s",
            task_id,
            loop_id,
            exc,
            exc_info=True,
        )
        return {"archived": False, "error": f"{type(exc).__name__}: {exc}"}


def safe_archive_experiment_completed(*, experiment_id: str) -> dict[str, Any]:
    """Archive one completed experiment without raising into the QE runtime path."""

    try:
        result = QEArchiveRealtimeIngestion().archive_experiment_completed(experiment_id=experiment_id)
        if result.get("skipped_reason") != "disabled":
            logger.info("QE archive realtime experiment ingestion result: %s", result)
        return result
    except Exception as exc:  # pragma: no cover - runtime protection path.
        logger.warning(
            "QE archive realtime experiment ingestion failed: experiment=%s error=%s",
            experiment_id,
            exc,
            exc_info=True,
        )
        return {"archived": False, "error": f"{type(exc).__name__}: {exc}"}
