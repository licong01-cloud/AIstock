"""Account-fact transport for Advisory; publication never dispatches recommendations."""

from datetime import date

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field

from backend.services.advisory_account_decision.contracts import AdvisoryAccountSnapshot, require_account_binding
from backend.services.advisory_account_decision.repository import AdvisoryAccountSnapshotRepository
from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
from backend.services.trading_core.errors import TradingCoreError

router = APIRouter()


class PublishAccountSnapshot(BaseModel):
    model_config = ConfigDict(extra="forbid")
    expected_program_version: int = Field(ge=1)
    expected_binding_version_id: str = Field(min_length=1)
    snapshot: AdvisoryAccountSnapshot


def program_service():
    from backend.services.advisory_program import AdvisoryProgramService

    return AdvisoryProgramService()


def snapshot_repository():
    return AdvisoryAccountSnapshotRepository()


def _binding(service, program_id, version=None, binding_id=None):
    program = service.get_program(program_id)
    active = service.active_binding(program_id)
    if version is not None and (version != program.version or binding_id != active["binding_version_id"]):
        raise HTTPException(409, detail={"reason_code": "ADVISORY_ACCOUNT_PROGRAM_BINDING_CHANGED"})
    binding = require_account_binding(active["runtime_config_json"])
    if active["package_ids"] != [binding.package_id]:
        raise HTTPException(409, detail={"reason_code": "ADVISORY_ACCOUNT_PACKAGE_BINDING_MISMATCH"})
    return binding


def _error(exc):
    raise HTTPException(
        409,
        detail={
            "error_code": exc.error_code,
            "reason_code": exc.context.get("reason_code", exc.error_code),
            "message": str(exc),
        },
    ) from exc


@router.post("/programs/{program_id}/account-decision-snapshots")
def publish_account_snapshot(
    program_id: str,
    request: PublishAccountSnapshot,
    service=Depends(program_service),
    repository=Depends(snapshot_repository),
):
    try:
        binding = _binding(service, program_id, request.expected_program_version, request.expected_binding_version_id)
        value = request.snapshot
        value.require_binding(
            binding, SelectionSignalDayV1(value.decision_date, value.data_cutoff, value.target_trade_date)
        )
        result = repository.publish(value)
        return {"ok": True, "data": result.model_dump(mode="json")}
    except TradingCoreError as exc:
        _error(exc)


@router.get("/programs/{program_id}/account-decision-snapshots/{decision_date}")
def get_account_snapshot(
    program_id: str,
    decision_date: date,
    data_cutoff: date,
    target_trade_date: date,
    service=Depends(program_service),
    repository=Depends(snapshot_repository),
):
    try:
        binding = _binding(service, program_id)
        result = repository.load(
            binding=binding, clocks=SelectionSignalDayV1(decision_date, data_cutoff, target_trade_date)
        )
        return {"ok": True, "data": result.model_dump(mode="json")}
    except TradingCoreError as exc:
        _error(exc)
