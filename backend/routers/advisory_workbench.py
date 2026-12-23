"""Read-only operator projection; registration is owned by the Advisory router."""
from datetime import date
import logging
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query

from backend.services.advisory_workbench.projection import WorkbenchError
from backend.services.advisory_workbench.service import WorkbenchService
from backend.services.advisory_workbench.stop_alerts import MinuteStopAlerts
from backend.services.advisory_workbench.quotes import quote_service
from backend.services.advisory_workbench.recommendations import RecommendationReturns
from backend.services.advisory_workbench.brief import BriefService
from backend.services.advisory_workbench.comparison_service import ComparisonService
from backend.services.advisory_workbench.range_comparison import RangeComparison
from backend.services.advisory_workbench.history import HistoryService

router = APIRouter(prefix="/workbench", tags=["advisory-workbench"])
LOG = logging.getLogger(__name__)


def get_service():
    return WorkbenchService()


def get_quotes():
    return quote_service


def get_returns():
    return RecommendationReturns()


def get_comparison():
    return ComparisonService()


def get_history():
    return HistoryService()


def comparison_args(status: Literal['ENABLED', 'PAUSED', 'DRAFT', 'ARCHIVED', 'ALL'] = 'ENABLED',
                    program_ids: str = Query('', max_length=3400),
                    period: Literal['5', '10', '20', '60', '120', 'YTD', 'ALL', 'CUSTOM'] = '60',
                    start: date | None = None, end: date | None = None,
                    source: Literal['STITCHED', 'FORWARD', 'REPLAY', 'ALL', 'UNKNOWN'] = 'STITCHED',
                    binding: Literal['CURRENT', 'ALL'] = 'CURRENT',
                    sample: Literal['COMMON', 'OWN'] = 'COMMON',
                    buy_bps: float = Query(.95, ge=0, le=1000),
                    sell_bps: float = Query(5.95, ge=0, le=1000),
                    slippage_bps: float = Query(0, ge=0, le=1000)):
    return dict(status=status, program_ids=program_ids, period=period,
                start=start.isoformat() if start else None, end=end.isoformat() if end else None,
                source=source, binding=binding, sample=sample, buy_bps=buy_bps,
                sell_bps=sell_bps, slippage_bps=slippage_bps)


@router.get('/comparison')
def comparison(force_refresh: bool = False, filters=Depends(comparison_args), service=Depends(get_comparison)):
    return invoke(service.get, force_refresh=force_refresh, **filters)


@router.get('/comparison/series')
def comparison_series(force_refresh: bool = False, filters=Depends(comparison_args), service=Depends(get_comparison)):
    return invoke(service.get, series=True, force_refresh=force_refresh, **filters)


@router.get('/comparison/historical-ranges')
def historical_range_options():
    return invoke(RangeComparison().options)


@router.get('/comparison/historical-ranges/returns')
def historical_range_returns(run_ids: str = Query(..., min_length=1, max_length=3400),
                             window_days: Literal['ALL', '60', '120'] = 'ALL'):
    return invoke(RangeComparison().get, run_ids, window_days)


@router.get('/programs/{program_id}/returns')
def returns(program_id: str, list_version_id: str = Query(..., min_length=1, max_length=160),
            symbols: str = Query(..., min_length=1, max_length=1000), service=Depends(get_returns)):
    return invoke(service.get, program_id, list_version_id, symbols)


@router.get("/quotes")
def quotes(symbols: str = Query(..., min_length=1, max_length=1000), service=Depends(get_quotes)):
    return invoke(service.get, symbols)


def invoke(function, *args, **kwargs):
    try:
        return function(*args, **kwargs)
    except WorkbenchError as exc:
        raise HTTPException(exc.status, detail={"reason_code": exc.code, "message": str(exc)}) from exc
    except Exception as exc:
        LOG.exception("Advisory workbench read failed (%s)", type(exc).__name__)
        raise HTTPException(503, detail={"reason_code": "SOURCE_UNAVAILABLE", "message": "荐股数据读取失败，请稍后刷新；已有结果不能视为最新。"}) from exc


def page_args(limit: int = Query(20, ge=20, le=100), offset: int = Query(0, ge=0, le=1000000),
              snapshot_id: str | None = Query(None, pattern=r"^[0-9a-f]{64}$"), target_date: date | None = None):
    if limit not in {20, 50, 100}:
        raise HTTPException(422, detail={"reason_code": "INVALID_PAGE_SIZE", "message": "每页条数仅支持20、50、100。"})
    return dict(limit=limit, offset=offset, snapshot_id=snapshot_id, target_date=target_date.isoformat() if target_date else None)


def stats_args(source: Literal["ALL", "FORWARD", "REPLAY", "UNKNOWN"] = "ALL",
               start: date | None = None, end: date | None = None,
               binding: str | None = Query(None, max_length=160)):
    return dict(source=source, start=start.isoformat() if start else None, end=end.isoformat() if end else None, binding=binding)


@router.get("/overview")
def overview(status: Literal["ENABLED", "PAUSED", "DRAFT", "ARCHIVED", "ALL"] = "ENABLED",
             mode: Literal['full', 'brief'] = 'full', filters=Depends(stats_args), service=Depends(get_service)):
    if mode == 'brief':
        return invoke(BriefService().overview, status=status)
    return invoke(service.overview, status=status, **filters)


@router.get('/programs/{program_id}/history')
def history(program_id: str, start: date | None = None, end: date | None = None,
            source: Literal['ALL', 'FORWARD', 'REPLAY', 'UNKNOWN'] = 'ALL',
            status: str = Query('ALL', max_length=40), limit: int = Query(20, ge=20, le=100),
            offset: int = Query(0, ge=0, le=1000000), service=Depends(get_history)):
    if limit not in {20, 50, 100}:
        raise HTTPException(422, detail='每页条数仅支持20、50、100。')
    return invoke(service.versions, program_id, start=start.isoformat() if start else None,
                  end=end.isoformat() if end else None, source=source, status=status, limit=limit, offset=offset)


@router.get('/programs/{program_id}/history/{version_id}')
def history_detail(program_id: str, version_id: str,
                   group: Literal['IN_SCOPE', 'REMOVED', 'OBSERVATION', 'OUTSIDE_PENDING', 'OUTSIDE_EXIT', 'UNKNOWN', 'ALL'] = 'IN_SCOPE',
                   change: Literal['NEW', 'CONTINUING', 'UNKNOWN'] | None = None,
                   q: str | None = Query(None, max_length=100), paging=Depends(page_args), service=Depends(get_history)):
    paging.pop('target_date', None)
    return invoke(service.detail, program_id, version_id, group=group, change=change, q=q, **paging)


@router.get("/programs/{program_id}")
def program(program_id: str, target_date: date | None = None, mode: Literal['full', 'brief'] = 'full',
            filters=Depends(stats_args), service=Depends(get_service)):
    if mode == 'brief':
        return invoke(BriefService().program, program_id, target_date=target_date.isoformat() if target_date else None)
    return invoke(service.program, program_id, target_date=target_date.isoformat() if target_date else None, **filters)


def get_stop_alerts():
    return MinuteStopAlerts()


@router.get("/programs/{program_id}/minute-stop-alerts")
def minute_stop_alerts(
    program_id: str, target_date: date, list_version_id: str = Query(..., min_length=1, max_length=160),
    service=Depends(get_stop_alerts),
):
    return invoke(service.get, program_id, target_date=target_date, list_version_id=list_version_id)


@router.get("/programs/{program_id}/daily")
def daily(program_id: str, group: Literal["IN_SCOPE", "REMOVED", "OBSERVATION", "OUTSIDE_PENDING", "OUTSIDE_EXIT", "UNKNOWN", "ALL"] = "IN_SCOPE",
          change: Literal["NEW", "CONTINUING", "UNKNOWN"] | None = None,
          q: str | None = Query(None, max_length=100), paging=Depends(page_args), service=Depends(get_service)):
    return invoke(service.daily, program_id, group=group, change=change, q=q, **paging)


@router.get("/programs/{program_id}/episodes")
def episodes(program_id: str, status: Literal["ALL", "ACTIVE", "EXITED", "UNSETTLED"] = "ALL",
             q: str | None = Query(None, max_length=100), exit_reason: str | None = Query(None, max_length=80),
             paging=Depends(page_args), filters=Depends(stats_args), service=Depends(get_service)):
    return invoke(service.episodes, program_id, status=status, q=q, exit_reason=exit_reason, **paging, **filters)


@router.get("/programs/{program_id}/episodes/{episode_id}")
def episode(program_id: str, episode_id: str, paging=Depends(page_args), service=Depends(get_service)):
    return invoke(service.episode, program_id, episode_id, **paging)


@router.get("/programs/{program_id}/versions")
def versions(program_id: str, start: date | None = None, end: date | None = None,
             paging=Depends(page_args), service=Depends(get_service)):
    return invoke(service.versions, program_id, start=start.isoformat() if start else None,
                  end=end.isoformat() if end else None, **paging)


@router.get("/programs/{program_id}/decisions")
def decisions(program_id: str, start: date | None = None, end: date | None = None,
              q: str | None = Query(None, max_length=100), paging=Depends(page_args), service=Depends(get_service)):
    return invoke(service.decisions, program_id, start=start.isoformat() if start else None,
                  end=end.isoformat() if end else None, q=q, **paging)


@router.get("/programs/{program_id}/readiness")
def readiness(program_id: str, data_date: date | None = None, service=Depends(get_service)):
    return invoke(service.readiness, program_id, data_date=data_date.isoformat() if data_date else None)
