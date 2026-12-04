"""Consumer-owned frozen-file lifetime; never resolves an active pointer on retry."""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
from datetime import date, timedelta
from functools import wraps
import logging

from backend.data_service.frozen_dataset import FrozenDataset, FrozenDatasetError, FrozenMinuteBlock, digest


FILE_SOURCE_ID = "dataset_files.frozen_market.v1"
FILE_BINDING_KEY = "localsim_historical_file_binding_v1"
_DATASET: ContextVar[FrozenDataset | None] = ContextVar("localsim_frozen_file_inputs", default=None)
_MINUTE_BLOCK: ContextVar[tuple[str, FrozenMinuteBlock] | None] = ContextVar("localsim_frozen_minute_block", default=None)


@contextmanager
def localsim_frozen_minute_block(*, binding_hash, run_id, days):
    block = FrozenMinuteBlock(binding_hash=binding_hash, days=days)
    token = _MINUTE_BLOCK.set((run_id, block))
    try:
        yield block
    finally:
        _MINUTE_BLOCK.reset(token)
        logging.getLogger(__name__).info(
            "LocalSIM frozen minute block run=%s dates=%s..%s physical_reads=%s cache_hits=%s physical_bytes=%s",
            run_id, days[0], days[-1], block.physical_reads, block.hits, block.physical_bytes,
        )


def frozen_file_binding(release):
    metadata = release.release_config_json.get("metadata") or {}
    binding = metadata.get(FILE_BINDING_KEY)
    if binding is None:
        return None
    if digest({k: v for k, v in binding.items() if k != "binding_hash"}) != binding.get("binding_hash"):
        raise FrozenDatasetError("release frozen-file binding digest mismatch")
    return deepcopy(binding)


def current_file_dataset(*, required=False):
    dataset = _DATASET.get()
    if dataset is None and required:
        raise FrozenDatasetError("file runtime requires an explicitly bound LocalSIM run")
    if dataset is not None:
        dataset.assert_unchanged()
    return dataset


@contextmanager
def localsim_file_inputs(binding, *, run_id):
    if _DATASET.get() is not None:
        raise FrozenDatasetError("cannot replace a live LocalSIM frozen input scope")
    owned = _MINUTE_BLOCK.get()
    if owned is not None and owned[0] == run_id:
        dataset = FrozenDataset(binding, consumer_scope="LOCALSIM", run_id=run_id, minute_block=owned[1])
    else:
        dataset = FrozenDataset(binding, consumer_scope="LOCALSIM", run_id=run_id)
    token = _DATASET.set(dataset)
    try:
        yield dataset
        dataset.assert_unchanged()
    finally:
        _DATASET.reset(token)
        dataset.close()


def capture_file_input_worker(function, *, worker_id):
    """Carry immutable identity, not a caller-owned reader, across thread exits."""
    from .localsim_input_source_plan import current_source_day, current_source_plan, localsim_plan_inputs
    from backend.services.simulation_data.minute_provider import (
        current_historical_minute_day, use_historical_minute_day,
    )

    minute_day = current_historical_minute_day()
    plan = current_source_plan()
    if plan is not None:
        from backend.services.simulation_data.historical_minute import current_database_minute_block, use_database_minute_block

        from .localsim_replay_recovery import current_localsim_evidence_resume, localsim_evidence_resume_scope

        plan, trade_date = deepcopy(plan), current_source_day()
        recovery = deepcopy(current_localsim_evidence_resume())
        block = _MINUTE_BLOCK.get()
        db_block = current_database_minute_block()

        @wraps(function)
        def planned_worker(*args, **kwargs):
            token = _MINUTE_BLOCK.set(block)
            try:
                with (use_database_minute_block(db_block), localsim_plan_inputs(plan, trade_date=trade_date),
                      localsim_evidence_resume_scope(recovery), use_historical_minute_day(minute_day)):
                    return function(*args, **kwargs)
            finally:
                _MINUTE_BLOCK.reset(token)
        return planned_worker
    dataset = current_file_dataset()
    if dataset is None:
        return function
    binding = deepcopy(dataset.binding)
    run_id = f"{dataset.run_id}:{worker_id}"

    @wraps(function)
    def worker(*args, **kwargs):
        with localsim_file_inputs(binding, run_id=run_id), use_historical_minute_day(minute_day):
            return function(*args, **kwargs)

    return worker


def resolve_replay_source(authority, *, job, release, end_trade_date=None, require_latest_completed=False):
    from .localsim_input_source_plan import SOURCE_PLAN_ID, frozen_source_plan
    if job.historical_source_id == SOURCE_PLAN_ID:
        from zoneinfo import ZoneInfo
        from .localsim_product_control import LocalSimHistoricalSourceResolutionV1
        plan = frozen_source_plan(release, job=job)
        if end_trade_date is not None and end_trade_date != job.end_trade_date:
            raise FrozenDatasetError("frozen source plan cannot be extended during restore")
        current = authority.clock().astimezone(ZoneInfo("Asia/Shanghai")).date()
        latest = authority.calendar.latest_trading_day_on_or_before(current - timedelta(days=1))
        days = tuple(date.fromisoformat(row["decision_date"]) for row in plan["days"])
        if latest is None or job.end_trade_date >= current or (require_latest_completed and job.end_trade_date != latest):
            raise FrozenDatasetError("LocalSIM frozen plan is not a legal completed-day range")
        return LocalSimHistoricalSourceResolutionV1(SOURCE_PLAN_ID, plan["plan_hash"], days, current, latest)
    kwargs = dict(historical_source_id=job.historical_source_id, start_trade_date=job.start_trade_date,
                  end_trade_date=end_trade_date or job.end_trade_date, require_latest_completed=require_latest_completed)
    if job.historical_source_id == FILE_SOURCE_ID:
        binding = frozen_file_binding(release)
        if binding is None or binding["binding_hash"] != job.historical_source_sha256:
            raise FrozenDatasetError("replay source does not match its frozen release")
        kwargs["file_binding"] = binding
    return authority.resolve(**kwargs)


def historical_suspension_provider(dataset):
    from backend.services.simulation_data.frozen_file_adapters import (
        FileLimitPriceProvider, FileTradingCalendar, file_reference_prices, no_market_sql,
    )
    from backend.services.simulation_execution.localsim.suspension import LocalSimHistoricalSuspensionProvider

    return LocalSimHistoricalSuspensionProvider(
        conn_factory=no_market_sql, calendar=FileTradingCalendar(dataset),
        reference_loader=lambda **kwargs: file_reference_prices(dataset, **kwargs),
        limit_provider=FileLimitPriceProvider(dataset),
        event_loader=lambda symbols, day: dataset.suspension_rows(symbols, day, day),
        file_binding_hash=dataset.identity,
    )
