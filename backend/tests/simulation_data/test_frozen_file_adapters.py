import pytest

from backend.data_service.frozen_dataset import FrozenDataset, FrozenDatasetError, freeze_dataset_binding
from backend.services.simulation_data.contracts import MinuteDataSource
from backend.services.simulation_data.frozen_file_adapters import (
    FileMinuteMarketDataProvider, FileTradabilityFilter, file_reference_prices,
)
from backend.services.simulation_data.minute_provider import HistoricalMinuteDay, use_historical_minute_day
from backend.services.simulation_runtime.localsim_file_inputs import (
    historical_suspension_provider, localsim_file_inputs, localsim_frozen_minute_block,
)
from backend.services.simulation_execution.localsim.suspension import REFERENCE_KEY, validate_suspension_reference
from backend.services.trading_core.errors import DataUnavailableError
from backend.tests.data_service.test_frozen_dataset import DAYS, HALT, SYMBOL, make_dataset


def test_native_minute_input_and_day_clocks_use_files_without_sql(tmp_path, monkeypatch):
    import psycopg2
    monkeypatch.setattr(psycopg2, "connect", lambda *_, **__: pytest.fail("file minute opened SQL"))
    dataset = FrozenDataset(freeze_dataset_binding(make_dataset(tmp_path)), consumer_scope="LOCALSIM", run_id="day")
    provider = FileMinuteMarketDataProvider(dataset)
    market = provider.load_symbol_input(symbol=SYMBOL, trade_date=DAYS[1], source=MinuteDataSource.DATASET_FILES,
                                        min_bars=2, require_suspend_status=True)
    assert market.source is MinuteDataSource.DATASET_FILES
    assert market.minute_bars[0].volume == 1000. and market.minute_bars[0].close == 10.5
    assert market.market_context["prev_close"] == 10.5
    assert market.market_context["file_binding_hash"] == dataset.identity
    assert len(market.minute_bars) == 2 and not market.minute_bars[0].is_suspended
    with pytest.raises(DataUnavailableError, match="min_bars|insufficient"):
        provider.load_symbol_input(symbol=SYMBOL, trade_date=DAYS[1], source=MinuteDataSource.DATASET_FILES, min_bars=3)
    with pytest.raises(DataUnavailableError, match="cannot be derived"):
        provider.load_symbol_input(symbol=HALT, trade_date=DAYS[1], source=MinuteDataSource.DATASET_FILES)


def test_file_minute_plan_reuses_bars_for_valuation_and_keeps_its_status(tmp_path, monkeypatch):
    dataset = FrozenDataset(freeze_dataset_binding(make_dataset(tmp_path)), consumer_scope="LOCALSIM", run_id="day")
    provider = FileMinuteMarketDataProvider(dataset)
    reads = []
    load = provider._load_raw_bars

    def tracked(*args):
        reads.append(args)
        return load(*args)

    monkeypatch.setattr(provider, "_load_raw_bars", tracked)
    inputs = {"symbol": SYMBOL, "trade_date": DAYS[1], "source": MinuteDataSource.DATASET_FILES}
    provider.prepare_historical_day(trade_date=DAYS[1], source=MinuteDataSource.DATASET_FILES, symbols=(SYMBOL,))
    order = provider.load_symbol_input(**inputs)
    order.minute_bars[0].close = 42
    mark = provider.load_symbol_input(**inputs, require_suspend_status=True)
    assert mark.minute_bars[0].close == 10.5
    assert order.market_context["suspend_status"] is None
    assert mark.market_context["suspend_status"]["is_suspended"] is False
    assert len(reads) == 1


def test_replay_close_reuses_normalized_bars_with_its_own_file_receipts(tmp_path, monkeypatch):
    binding = freeze_dataset_binding(make_dataset(tmp_path))
    day, source = DAYS[1], MinuteDataSource.DATASET_FILES
    inputs = {"symbol": SYMBOL, "trade_date": day, "source": source}

    with (use_historical_minute_day(HistoricalMinuteDay(day, source)),
          localsim_frozen_minute_block(binding_hash=binding["binding_hash"], run_id="close", days=(day,)) as block):
        with localsim_file_inputs(binding, run_id="close") as dataset:
            executor = FileMinuteMarketDataProvider(dataset)
            executor.prepare_historical_day(trade_date=day, source=source, symbols=(SYMBOL,))
            order = executor.load_symbol_input(**inputs)
            minute_receipts = [row for row in dataset.read_receipts if row["component"] == "1min"]

        with localsim_file_inputs(binding, run_id="close") as dataset:
            marks = FileMinuteMarketDataProvider(dataset)
            monkeypatch.setattr(marks, "_build_minute_bars", lambda **_: pytest.fail("minute bars converted twice"))
            marks.prepare_historical_valuation(trade_date=day, source=source, symbols=(SYMBOL,))
            mark = marks.load_symbol_input(**inputs, require_suspend_status=True)
            assert mark.minute_bars == order.minute_bars
            assert [row for row in dataset.read_receipts if row["component"] == "1min"] == minute_receipts
            assert (block.physical_reads, block.hits) == (7, 7)

        with localsim_file_inputs(binding, run_id="close") as dataset:
            marks = FileMinuteMarketDataProvider(dataset)
            marks.prepare_historical_valuation(trade_date=day, source=source, symbols=(SYMBOL,))
            pin = tmp_path / "minute" / "features" / SYMBOL.lower() / "close.1min.bin"
            pin.write_bytes(pin.read_bytes() + b"\0\0\0\0")
            with pytest.raises(DataUnavailableError, match="frozen generation"):
                marks.load_symbol_input(**inputs, require_suspend_status=True)


def test_file_minute_block_reuses_bin_opens_but_preserves_native_day_receipts(tmp_path):
    from dataclasses import replace

    binding = freeze_dataset_binding(make_dataset(tmp_path))
    days = tuple(DAYS[:2])

    def load(day):
        with localsim_file_inputs(binding, run_id="comparison") as dataset:
            provider = FileMinuteMarketDataProvider(dataset)
            market = provider.load_symbol_input(symbol=SYMBOL, trade_date=day, source=MinuteDataSource.DATASET_FILES)
            stable = {key: value for key, value in market.market_context.items() if key != "generated_at"}
            return replace(market, market_context=stable), list(dataset.read_receipts)

    expected = [load(day) for day in days]
    with localsim_frozen_minute_block(binding_hash=binding["binding_hash"], run_id="comparison", days=days) as block:
        assert [load(day) for day in days] == expected
        assert (block.physical_reads, block.hits) == (7, 7)
        pin_path = tmp_path / "minute" / "features" / SYMBOL.lower() / "close.1min.bin"
        pin_path.write_bytes(pin_path.read_bytes() + b"\0\0\0\0")
        with pytest.raises(DataUnavailableError, match="frozen generation"):
            load(days[-1])


def test_native_halt_reference_is_raw_close_at_c_and_uses_public_proof(tmp_path, monkeypatch):
    import psycopg2
    monkeypatch.setattr(psycopg2, "connect", lambda *_, **__: pytest.fail("file halt opened SQL"))
    dataset = FrozenDataset(freeze_dataset_binding(make_dataset(tmp_path)), consumer_scope="LOCALSIM", run_id="halt")
    status = historical_suspension_provider(dataset).load_statuses(
        symbols=[HALT, SYMBOL], trade_date=DAYS[1], valuation_symbols=[HALT])
    assert not status[HALT]["is_tradable"] and status[SYMBOL]["is_tradable"]
    evidence = validate_suspension_reference(status[HALT][REFERENCE_KEY], symbol=HALT, trade_date=DAYS[1])
    assert evidence["reference_close"] == 10.5 and evidence["cutoff_date"] == str(DAYS[0])
    assert evidence["file_binding_hash"] == dataset.identity
    prices = file_reference_prices(dataset, symbols=[HALT], as_of_date=DAYS[1])
    assert prices[HALT] == 10.5
    assert prices.observations[HALT]["state"] == "SUSPENSION_LAST_OBSERVED_CLOSE"
    broken = {**evidence, "reference_source": "market.kline_daily_raw"}
    with pytest.raises(DataUnavailableError):
        validate_suspension_reference(broken, symbol=HALT, trade_date=DAYS[1])


def test_industry_policy_gaps_and_bin_generation_drift_are_explicit(tmp_path):
    dataset = FrozenDataset(freeze_dataset_binding(make_dataset(tmp_path)), consumer_scope="LOCALSIM", run_id="gap")
    with pytest.raises(DataUnavailableError) as error:
        FileTradabilityFilter(dataset).industry_provider.require_policy_coverage(["银行"])
    assert error.value.context["reason_code"] == "FROZEN_DATASET_INDUSTRY_POLICY_UNCOVERED"
    path = tmp_path / "minute/features/000001.sz/close.1min.bin"
    path.touch()
    with pytest.raises(FrozenDatasetError, match="generation"):
        dataset.raw_minute_rows(SYMBOL, DAYS[1])
