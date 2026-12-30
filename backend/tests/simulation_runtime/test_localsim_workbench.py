from copy import deepcopy
import csv
from datetime import date, datetime, timezone
from decimal import Decimal
import io
import json

import pytest

from backend.services.simulation_runtime.localsim_workbench import LocalSimWorkbenchService, money
from backend.services.simulation_runtime.localsim_workbench_presentation import readable
from backend.services.trading_core.errors import RuntimeConfigInvalidError, DataUnavailableError

UTC = timezone.utc


def facts():
    t = datetime(2026, 1, 5, 7, tzinfo=UTC)
    return {
        "account": {
            "account_id": "a",
            "account_name": "测试账户",
            "package_id": "p",
            "status": "ACTIVE",
            "initial_capital": "10000",
            "created_at": t,
        },
        "package": {"display_name": "沪深300增强"},
        "scope": "a",
        "native": True,
        "version": "generation-one",
        "snapshots": [
            {
                "run_id": "r1",
                "trade_date": "2026-01-05",
                "snapshot_time": t,
                "cash": "8995",
                "market_value": "1100",
                "nav": "10095",
                "position_count": 1,
            },
            {
                "run_id": "r2",
                "trade_date": "2026-01-06",
                "snapshot_time": t.replace(day=6),
                "cash": "10190",
                "market_value": "0",
                "nav": "10190",
                "position_count": 0,
            },
        ],
        "positions": [
            {
                "run_id": "r1",
                "trade_date": "2026-01-05",
                "symbol": "600000.SH",
                "stock_name": "测试证券",
                "quantity": 100,
                "available_quantity": 0,
                "avg_cost": "10",
                "market_price": "11",
                "market_value": "1100",
            }
        ],
        "cash": [
            {
                "cash_id": 1,
                "run_id": "r1",
                "fill_id": "f1",
                "trade_date": "2026-01-05",
                "symbol": "600000.SH",
                "side": "BUY",
                "notional": "1000",
                "fee": "5",
                "cash_delta": "-1005",
                "cash_after": "8995",
                "created_at": t,
            },
            {
                "cash_id": 2,
                "run_id": "r2",
                "fill_id": "f2",
                "trade_date": "2026-01-06",
                "symbol": "600000.SH",
                "side": "SELL",
                "notional": "1200",
                "fee": "5",
                "cash_delta": "1195",
                "cash_after": "10190",
                "created_at": t.replace(day=6),
            },
        ],
        "fills": [
            {
                "fill_id": "f1",
                "run_id": "r1",
                "order_id": "o1",
                "symbol": "600000.SH",
                "stock_name": "测试证券",
                "side": "BUY",
                "quantity": 100,
                "price": "10",
                "trade_time": t,
            },
            {
                "fill_id": "f2",
                "run_id": "r2",
                "order_id": "o2",
                "symbol": "600000.SH",
                "stock_name": "测试证券",
                "side": "SELL",
                "quantity": 100,
                "price": "12",
                "trade_time": t.replace(day=6),
            },
        ],
        "orders": [],
        "events": [],
        "replays": [],
        "runs": [
            {"run_id": "r1", "trade_date": "2026-01-05", "status": "SUCCEEDED", "started_at": t},
            {"run_id": "r2", "trade_date": "2026-01-06", "status": "SUCCEEDED", "started_at": t.replace(day=6)},
        ],
        "calendar": [{"cal_date": "2026-01-05"}, {"cal_date": "2026-01-06"}],
    }


class Service(LocalSimWorkbenchService):
    def __init__(self, data=None):
        self.data = data or facts()

    def _load(self, account_id, version=None):
        assert account_id == "a"
        if version and version != self.data["version"]:
            raise RuntimeConfigInvalidError("集合已更新")
        return deepcopy(self.data)


def test_closed_stock_and_actual_five_yuan_fees_reconcile_without_repricing():
    result = Service().view("a", "pnl", group_by="security")
    assert result.status == "complete"
    assert money(result.summary.pnl) == Decimal("190")
    assert money(result.summary.fees) == Decimal("10")
    assert money(result.summary.realized) == Decimal("200")
    assert money(result.summary.unrealized_change) == 0
    assert result.items[0].closing_quantity == 0
    assert money(result.items[0].pnl) == 190


def test_partial_fills_preserve_ledger_cents_shares_and_each_daily_close():
    from backend.services.manual_offline_sim.contracts import FeeScheduleV1
    from backend.services.manual_offline_sim.ledger_accounting import ManualAccountLedger
    from backend.services.trading_core.models import OrderSide

    # Fixed pre-refactor oracle. Two executions per parent, one commission floor per side.
    expected = [
        # price, commission, stamp tax, transfer, total, cash, shares, market value, NAV
        ("10.00", "5.00", "0.00", "0.01", "5.01", "8994.99", 100, "1100.00", "10094.99"),
        ("10.01", "0.00", "0.00", "0.01", "0.01", "7993.98", 200, "2200.00", "10193.98"),
        ("12.00", "5.00", "0.60", "0.01", "5.61", "9188.37", 100, "1100.00", "10288.37"),
        ("12.01", "0.00", "0.60", "0.01", "0.61", "10388.76", 0, "0.00", "10388.76"),
    ]
    data = facts()
    buysell, flows = data["fills"], data["cash"]
    data["fills"], data["cash"] = [], []
    ledger = ManualAccountLedger(portfolio_id="a", initial_cash=Decimal("10000.00"), fee_schedule=FeeScheduleV1())
    for i, (price, commission, tax, transfer, fee, cash, qty, value, nav) in enumerate(expected):
        day_index = i // 2
        fill, flow = buysell[day_index], flows[day_index]
        stamp = fill["trade_time"].replace(hour=6, minute=30 + i % 2)
        if i == 2:
            ledger.settle_trade_date(stamp.date())
        charges = ledger.apply_fill(
            parent_order_id=fill["order_id"], symbol=fill["symbol"], side=OrderSide(fill["side"]),
            qty=100, price=Decimal(price), trade_time=stamp, receipt_confirmed_at=stamp,
        )
        snapshot = ledger.verify_daily_conservation(
            trade_date=stamp.date(), raw_marks={fill["symbol"]: Decimal("11.00")},
        )
        assert (charges.delta_commission, charges.stamp_tax, charges.transfer_fee, charges.total_fee) == (
            Decimal(commission), Decimal(tax), Decimal(transfer), Decimal(fee),
        )
        assert (snapshot.cash_avail, snapshot.physical_holdings_mv, snapshot.nav_verified) == (
            Decimal(cash), Decimal(value), Decimal(nav),
        )
        assert snapshot.residual_cny == snapshot.cash_frozen == 0
        assert sum(p.quantity for p in ledger.positions.values()) == qty
        data["fills"].append({**fill, "fill_id": str(i), "price": price, "trade_time": stamp})
        signed = charges.notional if day_index else -charges.notional
        data["cash"].append({
            **flow, "cash_id": i, "fill_id": str(i), "created_at": stamp, "cash_after": cash,
            "notional": str(charges.notional), "fee": fee, "cash_delta": str(signed - charges.total_fee),
        })
        if i % 2:
            data["snapshots"][day_index].update(cash=cash, market_value=value, nav=nav)
    data["positions"][0].update(quantity=200, market_value="2200.00", avg_cost="10.005")
    service = Service(data)
    trades = service.view("a", "trades", descending=False)
    assert [(r.key, r.order_key, r.quantity, r.price, r.amount, r.fees) for r in trades.items] == [
        ("0", "o1", 100, "10.00", "1000.00", "5.01"), ("1", "o1", 100, "10.01", "1001.00", "0.01"),
        ("2", "o2", 100, "12.00", "1200.00", "5.61"), ("3", "o2", 100, "12.01", "1201.00", "0.61"),
    ]
    assert all(r.commission is None and r.tax is None for r in trades.items)
    cash_rows = service.view("a", "cash-flows", descending=False).items
    assert [(r.balance, r.cash_delta) for r in cash_rows] == [
        ("8994.99", "-1005.01"), ("7993.98", "-1001.01"), ("9188.37", "1194.39"), ("10388.76", "1200.39"),
    ]
    curve = service.view("a", "pnl", descending=False)
    assert curve.status == "complete"
    assert [(r.date, r.value, r.pnl, r.fees, r.known) for r in curve.items] == [
        ("2026-01-05", "10193.98", "193.98", "5.02", True),
        ("2026-01-06", "10388.76", "194.78", "6.22", True),
    ]
    assert (curve.summary.pnl, curve.summary.fees, curve.summary.valuation_day_pnl) == ("388.76", "11.24", "194.78")


def test_period_start_uses_previous_close_and_keeps_cleared_stock():
    result = Service().view("a", "pnl", start=date(2026, 1, 6), end=date(2026, 1, 6), group_by="security")
    assert money(result.summary.opening_nav) == 10095
    assert money(result.summary.pnl) == 95
    assert money(result.summary.unrealized_change) == -100
    assert result.items[0].opening_quantity == 100


def test_historical_holdings_are_run_scoped_and_empty_latest_is_real_zero():
    service = Service()
    assert service.view("a", "positions").total_count == 0
    old = service.view("a", "positions", as_of=date(2026, 1, 5))
    assert old.total_count == 1 and old.items[0].available == 0
    assert old.items[0].frozen is None
    assert service.view("a", "positions", as_of=date(2026, 1, 4)).status == "partial"


def test_holdings_use_asof_independently_of_the_other_tabs_period():
    result = Service().view("a", "positions", as_of=date(2026, 1, 5), start=date(2026, 1, 6), end=date(2026, 1, 6))
    assert result.total_count == 1 and result.items[0].date == "2026-01-05"


def test_security_filter_cannot_be_misrepresented_as_whole_account_daily_pnl():
    with pytest.raises(RuntimeConfigInvalidError):
        Service().view("a", "pnl", security="600000.SH")
    assert Service().view("a", "pnl", security="600000.SH", group_by="security").total_count == 1


@pytest.mark.parametrize(
    "fault", ["missing_start", "missing_day", "unknown_cash", "unbalanced_cash", "partial_positions"]
)
def test_incomplete_evidence_never_becomes_zero_or_fake_complete(fault):
    data = facts()
    if fault == "missing_start":
        data["native"] = False
    if fault == "missing_day":
        data["calendar"].append({"cal_date": "2026-01-04"})
    if fault == "unknown_cash":
        data["cash"][0]["symbol"] = None
    if fault == "unbalanced_cash":
        data["snapshots"][-1]["cash"] = "10200"
    if fault == "partial_positions":
        data["snapshots"][-1]["position_count"] = 1
    result = Service(data).view("a", "pnl", start=date(2026, 1, 4))
    assert result.status == "partial"
    assert result.warnings


def test_summary_exposes_missing_close_dates_without_hiding_valid_current_holdings():
    data = facts()
    data["snapshots"][-1].update(
        trade_date="2026-01-07", snapshot_time=datetime(2026, 1, 7, 7, tzinfo=UTC),
        cash="8995", market_value="1200", nav="10195", position_count=1,
    )
    data["positions"].append({
        **data["positions"][0], "run_id": "r2", "trade_date": "2026-01-07",
        "market_price": "12", "market_value": "1200", "available_quantity": 100,
    })
    data["cash"] = data["cash"][:1]
    data["fills"] = data["fills"][:1]
    data["runs"][-1]["trade_date"] = "2026-01-07"
    data["calendar"].append({"cal_date": "2026-01-07"})
    service = Service(data)

    interval = service.view("a", "pnl", group_by="security")
    result = service.view("a", "summary")

    assert interval.missing_dates == ["2026-01-06"]
    assert result.missing_dates == interval.missing_dates
    assert result.status == "partial" and result.warnings
    assert result.summary.pnl is None
    assert money(result.summary.nav) == 10195
    assert money(result.summary.cumulative_pnl) == 195
    assert result.items[0].quantity == 100 and result.items[0].known
    assert money(result.summary.fees) == 5


def test_complete_summary_keeps_empty_coverage_gaps_and_actual_net_profit():
    result = Service().view("a", "summary")
    assert result.status == "complete" and result.warnings == []
    assert result.missing_dates == []
    assert money(result.summary.pnl) == 190
    assert money(result.summary.cumulative_pnl) == 190
    assert money(result.summary.fees) == 10


@pytest.mark.parametrize("as_of", [None, date(2026, 1, 5), date(2026, 1, 4)])
def test_summary_uses_latest_close_once_even_with_historical_or_missing_holdings(as_of, monkeypatch):
    data = facts()
    data["snapshots"][0].update(market_value="1050", nav="10045")
    data["positions"][0].update(market_value="1050", market_price="10.50")
    service = Service(data)
    pnl = service._pnl
    calls = []

    def observe(data, start, end, group_by, **kwargs):
        calls.append((start, end, group_by))
        return pnl(data, start, end, group_by, **kwargs)

    monkeypatch.setattr(service, "_pnl", observe)
    result = service.view("a", "summary", as_of=as_of)
    latest = date(2026, 1, 6)
    assert calls.count((latest, latest, "security")) == 1
    assert (result.summary.daily_date, result.summary.daily_pnl) == ("2026-01-06", "145")
    assert result.summary.pnl == "190"
    if as_of == date(2026, 1, 5):
        assert result.items[0].pnl == "45"
    if as_of == date(2026, 1, 4):
        assert result.status == "partial" and not result.items


def test_intraday_snapshot_cannot_become_close_to_close_return():
    data = facts()
    data["snapshots"][-1]["snapshot_time"] = datetime(2026, 1, 6, 1, 34, tzinfo=UTC)
    result = Service(data).view("a", "pnl", start=date(2026, 1, 6))
    assert result.summary.pnl is None
    assert result.status == "partial"


def test_cursor_scope_filters_and_generation_and_no_equal_visible_field_dedup():
    service = Service()
    result = service.view("a", "trades", page_size=1)
    second = service.view("a", "trades", page_size=1, cursor=result.next_cursor)
    assert result.items[0].key != second.items[0].key
    assert second.next_cursor is None and second.total_count == 2
    with pytest.raises(RuntimeConfigInvalidError):
        service.view("a", "trades", side="BUY", page_size=1, cursor=result.next_cursor)
    with pytest.raises(RuntimeConfigInvalidError):
        service.view("a", "trades", page_size=1, cursor=result.next_cursor + "x")
    service.data["version"] = "generation-two"
    with pytest.raises(RuntimeConfigInvalidError):
        service.view("a", "trades", page_size=1, cursor=result.next_cursor)


@pytest.mark.parametrize(
    "name",
    [
        "qe_20261007_141342_0221",
        "精选 qe_20261007_141342_0221",
        "123456789abcdef123456789abcdef",
        "精选 C:/secret/file",
        "",
        "LSTM",
    ],
)
def test_names_never_fall_back_to_machine_strings(name):
    assert readable(name, "名称待完善") == "名称待完善"
    assert readable("沪深300增强", "名称待完善") == "沪深300增强"


def test_export_is_complete_without_identity_columns_and_formula_safe():
    service = Service()
    output = service.export("a", "trades")
    assert "600000.SH" not in output and "generation-one" not in output
    assert "测试证券" in output and "交易费用合计" in output
    assert output.count("测试证券") == 2
    assert service._csv_cell("=危险公式") == "'=危险公式"
    assert service._csv_cell("-5.00") == "-5.00"


@pytest.mark.parametrize(
    "fault",
    [
        "missing_fill",
        "missing_cash",
        "wrong_security",
        "wrong_notional",
        "wrong_fee_delta",
        "wrong_inventory",
        "wrong_nav",
    ],
)
def test_independent_trade_cash_inventory_and_asset_oracles_reject_missing_or_conflicting_facts(fault):
    data = facts()
    if fault == "missing_fill":
        data["fills"].pop()
    if fault == "missing_cash":
        data["cash"].pop()
    if fault == "wrong_security":
        data["cash"][0]["symbol"] = "000001.SZ"
    if fault == "wrong_notional":
        data["cash"][0]["notional"] = "999"
    if fault == "wrong_fee_delta":
        data["cash"][0]["fee"] = "10"
    if fault == "wrong_inventory":
        data["fills"][0]["quantity"] = 200
    if fault == "wrong_nav":
        data["snapshots"][-1]["nav"] = "20000"
    result = Service(data).view("a", "pnl", group_by="security")
    assert result.summary.pnl is None and result.status == "partial"


def test_legacy_cost_inclusion_unknown_does_not_invent_realized_decomposition():
    data = facts()
    data["native"] = False
    result = Service(data).view("a", "pnl", start=date(2026, 1, 6), group_by="security")
    assert result.summary.pnl == "95"
    assert result.summary.realized is None and result.items[0].realized is None
    assert "尚待核验" in result.summary.cost_basis


def test_zero_mark_keeps_quantity_and_cost_but_never_invents_a_loss():
    data = facts()
    data["positions"][0].update(market_price="0", market_value="0")
    data["snapshots"][0].update(market_value="0", nav="8995")
    r = Service(data).view("a", "positions", as_of=date(2026, 1, 5))
    assert r.status == "partial" and r.items[0].quantity == 100
    assert r.items[0].cost == "10" and r.items[0].price is None and r.items[0].unrealized is None


def test_unknown_cash_retained_and_not_misclassified_as_external_flow_or_zero_fee():
    data = facts()
    data["cash"].append(
        {**data["cash"][0], "cash_id": 3, "fill_id": None, "symbol": None, "cash_delta": "25", "notional": "25"}
    )
    result = Service(data).view("a", "cash-flows")
    assert result.total_count == 3 and result.status == "partial"
    pnl = Service(data).view("a", "pnl")
    assert pnl.summary.net_flows is None and pnl.summary.return_pct is None


def test_order_association_contains_all_partial_fills_without_cross_order_rows():
    data = facts()
    data["orders"] = [
        {
            "order_id": "o1",
            "run_id": "r1",
            "symbol": "600000.SH",
            "stock_name": "测试证券",
            "side": "BUY",
            "quantity": 300,
            "filled_quantity": 100,
            "status": "PARTIALLY_FILLED",
            "created_at": data["fills"][0]["trade_time"],
        }
    ]
    data["events"] = [
        {"event_id": "e1", "order_id": "o1", "event_type": "FILLED", "event_time": data["fills"][0]["trade_time"]}
    ]
    service = Service(data)
    assert service.view("a", "orders", order_key="o1").items[0].remaining == 200
    assert {r.order_key for r in service.view("a", "trades", order_key="o1").items} == {"o1"}
    assert service.view("a", "events", order_key="o1").total_count == 1
    assert service.view("a", "trades", order_key="another-account-order").total_count == 0


def test_full_csv_has_more_than_two_pages_and_safe_account_metadata(monkeypatch):
    data = facts()
    data["account"]["account_name"] = "=测试账户"
    original = data["fills"][0]
    original_cash = data["cash"][0]
    data["fills"] = [{**original, "fill_id": f"fill_{n}", "price": str(500 - n)} for n in range(451)]
    data["cash"] = [{**original_cash, "cash_id": n, "fill_id": f"fill_{n}"} for n in range(451)]
    service = Service(data)
    load = service._load
    reads = []

    def capture(account_id, version=None):
        reads.append(account_id)
        return load(account_id, version)

    monkeypatch.setattr(service, "_load", capture)
    stock = service._stock
    projected = []

    def count_projection(symbol, *rows):
        projected.append(symbol)
        return stock(symbol, *rows)

    monkeypatch.setattr(service, "_stock", count_projection)
    output = service.export("a", "trades", sort="price", descending=False, side="BUY")
    assert reads == ["a"]
    table = list(csv.reader(io.StringIO(output)))
    assert [row[table[5].index("价格")] for row in table[6:]] == [str(n) for n in range(50, 501)]
    assert len(projected) == 451
    assert output.count("测试证券") == 451
    assert "'=测试账户" in output
    assert "600000.SH" not in output and "fill_" not in output


def test_adjacent_close_reuses_the_same_bridge_even_when_cash_is_unexplained(monkeypatch):
    from backend.services.simulation_runtime import localsim_workbench_metrics as metrics

    data = facts()
    data["cash"][-1]["cash_delta"] = "1194.97"
    calls = []
    bridge = metrics._bridge

    def observe(*args, **kwargs):
        calls.append(kwargs.get("opening"))
        return bridge(*args, **kwargs)

    monkeypatch.setattr(metrics, "_bridge", observe)
    summary = Service(data).view("a", "trades").summary
    assert summary.valuation_day_pnl is summary.valuation_change is None
    assert summary.valuation_day_note == summary.change_note == "存在未确认资金分类或成交金额差异"
    assert calls == [None, data["snapshots"][0]]


def test_direct_export_with_cursor_preserves_page_and_duplicate_cursor_error():
    data = facts()
    original = data["fills"][0]
    data["fills"] = [{**original, "fill_id": str(i)} for i in range(401)]
    service = Service(data)
    first = service.view("a", "trades", page_size=200)
    second = service.view("a", "trades", page_size=200, cursor=first.next_cursor)
    assert first.next_cursor and second.next_cursor
    assert service.export("a", "trades", cursor=second.next_cursor).count("测试证券") == 1
    with pytest.raises(TypeError, match="multiple values for keyword argument 'cursor'"):
        service.export("a", "trades", cursor=first.next_cursor)


def test_missing_estimate_date_is_an_explicit_curve_gap_not_interpolation():
    data = facts()
    data["calendar"].insert(1, {"cal_date": "2026-01-04"})
    result = Service(data).view("a", "pnl", start=date(2026, 1, 4))
    gap = next(r for r in result.items if r.date == "2026-01-04")
    assert not gap.known and gap.value is None and gap.pnl is None


def test_sort_and_search_are_full_collection_filters_bound_to_cursor():
    service = Service()
    r = service.view("a", "trades", sort="price", descending=False, search="测试", page_size=1)
    assert r.items[0].price == "10"
    with pytest.raises(RuntimeConfigInvalidError):
        service.view("a", "trades", sort="price", descending=True, search="测试", page_size=1, cursor=r.next_cursor)
    assert service.view("a", "trades", search="不存在的简称").total_count == 0


def test_resource_cap_refuses_truncation(monkeypatch):
    from backend.services.simulation_runtime import localsim_workbench as module

    monkeypatch.setattr(module, "MAX_ROWS", 1)

    class Cursor:
        def execute(self, sql, args):
            assert "LIMIT 2" in sql

        def __iter__(self):
            return iter([{"kind": "snapshots", "payload": "{}"}] * 2)

    with pytest.raises(DataUnavailableError):
        LocalSimWorkbenchService._read_snapshot(Cursor())


def test_realtime_aggregate_excludes_historical_and_misaligned_economic_clocks():
    from backend.services.simulation_runtime.localsim_workbench_models import WorkbenchAccount

    s = Service().view("a", "summary").summary
    s.comparable_live = True
    s.pnl, s.daily_pnl, s.daily_date = "190", "95", "2026-01-06"
    curve = Service().view("a", "pnl").items
    a = WorkbenchAccount(key="a", summary=s, curve=sorted(curve, key=lambda r: r.date))
    b = a.model_copy(deep=True)
    b.key = "b"
    b.summary.comparable_live = False
    c = a.model_copy(deep=True)
    c.key = "c"
    c.summary.economic_as_of = "2026-01-05T15:00:00+08:00"
    r = LocalSimWorkbenchService._aggregate_overview([a, b, c])
    assert r.included_count == 1 and r.excluded_count == 2
    assert r.nav == "10190" and r.pnl == "190" and r.return_pct == "1.900"


def test_same_overview_is_shared_until_the_read_window_expires(monkeypatch):
    from backend.services.simulation_runtime import localsim_workbench as module
    from backend.services.simulation_runtime.localsim_workbench_models import WorkbenchOverview

    now = 1.0
    def factory():
        raise AssertionError("instrumented overview should not open a DB connection")

    first = LocalSimWorkbenchService(repository=None, conn_factory=factory)
    second = LocalSimWorkbenchService(repository=None, conn_factory=factory)
    results = []

    def read():
        result = WorkbenchOverview(items=[], generated_at=str(now), complete=True)
        results.append(result)
        return result

    monkeypatch.setattr(module.time, "monotonic", lambda: now)
    monkeypatch.setattr(first, "_calculate_overview", read)
    monkeypatch.setattr(second, "_calculate_overview", read)
    assert first.overview() == second.overview()
    assert len(results) == 1
    now += module._OVERVIEW_REUSE_SECONDS
    assert second.overview().generated_at != results[0].generated_at
    assert len(results) == 2


def test_repeatable_read_cache_and_cursor_pin_old_facts_but_revalidate_account_scope(monkeypatch):
    from types import SimpleNamespace
    from backend.services.simulation_runtime import localsim_workbench as module

    data = facts()
    queries = []
    scope = SimpleNamespace(ledger_scope_id="read-only-test-scope", scope_kind="SUCCESSOR_NATIVE")

    class Repository:
        calls = 0

        def get_account_and_ledger_scope(self, account_id):
            assert account_id == "a"
            self.calls += 1
            return SimpleNamespace(package_id="p", model_dump=lambda **_: deepcopy(data["account"])), scope

    class Cursor:
        rows = []

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def execute(self, sql, args=()):
            queries.append((sql, args))
            self.rows = []
            if sql.startswith("SET"):
                return
            assert sql.startswith("WITH")
            assert args == (scope.ledger_scope_id, "a", "p")
            values = {"package": [data["package"]], **{
                name: data[name] for name in (
                    "snapshots", "positions", "orders", "cash", "runs", "fills", "events", "replays", "calendar",
                )
            }}
            self.rows = [{"kind": kind, "payload": json.dumps(row, default=str)}
                         for kind, rows in values.items() for row in rows]

        def __iter__(self):
            return iter(self.rows)

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def cursor(self, **_):
            return Cursor()

    repo = Repository()
    service = LocalSimWorkbenchService(repository=repo, conn_factory=Connection)
    first = service.view("a", "trades", page_size=1)
    old = first.snapshot_set
    data["positions"][0]["avg_cost"] = "9.99"  # old-day revaluation, latest snapshot clock unchanged
    second = service.view("a", "summary")
    assert second.snapshot_set != old
    frozen = service.view("a", "trades", page_size=1, cursor=first.next_cursor)
    assert frozen.snapshot_set == old and len(frozen.items) == 1
    assert repo.calls == 3
    assert sum(sql.startswith("WITH") for sql, _ in queries) == 2
    assert sum("REPEATABLE READ, READ ONLY" in sql for sql, _ in queries) == 2
    scope.ledger_scope_id = "changed-authority-scope"
    with pytest.raises(RuntimeConfigInvalidError):
        service.view("a", "trades", page_size=1, cursor=first.next_cursor)
    module._CACHE.clear()


def test_typed_http_contract_and_complete_csv_without_shadowing_native_controls():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from backend.routers.simulation_runtime import router, get_localsim_workbench_service

    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_localsim_workbench_service] = lambda: Service()
    with TestClient(app) as client:
        response = client.get("/simulation-runtime/localsim/accounts/a/positions?as_of=2026-01-05")
        assert response.status_code == 200
        assert response.json()["items"][0]["quantity"] == 100
        assert "metadata" not in response.json()["items"][0]
        csv_response = client.get("/simulation-runtime/localsim/accounts/a/export?kind=trades")
        assert csv_response.status_code == 200 and "600000.SH" not in csv_response.text
        assert "filename*=UTF-8''" in csv_response.headers["content-disposition"]
        assert client.get("/simulation-runtime/localsim/accounts/a/trades?page_size=201").status_code == 422
    paths = [route.path for route in router.routes]
    assert paths.index("/simulation-runtime/localsim/accounts/{account_id}/ledger") < paths.index(
        "/simulation-runtime/localsim/accounts/{account_id}/{view_kind}"
    )
