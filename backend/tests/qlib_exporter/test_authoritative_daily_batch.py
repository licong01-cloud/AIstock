"""Parity against the scalar daily reader, without a database or a live dataset."""

import hashlib
import json
from contextlib import contextmanager, nullcontext
from datetime import date, datetime, timedelta
from decimal import Decimal

import numpy as np
import pandas as pd
import pytest

from backend.qlib_exporter import authoritative_bin_exporter as exporter


class FixedTime(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2025, 1, 10, tzinfo=tz)


DAYS = [date(2025, 1, day) for day in (6, 7, 8)]
CODES = [f"{i:06}.SZ" for i in range(1, 131)]


BASIS_END = date(2025, 1, 9)
LOOKBACK = DAYS[0] - timedelta(days=180)


class Sample:
    def __init__(self):
        self.calls = []
        self.transactions = []
        self.fail = False
        self.invalid_factor = None

    @contextmanager
    def snapshot(self):
        self.transactions.append("begin")
        try:
            yield self
        except Exception:
            self.transactions.append("rollback")
            raise
        else:
            self.transactions.append("end")

    def cursor(self):
        return nullcontext(self)

    def execute(self, sql, params):
        assert "= ANY(%(codes)s)" in sql
        columns, self.rows = self.query(sql, params)
        self.description = [(name,) for name in columns]

    def __iter__(self):
        return iter(self.rows)

    def read_sql(self, sql, conn, params):
        columns, rows = self.query(sql, params)
        return pd.DataFrame.from_records(rows, columns=columns, coerce_float=True)

    def query(self, sql, params):
        codes = params["codes"] if "codes" in params else [params["code"]]
        self.calls.append(len(codes))
        projection = sql.split("SELECT")[1].split("FROM")[0]
        columns = [item.split()[-1].split(".")[-1] for item in projection.split(",")]
        lower, upper = "start", "end"
        if "market.adj_factor" in sql:
            lower, upper = "basis_start", "basis_end"
        elif "close_li" in sql and "open_li" not in sql:
            lower = "lookback_start"
        start, end = params[lower], params[upper]
        assert start == (LOOKBACK if lower == "lookback_start" else DAYS[0])
        assert end == (BASIS_END if upper == "basis_end" else DAYS[-1])
        if "market.stock_st" in sql:
            assert "end_date >= %(start)s" in sql and "start_date <= %(end)s" in sql
            return columns, []
        assert f"trade_date >= %({lower})s" in sql
        assert f"trade_date <= %({upper})s" in sql

        # Date-major cursor order interleaves stocks without reordering any stock.
        rows = []
        for day in [LOOKBACK - timedelta(days=1), LOOKBACK, *DAYS, BASIS_END, BASIS_END + timedelta(days=1)]:
            if not start <= day <= end:
                continue
            i = DAYS.index(day) if day in DAYS else -1
            for code in codes:
                if code == CODES[3]:
                    continue
                # Late listing, early delisting and an internal gap.
                if (code, i) in {(CODES[0], 0), (CODES[1], 2), (CODES[2], 1)}:
                    continue
                if "market.adj_factor" in sql:
                    if code != self.invalid_factor:
                        rows.append((code, day, Decimal("1.25") if i == 0 else Decimal("2.5")))
                elif "market.stk_limit" in sql:
                    rows.append((code, day, (None, np.nan, 0)[i] if code == CODES[4] else 10, 11, 9))
                elif "market.suspend_d" in sql:
                    rows.append((code, day))
                elif "open_li" in sql:
                    rows.append((day, code, 10000, 11000, 9000, 10001, 0 if code == CODES[4] else 123, 98765))
                elif "close_li" in sql:
                    rows.append((code, day, 10001))
                else:
                    assert "market.stock_st" in sql
        if self.fail and "market.stk_limit" in sql:
            raise RuntimeError("limit query failed")
        return columns, rows


def run_export(module, db, patch, root, codes, resume=False):
    patch.setattr(module, "datetime", FixedTime)
    patch.setattr(module, "resolve_stock_universe", lambda config: codes)
    patch.setattr(module, "get_conn", lambda: nullcontext(db))
    patch.setattr(module.pd, "read_sql", db.read_sql)
    patch.setattr(module, "capture_read_snapshot", db.snapshot, raising=False)
    module.export_stock_daily_csv(
        snapshot_id="sample", start=DAYS[0], end=DAYS[-1], csv_root=root,
        basis_end=BASIS_END, resume_csv=resume,
    )
    return root / "sample" / "stock_daily"


def binary_hashes(folder):
    # Qlib day features: calendar offset followed by calendar-aligned float32 values.
    result = {}
    for path in folder.glob("*.csv"):
        frame = pd.read_csv(path, index_col="date").drop(columns="symbol")
        first, last = DAYS.index(date.fromisoformat(frame.index[0])), DAYS.index(date.fromisoformat(frame.index[-1]))
        aligned = frame.reindex([day.isoformat() for day in DAYS[first:last + 1]])
        for name, series in aligned.items():
            data = np.r_[first, series.values].astype("<f4").tobytes()
            result[path.stem, name] = hashlib.sha256(data).hexdigest()
    return result


def assert_directory_parity(old, new):
    assert old != new
    assert {p.name for p in old.iterdir()} == {p.name for p in new.iterdir()}, "file set mismatch"
    for path in old.glob("*.csv"):
        assert path.read_bytes() == (new / path.name).read_bytes(), path.name

    def summary(folder):
        data = json.loads((folder / "export_summary.json").read_text(encoding="utf-8"))
        assert data.pop("csv_dir") == str(folder)
        return data

    assert summary(old) == summary(new)


def test_missing_batched_write_breaks_parity(tmp_path, monkeypatch):
    with monkeypatch.context() as scalar:
        scalar.setattr(exporter, "_DAILY_BATCH_SIZE", 1)
        old = run_export(exporter, Sample(), scalar, tmp_path / "scalar", CODES[:2])
    new = run_export(exporter, Sample(), monkeypatch, tmp_path / "batched", CODES[:2])
    assert_directory_parity(old, new)
    (new / f"{CODES[0]}.csv").unlink()
    with pytest.raises(AssertionError, match="file set mismatch"):
        assert_directory_parity(old, new)


def test_batch_infers_types_per_stock():
    db = Sample()
    batch = exporter._DailyBatch(db, [CODES[4], CODES[5]])
    sql = """
        SELECT ts_code, trade_date, pre_close, up_limit, down_limit FROM market.stk_limit
        WHERE ts_code = %(code)s AND trade_date >= %(start)s AND trade_date <= %(end)s
    """
    window = {"start": DAYS[0], "end": DAYS[-1]}
    mixed = batch.read(sql, {**window, "code": CODES[4]})
    assert mixed.pre_close.isna().tolist() == [True, True, False]
    assert mixed.pre_close.iloc[-1] == 0
    integers = batch.read(sql, {**window, "code": CODES[5]})
    assert integers.trade_date.tolist() == DAYS
    assert pd.api.types.is_integer_dtype(integers.pre_close)
    factors = batch.read(
        "SELECT ts_code, trade_date, adj_factor FROM market.adj_factor WHERE ts_code = %(code)s "
        "AND trade_date >= %(basis_start)s AND trade_date <= %(basis_end)s",
        {"code": CODES[5], "basis_start": DAYS[0], "basis_end": BASIS_END},
    )
    assert pd.api.types.is_float_dtype(factors.adj_factor)
    assert factors.trade_date.tolist() == [*DAYS, BASIS_END]
    assert db.calls == [2, 2]


@pytest.mark.parametrize("size", [0, 1, 64, 65, 130])
def test_bounded_daily_parity(tmp_path, monkeypatch, size):
    db = Sample()
    codes = CODES[:size]
    with monkeypatch.context() as scalar:
        scalar.setattr(exporter, "_DAILY_BATCH_SIZE", 1)
        old = run_export(exporter, db, scalar, tmp_path / "scalar", codes)
    baseline = binary_hashes(old)
    assert len(baseline) == len(set(codes) - {CODES[3]}) * (len(exporter.DAILY_REQUIRED_COLUMNS) - 2)
    assert db.transactions == []
    scalar_calls = db.calls.copy()
    db.calls.clear()
    root = tmp_path / "batched"
    new = run_export(exporter, db, monkeypatch, root, codes)
    if size == 0:
        assert scalar_calls == db.calls == []
        assert db.transactions == []
    elif size == 1:
        assert db.calls == scalar_calls == [1] * 5
        assert db.transactions == []
    else:
        batches = (size + 63) // 64
        assert len(db.calls) <= 6 * batches
        assert len(scalar_calls) >= 10 * len(db.calls)
        assert max(db.calls) == 64
        assert db.transactions == ["begin", "end"] * batches
    assert_directory_parity(old, new)
    assert baseline == binary_hashes(new)
    db.calls.clear()
    run_export(exporter, db, monkeypatch, root, codes, resume=True)
    assert db.calls == [min(64, size - offset) for offset in range(0, size, 64)]


def test_query_failure_releases_snapshot_before_retry(tmp_path, monkeypatch):
    db = Sample()
    db.fail = True
    with pytest.raises(RuntimeError, match="limit query failed"):
        run_export(exporter, db, monkeypatch, tmp_path, CODES[:2])
    assert db.transactions == ["begin", "rollback"]
    assert not list(tmp_path.rglob("*.csv"))
    db.fail = False
    run_export(exporter, db, monkeypatch, tmp_path, CODES[:2])
    assert db.transactions[-2:] == ["begin", "end"]


def test_missing_factor_stops_at_same_stock(tmp_path, monkeypatch):
    for batch_size in (1, 64):
        monkeypatch.setattr(exporter, "_DAILY_BATCH_SIZE", batch_size)
        db = Sample()
        db.invalid_factor = CODES[1]
        root = tmp_path / str(batch_size)
        with pytest.raises(RuntimeError, match="000002.SZ: no adj_factor rows"):
            run_export(exporter, db, monkeypatch, root, CODES[:3])
        assert [p.stem for p in root.rglob("*.csv")] == [CODES[0]]
        assert not list(root.rglob("export_summary.json"))
