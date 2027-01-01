"""Parity against the scalar daily reader, without a database or a live dataset."""

import hashlib
from contextlib import contextmanager, nullcontext
from datetime import date, datetime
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
        self.frame = self.query(sql, params["codes"])
        self.description = [(name,) for name in self.frame.columns]

    def __iter__(self):
        return self.frame.itertuples(index=False, name=None)

    def query(self, sql, codes):
        self.calls.append(len(codes))
        projection = sql.split("SELECT")[1].split("FROM")[0]
        columns = [item.split()[-1].split(".")[-1] for item in projection.split(",")]
        rows = []
        for code in codes:
            if code == CODES[3]:
                continue
            for i, day in enumerate(DAYS):
                # Late listing, early delisting and an internal gap.
                if (code, i) in {(CODES[0], 0), (CODES[1], 2), (CODES[2], 1)}:
                    continue
                if "market.adj_factor" in sql:
                    if code != self.invalid_factor:
                        rows.append((code, day, Decimal("1.25") if i == 0 else Decimal("2.5")))
                elif "market.stk_limit" in sql:
                    rows.append((code, day, None if code == CODES[4] else 10, 11, 9))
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
        return pd.DataFrame(rows, columns=columns)


def run_export(module, db, patch, root, codes, resume=False):
    patch.setattr(module, "datetime", FixedTime)
    patch.setattr(module, "resolve_stock_universe", lambda config: codes)
    patch.setattr(module, "get_conn", lambda: nullcontext(db))
    patch.setattr(module.pd, "read_sql", lambda sql, conn, params: db.query(sql, [params["code"]]))
    patch.setattr(module, "capture_read_snapshot", db.snapshot, raising=False)
    module.export_stock_daily_csv(
        snapshot_id="sample", start=DAYS[0], end=DAYS[-1], csv_root=root,
        basis_end=date(2025, 1, 9), resume_csv=resume,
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


@pytest.mark.parametrize("size", [65, 130])
def test_bounded_daily_parity(tmp_path, monkeypatch, size):
    db = Sample()
    codes = CODES[:size]
    with monkeypatch.context() as scalar:
        scalar.setattr(exporter, "_DAILY_BATCH_SIZE", 1)
        old = run_export(exporter, db, scalar, tmp_path, codes)
    baseline = binary_hashes(old)
    assert len(baseline) == (size - 1) * (len(exporter.DAILY_REQUIRED_COLUMNS) - 2)
    files = {p.name: p.read_bytes() for p in old.iterdir()}
    count = len(db.calls)
    db.calls.clear()
    new = run_export(exporter, db, monkeypatch, tmp_path, codes)
    assert len(db.calls) <= 6 * ((size + 63) // 64)
    assert count >= 10 * len(db.calls)
    assert max(db.calls) == 64
    assert db.transactions == ["begin", "end"] * ((size + 63) // 64)
    assert files.keys() == {p.name for p in new.iterdir()}
    for name, data in files.items():
        assert data == (new / name).read_bytes(), name
    assert baseline == binary_hashes(new)
    db.calls.clear()
    run_export(exporter, db, monkeypatch, tmp_path, codes, resume=True)
    assert db.calls == ([64, 1] if size == 65 else [64, 64, 2])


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
