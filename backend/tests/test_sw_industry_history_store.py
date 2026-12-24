"""Historical SW facts must survive provider truncation and source revisions."""

from copy import deepcopy
from datetime import date

import pytest

from backend.services.sw_industry_history_store import (
    _resolve_observed_handoff,
    _sector_revision_rows,
    canonical_bytes,
    digest,
    plan_member_refresh,
    prepare_member_refresh,
    source_fact,
    store_member_refresh,
)


def member(symbol="000001.SZ", start="20210730", end=None, current="Y"):
    return dict(
        l1_code="801780.SI",
        l1_name="银行",
        l2_code="801783.SI",
        l2_name="股份制银行Ⅱ",
        l3_code="851783.SI",
        l3_name="股份制银行Ⅲ",
        ts_code=symbol,
        name="测试",
        in_date=start,
        out_date=end,
        is_new=current,
    )


def test_partial_history_does_not_take_down_old_rows():
    old = member(start="20180101", end="20210729", current="N")
    new = member()
    assert prepare_member_refresh([old, new], [new], "801783.SI") == [new]


def test_provider_historical_t_identifier_is_preserved_not_canonicalized():
    from backend.services.dataset_release.sector_enrichment import FrozenSectorEnricher

    rows = [member("000001.SZ"), member("T00018.SH", start="20000719")]
    actual = prepare_member_refresh([], rows, "801783.SI")
    assert actual == rows
    facts = [source_fact("tushare:index_member_all", "SW2021", row, {}) for row in actual]
    assert facts[1]["payload"]["row"]["ts_code"] == "T00018.SH"
    enricher = FrozenSectorEnricher.build(
        [{"index_code": "801783.SI", "level": "L2"}], actual,
    )
    # A provider identifier is not an alias or a new strategy security.
    assert enricher.enrich({"ts_code": "600018.SH", "trade_date": date(2026, 7, 1)})["l2_code_id"] == -1


@pytest.mark.parametrize("symbol", ["T00018.SZ", "T0018.SH", "T00018", "t00018.SH", "garbage", "000001.SI", None, 18])
def test_unsupported_source_security_identity_is_not_accepted(symbol):
    with pytest.raises(ValueError, match="security identity"):
        prepare_member_refresh([], [member(symbol)], "801783.SI")


def test_industry_identity_conflict_is_reported_separately():
    with pytest.raises(ValueError, match="industry identity"):
        prepare_member_refresh([], [member()], "801011.SI")


def test_disappearing_current_member_is_not_an_inferred_end_date():
    with pytest.raises(ValueError, match="unexplained active"):
        prepare_member_refresh([member()], [member("000002.SZ")], "801783.SI")


def test_omitted_confirmed_delisted_active_member_is_retained_unchanged_and_audited():
    delisted_old_closed = member("002411.SZ", start="20100101", end="20230703", current="N")
    delisted_old_active = member("002411.SZ", start="20230704", end=None, current="Y")
    live_member = member("000002.SZ", start="20210730", end=None, current="Y")
    existing = [delisted_old_closed, delisted_old_active, live_member]
    before = deepcopy(existing)
    incoming = [delisted_old_closed, live_member]

    accepted, retained = plan_member_refresh(
        existing,
        incoming,
        "801783.SI",
        delisted_stocks={"002411.SZ": {"list_status": "D", "delist_date": date(2023, 7, 12)}},
        as_of_date=date(2026, 12, 25),
    )

    assert accepted == incoming
    assert existing == before
    assert delisted_old_active["in_date"] == "20230704"
    assert delisted_old_active["out_date"] is None
    assert retained == [
        {
            "l1_code": "801780.SI",
            "l2_code": "801783.SI",
            "l3_code": "851783.SI",
            "ts_code": "002411.SZ",
            "in_date": "2023-07-04",
            "out_date": None,
            "is_new": "Y",
            "list_status": "D",
            "delist_date": "2023-07-12",
        }
    ]
    import inspect

    assert list(inspect.signature(prepare_member_refresh).parameters) == ["existing", "incoming", "code"]


@pytest.mark.parametrize(
    "delisted_stocks",
    [
        {},
        {"000001.SZ": {"list_status": "L", "delist_date": None}},
        {"000001.SZ": {"list_status": "L", "delist_date": date(2023, 7, 12)}},
        {"000001.SZ": {"list_status": "P", "delist_date": date(2023, 7, 12)}},
        {"000001.SZ": {"list_status": "D", "delist_date": None}},
        {"000001.SZ": {"list_status": "D", "delist_date": ""}},
        {"000001.SZ": {"list_status": "D", "delist_date": date(2026, 12, 25)}},
        {"000001.SZ": {"list_status": "D", "delist_date": date(2026, 12, 26)}},
    ],
)
def test_omitted_active_member_without_confirmed_prior_delisting_still_fails(delisted_stocks):
    with pytest.raises(ValueError, match="SW unexplained active member omission: 000001.SZ/801783.SI"):
        plan_member_refresh(
            [member("000001.SZ"), member("000002.SZ")],
            [member("000002.SZ")],
            "801783.SI",
            delisted_stocks=delisted_stocks,
            as_of_date=date(2026, 12, 25),
        )


def test_omitted_delisted_member_does_not_mask_listed_omission_or_overlap():
    delisted = member("002411.SZ", start="20230704", end=None, current="Y")
    listed = member("000001.SZ", start="20210730", end=None, current="Y")
    kept = member("000002.SZ", start="20210730", end=None, current="Y")
    evidence = {
        "002411.SZ": {"list_status": "D", "delist_date": date(2023, 7, 12)},
        "000001.SZ": {"list_status": "L", "delist_date": None},
    }
    with pytest.raises(ValueError, match="000001.SZ"):
        plan_member_refresh([delisted, listed, kept], [kept], "801783.SI",
                            delisted_stocks=evidence, as_of_date=date(2026, 12, 25))
    overlapping = member("002411.SZ", start="20230710", end=None, current="Y")
    with pytest.raises(ValueError, match="overlap"):
        plan_member_refresh([delisted, kept], [overlapping, kept], "801783.SI",
                            delisted_stocks=evidence, as_of_date=date(2026, 12, 25))


def test_store_member_refresh_retains_delisted_omission_and_records_source_fact(monkeypatch):
    from backend.services import sector_data_repair, sw_industry_history_store as store

    cols = [
        "l1_code", "l1_name", "l2_code", "l2_name", "l3_code", "l3_name",
        "ts_code", "name", "in_date", "out_date", "is_new",
    ]
    old_delisted = member("002898.SZ", start=date(2026, 7, 1), end=None, current="Y")
    old_delisted.update(l2_code="801101.SI")
    old_live = member("000002.SZ", start=date(2021, 7, 30), end=None, current="Y")
    old_live.update(l2_code="801101.SI")
    incoming_live = member("000002.SZ", start="20210730", end=None, current="Y")
    incoming_live.update(l2_code="801101.SI")

    executed = []
    appended_facts = []
    written_projections = []

    class _Col:
        def __init__(self, name):
            self.name = name

    class _Cur:
        def __init__(self):
            self.description = []
            self._rows = []

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql, params=None):
            executed.append((sql, params))
            if "FROM market.sw_index_member" in sql:
                self.description = [_Col(c) for c in cols]
                self._rows = [
                    tuple(old_delisted[c] for c in cols),
                    tuple(old_live[c] for c in cols),
                ]
            elif "FROM market.stock_basic" in sql:
                self.description = [_Col("ts_code"), _Col("list_status"), _Col("delist_date")]
                self._rows = [("002898.SZ", "D", date(2026, 7, 17))]
            else:
                self.description = []
                self._rows = []

        def fetchall(self):
            return list(self._rows)

    class _Conn:
        autocommit = True
        commits = 0
        rollbacks = 0

        def cursor(self):
            return _Cur()

        def commit(self):
            self.commits += 1

        def rollback(self):
            self.rollbacks += 1

    monkeypatch.setattr(store, "append_source_facts", lambda _conn, facts: appended_facts.extend(facts))
    monkeypatch.setattr(sector_data_repair, "mark_membership_revision", lambda *_args: None)

    conn = _Conn()
    retained = []
    count, accepted = store_member_refresh(
        conn,
        [incoming_live],
        lambda rows: written_projections.extend(rows) or len(rows),
        as_of_date=date(2026, 12, 25),
        retained_omissions=retained,
    )

    assert count == 1 and accepted == [incoming_live]
    assert written_projections == [incoming_live]
    assert conn.commits == 1 and conn.rollbacks == 0 and conn.autocommit is True
    assert any("FROM market.stock_basic" in sql and params == (["002898.SZ"], date(2026, 12, 25))
               for sql, params in executed)
    assert len(retained) == 1 and retained[0]["ts_code"] == "002898.SZ" and retained[0]["out_date"] is None
    retention_facts = [f for f in appended_facts if f["source_id"] == "aistock:omitted_delisted_active_retained"]
    assert len(retention_facts) == 1
    assert retention_facts[0]["payload"]["row"]["out_date"] is None
    assert retention_facts[0]["payload"]["row"]["in_date"] == "2026-07-01"
    assert retention_facts[0]["payload"]["request"]["delist_date"] == "2026-07-17"
    assert retention_facts[0]["payload"]["request"]["event"] == "omitted_delisted_active_retained"

    # Rollback after source append must not leak uncommitted retained_omissions.
    conn_fail = _Conn()
    leaked = []
    with pytest.raises(RuntimeError, match="projection boom"):
        store_member_refresh(
            conn_fail,
            [incoming_live],
            lambda _rows: (_ for _ in ()).throw(RuntimeError("projection boom")),
            as_of_date=date(2026, 12, 25),
            retained_omissions=leaked,
        )
    assert conn_fail.commits == 0 and conn_fail.rollbacks == 1 and conn_fail.autocommit is True
    assert leaked == []


@pytest.mark.parametrize("case", ["delisted_only", "listed_omitted", "ended_omitted", "bse_only_incoming"])
def test_store_member_refresh_validates_empty_or_filtered_empty_responses(monkeypatch, case):
    from backend.services import sector_data_repair, sw_industry_history_store as store

    cols = [
        "l1_code", "l1_name", "l2_code", "l2_name", "l3_code", "l3_name",
        "ts_code", "name", "in_date", "out_date", "is_new",
    ]
    old_delisted = member("002898.SZ", start=date(2026, 7, 1), end=None, current="Y")
    old_delisted.update(l2_code="801101.SI")
    old_listed = member("000001.SZ", start=date(2021, 7, 30), end=None, current="Y")
    old_listed.update(l2_code="801101.SI")
    old_ended = member("002898.SZ", start=date(2017, 8, 28), end=date(2026, 6, 30), current="N")
    old_ended.update(l2_code="801101.SI")

    old_rows = {
        "delisted_only": [old_delisted],
        "listed_omitted": [old_listed],
        "ended_omitted": [old_ended, old_delisted],
        "bse_only_incoming": [old_listed],
    }[case]
    incoming = [dict(member("920021.BJ"), l2_code="801101.SI")] if case == "bse_only_incoming" else []
    l2_arg = None if case == "bse_only_incoming" else "801101.SI"
    appended_facts = []

    class _Col:
        def __init__(self, name):
            self.name = name

    class _Cur:
        def __init__(self):
            self.description = []
            self._rows = []

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql, params=None):
            if "FROM market.sw_index_member" in sql:
                self.description = [_Col(c) for c in cols]
                self._rows = [tuple(r[c] for c in cols) for r in old_rows]
            elif "FROM market.stock_basic" in sql:
                self.description = [_Col("ts_code"), _Col("list_status"), _Col("delist_date")]
                self._rows = [("002898.SZ", "D", date(2026, 7, 17))] if "002898.SZ" in (params[0] if params else []) else []
            else:
                self.description = []
                self._rows = []

        def fetchall(self):
            return list(self._rows)

    class _Conn:
        autocommit = True
        commits = 0
        rollbacks = 0

        def cursor(self):
            return _Cur()

        def commit(self):
            self.commits += 1

        def rollback(self):
            self.rollbacks += 1

    monkeypatch.setattr(store, "append_source_facts", lambda _conn, facts: appended_facts.extend(facts))
    monkeypatch.setattr(sector_data_repair, "mark_membership_revision", lambda *_args: None)

    conn = _Conn()
    retained = []
    if case == "delisted_only":
        count, accepted = store_member_refresh(
            conn, incoming, lambda _rows: 99, l2_code=l2_arg,
            as_of_date=date(2026, 12, 25), retained_omissions=retained,
        )
        assert count == 0 and accepted == [] and conn.commits == 1
        assert len(retained) == 1 and retained[0]["ts_code"] == "002898.SZ"
        assert [f["source_id"] for f in appended_facts] == ["aistock:omitted_delisted_active_retained"]
    elif case == "ended_omitted":
        with pytest.raises(RuntimeError, match="returned no rows"):
            store_member_refresh(
                conn, incoming, lambda _rows: 99, l2_code=l2_arg,
                as_of_date=date(2026, 12, 25), retained_omissions=retained,
            )
        assert conn.commits == 0 and conn.rollbacks == 1 and retained == []
    else:
        with pytest.raises(ValueError, match="SW unexplained active member omission: 000001.SZ/801101.SI"):
            store_member_refresh(
                conn, incoming, lambda _rows: 99, l2_code=l2_arg,
                as_of_date=date(2026, 12, 25), retained_omissions=retained,
            )
        assert conn.commits == 0 and conn.rollbacks == 1 and retained == []


@pytest.mark.parametrize("symbol", ["920021.BJ", "BJ920021", "200002.SZ", "900901.SH"])
def test_excluded_legacy_members_do_not_block_supported_refresh_or_change_history(symbol):
    existing = [member(symbol), member()]
    before = deepcopy(existing)
    assert prepare_member_refresh(existing, [member()], "801783.SI") == [member()]
    assert existing == before


def test_excluded_incoming_members_are_not_new_source_facts():
    assert prepare_member_refresh([], [member("920021.BJ"), member()], "801783.SI") == [member()]


def test_excluded_rows_never_hide_a_real_supported_member_omission():
    with pytest.raises(ValueError, match="000001.SZ"):
        prepare_member_refresh([member("920021.BJ"), member()], [member("000002.SZ")], "801783.SI")


def test_explicit_ended_provider_row_allows_real_transition():
    old = member()
    ended = member(end="20261012", current="N")
    assert prepare_member_refresh([old], [ended], "801783.SI") == [ended]
    assert old["out_date"] is None


def test_daily_refresh_cannot_reopen_repaired_ended_history():
    old = member(end="20261012", current="N")
    with pytest.raises(ValueError, match="reopened"):
        prepare_member_refresh([old], [member()], "801783.SI")


@pytest.mark.parametrize(
    "bad",
    [
        {"l2_code": "801011.SI"},
        {"in_date": "20260230"},
        {"out_date": "20210729", "is_new": "N"},
        {"is_new": "N"},
        {"out_date": "20261012"},
        {"ts_code": None},
    ],
)
def test_invalid_provider_rows_fail_before_writing(bad):
    row = member()
    row.update(bad)
    with pytest.raises(ValueError):
        prepare_member_refresh([], [row], "801783.SI")


def test_duplicates_dedup_but_conflicting_payloads_fail():
    row = member()
    assert prepare_member_refresh([], [row, deepcopy(row)], "801783.SI") == [row]
    conflicting = dict(row, name="changed")
    with pytest.raises(ValueError, match="conflicting"):
        prepare_member_refresh([], [row, conflicting], "801783.SI")


def test_inclusive_end_requires_next_day_handoff():
    old = member(start="20180101", end="20210729", current="N")
    assert len(prepare_member_refresh([], [old, member()], "801783.SI")) == 2
    old["out_date"] = "20210730"
    with pytest.raises(ValueError, match="overlap"):
        prepare_member_refresh([], [old, member()], "801783.SI")


def observed_handoff():
    previous = member("688691.SH", start="20240322", end="20260924", current="N")
    previous.update(l1_code="801080.SI", l1_name="电子", l2_code="801081.SI", l2_name="半导体",
                    l3_code="850816.SI", l3_name="集成电路制造", name="灿芯股份")
    current = dict(previous, l3_code="850814.SI", l3_name="数字芯片设计", in_date="20260924",
                   out_date=None, is_new="Y")
    return previous, current

def test_confirmed_sw_handoff_keeps_original_source_and_is_retryable():
    from backend.services.data_integrity.provider import provider_scan, verify_scan
    from backend.services.tushare_dataset_specs import SW_INDEX_MEMBER

    ended, current = observed_handoff()
    before = [dict(ended, out_date=None, is_new="Y")]
    raw = [ended, current]
    unchanged = deepcopy(raw)
    with pytest.raises(ValueError, match="overlap"):
        prepare_member_refresh(before, raw, "801081.SI")

    resolved, facts = _resolve_observed_handoff(raw, "801081.SI")
    assert raw == unchanged
    assert resolved == [ended, dict(current, in_date="20260928")]
    assert len(facts) == 2
    assert facts[1]["payload"]["request"]["official_fact_sha256"] == facts[0]["fact_sha256"]
    assert set(facts[1]["payload"]["request"]["tushare_row_sha256"]) == {digest(ended), digest(current)}
    accepted = prepare_member_refresh(before, resolved, "801081.SI")
    assert prepare_member_refresh(accepted, resolved, "801081.SI") == accepted
    assert _resolve_observed_handoff(resolved, "801081.SI") == (resolved, [])
    assert verify_scan(SW_INDEX_MEMBER, provider_scan(SW_INDEX_MEMBER, resolved, parameters={}), accepted) == ([], [])
    with pytest.raises(ValueError, match="unexplained active"):
        prepare_member_refresh(accepted, raw, "801081.SI")


@pytest.mark.parametrize("extra", [None, {"name": "different"}, {"l3_code": "850817.SI"}])
def test_unwitnessed_sw_handoff_remains_subject_to_overlap_validation(extra):
    ended, current = observed_handoff()
    if extra is None:
        ended["name"] = "different"
    else:
        current.update(extra)
    raw = [ended, current]
    assert _resolve_observed_handoff(raw, "801081.SI") == (raw, [])
    with pytest.raises(ValueError, match="overlap"):
        prepare_member_refresh([], raw, "801081.SI")


@pytest.mark.parametrize("calendar_proven", [True, False])
def test_same_l2_handoff_invalidation_uses_actual_trading_calendar(calendar_proven):
    from unittest.mock import Mock

    ended, current = observed_handoff()
    prior = dict(ended, out_date=None, is_new="Y")
    other = dict(current, ts_code="600000.SH")
    resolved, _ = _resolve_observed_handoff([ended, current, other], "801081.SI")
    cursor = Mock()
    cursor.fetchone.return_value = (calendar_proven,)
    revision = _sector_revision_rows(cursor, [prior], resolved, "801081.SI")
    assert cursor.execute.call_args.args[1] == (
        "688691.SH", "801081.SI", date(2026, 9, 28), date(2026, 9, 24), date(2026, 9, 28),
    )
    assert revision == ([other] if calendar_proven else resolved)


def test_source_revision_creates_new_fact_and_never_changes_old_fact():
    row = member()
    before = source_fact("index_member_all", "SW2021", row, {"is_new": "Y"})
    after = source_fact("index_member_all", "SW2021", dict(row, out_date="20261012", is_new="N"), {"is_new": "N"})
    assert before["fact_sha256"] != after["fact_sha256"]
    assert before["payload"]["row"]["out_date"] is None
    assert len(before["source_sha256"]) == 64
    assert b'"observed_at"' not in canonical_bytes(before["payload"])


def test_canonical_dates_and_taxonomy_version_are_identity():
    a = source_fact("index_member_all", "SW2021", dict(in_date=date(2021, 7, 30)), {})
    b = source_fact("index_member_all", "SW2014", dict(in_date=date(2021, 7, 30)), {})
    assert a["fact_sha256"] != b["fact_sha256"]
    assert a["payload"]["row"]["in_date"] == "2021-07-30"
    with pytest.raises(ValueError):
        canonical_bytes({"value": float("nan")})


def recovery():
    catalog = [
        dict(
            taxonomy_version="SW2021",
            taxonomy_code=str(level),
            level=level,
            parent_code=str(level - 1) if level > 1 else None,
            name=str(level),
            published_index_code="801783.SI" if level == 2 else None,
        )
        for level in (1, 2, 3)
    ]
    interval = dict(
        canonical_symbol="000001.SZ",
        taxonomy_version="SW2021",
        effective_from="2021-07-30",
        effective_to="2026-08-31",
        published_l2_code="801783.SI",
        source_sha256="a" * 64,
        source_row_sha256="b" * 64,
        known_from=None,
        knowledge_time_quality="FIRST_PUBLICATION_UNVERIFIED",
    )
    for level in (1, 2, 3):
        interval.update({f"l{level}_code": str(level), f"l{level}_name": str(level)})
    return dict(
        schema_version="sw_industry_recovery_bundle_v1",
        known_from_inferred=False,
        source_facts=[dict(source_version="official", source_sha256="a" * 64, source_row_sha256="b" * 64)],
        taxonomy_catalog=catalog,
        effective_intervals=[interval],
        retained_source_gaps=[],
    )


def test_recovery_sql_is_append_only_and_source_bound():
    from scripts.import_sw_industry_history import import_sql

    bundle = recovery()
    sql, identity, summary, expected = import_sql(bundle)
    assert summary["interval_rows"] == 1 and len(identity) == 64
    assert all(expected.values())
    assert "ON CONFLICT (fact_sha256) DO NOTHING" in sql
    assert not any(word in sql for word in ("DELETE ", "UPDATE ", "TRUNCATE ", "market.sw_index_member"))


@pytest.mark.parametrize("fault", ["backcast", "overlap", "parent", "source", "known_from"])
def test_recovery_rejects_unproved_history(fault):
    from scripts.import_sw_industry_history import validate_bundle

    bundle = recovery()
    row = bundle["effective_intervals"][0]
    if fault == "backcast":
        row["effective_from"] = "2018-08-01"
    if fault == "overlap":
        bundle["effective_intervals"].append(deepcopy(row))
    if fault == "parent":
        bundle["taxonomy_catalog"][1]["parent_code"] = "wrong"
    if fault == "source":
        row["source_row_sha256"] = "c" * 64
    if fault == "known_from":
        row["known_from"] = "2021-07-30"
    with pytest.raises(ValueError):
        validate_bundle(bundle)
