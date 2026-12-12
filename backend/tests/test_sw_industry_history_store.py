"""Historical SW facts must survive provider truncation and source revisions."""

from copy import deepcopy
from datetime import date

import pytest

from backend.services.sw_industry_history_store import (
    _resolve_observed_handoff,
    _sector_revision_rows,
    canonical_bytes,
    digest,
    prepare_member_refresh,
    source_fact,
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
