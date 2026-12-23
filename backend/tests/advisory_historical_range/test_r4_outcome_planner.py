from __future__ import annotations

from datetime import date, timedelta
from types import SimpleNamespace

import pytest

from backend.services.advisory_historical_range.models import (
    HistoricalRangeArtifactKind,
    HistoricalRangeArtifactRefV1,
    HistoricalRangeEvaluationWindowType,
    HistoricalRangeOutcomeProjection,
    HistoricalRangeOutcomeRefreshRequestV1,
    HistoricalRangeOutcomeRevisionReason,
    HistoricalRangeOutcomeStatus,
    HistoricalRangeOutcomeSubjectType,
)
from backend.services.advisory_historical_range.outcome_planner import (
    HistoricalRangeOutcomePlanner,
    HistoricalRangeOutcomeSubjectSeedV1,
)


def _ref(kind: HistoricalRangeArtifactKind, char: str) -> HistoricalRangeArtifactRefV1:
    digest = char * 64
    namespace = {
        HistoricalRangeArtifactKind.REQUEST: "requests",
        HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT: "candidate-artifacts",
        HistoricalRangeArtifactKind.DAY_RECEIPT: "day-receipts",
        HistoricalRangeArtifactKind.RANGE_RECEIPT: "range-receipts",
        HistoricalRangeArtifactKind.OUTCOME: "outcomes",
    }[kind]
    return HistoricalRangeArtifactRefV1(
        artifact_kind=kind,
        relative_path=f"{namespace}/{digest}.json",
        producer_contract_version="test_v1",
        payload_schema_version="test_v1",
        semantic_content_hash=digest,
        payload_sha256=digest,
        file_sha256=digest,
    )


class _Seeds:
    def __init__(self, seeds: tuple[HistoricalRangeOutcomeSubjectSeedV1, ...]) -> None:
        self._seeds = seeds
        self.requested_limits: list[int] = []

    def list_subject_seeds(self, *, request, after_key, limit):
        del request
        self.requested_limits.append(limit)
        selected = self._seeds
        if after_key is not None:
            selected = tuple(
                item for item in selected if (item.range_run_id, item.subject_type.value, item.subject_id) >= after_key
            )
        return selected[:limit]


class _Calendar:
    def timeline(
        self,
        *,
        policy_bundle_hash: str,
        decision_trade_date: date,
        horizon_trade_days: int,
    ):
        assert policy_bundle_hash == "a" * 64
        return (
            decision_trade_date,
            decision_trade_date + timedelta(days=1),
            decision_trade_date + timedelta(days=2),
            decision_trade_date + timedelta(days=horizon_trade_days + 2),
        )

    def next_trading_day(self, *, policy_bundle_hash: str, current_trade_date: date):
        assert policy_bundle_hash == "a" * 64
        return current_trade_date + timedelta(days=1)


def _request() -> HistoricalRangeOutcomeRefreshRequestV1:
    return HistoricalRangeOutcomeRefreshRequestV1(
        batch_id="batch-1",
        range_run_ids=("run-1",),
        label_as_of_trade_date=date(2026, 7, 21),
        policy_bundle_ref=_ref(HistoricalRangeArtifactKind.REQUEST, "a"),
        policy_bundle_hash="a" * 64,
        requested_subject_types=tuple(HistoricalRangeOutcomeSubjectType),
        requested_projections=tuple(sorted(HistoricalRangeOutcomeProjection, key=lambda item: item.value)),
        horizons=(1, 5),
        producer_code_hash="b" * 64,
        outcome_contract_version="r4_v1",
        operation_idempotency_key="planner-1",
        expected_batch_row_version=1,
    )


def test_refresh_request_default_projection_order_is_validator_compatible() -> None:
    payload = _request().model_dump(
        mode="python",
        exclude={"request_hash", "requested_projections"},
    )
    request = HistoricalRangeOutcomeRefreshRequestV1.model_validate(payload)

    assert request.requested_projections == (
        HistoricalRangeOutcomeProjection.EXECUTABLE,
        HistoricalRangeOutcomeProjection.RECOMMENDATION,
    )


def _seed(
    subject_type: HistoricalRangeOutcomeSubjectType,
    subject_id: str,
    ref: HistoricalRangeArtifactRefV1,
    *,
    exit_trade_date: date | None = None,
    episode_closed: bool = False,
) -> HistoricalRangeOutcomeSubjectSeedV1:
    return HistoricalRangeOutcomeSubjectSeedV1(
        range_run_id="run-1",
        subject_type=subject_type,
        subject_id=subject_id,
        subject_ref=ref,
        decision_trade_date=date(2026, 7, 1),
        label_as_of_trade_date=date(2026, 7, 21),
        source_revision_refs=(ref,),
        intended_entry_trade_date=date(2026, 7, 2),
        earliest_sell_trade_date=date(2026, 7, 3),
        exit_trade_date=(
            exit_trade_date
            if exit_trade_date is not None
            else date(2026, 7, 10)
            if subject_type is HistoricalRangeOutcomeSubjectType.EPISODE
            else None
        ),
        episode_closed=episode_closed,
    )


def test_fresh_candidate_seed_plan_preserves_identity_and_dependent_boundary():
    candidate = _seed(HistoricalRangeOutcomeSubjectType.CANDIDATE, "candidate-1",
                      _ref(HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT, "c"))
    episode = _seed(HistoricalRangeOutcomeSubjectType.EPISODE, "episode-1",
                    _ref(HistoricalRangeArtifactKind.DAY_RECEIPT, "d"))

    class FreshSeeds(_Seeds):
        def list_initial_candidate_seeds(self, *, request, after_key, limit):
            return tuple(seed for seed in self.list_subject_seeds(request=request, after_key=after_key, limit=limit)
                         if seed.subject_type is HistoricalRangeOutcomeSubjectType.CANDIDATE)

    planner = HistoricalRangeOutcomePlanner(
        subject_provider=FreshSeeds((candidate, episode)), calendar=_Calendar(),
        producer_code_hash="b"*64, outcome_contract_version="r4_v1",
        aggregate_commit_boundaries=True, compact_work_items=True,
    )
    request = _request()
    native = planner.plan_slice(request=request, cursor=None, limit=100)
    initial = planner.plan_initial_candidate_slice(request=request, cursor=None, limit=100)
    assert not initial.exhausted and initial.next_cursor == native.next_cursor
    for spec, item in zip(initial.items, native.items, strict=True):
        assert spec.bind_source(item.source_revision_set_hash).model_dump(mode="json") == item.model_dump(mode="json")
    assert planner.plan_initial_candidate_slice(request=request, cursor=initial.next_cursor, limit=100) is None
    remainder = planner.plan_slice(request=request, cursor=initial.next_cursor, limit=100)
    assert all(item.subject_type is HistoricalRangeOutcomeSubjectType.EPISODE for item in remainder.items)


def test_closed_episode_recommendation_exit_respects_earliest_sell() -> None:
    day_ref = _ref(HistoricalRangeArtifactKind.DAY_RECEIPT, "d")
    planner = HistoricalRangeOutcomePlanner(
        subject_provider=_Seeds(
            (
                _seed(
                    HistoricalRangeOutcomeSubjectType.EPISODE,
                    "episode-short",
                    day_ref,
                    exit_trade_date=date(2026, 7, 2),
                    episode_closed=True,
                ),
            )
        ),
        calendar=_Calendar(),
        producer_code_hash="b" * 64,
        outcome_contract_version="r4_v1",
    )

    result = planner.plan_slice(request=_request(), cursor=None, limit=100)

    items = {item.projection: item for item in result.items}
    assert items[HistoricalRangeOutcomeProjection.EXECUTABLE].exit_trade_date == date(2026, 7, 3)
    assert items[HistoricalRangeOutcomeProjection.RECOMMENDATION].exit_trade_date == date(2026, 7, 3)
    assert all(
        item.decision_trade_date
        < item.intended_entry_trade_date
        < item.earliest_sell_trade_date
        <= item.exit_trade_date
        for item in items.values()
    )


def test_planner_expands_all_four_subjects_with_episode_zero_sentinel() -> None:
    candidate_ref = _ref(HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT, "c")
    day_ref = _ref(HistoricalRangeArtifactKind.DAY_RECEIPT, "d")
    range_ref = _ref(HistoricalRangeArtifactKind.RANGE_RECEIPT, "e")
    seeds = tuple(
        sorted(
            (
                _seed(HistoricalRangeOutcomeSubjectType.CANDIDATE, "candidate-1", candidate_ref),
                _seed(HistoricalRangeOutcomeSubjectType.EPISODE, "episode-1", day_ref),
                _seed(HistoricalRangeOutcomeSubjectType.LIST_VERSION, "list-1", day_ref),
                _seed(HistoricalRangeOutcomeSubjectType.RANGE, "run-1", range_ref),
            ),
            key=lambda item: (item.range_run_id, item.subject_type.value, item.subject_id),
        )
    )
    planner = HistoricalRangeOutcomePlanner(
        subject_provider=_Seeds(seeds),
        calendar=_Calendar(),
        producer_code_hash="b" * 64,
        outcome_contract_version="r4_v1",
    )

    result = planner.plan_slice(request=_request(), cursor=None, limit=100)

    episode_items = [item for item in result.items if item.subject_type is HistoricalRangeOutcomeSubjectType.EPISODE]
    fixed_items = [item for item in result.items if item.subject_type is not HistoricalRangeOutcomeSubjectType.EPISODE]
    assert len(episode_items) == 2
    assert all(
        item.evaluation_window_type is HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE
        and item.horizon_trade_days == 0
        for item in episode_items
    )
    assert len(fixed_items) == 12
    assert all(
        item.evaluation_window_type is HistoricalRangeEvaluationWindowType.FIXED_HORIZON
        and item.horizon_trade_days in {1, 5}
        for item in fixed_items
    )


def test_planner_cursor_preserves_remaining_projection_horizon_items() -> None:
    candidate_ref = _ref(HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT, "c")
    planner = HistoricalRangeOutcomePlanner(
        subject_provider=_Seeds(
            (
                _seed(
                    HistoricalRangeOutcomeSubjectType.CANDIDATE,
                    "candidate-1",
                    candidate_ref,
                ),
            )
        ),
        calendar=_Calendar(),
        producer_code_hash="b" * 64,
        outcome_contract_version="r4_v1",
    )

    first = planner.plan_slice(request=_request(), cursor=None, limit=2)
    second = planner.plan_slice(request=_request(), cursor=first.next_cursor, limit=10)

    first_keys = {item.outcome_logical_id for item in first.items}
    second_keys = {item.outcome_logical_id for item in second.items}
    assert first_keys.isdisjoint(second_keys)
    assert len(first.items) + len(second.items) == 4


def test_planner_exhausts_after_cursor_consumes_last_subject() -> None:
    candidate_ref = _ref(HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT, "c")
    planner = HistoricalRangeOutcomePlanner(
        subject_provider=_Seeds(
            (
                _seed(
                    HistoricalRangeOutcomeSubjectType.CANDIDATE,
                    "candidate-1",
                    candidate_ref,
                ),
            )
        ),
        calendar=_Calendar(),
        producer_code_hash="b" * 64,
        outcome_contract_version="r4_v1",
    )

    first = planner.plan_slice(request=_request(), cursor=None, limit=4)
    assert first.exhausted
    assert first.next_cursor is None


def test_planner_cursor_advances_across_subject_boundary_without_duplicates() -> None:
    first_ref = _ref(HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT, "c")
    second_ref = _ref(HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT, "d")
    planner = HistoricalRangeOutcomePlanner(
        subject_provider=_Seeds(
            (
                _seed(HistoricalRangeOutcomeSubjectType.CANDIDATE, "candidate-1", first_ref),
                _seed(HistoricalRangeOutcomeSubjectType.CANDIDATE, "candidate-2", second_ref),
            )
        ),
        calendar=_Calendar(),
        producer_code_hash="b" * 64,
        outcome_contract_version="r4_v1",
    )

    first = planner.plan_slice(request=_request(), cursor=None, limit=3)
    second = planner.plan_slice(request=_request(), cursor=first.next_cursor, limit=3)
    third = planner.plan_slice(request=_request(), cursor=second.next_cursor, limit=3)

    items = (*first.items, *second.items, *third.items)
    assert len(items) == 8
    assert len({item.outcome_logical_id for item in items}) == 8
    assert third.exhausted


def test_planner_bounds_subject_prefetch_before_multi_item_expansion() -> None:
    candidate_ref = _ref(HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT, "c")
    provider = _Seeds(
        tuple(
            _seed(
                HistoricalRangeOutcomeSubjectType.CANDIDATE,
                f"candidate-{index:03d}",
                candidate_ref,
            )
            for index in range(100)
        )
    )
    planner = HistoricalRangeOutcomePlanner(
        subject_provider=provider,
        calendar=_Calendar(),
        producer_code_hash="b" * 64,
        outcome_contract_version="r4_v1",
    )

    result = planner.plan_slice(request=_request(), cursor=None, limit=500)

    assert provider.requested_limits == [51]
    assert len(result.items) == 204
    assert not result.exhausted


def test_planner_filters_an_exact_outcome_logical_id_subset() -> None:
    candidate_ref = _ref(HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT, "c")
    planner = HistoricalRangeOutcomePlanner(
        subject_provider=_Seeds(
            (
                _seed(
                    HistoricalRangeOutcomeSubjectType.CANDIDATE,
                    "candidate-1",
                    candidate_ref,
                ),
            )
        ),
        calendar=_Calendar(),
        producer_code_hash="b" * 64,
        outcome_contract_version="r4_v1",
    )
    complete = planner.plan_slice(request=_request(), cursor=None, limit=100)
    selected_id = str(complete.items[2].outcome_logical_id)
    payload = _request().model_dump(mode="python", exclude={"request_hash"})
    payload["requested_outcome_logical_ids"] = (selected_id,)
    targeted = planner.plan_slice(
        request=HistoricalRangeOutcomeRefreshRequestV1.model_validate(payload),
        cursor=None,
        limit=100,
    )

    assert tuple(str(item.outcome_logical_id) for item in targeted.items) == (
        selected_id,
    )


def test_refresh_request_rejects_unsorted_outcome_logical_ids() -> None:
    payload = _request().model_dump(mode="python", exclude={"request_hash"})
    payload["requested_outcome_logical_ids"] = ("logical-b", "logical-a")

    with pytest.raises(ValueError, match="requested_outcome_logical_ids"):
        HistoricalRangeOutcomeRefreshRequestV1.model_validate(payload)


def test_planner_scans_bounded_seed_pages_for_a_late_exact_logical_id() -> None:
    candidate_ref = _ref(HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT, "c")
    seeds = tuple(
        _seed(
            HistoricalRangeOutcomeSubjectType.CANDIDATE,
            f"candidate-{index:03d}",
            candidate_ref,
        )
        for index in range(100)
    )
    provider = _Seeds(seeds)
    planner = HistoricalRangeOutcomePlanner(
        subject_provider=provider,
        calendar=_Calendar(),
        producer_code_hash="b" * 64,
        outcome_contract_version="r4_v1",
    )
    late_planner = HistoricalRangeOutcomePlanner(
        subject_provider=_Seeds((seeds[-1],)),
        calendar=_Calendar(),
        producer_code_hash="b" * 64,
        outcome_contract_version="r4_v1",
    )
    selected_id = str(
        late_planner.plan_slice(request=_request(), cursor=None, limit=10)
        .items[0]
        .outcome_logical_id
    )
    payload = _request().model_dump(mode="python", exclude={"request_hash"})
    payload["requested_outcome_logical_ids"] = (selected_id,)

    targeted = planner.plan_slice(
        request=HistoricalRangeOutcomeRefreshRequestV1.model_validate(payload),
        cursor=None,
        limit=50,
    )

    assert tuple(str(item.outcome_logical_id) for item in targeted.items) == (
        selected_id,
    )
    assert targeted.exhausted
    assert provider.requested_limits == [51, 51]


def test_planner_does_not_reapply_an_already_completed_calculation_correction() -> None:
    candidate_ref = _ref(HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT, "c")
    seed = _seed(
        HistoricalRangeOutcomeSubjectType.CANDIDATE,
        "candidate-1",
        candidate_ref,
    )
    baseline = HistoricalRangeOutcomePlanner(
        subject_provider=_Seeds((seed,)),
        calendar=_Calendar(),
        producer_code_hash="b" * 64,
        outcome_contract_version="r4_v1",
    ).plan_slice(request=_request(), cursor=None, limit=100)
    source_hash = baseline.items[0].source_revision_set_hash
    predecessor = SimpleNamespace(
        producer_code_hash="b" * 64,
        outcome_contract_version="r4_v1",
        source_revision_set_hash=source_hash,
    )
    payload = _request().model_dump(mode="python", exclude={"request_hash"})
    payload.update(
        correction_reason=HistoricalRangeOutcomeRevisionReason.CALCULATION_CORRECTION,
        correction_evidence_ref=_ref(HistoricalRangeArtifactKind.REQUEST, "f"),
        operation_idempotency_key="planner-correction-retry",
    )
    planner = HistoricalRangeOutcomePlanner(
        subject_provider=_Seeds((seed,)),
        calendar=_Calendar(),
        producer_code_hash="b" * 64,
        outcome_contract_version="r4_v1",
        latest_outcome=lambda _logical_id: predecessor,
    )

    result = planner.plan_slice(
        request=HistoricalRangeOutcomeRefreshRequestV1.model_validate(payload),
        cursor=None,
        limit=100,
    )

    assert result.items == ()
    assert result.exhausted


@pytest.mark.parametrize("pending_tail", [0, 30])
@pytest.mark.parametrize("correction", [None, "SOURCE_CORRECTION", "CALCULATION_CORRECTION"])
def test_reused_seed_pages_advance_without_omitting_later_work(pending_tail, correction):
    seeds = tuple(
        _seed(HistoricalRangeOutcomeSubjectType.CANDIDATE, f"candidate-{i:03d}",
              _ref(HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT, "c"))
        for i in range(100)
    )
    payload = _request().model_dump(mode="python", exclude={"request_hash"})
    if correction is not None:
        payload.update(correction_reason=correction,
                       correction_evidence_ref=_ref(HistoricalRangeArtifactKind.REQUEST, "f"))
    request = HistoricalRangeOutcomeRefreshRequestV1.model_validate(payload)
    provider = _Seeds(seeds)
    baseline = HistoricalRangeOutcomePlanner(
        subject_provider=provider, calendar=_Calendar(), producer_code_hash="b" * 64,
        outcome_contract_version="r4_v1",
    )
    cursor, original = None, []
    for _ in range(20):
        page = baseline.plan_slice(request=_request(), cursor=cursor, limit=50)
        original.extend(page.items)
        if page.exhausted:
            break
        cursor = page.next_cursor
    assert len(original) == 400
    reused_subjects = {seed.subject_id for seed in seeds[:100 - pending_tail]}
    predecessors = {
        item.outcome_logical_id: SimpleNamespace(
            source_revision_set_hash=item.source_revision_set_hash,
            producer_code_hash=item.producer_code_hash,
            outcome_contract_version=item.outcome_contract_version,
            maturity_status=HistoricalRangeOutcomeStatus.COMPLETE,
        )
        for item in original if item.subject_id in reused_subjects
    }
    cursor, actual = None, []
    for index in range(20):
        # A fresh planner at every checkpoint must resume without hidden state.
        planner = HistoricalRangeOutcomePlanner(
            subject_provider=provider, calendar=_Calendar(), producer_code_hash="b" * 64,
            outcome_contract_version="r4_v1", latest_outcome=predecessors.get,
        )
        page = planner.plan_slice(request=request, cursor=cursor, limit=50)
        if index == 0:
            assert page.items == () and not page.exhausted
        actual.extend(page.items)
        if page.exhausted:
            break
        assert page.next_cursor is not None
        assert cursor is None or tuple(page.next_cursor["key"]) > tuple(cursor["key"])
        cursor = page.next_cursor
    else:
        pytest.fail("reused seed pages did not terminate")
    assert actual == [item for item in original if item.subject_id not in reused_subjects]
    assert all(limit <= 51 for limit in provider.requested_limits)


def test_targeted_cursor_retains_remaining_work_in_the_same_subject():
    seed = _seed(HistoricalRangeOutcomeSubjectType.CANDIDATE, "candidate-1",
                 _ref(HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT, "c"))
    planner = HistoricalRangeOutcomePlanner(
        subject_provider=_Seeds((seed,)), calendar=_Calendar(), producer_code_hash="b" * 64,
        outcome_contract_version="r4_v1",
    )
    expected = planner.plan_slice(request=_request(), cursor=None, limit=50).items
    payload = _request().model_dump(mode="python", exclude={"request_hash"})
    payload["requested_outcome_logical_ids"] = tuple(sorted(str(item.outcome_logical_id) for item in expected))
    request = HistoricalRangeOutcomeRefreshRequestV1.model_validate(payload)
    cursor, actual = None, []
    for _ in range(5):
        page = planner.plan_slice(request=request, cursor=cursor, limit=1)
        actual.extend(page.items)
        if page.exhausted:
            break
        cursor = page.next_cursor
    assert tuple(actual) == expected


def test_v1_incomplete_list_is_automatically_revised_with_exact_predecessor():
    seed = _seed(HistoricalRangeOutcomeSubjectType.LIST_VERSION, "old-incomplete-list",
                 _ref(HistoricalRangeArtifactKind.DAY_RECEIPT, "c"))
    ref = _ref(HistoricalRangeArtifactKind.OUTCOME, "d")
    evidence = _ref(HistoricalRangeArtifactKind.REQUEST, "e")
    old = SimpleNamespace(outcome_contract_version="advisory_phase1r_r4_outcome_v1",
                          producer_code_hash="b"*64, label_as_of_trade_date=date(2026, 7, 21),
                          outcome_artifact_ref=ref, maturity_status=HistoricalRangeOutcomeStatus.CENSORED,
                          source_revision_set_hash="1"*64)
    fields = _request().model_dump(mode="python", exclude={"request_hash"})
    fields.update(producer_code_hash="f"*64, outcome_contract_version="advisory_phase1r_r4_outcome_v2",
                  calculation_upgrade_evidence_ref=evidence)
    request = HistoricalRangeOutcomeRefreshRequestV1.model_validate(fields)
    planner = HistoricalRangeOutcomePlanner(subject_provider=_Seeds((seed,)), calendar=_Calendar(),
        producer_code_hash="f"*64, outcome_contract_version=request.outcome_contract_version,
        latest_outcome=lambda _: old)
    items = planner.plan_slice(request=request, cursor=None, limit=100).items
    assert len(items) == 4
    assert all(item.revision_reason is HistoricalRangeOutcomeRevisionReason.CALCULATION_CORRECTION
               and item.predecessor_outcome_ref == ref and item.revision_evidence_ref == evidence for item in items)
    old.label_as_of_trade_date = date(2026, 7, 22)
    with pytest.raises(ValueError, match="label-as-of backward"):
        planner.plan_slice(request=request, cursor=None, limit=100)
