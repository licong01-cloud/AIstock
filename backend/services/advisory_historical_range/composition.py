"""Explicit composition roots for Phase 1R historical candidate production."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import contextmanager
from datetime import date
import hashlib
import os
from pathlib import Path
from threading import BoundedSemaphore, Lock
from typing import Any

import psycopg2
import psycopg2.extras
from psycopg2.pool import ThreadedConnectionPool
from pydantic import ValidationError
from backend.services.trading_core.errors import PackageAssetInvalidError, StrategyPackageValidationError, UnsupportedFeatureError

from backend.services.strategy_package.advisory_input_projection import (
    AdvisoryInputProjectionError,
    project_historical_range_inputs,
)
from backend.services.strategy_package.historical_selection_providers import (
    build_historical_range_read_only_providers,
    historical_read_only_connection_factory,
)
from backend.services.strategy_package.manifest import compute_manifest_sha256
from backend.services.strategy_package.package_asset_store import LocalPackageAssetStore
from backend.services.strategy_package.repository import StrategyPackageRepository
from backend.services.strategy_package.selection_computation import StrategyPackageSelectionComputation
from backend.services.strategy_package.selection_signal_preparation import (
    build_historical_strategy_package_signal_preparation,
)

from .artifact_store import HistoricalRangeArtifactStore
from .outcome_file_source import (
    FileHistoricalRangeOutcomeSourceProvider, OutcomeFileVerificationSession, freeze_outcome_file_binding,
)
from .outcome_file_inputs import (
    FileHistoricalRangeCandidateProjectionLoader,
    FileHistoricalRangeOutcomeSubjectInputProvider,
    FileHistoricalRangeSummaryContextProvider,
    FrozenHistoricalRangeOutcomeInputs,
    HistoricalRangeOutcomeReadCache,
)
from .candidate_producer import HistoricalRangeCandidateProducer
from .batch_inference_provider import AdvisoryBatchInferenceProvider
from .catalog_postgres import PostgresHistoricalRangeSourceRevisionVerifier
from .catalog_postgres import PostgresHistoricalRangeCatalogExecutor
from .calendar_resolver import HistoricalRangeCalendarResolver
from .code_release import HistoricalRangeCodeReleaseResolver
from .decision_mark_provider import (
    HistoricalRangeDecisionMarkProvider,
    PostgresHistoricalRangeDecisionMarkReader,
)
from .executor import (
    DEFAULT_CANDIDATE_PREFETCH_PER_PROGRAM,
    HistoricalRangeBatchExecutionService,
    HistoricalRangeDayExecutor,
)
from .repository import (
    PostgresHistoricalRangePreclaimFailureRepository,
    PostgresHistoricalRangeRepository,
)
from .outcome_evaluator import (
    FrozenHistoricalRangeOutcomeInputFactory,
    HistoricalRangeAggregateOutcomeEvaluator,
    HistoricalRangeOutcomePolicyProvider,
    HistoricalRangeOutcomeSubjectInputProvider,
    PostgresHistoricalRangeOutcomeSubjectInputProvider,
    PostgresHistoricalRangeOutcomeEvaluator,
    PostgresHistoricalRangeOutcomeInputIdentityResolver,
)
from .outcome_planner import (
    HistoricalRangeOutcomePlanner,
)
from .outcome_service import (
    HistoricalRangeOutcomeApplicationService,
    HistoricalRangeSummaryCoordinator,
)
from .outcome_source import PostgresHistoricalRangeOutcomeSourceProvider
from .outcome_perf import (
    BatchedDatabaseOutcomeSourceProvider,
    BatchedDatabaseSummaryContextProvider,
    BatchedOutcomeSeedProvider,
    BatchedAggregateOutcomeProvider,
    OutcomePerformanceReadCache,
    StreamingSummaryOutcomeSetLoader,
)
from .outcome_policy_provider import (
    ArtifactHistoricalRangeOutcomePolicyProvider,
)
from .models import HistoricalRangeArtifactRefV1
from .retrospective_projection import (
    PostgresHistoricalRangeCandidateProjectionLoader,
)
from .dataset_bridge import (
    HistoricalRangeDatasetBridgeApplicationService,
    HistoricalRangeDatasetBridgeService,
    PostgresHistoricalRangeBridgeInputLoader,
)
from .dataset_bridge_postgres import PostgresHistoricalRangeBridgeAdapters
from backend.services.advisory_phase1.calculation_evidence import (
    LocalCalculationEvidenceStore,
)
from backend.services.advisory_phase1.dataset_store import LocalContentAddressedStore
from .models import HistoricalRangeSummaryPolicyV1
from .summary_service import (
    Phase1WinnerDefinitionV1,
    HistoricalRangeRecallDenominatorProvider,
    HistoricalRangeSummaryCoordinatorService,
    PostgresHistoricalRangeRecallDenominatorProvider,
    PostgresHistoricalRangeSummaryContextProvider,
)
from .outcome_policy_catalog import (
    R4_DEFAULT_HORIZONS,
    R4_LONG_TREND_HORIZONS,
    load_historical_range_outcome_policy_catalog,
)
from .query_repository import PostgresHistoricalRangeQueryRepository
from .service import (
    HistoricalRangeApplicationService,
    HistoricalRangeRuntime,
    HistoricalRangeServiceError,
    RuntimeFactory,
)
from .planning_service import HistoricalRangePlanningService
from .request_resolver import (
    HistoricalRangeAdmittedPackageResolver,
    HistoricalRangeProgramResolver,
)
from .inference_window import FrozenSequenceLengthReader
from .requirement_planner import HistoricalRangeSourceRequirementPlanner
from .runtime_factories import (
    HistoricalRangeR5BridgeRequestFactory,
    HistoricalRangeR5DerivedIdentities,
    HistoricalRangeR5OutcomeRequestFactory,
    HistoricalRangeR5PolicyRegistry,
    historical_range_store_identity,
    R5_OUTCOME_CONTRACT_VERSION,
    R5_PARTITION_POLICY_ID,
    R5_QUERY_REGISTRY_VERSION,
)
from backend.services.advisory_program import AdvisoryProgramPGRepository
from backend.services.strategy_package.models import PackageStatus, StrategyPackageManifest


def build_historical_range_candidate_producer(
    *,
    conn_factory: Callable[[], Any],
    candidate_artifact_root: Path,
    task_runtime_root: Path,
    package_asset_root: Path,
    repository_root: Path,
    hmm_snapshot_provider: Any | None,
    enable_candidate_processes: bool = True,
) -> HistoricalRangeCandidateProducer:
    """Build the isolated historical path without current Selection/Paper repositories."""

    if conn_factory is None:
        raise ValueError("historical candidate composition requires conn_factory")
    package_repository = StrategyPackageRepository(
        conn_factory=historical_read_only_connection_factory(conn_factory)
    )
    batch_provider = AdvisoryBatchInferenceProvider(
        repo_root=repository_root, safe_artifact_roots=(task_runtime_root, package_asset_root),
        temporary_root=Path("X:/AIstock_temp/advisory_inference_bridge"),
    )
    from backend.services.advisory_account_decision.service import AdvisoryAccountDecisionService
    from backend.services.advisory_account_decision.repository import AdvisoryAccountSnapshotRepository
    def account_worker():
        from backend.services.strategy_package.account_decision_worker import AccountDecisionWorker
        return AccountDecisionWorker(repo_root=repository_root,asset_store=LocalPackageAssetStore(root=package_asset_root),
            temporary_root=Path("X:/AIstock_temp/ADVISORY/account-decision"))
    account_decisions = AdvisoryAccountDecisionService(package_repository=package_repository,
        snapshots=AdvisoryAccountSnapshotRepository(conn_factory=historical_read_only_connection_factory(conn_factory)),
        worker_factory=account_worker)
    signal_preparation = build_historical_strategy_package_signal_preparation(
        package_reader=package_repository,
        package_asset_store=LocalPackageAssetStore(root=package_asset_root),
        runtime_root=task_runtime_root,
        repository_root=repository_root,
        hmm_snapshot_provider=hmm_snapshot_provider,
        wsl_inference_provider=batch_provider,
    )
    block_process_runner = None
    if enable_candidate_processes:
        from .candidate_block_worker import CandidateBlockProcessRunner

        block_process_runner = CandidateBlockProcessRunner(
            conn_factory=conn_factory, artifact_root=candidate_artifact_root, runtime_root=task_runtime_root,
            package_root=package_asset_root, repository_root=repository_root,
            bridge_root=batch_provider.temporary_root, source_cache_root=task_runtime_root / "catalog-source-cache",
        )
    return HistoricalRangeCandidateProducer(
        signal_preparation=signal_preparation,
        computation=StrategyPackageSelectionComputation(),
        providers=build_historical_range_read_only_providers(conn_factory=conn_factory),
        source_verifier=PostgresHistoricalRangeSourceRevisionVerifier(
            conn_factory=conn_factory, source_cache_root=task_runtime_root / "catalog-source-cache",
        ),
        artifact_store=HistoricalRangeArtifactStore(root=candidate_artifact_root),
        batch_inference_provider=batch_provider,
        account_decision_service=account_decisions,
        block_process_runner=block_process_runner,
    )


def build_historical_range_decision_mark_provider(
    *,
    conn_factory: Callable[[], Any],
    artifact_root: Path,
    source_cache_root: Path | None = None,
) -> HistoricalRangeDecisionMarkProvider:
    """Build the explicit DB-historical mark path with no inferred root."""

    if conn_factory is None:
        raise ValueError("historical decision-mark composition requires conn_factory")
    if artifact_root is None:
        raise ValueError("historical decision-mark composition requires artifact_root")
    return HistoricalRangeDecisionMarkProvider(
        reader=PostgresHistoricalRangeDecisionMarkReader(conn_factory=conn_factory),
        source_verifier=PostgresHistoricalRangeSourceRevisionVerifier(
            conn_factory=conn_factory, source_cache_root=source_cache_root,
        ),
        artifact_store=HistoricalRangeArtifactStore(root=artifact_root),
    )


def build_historical_range_batch_execution_service(
    *,
    conn_factory: Callable[[], Any],
    artifact_root: Path,
    task_runtime_root: Path,
    package_asset_root: Path,
    repository_root: Path,
    hmm_snapshot_provider: Any | None,
) -> HistoricalRangeBatchExecutionService:
    """Build the formal isolated R3 executor from explicit dependencies only."""

    if conn_factory is None:
        raise ValueError("historical execution composition requires conn_factory")
    required_paths = {
        "artifact_root": artifact_root,
        "task_runtime_root": task_runtime_root,
        "package_asset_root": package_asset_root,
        "repository_root": repository_root,
    }
    missing = sorted(name for name, value in required_paths.items() if value is None)
    if missing:
        raise ValueError(f"historical execution composition requires explicit paths: {missing}")
    artifact_store = HistoricalRangeArtifactStore(root=artifact_root)
    repository = PostgresHistoricalRangeRepository(
        conn_factory=conn_factory,
        artifact_store=artifact_store,
    )
    candidate_producer = build_historical_range_candidate_producer(
        conn_factory=conn_factory,
        candidate_artifact_root=artifact_root,
        task_runtime_root=task_runtime_root,
        package_asset_root=package_asset_root,
        repository_root=repository_root,
        hmm_snapshot_provider=hmm_snapshot_provider,
    )
    decision_mark_provider = build_historical_range_decision_mark_provider(
        conn_factory=conn_factory, artifact_root=artifact_root,
        source_cache_root=task_runtime_root / "catalog-source-cache",
    )
    return HistoricalRangeBatchExecutionService(
        day_executor=HistoricalRangeDayExecutor(
            repository=repository,
            artifact_store=artifact_store,
            candidate_producer=candidate_producer,
            decision_mark_provider=decision_mark_provider,
        )
    )


class PolicyBackedHistoricalRangeOutcomeCalendar:
    """Resolve T/E/S/X only from the explicitly frozen range policy."""

    def __init__(self, policy_provider: HistoricalRangeOutcomePolicyProvider) -> None:
        self._policy_provider = policy_provider
        self._timelines = {}

    def timeline(
        self,
        *,
        policy_bundle_hash: str,
        decision_trade_date: date,
        horizon_trade_days: int,
    ) -> tuple[date, date, date, date]:
        key = (policy_bundle_hash, decision_trade_date, horizon_trade_days)
        if key not in self._timelines:
            policy = self._policy_provider.load(policy_bundle_hash)
            if len(self._timelines) >= 4096:
                self._timelines.clear()
            self._timelines[key] = policy.calendar.timeline(
                decision_date=decision_trade_date, horizon_trading_days=horizon_trade_days,
            )
        return self._timelines[key]

    def next_trading_day(
        self, *, policy_bundle_hash: str, current_trade_date: date
    ) -> date:
        policy = self._policy_provider.load(policy_bundle_hash)
        return policy.calendar.next_trading_day(current_trade_date)


def build_artifact_historical_range_outcome_policy_provider(
    *,
    artifact_root: Path,
    component_root: Path,
    policy_bundle_refs: dict[str, HistoricalRangeArtifactRefV1],
) -> ArtifactHistoricalRangeOutcomePolicyProvider:
    """Build the exact artifact/component policy catalog without current lookup."""

    if artifact_root is None or component_root is None or not policy_bundle_refs:
        raise ValueError("range policy composition requires explicit roots and refs")
    return ArtifactHistoricalRangeOutcomePolicyProvider(
        artifact_store=HistoricalRangeArtifactStore(root=artifact_root),
        component_root=component_root,
        policy_bundle_refs=policy_bundle_refs,
    )


def build_historical_range_outcome_application_service(
    *,
    conn_factory: Callable[[], Any],
    artifact_root: Path,
    policy_provider: HistoricalRangeOutcomePolicyProvider,
    producer_code_hash: str,
    outcome_contract_version: str,
    subject_input_provider: HistoricalRangeOutcomeSubjectInputProvider | None = None,
    summary_coordinator: HistoricalRangeSummaryCoordinator | None = None,
    file_source_provider: FileHistoricalRangeOutcomeSourceProvider | PostgresHistoricalRangeOutcomeSourceProvider | None = None,
    artifact_read_cache: HistoricalRangeOutcomeReadCache | None = None,
) -> HistoricalRangeOutcomeApplicationService:
    """Compose the real R4 read/write boundary from explicit dependencies.

    Package validation, current Selection lookup, and runtime inference are
    intentionally absent from this composition root.
    """

    if conn_factory is None or artifact_root is None:
        raise ValueError("R4 outcome composition requires explicit DB and artifact dependencies")
    if policy_provider is None:
        raise ValueError("R4 outcome composition requires a frozen policy provider")
    artifact_store = artifact_read_cache or OutcomePerformanceReadCache(root=artifact_root)
    repository = PostgresHistoricalRangeRepository(
        conn_factory=conn_factory,
        artifact_store=artifact_store,
    )
    source_provider = file_source_provider or PostgresHistoricalRangeOutcomeSourceProvider(
        conn_factory=historical_read_only_connection_factory(conn_factory)
    )
    subject_provider = subject_input_provider or PostgresHistoricalRangeOutcomeSubjectInputProvider(
        conn_factory=historical_read_only_connection_factory(conn_factory),
        source_provider=source_provider,
        policy_provider=policy_provider,
        candidate_projection_loader=PostgresHistoricalRangeCandidateProjectionLoader(
            conn_factory=historical_read_only_connection_factory(conn_factory),
            artifact_store=artifact_store,
            policy_provider=policy_provider,
        ),
    )
    input_factory = FrozenHistoricalRangeOutcomeInputFactory(
        subject_provider=subject_provider,
        policy_provider=policy_provider,
    )
    aggregate_provider = BatchedAggregateOutcomeProvider(repository)
    evaluator = PostgresHistoricalRangeOutcomeEvaluator(
        source_provider=source_provider,
        input_factory=input_factory,
        compact_results=True,
        aggregate_evaluator=HistoricalRangeAggregateOutcomeEvaluator(
            provider=aggregate_provider,
            artifact_store=artifact_store,
            policy_provider=policy_provider,
        ),
    )
    seed_provider = BatchedOutcomeSeedProvider(repository, frozen_inputs=getattr(subject_provider, "_inputs", None))
    planner = HistoricalRangeOutcomePlanner(
        subject_provider=seed_provider,
        calendar=PolicyBackedHistoricalRangeOutcomeCalendar(policy_provider),
        producer_code_hash=producer_code_hash,
        outcome_contract_version=outcome_contract_version,
        input_identity_resolver=PostgresHistoricalRangeOutcomeInputIdentityResolver(
            source_provider=source_provider,
            aggregate_provider=aggregate_provider,
            compact_sources=True,
            benchmark_provider=getattr(subject_provider, "benchmark_provider", None),
        ),
        latest_outcome=seed_provider.latest_outcome,
        aggregate_commit_boundaries=True,
        compact_work_items=True,
    )
    return HistoricalRangeOutcomeApplicationService(
        repository=repository,
        artifact_store=artifact_store,
        planner=planner,
        evaluator=evaluator,
        summary_coordinator=summary_coordinator,
        bundle_writes=True,
    )


def build_historical_range_summary_coordinator(
    *,
    conn_factory: Callable[[], Any],
    artifact_root: Path,
    policy: HistoricalRangeSummaryPolicyV1,
    label_as_of_trade_date: date,
    producer_code_hash: str,
    denominator_provider: HistoricalRangeRecallDenominatorProvider | None = None,
    repository_root: Path | None = None,
    calculation_evidence_root: Path | None = None,
    calculation_evidence_store_identity: dict[str, Any] | None = None,
    dataset_store_root: Path | None = None,
    dataset_store_identity: dict[str, Any] | None = None,
    winner_definitions: tuple[Phase1WinnerDefinitionV1, ...] = (),
    context_provider: Any | None = None,
    artifact_read_cache: HistoricalRangeOutcomeReadCache | None = None,
) -> HistoricalRangeSummaryCoordinatorService:
    """Compose exact-outcome summary refresh with decision-T-only context reads."""

    artifact_store = artifact_read_cache or OutcomePerformanceReadCache(root=artifact_root)
    repository = PostgresHistoricalRangeRepository(
        conn_factory=conn_factory,
        artifact_store=artifact_store,
    )
    read_only_factory = historical_read_only_connection_factory(conn_factory)
    source_provider = PostgresHistoricalRangeOutcomeSourceProvider(
        conn_factory=read_only_factory
    )
    context_provider = context_provider or PostgresHistoricalRangeSummaryContextProvider(
        conn_factory=read_only_factory,
        artifact_store=artifact_store,
        source_provider=source_provider,
    )
    recall_dependencies = (
        repository_root,
        calculation_evidence_root,
        calculation_evidence_store_identity,
        dataset_store_root,
        dataset_store_identity,
        winner_definitions or None,
    )
    if denominator_provider is None and any(item is not None for item in recall_dependencies):
        if any(item is None for item in recall_dependencies):
            raise ValueError(
                "Recall composition requires repository, dataset/evidence stores, and winner definitions together"
            )
        evidence_store = LocalCalculationEvidenceStore(
            root=calculation_evidence_root,
            repository_root=repository_root,
            store_identity=calculation_evidence_store_identity,
        )
        dataset_store = LocalContentAddressedStore(
            root=dataset_store_root,
            repository_root=repository_root,
            store_identity=dataset_store_identity,
        )
        denominator_provider = PostgresHistoricalRangeRecallDenominatorProvider(
            conn_factory=read_only_factory,
            dataset_store=dataset_store,
            calculation_evidence_reader=evidence_store,
            winner_definitions=winner_definitions,
        )
    return HistoricalRangeSummaryCoordinatorService(
        repository=repository,
        artifact_store=artifact_store,
        outcome_set_loader=StreamingSummaryOutcomeSetLoader(
            compact_rows=True,
            repository=repository,
            artifact_store=artifact_store,
            context_provider=context_provider,
            denominator_provider=denominator_provider,
        ),
        policy=policy,
        label_as_of_trade_date=label_as_of_trade_date,
        producer_code_hash=producer_code_hash,
        compact_outcomes=True,
    )


def build_historical_range_dataset_bridge_service(
    *,
    conn_factory: Callable[[], Any],
    artifact_root: Path,
    repository_root: Path,
    calculation_evidence_root: Path,
    calculation_evidence_store_identity: dict[str, Any],
    dataset_store_root: Path,
    dataset_store_identity: dict[str, Any],
    policy_provider: HistoricalRangeOutcomePolicyProvider,
    producer_code_hash: str,
    code_commit: str,
    query_registry_version: str,
    builder_hash: str,
    writer_hash: str,
    partition_policy_id: str,
) -> HistoricalRangeDatasetBridgeApplicationService:
    """Compose the exact-ref range bridge without formal selector fallback."""

    if conn_factory is None or policy_provider is None:
        raise ValueError("R4 bridge composition requires DB and policy dependencies")
    artifact_store = HistoricalRangeArtifactStore(root=artifact_root)
    repository = PostgresHistoricalRangeRepository(
        conn_factory=conn_factory,
        artifact_store=artifact_store,
    )
    read_only_factory = historical_read_only_connection_factory(conn_factory)
    input_loader = PostgresHistoricalRangeBridgeInputLoader(
        repository=repository,
        projection_loader=PostgresHistoricalRangeCandidateProjectionLoader(
            conn_factory=read_only_factory,
            artifact_store=artifact_store,
            policy_provider=policy_provider,
        ),
    )
    evidence_store = LocalCalculationEvidenceStore(
        root=calculation_evidence_root,
        repository_root=repository_root,
        store_identity=calculation_evidence_store_identity,
    )
    dataset_store = LocalContentAddressedStore(
        root=dataset_store_root,
        repository_root=repository_root,
        store_identity=dataset_store_identity,
    )
    adapters = PostgresHistoricalRangeBridgeAdapters(
        conn_factory=conn_factory,
        artifact_store=artifact_store,
        calculation_evidence_store=evidence_store,
        dataset_store=dataset_store,
        code_commit=code_commit,
        query_registry_version=query_registry_version,
        builder_hash=builder_hash,
        writer_hash=writer_hash,
        partition_policy_id=partition_policy_id,
    )
    bridge_service = HistoricalRangeDatasetBridgeService(
        artifact_store=artifact_store,
        capture_writer=adapters,
        dataset_builder=adapters,
        snapshot_writer=adapters,
        producer_code_hash=producer_code_hash,
        input_loader=input_loader,
    )
    return HistoricalRangeDatasetBridgeApplicationService(
        repository=repository,
        artifact_store=artifact_store,
        bridge_service=bridge_service,
    )


_R5_DB_ENV_KEYS = (
    "TDX_DB_HOST",
    "TDX_DB_PORT",
    "TDX_DB_NAME",
    "TDX_DB_USER",
    "TDX_DB_PASSWORD",
)

_R5_MUTATION_ENV_KEYS = (
    "AISTOCK_ADVISORY_HISTORICAL_RANGE_ARTIFACT_ROOT",
    "AISTOCK_ADVISORY_HISTORICAL_RANGE_TASK_RUNTIME_ROOT",
    "AISTOCK_PACKAGE_ASSET_STORE_ROOT",
    "AISTOCK_REPOSITORY_ROOT",
    "AISTOCK_ADVISORY_HISTORICAL_RANGE_POLICY_COMPONENT_ROOT",
    "AISTOCK_ADVISORY_CALCULATION_EVIDENCE_ROOT",
    "AISTOCK_ADVISORY_DATASET_STORE_ROOT",
)

# Numerical and dated-input contracts. Artifact publication, repository state,
# operation dispatch, caches, routing and observation retain their own versioned
# integrity checks; their implementation bytes do not define candidate economics.
_R5_CODE_RELEASE_CLOSURE = (
    "backend/services/advisory_signal_policy.py",
    "backend/services/advisory_account_decision/signal.py",
    "backend/services/advisory_list_transition.py",
    "backend/services/advisory_historical_range/inference_window.py",
    "backend/services/advisory_historical_range/semantics.py",
    "backend/services/advisory_historical_range/selection_signal_kernel.py",
    "backend/services/advisory_historical_range/input_source_plan.py",
    "backend/services/advisory_historical_range/source_roles.py",
    "backend/services/advisory_historical_range/inference_inputs.py",
    "backend/services/advisory_historical_range/frozen_qlib_batch.py",
    "backend/services/advisory_historical_range/frozen_qlib_bridge.py",
    "backend/services/advisory_historical_range/alpha158_batch.py",
    "backend/services/advisory_historical_range/causal_factor_tail.py",
    "backend/services/advisory_historical_range/inference_features.py",
    "backend/services/advisory_historical_range/factor_input_materialization.py",
    "backend/services/advisory_historical_range/decision_mark_state.py",
    "backend/services/advisory_historical_range/decision_mark_provider.py",
    "backend/services/advisory_historical_range/candidate_projector.py",
    "backend/data_service/frozen_dataset.py",
    "backend/data_service/qe_data_service.py",
    "backend/data_service/moneyflow_contract.py",
    "backend/data_service/preprocessor.py",
    "backend/inference_engine.py",
    "backend/services/strategy_package/runtime_schema.py",
    "backend/services/strategy_package/multi_alpha_live.py",
    "backend/services/strategy_package/selection_computation.py",
    "backend/services/strategy_package/selection_signal_preparation.py",
)

_R5_SELECTION_CLOSURE = (
    "backend/services/strategy_package/selection_computation.py",
    "backend/services/strategy_package/selection_signal_preparation.py",
)

_ADVISORY_ACCOUNT_DECISION_CLOSURE = (
    "backend/services/advisory_account_decision/contracts.py",
    "backend/services/advisory_account_decision/repository.py",
    "backend/services/advisory_account_decision/service.py",
    "backend/services/advisory_account_decision/historical.py",
    "backend/services/advisory_account_decision/transition.py",
    "backend/services/advisory_account_decision/source_plan.py",
    "backend/services/advisory_account_decision/historical_book.py",
    "backend/services/advisory_account_decision/prediction_cache.py",
    "backend/services/advisory_account_decision/replay_config.py",
    "backend/services/strategy_package/account_decision_contract.py",
    "backend/services/strategy_package/account_decision_worker.py",
    "backend/services/strategy_package/account_decision_inference.py",
    "backend/services/strategy_package/account_decision_input_identity.py",
    "backend/services/strategy_package/account_decision_features.py",
    "backend/services/strategy_package/account_decision_sequences.py",
    "backend/services/strategy_package/account_decision_model_probe.py",
    "backend/services/strategy_package/r2719_graph_inputs.py",
    "backend/services/strategy_package/r2719_account_decision.py",
    "backend/services/strategy_package/r2719_policy.py",
    "backend/services/trading_core/corporate_actions.py",
    "backend/services/trading_core/corporate_action_source.py",
    "backend/services/simulation_runtime/localsim_corporate_actions.py",
)
_R5_CODE_RELEASE_CLOSURE += (
    "backend/services/advisory_account_decision/transition.py",
    "backend/services/advisory_account_decision/historical_book.py",
    "backend/services/advisory_account_decision/source_plan.py",
    "backend/services/strategy_package/account_decision_contract.py",
    "backend/services/strategy_package/account_decision_inference.py",
    "backend/services/strategy_package/account_decision_features.py",
    "backend/services/strategy_package/account_decision_sequences.py",
    "backend/services/strategy_package/r2719_policy.py",
    "backend/services/trading_core/corporate_actions.py",
)
_R5_SELECTION_CLOSURE += _ADVISORY_ACCOUNT_DECISION_CLOSURE


def build_historical_range_r5_application_service(
    *,
    query_runtime_factory: RuntimeFactory,
    mutation_runtime_factory: RuntimeFactory,
    failure_recorder_factory: Callable[[], Any] | None = None,
    candidate_prefetch_per_program: int = DEFAULT_CANDIDATE_PREFETCH_PER_PROGRAM,
) -> HistoricalRangeApplicationService:
    """Compose R5 without request-scoped connections or implicit dependencies."""

    if query_runtime_factory is None or mutation_runtime_factory is None:
        raise ValueError("R5 composition requires explicit query and mutation runtime factories")
    return HistoricalRangeApplicationService(
        query_runtime_factory=query_runtime_factory,
        mutation_runtime_factory=mutation_runtime_factory,
        failure_recorder_factory=failure_recorder_factory,
        candidate_prefetch_per_program=candidate_prefetch_per_program,
    )


def build_explicit_historical_range_r5_runtime_factory(
    *,
    conn_factory: Callable[[], Any],
    artifact_root: Path,
    task_runtime_root: Path,
    package_asset_root: Path,
    repository_root: Path,
    policy_component_root: Path,
    calculation_evidence_root: Path,
    dataset_store_root: Path,
    hmm_snapshot_provider: Any | None = None,
) -> RuntimeFactory:
    """Build the complete R1-R4 mutation runtime from explicit roots only."""

    configured_paths = {
        "artifact_root": artifact_root,
        "task_runtime_root": task_runtime_root,
        "package_asset_root": package_asset_root,
        "repository_root": repository_root,
        "policy_component_root": policy_component_root,
        "calculation_evidence_root": calculation_evidence_root,
        "dataset_store_root": dataset_store_root,
    }
    invalid = sorted(
        name
        for name, path in configured_paths.items()
        if path is None or not Path(path).is_absolute()
    )
    if invalid:
        raise HistoricalRangeServiceError(
            "ADVISORY_HR_CONFIGURATION_INVALID",
            "historical-range mutation roots must be explicit absolute paths",
            http_status=503,
            context={"invalid_configuration": invalid},
        )
    repository_root = repository_root.resolve(strict=True)
    task_runtime_root = task_runtime_root.resolve(strict=True)
    catalog_source_cache_root = task_runtime_root / "catalog-source-cache"
    catalog_source_cache_root.mkdir(parents=True, exist_ok=True)
    catalog_source_cache_root = catalog_source_cache_root.resolve(strict=True)
    policy_component_root.mkdir(parents=True, exist_ok=True)
    policy_component_root = policy_component_root.resolve(strict=True)
    artifact_store = HistoricalRangeArtifactStore(root=artifact_root)
    identities = HistoricalRangeR5DerivedIdentities.from_repository(repository_root)
    selection_hash = _historical_range_code_set_hash(
        repository_root, _R5_SELECTION_CLOSURE
    )
    store_identity = historical_range_store_identity()

    def runtime() -> HistoricalRangeRuntime:
        query = PostgresHistoricalRangeQueryRepository(conn_factory=conn_factory)
        parent_artifact_store = OutcomePerformanceReadCache(root=artifact_root)
        repository = PostgresHistoricalRangeRepository(
            conn_factory=conn_factory,
            artifact_store=parent_artifact_store,
        )
        read_only_factory = historical_read_only_connection_factory(conn_factory)
        package_repository = StrategyPackageRepository(conn_factory=read_only_factory)
        program_repository = AdvisoryProgramPGRepository(conn_factory=conn_factory)
        planning = HistoricalRangePlanningService(
            program_resolver=HistoricalRangeProgramResolver(
                package_resolver=HistoricalRangeAdmittedPackageResolver(
                    package_reader=package_repository,
                    sequence_length_reader=FrozenSequenceLengthReader(
                        asset_store=LocalPackageAssetStore(root=package_asset_root),
                        repository_root=repository_root,
                        temporary_root=Path("X:/AIstock_temp/advisory_inference_window"),
                    ),
                ),
                program_reader=program_repository,
            ),
            calendar_resolver=HistoricalRangeCalendarResolver(
                conn_factory=read_only_factory
            ),
            code_release_resolver=HistoricalRangeCodeReleaseResolver(
                repository_root=repository_root,
                closure_paths=_R5_CODE_RELEASE_CLOSURE,
            ),
            requirement_planner=HistoricalRangeSourceRequirementPlanner(),
            catalog_executor=PostgresHistoricalRangeCatalogExecutor(
                conn_factory=read_only_factory,
                process_worker_dsn=getattr(
                    conn_factory,
                    "_aistock_process_worker_dsn",
                    None,
                ),
                source_cache_root=catalog_source_cache_root,
            ),
            repository=repository,
            artifact_store=artifact_store,
            selection_semantics_version="strategy_package_selection_semantics_v1",
            selection_semantics_hash=selection_hash,
        )
        execution = build_historical_range_batch_execution_service(
            conn_factory=conn_factory,
            artifact_root=artifact_root,
            task_runtime_root=task_runtime_root,
            package_asset_root=package_asset_root,
            repository_root=repository_root,
            hmm_snapshot_provider=hmm_snapshot_provider,
        )
        policy_provider = ArtifactHistoricalRangeOutcomePolicyProvider(
            artifact_store=artifact_store,
            component_root=policy_component_root,
            policy_bundle_refs={},
        )
        policy_registry = HistoricalRangeR5PolicyRegistry(
            conn_factory=conn_factory,
            repository=repository,
            query=query,
            artifact_store=artifact_store,
            component_root=policy_component_root,
            provider=policy_provider,
        )
        file_verification = OutcomeFileVerificationSession()
        outcome_requests = HistoricalRangeR5OutcomeRequestFactory(
            policy_registry=policy_registry,
            identities=identities,
            file_binding_factory=lambda: freeze_outcome_file_binding(verification_session=file_verification),
        )

        def outcome_service_factory(request: Any) -> HistoricalRangeOutcomeApplicationService:
            read_cache = parent_artifact_store
            source = None
            subject = None
            context = None
            if request.file_source_binding is not None or request.database_source_binding is not None:
                inputs = FrozenHistoricalRangeOutcomeInputs(
                    conn_factory=historical_read_only_connection_factory(conn_factory),
                    artifact_store=read_cache,
                    range_run_ids=request.range_run_ids,
                )
                if request.database_source_binding is not None:
                    source = BatchedDatabaseOutcomeSourceProvider(
                        conn_factory=historical_read_only_connection_factory(conn_factory),
                        database_source_binding=request.database_source_binding,
                    )
                    if request.summary_mode != "ONLY":
                        source.preload_symbols(
                            request_hash=str(request.request_hash),
                            symbols=(metadata["symbol"] for metadata in inputs._metadata.values()
                                     if metadata.get("symbol") is not None),
                        )
                if request.file_source_binding is not None:
                    source = FileHistoricalRangeOutcomeSourceProvider(
                        binding=request.file_source_binding,
                        start_trade_date=inputs.start_trade_date,
                        label_as_of_trade_date=request.label_as_of_trade_date,
                        verification_session=file_verification,
                        context_only=request.summary_mode == "ONLY",
                    )
                projection = FileHistoricalRangeCandidateProjectionLoader(
                    inputs=inputs, artifact_store=read_cache, policy_provider=policy_provider,
                )
                subject = FileHistoricalRangeOutcomeSubjectInputProvider(
                    inputs=inputs, source_provider=source, policy_provider=policy_provider,
                    candidate_projection_loader=projection,
                )
                if request.summary_mode != "ONLY":
                    from .outcome_benchmark import HistoricalRangeBenchmarkProvider

                    benchmark = HistoricalRangeBenchmarkProvider(inputs=inputs, source_provider=source,
                        policy=policy_provider.load(request.policy_bundle_hash), request=request, store=read_cache,
                        resolved_request_hash=inputs.resolved_request_hashes[request.range_run_ids[0]])
                    benchmark.prepare()
                    subject.benchmark_provider = benchmark
                if request.file_source_binding is not None:
                    context = FileHistoricalRangeSummaryContextProvider(
                        inputs=inputs, artifact_store=read_cache, source_provider=source,
                    )
                elif request.database_source_binding is not None:
                    context = BatchedDatabaseSummaryContextProvider(
                        conn_factory=historical_read_only_connection_factory(conn_factory),
                        artifact_store=read_cache, source_provider=source, range_run_ids=request.range_run_ids,
                    )
            summary = build_historical_range_summary_coordinator(
                conn_factory=conn_factory,
                artifact_root=artifact_root,
                policy=outcome_requests.summary_policy(request),
                label_as_of_trade_date=request.label_as_of_trade_date,
                producer_code_hash=identities.summary_producer_hash,
                context_provider=context,
                artifact_read_cache=read_cache,
            )
            return build_historical_range_outcome_application_service(
                conn_factory=conn_factory,
                artifact_root=artifact_root,
                policy_provider=policy_provider,
                producer_code_hash=identities.outcome_producer_hash,
                outcome_contract_version=R5_OUTCOME_CONTRACT_VERSION,
                summary_coordinator=summary,
                subject_input_provider=subject,
                file_source_provider=source,
                artifact_read_cache=read_cache,
            )

        outcome = build_historical_range_outcome_application_service(
            conn_factory=conn_factory,
            artifact_root=artifact_root,
            policy_provider=policy_provider,
            producer_code_hash=identities.outcome_producer_hash,
            outcome_contract_version=R5_OUTCOME_CONTRACT_VERSION,
        )
        bridge_requests = HistoricalRangeR5BridgeRequestFactory(
            conn_factory=conn_factory,
            policy_registry=policy_registry,
            artifact_store=artifact_store,
            identities=identities,
        )
        bridge = build_historical_range_dataset_bridge_service(
            conn_factory=conn_factory,
            artifact_root=artifact_root,
            repository_root=repository_root,
            calculation_evidence_root=calculation_evidence_root,
            calculation_evidence_store_identity=store_identity,
            dataset_store_root=dataset_store_root,
            dataset_store_identity=store_identity,
            policy_provider=policy_provider,
            producer_code_hash=identities.outcome_producer_hash,
            code_commit=identities.code_commit,
            query_registry_version=R5_QUERY_REGISTRY_VERSION,
            builder_hash=identities.bridge_builder_hash,
            writer_hash=identities.bridge_writer_hash,
            partition_policy_id=R5_PARTITION_POLICY_ID,
        )
        return HistoricalRangeRuntime(
            query=query,
            repository=repository,
            planning=planning,
            execution=execution,
            outcome=outcome,
            bridge=bridge,
            outcome_requests=outcome_requests,
            bridge_requests=bridge_requests,
            options_projector=lambda: _project_historical_range_options(conn_factory),
            artifact_store=parent_artifact_store,
            outcome_service_factory=outcome_service_factory,
        )

    return runtime


def build_environment_historical_range_r5_application_service(
    *,
    candidate_prefetch_per_program: int = DEFAULT_CANDIDATE_PREFETCH_PER_PROGRAM,
) -> HistoricalRangeApplicationService:
    """Build the HTTP service from explicit environment configuration only."""

    conn_factory = explicit_historical_range_connection_factory()

    def query_runtime() -> HistoricalRangeRuntime:
        query = PostgresHistoricalRangeQueryRepository(conn_factory=conn_factory)
        artifact_root = str(os.getenv("AISTOCK_ADVISORY_HISTORICAL_RANGE_ARTIFACT_ROOT") or "").strip()
        return HistoricalRangeRuntime(
            query=query,
            repository=None,  # type: ignore[arg-type]
            planning=None,  # type: ignore[arg-type]
            execution=None,  # type: ignore[arg-type]
            outcome=None,  # type: ignore[arg-type]
            bridge=None,  # type: ignore[arg-type]
            outcome_requests=None,  # type: ignore[arg-type]
            bridge_requests=None,  # type: ignore[arg-type]
            options_projector=lambda: _project_historical_range_options(conn_factory),
            artifact_store=(HistoricalRangeArtifactStore(root=Path(artifact_root)) if artifact_root else None),
        )

    def mutation_runtime() -> HistoricalRangeRuntime:
        missing = [
            key for key in _R5_MUTATION_ENV_KEYS if not str(os.getenv(key) or "").strip()
        ]
        if missing:
            raise HistoricalRangeServiceError(
                "ADVISORY_HR_CONFIGURATION_UNAVAILABLE",
                "historical-range mutation runtime is not explicitly configured",
                http_status=503,
                retryable=True,
                context={"missing_configuration": missing},
            )
        try:
            factory = build_explicit_historical_range_r5_runtime_factory(
                conn_factory=conn_factory,
                artifact_root=Path(os.environ["AISTOCK_ADVISORY_HISTORICAL_RANGE_ARTIFACT_ROOT"]),
                task_runtime_root=Path(os.environ["AISTOCK_ADVISORY_HISTORICAL_RANGE_TASK_RUNTIME_ROOT"]),
                package_asset_root=Path(os.environ["AISTOCK_PACKAGE_ASSET_STORE_ROOT"]),
                repository_root=Path(os.environ["AISTOCK_REPOSITORY_ROOT"]),
                policy_component_root=Path(
                    os.environ["AISTOCK_ADVISORY_HISTORICAL_RANGE_POLICY_COMPONENT_ROOT"]
                ),
                calculation_evidence_root=Path(
                    os.environ["AISTOCK_ADVISORY_CALCULATION_EVIDENCE_ROOT"]
                ),
                dataset_store_root=Path(os.environ["AISTOCK_ADVISORY_DATASET_STORE_ROOT"]),
            )
            return factory()
        except HistoricalRangeServiceError:
            raise
        except Exception as exc:
            raise HistoricalRangeServiceError(
                "ADVISORY_HR_CONFIGURATION_INVALID",
                "historical-range mutation runtime configuration is invalid",
                http_status=503,
                retryable=False,
                context={"error_type": type(exc).__name__},
            ) from exc

    return build_historical_range_r5_application_service(
        query_runtime_factory=query_runtime,
        mutation_runtime_factory=mutation_runtime,
        failure_recorder_factory=lambda: PostgresHistoricalRangePreclaimFailureRepository(
            conn_factory=conn_factory
        ),
        candidate_prefetch_per_program=candidate_prefetch_per_program,
    )


_OUTCOME_POOLS: dict[tuple[int, str], "_HistoricalRangeConnectionPool"] = {}
_OUTCOME_POOLS_LOCK = Lock()


class _HistoricalRangeConnectionPool:
    """Bounded, process-local Advisory control-plane pool, not a shared DB policy."""

    def __init__(self, *, dsn: str, capacity: int = 8) -> None:
        self._dsn = dsn
        self._capacity = capacity
        self._slots = BoundedSemaphore(capacity)
        self._lock = Lock()
        self._pool: ThreadedConnectionPool | None = None

    @contextmanager
    def connection(self):
        if not self._slots.acquire(timeout=30):
            raise psycopg2.OperationalError("Advisory control-plane connection capacity exhausted")
        conn = None
        pool = None
        discard = False
        try:
            with self._lock:
                if self._pool is None:
                    self._pool = ThreadedConnectionPool(1, self._capacity, dsn=self._dsn)
                pool = self._pool
            conn = pool.getconn()
            try:
                with conn:
                    yield conn
            finally:
                if conn.closed:
                    discard = True
                else:
                    try:
                        conn.rollback()
                        conn.set_session(readonly=False, autocommit=False, isolation_level="READ COMMITTED")
                    except psycopg2.Error:
                        discard = True
                        raise
        finally:
            try:
                if conn is not None and pool is not None:
                    pool.putconn(conn, close=discard)
            finally:
                self._slots.release()


def explicit_historical_range_connection_factory() -> Callable[[], Any]:
    missing = [key for key in _R5_DB_ENV_KEYS if os.getenv(key) is None]
    if missing:
        raise HistoricalRangeServiceError(
            "ADVISORY_HR_CONFIGURATION_UNAVAILABLE",
            "historical-range database configuration is incomplete",
            http_status=503,
            retryable=True,
            context={"missing_configuration": missing},
        )
    try:
        port = int(str(os.environ["TDX_DB_PORT"]))
    except ValueError as exc:
        raise HistoricalRangeServiceError(
            "ADVISORY_HR_CONFIGURATION_INVALID",
            "historical-range database port is invalid",
            http_status=503,
            context={"configuration_key": "TDX_DB_PORT"},
        ) from exc
    config = {
        "host": os.environ["TDX_DB_HOST"],
        "port": port,
        "dbname": os.environ["TDX_DB_NAME"],
        "user": os.environ["TDX_DB_USER"],
        "password": os.environ["TDX_DB_PASSWORD"],
        "application_name": "AIstock-advisory-historical-range-r5",
        "options": "-c client_encoding=utf8",
        "connect_timeout": 5,
    }

    dsn = psycopg2.extensions.make_dsn(**config)

    def connect() -> Any:
        # Resolve after fork; a child must never reuse a parent's socket/pool.
        key = (os.getpid(), dsn)
        with _OUTCOME_POOLS_LOCK:
            pool = _OUTCOME_POOLS.get(key)
            if pool is None:
                pool = _HistoricalRangeConnectionPool(dsn=dsn)
                _OUTCOME_POOLS[key] = pool
        return pool.connection()

    setattr(
        connect,
        "_aistock_process_worker_dsn",
        dsn,
    )
    return connect


def _project_historical_range_options(conn_factory: Callable[[], Any]) -> dict[str, Any]:
    program_repository = AdvisoryProgramPGRepository(conn_factory=conn_factory)
    programs = []
    for program in program_repository.list_programs(include_archived=False):
        active = program_repository.get_active_binding_version(program.program_id)
        if active is None:
            continue
        programs.append(
            {
                "program_id": program.program_id,
                "name": program.program_name,
                "version": program.version,
                "active_binding_version_id": active.binding_version_id,
                "package_id": active.package_ids[0] if len(active.package_ids) == 1 else None,
                "target_count": program.target_count,
                "review_policy_summary": program.review_policy,
            }
        )
    admitted_statuses = {
        PackageStatus.SELECTION_ENABLED.value,
        PackageStatus.PAPER_ENABLED.value,
        PackageStatus.PAPER_RUNNING.value,
        PackageStatus.PAPER_PASSED.value,
    }
    packages = []
    with historical_read_only_connection_factory(conn_factory)() as conn:
        conn.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT package_id, package_name, alpha_mode, manifest_json,
                           jsonb_array_length(
                               COALESCE(manifest_json -> 'alpha_components', '[]'::jsonb)
                           ) AS alpha_count,
                           manifest_sha256, package_version, package_status
                    FROM strategy_pkg.package
                    WHERE package_status = ANY(%s)
                       OR (package_status = 'DRAFT' AND
                           manifest_json -> 'alpha_combination_policy' ->> 'method' = 'r2719_role_separated')
                    ORDER BY package_name, package_id
                    """,
                    (sorted(admitted_statuses),),
                )
                package_rows = [dict(row) for row in cur.fetchall()]
        finally:
            conn.rollback()
    for record in package_rows:
        if not _is_historical_range_package_ready(record):
            continue
        role_option = {}
        # Readiness already validated ordinary packages. Only the role option
        # needs profile metadata; avoid parsing every weighted manifest again.
        from backend.services.strategy_package.r2719_policy import R2719_COMBINATION
        if (record["manifest_json"].get("alpha_combination_policy") or {}).get("method") == R2719_COMBINATION:
            option_manifest = StrategyPackageManifest.model_validate(record["manifest_json"])
            profile = option_manifest.source_evidence["r2719"]["accounts"]["PAY_DATE_BEFORE_ORDERS"]["original_profile"]
            role_option = {"decision_method": option_manifest.alpha_combination_policy.method,
                "target_count_default": profile["portfolio_policy"]["topk"]}
        packages.append(
            {
                **role_option,
                "package_id": str(record["package_id"]),
                "name": str(record["package_name"]),
                "alpha_mode": str(record["alpha_mode"]),
                "component_count": int(record["alpha_count"]),
                "manifest_sha256": str(record["manifest_sha256"]),
                "package_version": str(record["package_version"]),
            }
        )
    catalog = load_historical_range_outcome_policy_catalog()
    return {
        "ok": True,
        "data": {
            "existing_programs": sorted(programs, key=lambda item: (item["name"], item["program_id"])),
            "admitted_packages": sorted(packages, key=lambda item: (item["name"], item["package_id"])),
            "outcome_catalog": {
                "catalog_version": catalog.catalog_version,
                "catalog_content_hash": catalog.catalog_content_hash,
                "default_horizons": list(R4_DEFAULT_HORIZONS),
                "long_trend_horizons": list(R4_LONG_TREND_HORIZONS),
                "allowed_maturity_statuses": ["COMPLETE", "CENSORED", "TERMINAL"],
            },
        },
    }


def _is_historical_range_package_ready(record: dict[str, Any]) -> bool:
    try:
        manifest = StrategyPackageManifest.model_validate(record["manifest_json"])
        from backend.services.strategy_package.account_decision_contract import uses_account_decision
        if str(record.get("package_status")) == PackageStatus.DRAFT.value and not uses_account_decision(manifest):
            return False
        if (
            manifest.package_id != str(record["package_id"])
            or manifest.package_version != str(record["package_version"])
            or manifest.manifest_sha256 != str(record["manifest_sha256"])
            or compute_manifest_sha256(manifest) != str(record["manifest_sha256"])
        ):
            return False
        from backend.services.strategy_package.r2719_policy import R2719_COMBINATION
        if manifest.alpha_combination_policy.method == R2719_COMBINATION:
            from backend.services.strategy_package.account_decision_contract import account_decision_roles
            from backend.services.strategy_package.frozen_runtime_self_check import require_runtime_asset_admission
            account_decision_roles(manifest)
            require_runtime_asset_admission(manifest)
        elif set(manifest.alpha_combination_policy.weights) != {component.alpha_id for component in manifest.alpha_components}:
            return False
        project_historical_range_inputs(manifest)
    except (KeyError, ValidationError, AdvisoryInputProjectionError, PackageAssetInvalidError,
            StrategyPackageValidationError, UnsupportedFeatureError):
        return False
    return True


def _historical_range_code_set_hash(
    repository_root: Path, relative_paths: tuple[str, ...]
) -> str:
    digest = hashlib.sha256()
    for relative_path in relative_paths:
        path = (repository_root / relative_path).resolve(strict=True)
        path.relative_to(repository_root)
        digest.update(relative_path.encode("utf-8"))
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()
