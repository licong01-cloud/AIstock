"""Pure-manual offline trading simulation package (C01-C08, D-04/D-05/D-06).

Strictly offline, single-operator serial, declarative simulation engine.
Never modifies formal TWAP execution algorithms or accesses live/QMT/broker paths.
"""

from __future__ import annotations

from .archive_bridge import (
    ManualOfflineSimulator,
    ManualSimArchiveBridge,
    SimulationAccountBundle,
    validate_manual_sim_claim_id,
)
from .attribution_engine import AttributionEngine, AccountReturnInput, RankingUncertaintyResult
from .checkpoint_store import CheckpointStore, ManualSimClaimAuthority
from .compiler import ManualConfigValidationError, ManualPlanCompiler
from .contracts import (
    BaseRuleContractV1,
    CompiledManualPlan,
    EarlyBoardWindowConfigV1,
    FeeScheduleV1,
    ManualScenarioConfigV1,
    ManualSemanticIdentityV1,
    NormalWindowConfigV1,
    NormalWindowReplacementConfigV1,
    OperatorConfigV1,
    PlanDiffPreview,
    ResourceRecheckConfigV1,
)
from .data_pit_adapter import (
    DayCoverageReport,
    MinuteCustodyConflictError,
    MissingBarEvidence,
    ObservedMinuteBar,
    QuoteCustodyCatalog,
)
from .early_board_fsm import EarlyBoardIntentTracker, EarlyBoardState
from .ledger_accounting import (
    CanonicalItemizedFeeCalculator,
    CashSeatEvent,
    DelistedPositionRecord,
    LedgerConservationError,
    ManualAccountLedger,
)
from .operator_scheduler import OperatorActionRecord, OperatorEvent, SingleOperatorScheduler
from .report_generator import (
    render_account_report_markdown,
    render_ten_account_summary_markdown,
)
from .security_identity import (
    SecurityIdentityError,
    SecurityRegistryEntry,
    TradeDateSecurityRegistry,
    validate_canonical_security_id,
)
from .shared_capacity_matcher import (
    AccountMinuteCapacityPool,
    MatchOutcome,
    MatcherOrder,
    SharedMinuteCapacityMatcher,
    generate_twap_pure_slices,
)
from .ten_accounts_catalog import (
    TEN_ACCOUNT_SLOTS,
    build_ten_account_scenarios,
    compile_ten_accounts,
)

__all__ = [
    "AccountMinuteCapacityPool",
    "AccountReturnInput",
    "AttributionEngine",
    "BaseRuleContractV1",
    "CanonicalItemizedFeeCalculator",
    "CashSeatEvent",
    "CheckpointStore",
    "CompiledManualPlan",
    "DayCoverageReport",
    "DelistedPositionRecord",
    "EarlyBoardIntentTracker",
    "EarlyBoardState",
    "EarlyBoardWindowConfigV1",
    "FeeScheduleV1",
    "LedgerConservationError",
    "ManualAccountLedger",
    "ManualConfigValidationError",
    "ManualOfflineSimulator",
    "ManualPlanCompiler",
    "ManualScenarioConfigV1",
    "ManualSemanticIdentityV1",
    "ManualSimArchiveBridge",
    "ManualSimClaimAuthority",
    "MatchOutcome",
    "MatcherOrder",
    "MinuteCustodyConflictError",
    "MissingBarEvidence",
    "NormalWindowConfigV1",
    "NormalWindowReplacementConfigV1",
    "ObservedMinuteBar",
    "OperatorActionRecord",
    "OperatorConfigV1",
    "OperatorEvent",
    "PlanDiffPreview",
    "QuoteCustodyCatalog",
    "RankingUncertaintyResult",
    "ResourceRecheckConfigV1",
    "SecurityIdentityError",
    "SecurityRegistryEntry",
    "SharedMinuteCapacityMatcher",
    "SimulationAccountBundle",
    "SingleOperatorScheduler",
    "TEN_ACCOUNT_SLOTS",
    "TradeDateSecurityRegistry",
    "build_ten_account_scenarios",
    "compile_ten_accounts",
    "generate_twap_pure_slices",
    "render_account_report_markdown",
    "render_ten_account_summary_markdown",
    "validate_canonical_security_id",
    "validate_manual_sim_claim_id",
]
