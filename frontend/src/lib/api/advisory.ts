import { apiFetch, type JsonObject } from "./selectionCenter";

// Only coalesce in-flight M1 reads; a later refresh still reads PostgreSQL again.
type SectorRead = { promise: Promise<AdvisorySectorEntryDaily>; controller: AbortController; readers: number };
const sectorReads = new Map<string, SectorRead>();

export type AdvisoryPackageMode =
  | "single_package"
  | "fusion_pool"
  | "weighted_rank_fusion"
  | "union"
  | "intersection"
  | "sleeve_mode_future";

export type AdvisoryUniverseSelection = {
  mode: "stock_universe" | "single_index" | "index_union";
  pool_ids: string[];
};

export type AdvisoryUniverseOptions = {
  schema_version: string;
  default_selection: AdvisoryUniverseSelection;
  modes: AdvisoryUniverseSelection["mode"][];
  pools: Array<{ pool_id: string; index_code: string; label: string; priority: string }>;
};

export type AdvisoryDeliveryPreflight = {
  schema_version: "advisory_delivery_preflight_v1" | string;
  overall_status: "READY_WITH_MODEL" | "READY_BASELINE_ONLY" | "BLOCKED";
  package: {
    package_id: string;
    manifest_sha256: string;
    package_status: string;
    source_type: string;
    source_id: string;
    asset_eligible: boolean;
    asset_blockers: string[];
  };
  universe_compatibility: {
    status:
      | "EXACT_UNIVERSE_MATCHED"
      | "FILTER_ONLY_COMPATIBLE"
      | "LEGACY_UNIVERSE_UNSPECIFIED"
      | "PACKAGE_IDENTITY_MISMATCH"
      | "DELIVERY_CONTRACT_INCOMPLETE";
    requested: AdvisoryUniverseSelection;
    source_declared?: AdvisoryUniverseSelection | null;
    evidence_paths: string[];
    evidence_errors: Array<{ path: string; reason_code: string }>;
  };
  policy_compatibility: {
    status: "ACTIVE_POLICY_MATCH" | "NEW_POLICY_BINDING_REQUIRED";
    requested_target_count: number;
    active_target_count?: number | null;
    package_backtest_topk?: number | null;
    package_policy_authority: "DIAGNOSTIC_ONLY_NOT_ADVISORY_RUNTIME_AUTHORITY" | string;
  };
  model_compatibility: {
    status:
      | "DESCRIPTOR_FILE_PRESENT"
      | "MODEL_DESCRIPTOR_UNAVAILABLE"
      | "REQUIRED_AFTER_BINDING"
      | "NOT_APPLICABLE";
    validation_stage: "PRESENCE_ONLY" | "PUBLICATION_FULL_RESOLUTION" | "NOT_APPLICABLE";
    binding_version_id?: string | null;
  };
  blockers: string[];
  warnings: string[];
};

export type AdvisoryDeliveryPreflightPayload = {
  package_id: string;
  universe_selection: AdvisoryUniverseSelection;
  target_count: number;
  program_id?: string;
};

export type AdvisoryProgram = {
  program_id: string;
  program_name: string;
  status: string;
  target_count: number;
  package_mode: AdvisoryPackageMode;
  package_ids: string[];
  package_weights: Record<string, number>;
  fusion_method?: string | null;
  fusion_policy_sha256?: string | null;
  review_policy: JsonObject;
  review_policy_sha256: string;
  entry_price_basis: string;
  exit_price_basis: string;
  review_schedule: JsonObject;
  version: number;
  enabled_since?: string | null;
  last_review_status?: string | null;
  latest_review_trade_date?: string | null;
  latest_recommendation_list_version_id?: string | null;
  latest_recommendation_trade_date?: string | null;
  latest_recommendation_target_trade_date?: string | null;
  latest_recommendation_selection_as_of_trade_date?: string | null;
  latest_recommendation_generated_at?: string | null;
  latest_recommendation_version_status?: string | null;
  published_recommendation_target_trade_dates?: string[];
};

export type AdvisoryLeaderboardRow = AdvisoryProgram & {
  entered_episode_count?: number;
  active_count?: number;
  take_profit_count?: number;
  stop_loss_count?: number;
  win_rate?: number | null;
  avg_return_bps?: number | null;
  median_return_bps?: number | null;
  max_drawdown_bps?: number | null;
  avg_holding_days?: number | null;
  metric_status?: string | null;
  metric_evaluable_count?: number | null;
  open_mark_count?: number | null;
  missing_open_mark_count?: number | null;
  metric_mark_trade_date?: string | null;
};

export type AdvisoryEpisode = {
  episode_id: string;
  program_id: string;
  symbol: string;
  stock_name?: string | null;
  symbol_name?: string | null;
  status: string;
  signal_date: string;
  effective_entry_date: string;
  entry_price: number;
  entry_price_basis: string;
  entry_rank: number;
  entry_score?: number | null;
  current_rank?: number | null;
  current_score?: number | null;
  exit_signal_date?: string | null;
  effective_exit_date?: string | null;
  exit_price?: number | null;
  exit_price_basis?: string | null;
  exit_reason?: string | null;
  holding_trading_days?: number | null;
  return_bps?: number | null;
  is_win?: boolean | null;
  max_drawdown_bps?: number | null;
  max_runup_bps?: number | null;
  still_active_mark_price?: number | null;
  price_quality_status?: string | null;
};

export type AdvisoryReviewDecision = {
  symbol: string;
  stock_name?: string | null;
  symbol_name?: string | null;
  action: string;
  reason_code: string;
  review_status: string;
  trade_date: string;
  binding_version_id?: string | null;
  review_run_id?: string | null;
  list_version_id?: string | null;
  episode_id?: string | null;
  rank?: number | null;
  score?: number | null;
  return_bps?: number | null;
  evidence_json?: JsonObject;
  operation_advice_json?: JsonObject;
};

export type AdvisoryStrategyBindingVersion = {
  binding_version_id: string;
  program_id: string;
  program_version: number;
  package_mode: AdvisoryPackageMode;
  package_ids: string[];
  package_weights: Record<string, number>;
  fusion_method?: string | null;
  package_set_hash: string;
  fusion_policy_sha256?: string | null;
  runtime_config_json?: JsonObject | null;
  universe_selection?: AdvisoryUniverseSelection;
  effective_from_trade_date?: string | null;
  effective_to_trade_date?: string | null;
  binding_interval_semantics?: "LEFT_CLOSED_RIGHT_OPEN" | string;
  binding_payload_hash?: string;
  activation_status: "DRAFT" | "ACTIVE" | "RETIRED" | string;
  activation_reason?: string | null;
  source_replay_run_id?: string | null;
  created_by?: string | null;
  created_at?: string | null;
  activated_at?: string | null;
};

export type AdvisoryRecommendationListVersion = {
  list_version_id: string;
  program_id: string;
  binding_version_id: string;
  review_run_id: string;
  trade_date: string;
  previous_list_version_id?: string | null;
  version_status: "PREVIEW" | "PUBLISHED" | "REPLAY" | string;
  target_count: number;
  active_count: number;
  entered_count: number;
  held_count: number;
  exited_count: number;
  waiting_count: number;
  changed_count: number;
  turnover_rate?: number | null;
  overlap_rate?: number | null;
  summary_json?: JsonObject;
  target_trade_date?: string | null;
  selection_as_of_trade_date?: string | null;
  created_at?: string | null;
};

export type AdvisoryRecommendationListItem = {
  list_item_id: string;
  list_version_id: string;
  program_id: string;
  binding_version_id: string;
  episode_id?: string | null;
  symbol: string;
  stock_name?: string | null;
  symbol_name?: string | null;
  item_state: string;
  action: string;
  previous_action?: string | null;
  rank?: number | null;
  score?: number | null;
  previous_rank?: number | null;
  previous_score?: number | null;
  entry_price?: number | null;
  exit_price?: number | null;
  price_basis?: string | null;
  effective_trade_date?: string | null;
  reason_code: string;
  operation_advice_json: JsonObject;
  component_scores_json?: JsonObject;
  evidence_json?: JsonObject;
  created_at?: string | null;
};

export type AdvisoryReviewResult = {
  program: AdvisoryProgram;
  trade_date: string;
  review_status: string;
  decisions: AdvisoryReviewDecision[];
  active_pool: AdvisoryEpisode[];
  metrics: JsonObject;
  preview: boolean;
  binding_version_id?: string | null;
  review_run_id?: string | null;
  list_version_id?: string | null;
  change_summary?: JsonObject;
  list_items?: AdvisoryRecommendationListItem[];
};

export type AdvisoryQualityReport = {
  report_type: string;
  sample_count: number;
  min_bucket_size: number;
  metrics: JsonObject;
  buckets: JsonObject[];
  warnings: string[];
};

export type AdvisoryTradingDayDefaults = {
  as_of_date?: string;
  latest_trading_day: string;
  next_trading_day?: string | null;
  data_ready_latest_date?: string | null;
  trading_days?: string[];
  replay_start_date?: string;
  replay_end_date?: string;
  trading_day_status?: JsonObject;
};

export type CreateAdvisoryProgramPayload = {
  program_name: string;
  package_mode: AdvisoryPackageMode;
  package_ids: string[];
  target_count?: number;
  package_weights?: Record<string, number>;
  review_policy?: JsonObject;
  entry_price_basis?: string;
  exit_price_basis?: string;
  review_schedule?: JsonObject;
  universe_selection?: AdvisoryUniverseSelection;
  selection_controls?: SelectionControlsInput;
  created_by?: string;
  status?: string;
};

export type AdvisoryReviewPayload = {
  trade_date: string;
  target_trade_date?: string;
  selection_as_of_trade_date?: string;
  data_source?: string;
  runtime_config?: JsonObject;
  candidates?: JsonObject[];
  market_by_symbol?: Record<string, JsonObject>;
};

export type AdvisoryBindingPayload = {
  package_mode: AdvisoryPackageMode;
  package_ids: string[];
  package_weights?: Record<string, number>;
  target_count?: number;
  runtime_config_json?: JsonObject;
  universe_selection?: AdvisoryUniverseSelection;
  selection_controls?: SelectionControlsInput;
};

export const SELECTION_CONTROLS_VERSION = "selection_runtime_controls_v1";

export type ManualBuyBlacklistEntry = {
  symbol: string;
  effective_from: string;
  effective_to: string | null;
  reason: string;
};

export type SelectionControlsInput = {
  industry_blacklist: string[];
  st_block_buy: boolean;
  disable_hmm?: boolean;
  manual_buy_blacklist?: ManualBuyBlacklistEntry[];
  st_force_exit?: boolean;
};

type SelectionAdmission = {
  status: "SUPPORTED" | "BLOCKED" | "ROLE_LOCKED";
  reason_code: string;
};

export type SelectionControlsReadback = {
  status: SelectionAdmission["status"];
  industry_blacklist: string[];
  successor_industry_blacklist?: string[];
  phase2_supported?: boolean;
  manual_buy_blacklist?: ManualBuyBlacklistEntry[];
  successor_manual_buy_blacklist?: ManualBuyBlacklistEntry[];
  st_force_exit?: boolean;
  successor_st_force_exit?: boolean;
  st_enabled: boolean;
  st_actions: string[];
  binding_version_id?: string | null;
  profile_version_id?: string | null;
  profile_sha256?: string | null;
  hmm: {
    enabled: boolean;
    successor_enabled?: boolean;
    successor_snapshot_id?: string | null;
    successor_preset?: string | null;
    model_config_id: string | null;
    snapshot_id: string | null;
    preset: string | null;
    frozen_versions?: Array<{
      source: "DB_HISTORICAL" | "DATASET_FILES"; snapshot_id: string; asset_id: string;
      model_sha256: string; coefficient_sha256: string; effective_from: string; effective_to: string;
    }>;
    admission: Record<"DB_HISTORICAL" | "DATASET_FILES", SelectionAdmission>;
  };
};

export type AdvisoryBindingApplyPayload = {
  binding: AdvisoryBindingPayload;
  activation_reason: string;
  expected_program_version: number;
  expected_binding_version_id: string;
  source_replay_run_id?: string | null;
  effective_from_trade_date?: string | null;
  created_by?: string | null;
};

export type AdvisoryBindingApplyResponse = {
  program: AdvisoryProgram;
  binding: AdvisoryStrategyBindingVersion;
};

export type AdvisoryBindingDefaults = {
  program_id: string;
  expected_program_version: number;
  expected_binding_version_id: string;
  effective_from_trade_date: string;
  binding_interval_semantics: "LEFT_CLOSED_RIGHT_OPEN" | string;
};

export type AdvisoryReviewPreviewPayload = {
  items: JsonObject[];
  package_evidence_by_code: Record<string, Record<string, JsonObject>>;
  market_by_code: Record<string, JsonObject>;
  trade_date: string;
  exit_guard_policy: JsonObject;
  fusion_policy: JsonObject;
};

export type AdvisoryListVersionDetail = {
  list_version: AdvisoryRecommendationListVersion;
  items: AdvisoryRecommendationListItem[];
};

export type AdvisoryModelFeatureContribution = {
  feature: string;
  contribution: number;
};

export type AdvisoryModelShadowCandidate = {
  symbol: string;
  selection_effective_rank: number;
  selection_score: number;
  advisory_model_rank: number;
  advisory_model_score: number;
  is_top5: boolean;
  top_feature_contributions: AdvisoryModelFeatureContribution[];
};

export type AdvisoryOutcomeHorizonPrediction = {
  horizon_days: 1 | 3 | 5 | 10 | 20;
  excess_return_q10: number;
  excess_return_q50: number;
  excess_return_q90: number;
  positive_probability: number;
  signal_survival_probability: number;
  path_mfe_q50: number;
  path_mfe_q90: number;
  path_mae_loss_q50: number;
  path_mae_loss_q90: number;
  excess_return_calibrated_q10?: number | null;
  excess_return_calibrated_q50?: number | null;
  excess_return_calibrated_q90?: number | null;
  positive_probability_calibrated?: number | null;
  signal_survival_probability_calibrated?: number | null;
  path_mfe_calibrated_q50?: number | null;
  path_mfe_calibrated_q90?: number | null;
  path_mae_loss_calibrated_q50?: number | null;
  path_mae_loss_calibrated_q90?: number | null;
  positive_probability_calibration_state?: "CALIBRATED" | "UNCALIBRATED";
  signal_survival_probability_calibration_state?: "CALIBRATED" | "UNCALIBRATED";
  return_interval_calibration_state?: "CALIBRATED" | "UNCALIBRATED";
  path_mfe_calibration_state?: "CALIBRATED" | "UNCALIBRATED";
  path_mae_loss_calibration_state?: "CALIBRATED" | "UNCALIBRATED";
};

export type AdvisoryOutcomeCandidate = {
  symbol: string;
  horizons: AdvisoryOutcomeHorizonPrediction[];
  holding_period: {
    calibration_state?: "UNCALIBRATED";
    probabilities: Record<string, number>;
    mode_days: number;
    range_low_days: number;
    range_high_days: number;
  };
};

export type AdvisoryOutcomeShadow = {
  status: "EXPERIMENTAL_SHADOW" | "OUTCOME_UNAVAILABLE";
  calibration_state: "UNCALIBRATED" | "PARTIAL";
  calibration_policy_version?: string | null;
  parent_outcome_bundle_id?: string | null;
  binary_calibration_state?: "CALIBRATED" | "PARTIAL" | "UNCALIBRATED";
  return_interval_calibration_state?: "CALIBRATED" | "UNCALIBRATED";
  path_upper_calibration_state?: "CALIBRATED" | "UNCALIBRATED";
  holding_calibration_state?: "UNCALIBRATED";
  outcome_bundle_id: string | null;
  parent_bundle_id: string | null;
  model_version: string | null;
  horizons: Array<1 | 3 | 5 | 10 | 20>;
  candidates: AdvisoryOutcomeCandidate[];
  reason_code: string | null;
  message: string | null;
};

export type AdvisoryPriceBand = {
  low: number;
  high: number;
};

export type AdvisoryPriceRangeCandidate = {
  symbol: string;
  status: "EXPERIMENTAL_SHADOW" | "PRICE_RANGE_UNAVAILABLE";
  availability_status: "AVAILABLE" | "UNAVAILABLE";
  projection_condition: "NEXT_TRADING_DAY_VALID_OPEN_AT_PREDICTED_ENTRY_MID";
  decision_reference_price: number | null;
  decision_price_trade_date: string | null;
  target_raw_price_multiplier: number | null;
  entry_price_range: ({ condition: "NEXT_TRADING_DAY_VALID_OPEN"; mid: number } & AdvisoryPriceBand) | null;
  calibrated_entry_price_range: ({ condition: "NEXT_TRADING_DAY_VALID_OPEN"; mid: number } & AdvisoryPriceBand) | null;
  entry_gap_calibration: {
    state: "CALIBRATED" | "UNCALIBRATED";
    method: string | null;
    delta: number | null;
    nominal_coverage: number;
  } | null;
  take_profit_price: (AdvisoryPriceBand & { horizon_trade_days: 1 | 3 | 5 | 10 | 20 }) | null;
  protective_price: {
    status: "NOT_APPLICABLE" | "MODEL_BELOW_POLICY_ACTIVATION" | "AVAILABLE_CONDITIONAL_ON_POLICY_ACTIVATION";
    policy_activation_price: number | null;
    model_peak_low: number | null;
    model_peak_high: number | null;
    floor_low: number | null;
    floor_high: number | null;
  } | null;
  stop_loss_price: (AdvisoryPriceBand & { status: "AVAILABLE" | "SINGLE_POINT"; hard_stop_price: number | null }) | null;
  tick_size: number | null;
  regulatory_price_range: {
    status: "LIMITED" | "NO_DAILY_LIMIT";
    low: number | null;
    high: number | null;
    rule_id: string;
    source: "DECISION_TIME_BOARD_ST_RULE";
  } | null;
  review_policy: {
    review_policy_sha256: string;
    stop_loss_bps: number;
    take_profit_bps: number;
    trailing_stop_bps: number;
    take_profit_mode: string;
  } | null;
  reason_code: string | null;
  message: string | null;
};

export type AdvisoryPriceRangeShadow = {
  schema_version: "advisory_daily_price_envelope_v1";
  objective_contract: "RISK_MANAGED_ADVISORY";
  status: "EXPERIMENTAL_SHADOW" | "PRICE_RANGE_UNAVAILABLE";
  availability_status: "AVAILABLE" | "PARTIAL" | "UNAVAILABLE";
  decision_as_of_trade_date: string | null;
  target_trade_date: string | null;
  calibration_state: "UNCALIBRATED" | "CALIBRATED_INTERVAL";
  nominal_coverage: number | null;
  package_id: string | null;
  package_manifest_sha256: string | null;
  style_profile_hash: string | null;
  price_range_bundle_id: string | null;
  parent_bundle_id: string | null;
  outcome_bundle_id: string | null;
  model_version: string | null;
  price_basis: "UNADJUSTED_CNY_DECISION_CLOSE";
  review_policy_sha256: string | null;
  source_bundle_schema_version: string | null;
  entry_admission_model_status: "RETIRED_NON_IDENTIFIABLE";
  candidates: AdvisoryPriceRangeCandidate[];
  reason_code: string | null;
  message: string | null;
};

type AdvisoryEntryAuxiliary<T> = {
  status: "AVAILABLE" | "UNAVAILABLE";
  payload: T;
  source_identity: { outcome_bundle_id: string; review_policy_sha256: string } | null;
  reason_code: string | null;
};

export type AdvisoryEntryPriceCandidate = {
  symbol: string;
  decision_reference_price: number | null;
  decision_price_trade_date: string | null;
  target_raw_price_multiplier: number | null;
  tick_size: number | null;
  regulatory_price_range: AdvisoryPriceRangeCandidate["regulatory_price_range"];
  entry_price: {
    status: "AVAILABLE" | "UNAVAILABLE";
    raw_range: AdvisoryPriceRangeCandidate["entry_price_range"];
    calibrated_range: AdvisoryPriceRangeCandidate["calibrated_entry_price_range"];
    calibration: AdvisoryPriceRangeCandidate["entry_gap_calibration"];
    reason_code: string | null;
    message: string | null;
  };
  take_profit: AdvisoryEntryAuxiliary<AdvisoryPriceRangeCandidate["take_profit_price"]>;
  protective: AdvisoryEntryAuxiliary<AdvisoryPriceRangeCandidate["protective_price"]>;
  stop_loss: AdvisoryEntryAuxiliary<AdvisoryPriceRangeCandidate["stop_loss_price"]>;
};

export type AdvisoryEntryPrice = {
  schema_version: "advisory_entry_price_envelope_v2";
  projection_producer_version: "advisory_entry_price_core_v1";
  role: "ENTRY_PRICE";
  objective_contract: "RISK_MANAGED_ADVISORY";
  evidence_state: "EXPERIMENTAL" | "CONFIRMED_PRICE_DISTRIBUTION";
  availability_status: "AVAILABLE" | "PARTIAL" | "UNAVAILABLE";
  auxiliary_availability: "AVAILABLE" | "PARTIAL" | "UNAVAILABLE";
  program_id: string;
  binding_version_id: string | null;
  package_id: string | null;
  package_manifest_sha256: string | null;
  style_profile_hash: string | null;
  review_policy_sha256: string | null;
  universe_identity_sha256: string | null;
  candidate_projection_sha256: string | null;
  feature_schema_sha256: string | null;
  training_lineage: { parent_bundle_id: string; outcome_bundle_id: string } | null;
  role_binding_sha256: string | null;
  price_range_bundle_id: string | null;
  price_range_bundle_manifest_sha256: string | null;
  decision_as_of_trade_date: string | null;
  target_trade_date: string | null;
  price_basis: "UNADJUSTED_CNY_DECISION_CLOSE";
  nominal_coverage: number | null;
  calibration_state: "UNCALIBRATED" | "CALIBRATED_INTERVAL";
  candidate_count: number;
  available_count: number;
  unavailable_count: number;
  candidates: AdvisoryEntryPriceCandidate[];
  reason_code: string | null;
  message: string | null;
};

export type AdvisorySectorPriceCandidate = {
  instrument: string;
  selection_effective_rank: number;
  status: "ACCEPTABLE_PRICE_SET" | "NO_ACCEPTABLE_PRICE" | "UNKNOWN_INPUT_OR_SUPPORT" | "QUERY_DOMAIN_UNAVAILABLE" | "QUERY_DOMAIN_OVER_BUDGET";
  legal_node_count: number;
  unknown_node_count: number;
  requested_node_count?: number;
  reference_cny?: number;
  intervals: {
    low_cny: number; high_cny: number; tick_cny: number; node_count: number;
    expected_net_bps_min: number; expected_net_bps_max: number; downside_q90_bps_max: number;
  }[];
};

export type AdvisorySectorEntryDaily = {
  schema_version: "economic_sector_daily_service_v1";
  model_family: "M1_SECTOR_PRICE_VALUE_V1";
  program_id: string;
  requested_target_date: string | null;
  requested_list_version_id: string | null;
  status: "NOT_CONFIGURED" | "COMPUTED" | "NO_CANDIDATES" | "NOT_CAPTURED" | "GENERATING" | "FAILED" | "INPUT_UNAVAILABLE" | "MODEL_INPUT_INCOMPATIBLE";
  decision_use: "NAVIGATION_ONLY";
  deployable: false;
  economic_effectiveness: "NOT_CONFIRMED";
  database_written: false;
  outcomes_read: false;
  package_qualification_rechecked: false;
  fit_count: 0;
  decision_date?: string;
  target_date?: string;
  model_sha256?: string;
  bundle_sha256?: string;
  config_sha256?: string;
  projection_sha256?: string;
  snapshot?: {
    storage: "POSTGRES"; snapshot_id: string; status: "READY" | "GENERATING" | "FAILED";
    config_identity: string; source_revision_sha256: string;
    captured_at: string | null; completed_at: string | null;
    source_evidence: "RECONSTRUCTED_DAILY_INPUTS_NOT_NATIVE_CAPTURE";
  };
  error?: { reason_code: string; error_type: string } | null;
  source_review_policy_sha256?: string | null;
  model_parent_policy_identity?: string;
  model_value_policy_identity?: string;
  candidate_receipt?: {
    program_id: string; binding_version_id: string; list_version_id: string; review_run_id: string; selection_run_id: string;
    decision_date: string; target_date: string; candidate_scope: "ORIGINAL_PUBLISHED_TOP20";
    candidate_count: number; original_list_item_count: number; candidate_roster_sha256: string;
    source_policy_state: "DECLARED_ORIGINAL" | "UNKNOWN_POLICY"; source_review_policy_sha256: string | null;
    source_evidence: string; native_receipt_created: false; universe_selection: AdvisoryUniverseSelection;
  };
  candidates: AdvisorySectorPriceCandidate[];
  unmodeled_items: { instrument: string; rank: number | null; action: string; reason_code: "NOT_ENTRY_CANDIDATE" | "OUTSIDE_MODEL_TOP20_SCOPE" }[];
};

export type AdvisoryEconomicEntryProjection = {
  schema_version: "economic_entry_daily_projection_v1";
  role: "ENTRY_VALUE";
  objective_contract: "RISK_MANAGED_ADVISORY";
  decision_use: "NAVIGATION_ONLY" | "ADVISORY_ONLY";
  deployable: boolean;
  evidence_state: "RESEARCH_NAVIGATION" | "CONFIRMED_ENTRY_VALUE";
  role_binding_sha256: string | null;
  recommendation_status: "ACCEPTABLE_PRICE_SET" | "NO_ACCEPTABLE_PRICE" | "PARTIAL_UNKNOWN" | "UNAVAILABLE" | "QUERY_DOMAIN_UNAVAILABLE" | "RISK_CONTRACT_UNCONFIGURED";
  availability: "COMPLETE" | "PARTIAL" | "UNAVAILABLE";
  reason_code: string | null;
  prediction_input: {
    program_id: string; binding_version_id: string; run_id: string | null; list_id: string | null;
    restored_cohort_sha256: string | null; instrument: string; selection_rank: number;
    decision_date: string; target_date: string; captured_at: string;
    source_evidence: "RECOVERED_LIMITED" | "NATIVE_COMPLETE"; evidence_limitations: string[];
    evidence_level: "HISTORICAL_REPLAY" | "PROSPECTIVE_INPUT";
  };
  acceptable_price_intervals: Array<{
    minimum_cny: number; maximum_cny: number; grid_step_cny: number; node_count: number;
    expected_net_return_min_bps: number; expected_net_return_max_bps: number;
    entry_net_max_loss_q90_max_bps: number;
  }>;
  node_status_counts: Record<string, number>;
  query_node_count: number;
  risk_budget: { maximum_loss_bps: number; reference_use: string; configuration_sha256?: string } | null;
  model_bundle_sha256: string;
  original_advice_sha256: string;
  projection_sha256: string;
};

export type AdvisoryEconomicEntryStatus = {
  schema_version: "economic_entry_consumer_status_v1";
  program_id: string; role: "ENTRY_VALUE"; objective_contract: "RISK_MANAGED_ADVISORY";
  status: "NOT_CONFIGURED" | "DISABLED" | "NOT_EFFECTIVE" | "NOT_CAPTURED" | "PUBLISHED" | "NO_CANDIDATES" | "STALE";
  reason_code: string | null; target_date: string | null;
  evidence_state: "UNCONFIRMED" | "CONFIRMED_ENTRY_VALUE"; deployable: boolean; advice: AdvisoryEconomicEntryProjection[];
  qualification_gaps: string[]; automatic_capture_enabled: boolean; research_namespace_configured: boolean;
  resolved_target_date?: string | null; decision_date?: string; captured_at?: string; decision_use?: "ADVISORY_ONLY";
  binding_version_id?: string; bundle_id?: string; role_binding_sha256?: string; pointer_sha256?: string;
  original_batch_sha256?: string;
};

export type AdvisoryEconomicEntryResearch = {
  status: "RESEARCH_NAVIGATION" | "NO_CANDIDATES" | "NOT_CAPTURED";
  program_id: string; bundle_id: string; target_date: string; decision_date?: string;
  evidence_state?: "RESEARCH_NAVIGATION"; decision_use?: "NAVIGATION_ONLY";
  deployable: false; advice: AdvisoryEconomicEntryProjection[];
  original_batch_sha256?: string; projection_sha256?: string;
};

export type AdvisoryModelShadowResponse = {
  status: "EXPERIMENTAL_SHADOW" | "MODEL_UNAVAILABLE";
  calibration_state: "UNCALIBRATED" | "NOT_APPLICABLE_RANKING_SCORE";
  program_id: string;
  binding_version_id: string | null;
  package_id: string | null;
  manifest_sha256: string | null;
  decision_as_of_trade_date: string | null;
  target_trade_date: string;
  selection_runtime_semantics_hash: string | null;
  model_version: string | null;
  bundle_id: string | null;
  feature_schema_version: string | null;
  candidate_count: number;
  shortlist_count: number;
  candidates: AdvisoryModelShadowCandidate[];
  baselines: JsonObject;
  hmm_unavailable: JsonObject[];
  outcome: AdvisoryOutcomeShadow;
  price_range: AdvisoryPriceRangeShadow;
  entry_price?: AdvisoryEntryPrice;
  entry_value?: AdvisoryEconomicEntryStatus;
  entry_price_collection?: {
    configured_enabled: boolean;
    last_run_at: string | null;
    source: "SCHEDULER_MEMORY_NOT_DURABLE_EVIDENCE";
    status: string;
    attempts: Array<{ target_trade_date?: string | null; stage?: string; status: string; reason_code?: string }>;
  };
  reason_code: string | null;
  message: string | null;
};

export type AdvisoryForwardRun = {
  forward_run_id: string;
  program_id: string;
  decision_as_of_trade_date: string;
  target_trade_date: string;
  publication_status: "PENDING" | "PUBLISHED" | "WAITING_DATA" | "FAILED";
  settlement_status: "NOT_DUE" | "WAITING_DATA" | "SETTLED" | "NOT_ENTERED" | "FAILED";
  selection_run_id?: string | null;
  list_version_id?: string | null;
  last_stage: string;
  last_reason_code?: string | null;
  last_error_json?: JsonObject | null;
  model_resolution_json?: JsonObject;
  run_payload_json?: JsonObject;
  published_at?: string | null;
  settled_at?: string | null;
};

export type AdvisoryForwardModelObservation = {
  observation_id: string;
  forward_run_id: string;
  status: "EXPERIMENTAL_SHADOW" | "UNAVAILABLE" | "FAILED";
  reason_code?: string | null;
  message?: string | null;
  package_id?: string | null;
  manifest_sha256?: string | null;
  model_descriptor_sha256?: string | null;
  bundle_id?: string | null;
  outcome_bundle_id?: string | null;
  price_range_bundle_id?: string | null;
  maturity_trade_date?: string | null;
  candidate_count: number;
  shortlist_count: number;
  prediction_payload_json?: JsonObject;
};

export type AdvisoryForwardRunDetail = {
  forward_run: AdvisoryForwardRun;
  model_observation: AdvisoryForwardModelObservation | null;
  model_outcome: AdvisoryForwardModelObservationOutcome | null;
};

export type AdvisoryForwardModelObservationOutcome = {
  outcome_id: string;
  observation_id: string;
  evaluation_id: string;
  status: "MATURED" | "NO_ENTRY";
  target_trade_date: string;
  maturity_trade_date: string;
  entered_episode_count: number;
  exited_episode_count: number;
  completed_episode_hit_rate?: number | null;
  mean_net_return_bps?: number | null;
};

export type AdvisoryForwardModelMetrics = {
  schema_version: "advisory_forward_model_metrics_response_v1";
  program_id: string;
  status: "EVIDENCE_IMMATURE" | "READY" | "WAITING_DATA" | "FAILED";
  observation_count: number;
  due_observation_count: number;
  next_maturity_trade_date?: string | null;
  reason_code?: string | null;
  error?: JsonObject | null;
  evaluation?: {
    evaluation_id: string;
    model_descriptor_sha256: string;
    bundle_id: string;
    first_target_trade_date: string;
    as_of_trade_date: string;
    last_due_maturity_trade_date: string;
    observation_count: number;
    due_observation_count: number;
    matured_outcome_count: number;
    metrics_json: {
      completed_episode_hit_rate?: number | null;
      mean_daily_net_return_bps?: number | null;
      mean_daily_net_excess_return_bps?: number | null;
      maximum_drawdown?: number | null;
      mean_turnover_fraction?: number | null;
      coverage?: number | null;
      exited_episode_count?: number;
      active_episode_count?: number;
    };
  } | null;
};

export type WatchlistCategory = {
  id: number;
  name: string;
  description?: string | null;
};

export type WatchlistBulkAddResponse = {
  added?: number;
  inserted?: number;
  skipped?: number;
  moved?: number;
};

export type HistoricalRangeRecord = Record<string, unknown>;
export type HistoricalRangePage = { limit: number; next_cursor: string | null; has_more: boolean };
export type HistoricalRangeEnvelope<T extends HistoricalRangeRecord> = {
  ok: true;
  data: T;
  page?: HistoricalRangePage;
};
export type HistoricalRangeOptions = {
  existing_programs: Array<{
    program_id: string;
    name: string;
    version: number;
    active_binding_version_id: string;
    package_id: string | null;
    target_count: number;
    review_policy_summary: JsonObject;
  }>;
  admitted_packages: Array<{
    package_id: string;
    name: string;
    alpha_mode: "single_alpha" | "multi_alpha";
    component_count: number;
    decision_method?: "r2719_role_separated";
    target_count_default?: number;
    manifest_sha256: string;
    package_version: string;
  }>;
  outcome_catalog: {
    catalog_version: string;
    catalog_content_hash: string;
    default_horizons: number[];
    long_trend_horizons: number[];
    allowed_maturity_statuses: string[];
  };
};
export type HistoricalRangeProgramSpec =
  | { source_kind: "EXISTING_PROGRAM"; program_id: string; expected_program_version: number; expected_binding_version_id: string }
  | {
      source_kind: "RESEARCH_PROGRAM_SPEC";
      program_name: string;
      package_id: string;
      target_count: number;
      review_policy: JsonObject;
      runtime_config: JsonObject;
      entry_price_basis: string;
      exit_price_basis: string;
      style_profile_ref: string | null;
      style_profile_hash: string | null;
    };
export type HistoricalRangeCreatePayload = { program_specs: HistoricalRangeProgramSpec[]; start_trade_date: string; end_trade_date: string };
export type HistoricalRangeCommandPayload = { operation_idempotency_key: string; expected_row_version: number };
export type HistoricalRangeMutationData = {
  batch: HistoricalRangeRecord;
  operation: HistoricalRangeRecord;
  operation_id: string;
  exact_retry: boolean;
  dispatch_state: string;
  links: Record<string, string>;
};
export type HistoricalRangeComparisonMetricSide = {
  status: "AVAILABLE" | "UNAVAILABLE" | "NOT_REPORTED";
  value: string | null;
  reason_code: string | null;
  coverage: JsonObject;
};
export type HistoricalRangeComparison = {
  schema_version: "advisory_historical_range_comparison_v1";
  batch_id: string;
  comparability: {
    status: "COMPARABLE" | "INCOMPLETE_EVIDENCE" | "INCOMPATIBLE";
    blockers: string[];
    warnings: string[];
    summary_policy_hash: string | null;
    producer_code_hash: string | null;
    decision_use: "BUSINESS_VALIDATION_ONLY";
  };
  baseline: HistoricalRangeRecord;
  candidate: HistoricalRangeRecord;
  day_support: {
    baseline: HistoricalRangeRecord;
    candidate: HistoricalRangeRecord;
  };
  omitted_diagnostics: {
    reason: "HIGH_CARDINALITY_PER_DATE_RECALL_NOT_A_BUSINESS_AGGREGATE";
    baseline: { available_daily_recall: number; unavailable_daily_recall: number };
    candidate: { available_daily_recall: number; unavailable_daily_recall: number };
  };
  metrics: Array<{
    metric_key: string;
    group_key: string | null;
    baseline: HistoricalRangeComparisonMetricSide;
    candidate: HistoricalRangeComparisonMetricSide;
    delta: string | null;
    delta_semantics: "CANDIDATE_MINUS_BASELINE";
  }>;
  interpretation: {
    delta_semantics: "CANDIDATE_MINUS_BASELINE";
    winner_declared: false;
    significance_claimed: false;
  };
};

export class AdvisoryApiError extends Error {
  readonly http_status: number | null;
  readonly error_code: string;
  readonly reason_code: string | null;
  readonly retryable: boolean;
  readonly context: JsonObject;
  readonly correlation_id: string | null;

  constructor(input: {
    message: string;
    http_status?: number | null;
    error_code: string;
    reason_code?: string | null;
    retryable?: boolean;
    context?: JsonObject;
    correlation_id?: string | null;
  }) {
    super(input.message);
    this.name = "AdvisoryApiError";
    this.http_status = input.http_status ?? null;
    this.error_code = input.error_code;
    this.reason_code = input.reason_code ?? null;
    this.retryable = input.retryable ?? false;
    this.context = input.context ?? {};
    this.correlation_id = input.correlation_id ?? null;
  }
}

const HISTORICAL_RANGE_API_BASE = process.env.NEXT_PUBLIC_API_BASE || "http://127.0.0.1:8001/api/v1";

async function historicalRangeFetch<T extends HistoricalRangeRecord>(path: string, init?: RequestInit): Promise<HistoricalRangeEnvelope<T>> {
  let response: Response;
  try {
    response = await fetch(`${HISTORICAL_RANGE_API_BASE}${path}`, {
      ...init,
      headers: { "Content-Type": "application/json", ...(init?.headers || {}) },
    });
  } catch (cause) {
    throw new AdvisoryApiError({
      error_code: "ADVISORY_API_NETWORK_ERROR",
      message: cause instanceof Error ? cause.message : "历史验证 API 网络连接失败",
    });
  }
  const correlationHeader = response.headers.get("x-correlation-id");
  const text = await response.text();
  let payload: unknown;
  try {
    payload = text ? JSON.parse(text) : null;
  } catch {
    throw new AdvisoryApiError({
      error_code: "ADVISORY_API_INVALID_RESPONSE",
      message: `历史验证 API 返回了无法解析的响应（HTTP ${response.status}）`,
      http_status: response.status,
      correlation_id: correlationHeader,
    });
  }
  if (!response.ok) {
    const detail = payload && typeof payload === "object" && "detail" in payload
      ? (payload as { detail?: unknown }).detail
      : null;
    if (detail && typeof detail === "object") {
      const typed = detail as JsonObject;
      throw new AdvisoryApiError({
        error_code: String(typed.error_code || "ADVISORY_HISTORICAL_RANGE_ERROR"),
        reason_code: typed.reason_code ? String(typed.reason_code) : null,
        message: String(typed.message || `HTTP ${response.status}`),
        retryable: typed.retryable === true,
        context: typed.context && typeof typed.context === "object" ? typed.context as JsonObject : {},
        correlation_id: typed.correlation_id ? String(typed.correlation_id) : correlationHeader,
        http_status: response.status,
      });
    }
    throw new AdvisoryApiError({
      error_code: "ADVISORY_API_INVALID_RESPONSE",
      message: `历史验证 API 错误响应不符合结构化合同（HTTP ${response.status}）`,
      http_status: response.status,
      correlation_id: correlationHeader,
    });
  }
  if (!payload || typeof payload !== "object" || (payload as JsonObject).ok !== true || typeof (payload as JsonObject).data !== "object") {
    throw new AdvisoryApiError({
      error_code: "ADVISORY_API_CONTRACT_ERROR",
      message: `历史验证 API 成功响应不符合合同（HTTP ${response.status}）`,
      http_status: response.status,
      correlation_id: correlationHeader,
    });
  }
  return payload as HistoricalRangeEnvelope<T>;
}

function requireHistoricalRangePage(envelope: HistoricalRangeEnvelope<HistoricalRangeRecord>, path: string): HistoricalRangePage {
  const page = envelope.page;
  if (!page || typeof page !== "object"
    || !Number.isInteger(page.limit) || page.limit < 1 || page.limit > 500
    || typeof page.has_more !== "boolean"
    || !(page.next_cursor === null || typeof page.next_cursor === "string")
    || (page.has_more && (!page.next_cursor || page.next_cursor.length === 0))
    || (!page.has_more && page.next_cursor !== null)) {
    throw new AdvisoryApiError({
      error_code: "ADVISORY_API_CONTRACT_ERROR",
      message: `历史验证 API 分页合同无效：${path}`,
    });
  }
  return page;
}

function historicalRangeContractError(path: string): AdvisoryApiError {
  return new AdvisoryApiError({
    error_code: "ADVISORY_API_CONTRACT_ERROR",
    message: `历史验证 API 数据合同无效：${path}`,
  });
}

function requireHistoricalRangeRecord(value: unknown, path: string): HistoricalRangeRecord {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw historicalRangeContractError(path);
  }
  return value as HistoricalRangeRecord;
}

type HistoricalRangeFieldKind = "string" | "number" | "boolean" | "object";

function requireHistoricalRangeFields(
  record: HistoricalRangeRecord,
  path: string,
  fields: Record<string, HistoricalRangeFieldKind>,
): HistoricalRangeRecord {
  for (const [field, kind] of Object.entries(fields)) {
    const value = record[field];
    let valid = false;
    if (kind === "object") valid = !!value && typeof value === "object" && !Array.isArray(value);
    else if (kind === "string") valid = typeof value === "string" && value.length > 0;
    else if (kind === "number") valid = typeof value === "number" && Number.isFinite(value);
    else if (kind === "boolean") valid = typeof value === "boolean";
    if (!valid) throw historicalRangeContractError(`${path}.${field}`);
  }
  return record;
}

function requireHistoricalRangeRows(
  value: unknown,
  path: string,
  fields: Record<string, HistoricalRangeFieldKind> = {},
): HistoricalRangeRecord[] {
  if (!Array.isArray(value)) throw historicalRangeContractError(path);
  return value.map((item, index) => requireHistoricalRangeFields(
    requireHistoricalRangeRecord(item, `${path}[${index}]`),
    `${path}[${index}]`,
    fields,
  ));
}

function requireHistoricalRangeOptions(value: unknown): HistoricalRangeOptions {
  const data = requireHistoricalRangeRecord(value, "options");
  const existing = requireHistoricalRangeRows(data.existing_programs, "options.existing_programs", {
    program_id: "string", name: "string", version: "number", active_binding_version_id: "string",
    target_count: "number", review_policy_summary: "object",
  });
  const packages = requireHistoricalRangeRows(data.admitted_packages, "options.admitted_packages", {
    package_id: "string", name: "string", alpha_mode: "string", component_count: "number",
    manifest_sha256: "string", package_version: "string",
  });
  const catalog = requireHistoricalRangeRecord(data.outcome_catalog, "options.outcome_catalog");
  for (const [field, raw] of [
    ["default_horizons", catalog.default_horizons],
    ["long_trend_horizons", catalog.long_trend_horizons],
  ] as const) {
    if (!Array.isArray(raw) || raw.some((item) => !Number.isInteger(item) || Number(item) < 1)) {
      throw historicalRangeContractError(`options.outcome_catalog.${field}`);
    }
  }
  if (!Array.isArray(catalog.allowed_maturity_statuses)
    || catalog.allowed_maturity_statuses.some((item) => !["COMPLETE", "CENSORED", "TERMINAL"].includes(String(item)))) {
    throw historicalRangeContractError("options.outcome_catalog.allowed_maturity_statuses");
  }
  if (typeof catalog.catalog_version !== "string" || !catalog.catalog_version
    || typeof catalog.catalog_content_hash !== "string" || !/^[0-9a-f]{64}$/.test(catalog.catalog_content_hash)
    || existing.some((item) => !Number.isInteger(item.version) || Number(item.version) < 1
      || !Number.isInteger(item.target_count) || Number(item.target_count) < 1)
    || packages.some((item) => !["single_alpha", "multi_alpha"].includes(String(item.alpha_mode))
      || !Number.isInteger(item.component_count)
      || (item.alpha_mode === "single_alpha" && item.component_count !== 1)
      || (item.alpha_mode === "multi_alpha" && Number(item.component_count) < 2)
      || (item.decision_method !== undefined && item.decision_method !== "r2719_role_separated")
      || (item.target_count_default !== undefined && (!Number.isInteger(item.target_count_default) || Number(item.target_count_default) < 1))
      || !/^[0-9a-f]{64}$/.test(String(item.manifest_sha256)))) {
    throw historicalRangeContractError("options.identity");
  }
  return {
    existing_programs: existing as HistoricalRangeOptions["existing_programs"],
    admitted_packages: packages as HistoricalRangeOptions["admitted_packages"],
    outcome_catalog: catalog as HistoricalRangeOptions["outcome_catalog"],
  };
}

function requireHistoricalRangeMutation(value: unknown, path: string): HistoricalRangeMutationData {
  const data = requireHistoricalRangeRecord(value, path);
  const operationId = data.operation_id;
  if (typeof operationId !== "string" || !operationId
    || typeof data.exact_retry !== "boolean"
    || typeof data.dispatch_state !== "string" || !data.dispatch_state) {
    throw historicalRangeContractError(path);
  }
  const links = requireHistoricalRangeRecord(data.links, `${path}.links`);
  if (typeof links.operation !== "string" || !links.operation
    || Object.values(links).some((item) => typeof item !== "string" || !item)) {
    throw historicalRangeContractError(`${path}.links`);
  }
  const operation = requireHistoricalRangeFields(
    requireHistoricalRangeRecord(data.operation, `${path}.operation`),
    `${path}.operation`,
    { operation_id: "string", operation_type: "string", status: "string", row_version: "number" },
  );
  if (operation.operation_id !== operationId) {
    throw historicalRangeContractError(`${path}.operation.operation_id`);
  }
  return {
    batch: requireHistoricalRangeFields(
      requireHistoricalRangeRecord(data.batch, `${path}.batch`),
      `${path}.batch`,
      { batch_id: "string", status: "string", row_version: "number" },
    ),
    operation,
    operation_id: operationId,
    exact_retry: data.exact_retry,
    dispatch_state: data.dispatch_state,
    links: links as Record<string, string>,
  };
}

function requireHistoricalRangeComparison(value: unknown): HistoricalRangeComparison {
  const comparison = requireHistoricalRangeFields(
    requireHistoricalRangeRecord(value, "comparison"),
    "comparison",
    { schema_version: "string", batch_id: "string", comparability: "object", baseline: "object", candidate: "object", day_support: "object" },
  );
  if (comparison.schema_version !== "advisory_historical_range_comparison_v1") {
    throw historicalRangeContractError("comparison.schema_version");
  }
  const comparability = requireHistoricalRangeRecord(comparison.comparability, "comparison.comparability");
  if (!["COMPARABLE", "INCOMPLETE_EVIDENCE", "INCOMPATIBLE"].includes(String(comparability.status))
    || comparability.decision_use !== "BUSINESS_VALIDATION_ONLY"
    || !Array.isArray(comparability.blockers) || comparability.blockers.some((item) => typeof item !== "string")
    || !Array.isArray(comparability.warnings) || comparability.warnings.some((item) => typeof item !== "string")
    || (comparability.summary_policy_hash !== null && typeof comparability.summary_policy_hash !== "string")
    || (comparability.producer_code_hash !== null && typeof comparability.producer_code_hash !== "string")) {
    throw historicalRangeContractError("comparison.comparability");
  }
  if (comparability.status === "COMPARABLE"
    && (![comparability.summary_policy_hash, comparability.producer_code_hash]
      .every((item) => typeof item === "string" && /^[0-9a-f]{64}$/.test(item)))) {
    throw historicalRangeContractError("comparison.comparability.identity");
  }
  for (const [side, rawIdentity] of [["baseline", comparison.baseline], ["candidate", comparison.candidate]] as const) {
    const identity = requireHistoricalRangeRecord(rawIdentity, `comparison.${side}`);
    if (typeof identity.range_run_id !== "string" || !identity.range_run_id
      || typeof identity.package_id !== "string" || !identity.package_id) {
      throw historicalRangeContractError(`comparison.${side}`);
    }
  }
  const daySupport = requireHistoricalRangeRecord(comparison.day_support, "comparison.day_support");
  for (const side of ["baseline", "candidate"] as const) {
    const support = requireHistoricalRangeRecord(daySupport[side], `comparison.day_support.${side}`);
    const counts = requireHistoricalRangeRecord(support.status_counts, `comparison.day_support.${side}.status_counts`);
    if (![support.total_day_count, support.successful_day_count, support.valid_no_candidate_day_count]
      .every((item) => Number.isInteger(item) && Number(item) >= 0)
      || Object.values(counts).some((item) => !Number.isInteger(item) || Number(item) < 0)) {
      throw historicalRangeContractError(`comparison.day_support.${side}`);
    }
  }
  const omittedDiagnostics = requireHistoricalRangeRecord(
    comparison.omitted_diagnostics,
    "comparison.omitted_diagnostics",
  );
  if (omittedDiagnostics.reason !== "HIGH_CARDINALITY_PER_DATE_RECALL_NOT_A_BUSINESS_AGGREGATE") {
    throw historicalRangeContractError("comparison.omitted_diagnostics.reason");
  }
  const parseOmittedCounts = (side: "baseline" | "candidate") => {
    const counts = requireHistoricalRangeRecord(
      omittedDiagnostics[side],
      `comparison.omitted_diagnostics.${side}`,
    );
    if (![counts.available_daily_recall, counts.unavailable_daily_recall]
      .every((item) => Number.isInteger(item) && Number(item) >= 0)) {
      throw historicalRangeContractError(`comparison.omitted_diagnostics.${side}`);
    }
    return {
      available_daily_recall: Number(counts.available_daily_recall),
      unavailable_daily_recall: Number(counts.unavailable_daily_recall),
    };
  };
  const omittedCounts: HistoricalRangeComparison["omitted_diagnostics"] = {
    reason: "HIGH_CARDINALITY_PER_DATE_RECALL_NOT_A_BUSINESS_AGGREGATE",
    baseline: parseOmittedCounts("baseline"),
    candidate: parseOmittedCounts("candidate"),
  };
  if (!Array.isArray(comparison.metrics)) throw historicalRangeContractError("comparison.metrics");
  const metrics = comparison.metrics.map((rawMetric, index) => {
    const metric = requireHistoricalRangeRecord(rawMetric, `comparison.metrics[${index}]`);
    if (typeof metric.metric_key !== "string" || !metric.metric_key
      || (metric.group_key !== null && typeof metric.group_key !== "string")
      || (metric.delta !== null && typeof metric.delta !== "string")
      || metric.delta_semantics !== "CANDIDATE_MINUS_BASELINE") {
      throw historicalRangeContractError(`comparison.metrics[${index}]`);
    }
    const parseSide = (raw: unknown, side: string): HistoricalRangeComparisonMetricSide => {
      const item = requireHistoricalRangeRecord(raw, `comparison.metrics[${index}].${side}`);
      if (!["AVAILABLE", "UNAVAILABLE", "NOT_REPORTED"].includes(String(item.status))
        || (item.value !== null && typeof item.value !== "string")
        || (item.reason_code !== null && typeof item.reason_code !== "string")
        || (item.status === "AVAILABLE" && typeof item.value !== "string")
        || (item.status !== "AVAILABLE" && item.value !== null)) {
        throw historicalRangeContractError(`comparison.metrics[${index}].${side}`);
      }
      return {
        status: item.status as HistoricalRangeComparisonMetricSide["status"],
        value: item.value as string | null,
        reason_code: item.reason_code as string | null,
        coverage: requireHistoricalRangeRecord(item.coverage, `comparison.metrics[${index}].${side}.coverage`) as JsonObject,
      };
    };
    return {
      metric_key: metric.metric_key,
      group_key: metric.group_key as string | null,
      baseline: parseSide(metric.baseline, "baseline"),
      candidate: parseSide(metric.candidate, "candidate"),
      delta: metric.delta as string | null,
      delta_semantics: "CANDIDATE_MINUS_BASELINE" as const,
    };
  });
  const interpretation = requireHistoricalRangeRecord(comparison.interpretation, "comparison.interpretation");
  if (interpretation.delta_semantics !== "CANDIDATE_MINUS_BASELINE"
    || interpretation.winner_declared !== false || interpretation.significance_claimed !== false) {
    throw historicalRangeContractError("comparison.interpretation");
  }
  return {
    schema_version: "advisory_historical_range_comparison_v1",
    batch_id: String(comparison.batch_id),
    comparability: {
      status: comparability.status as HistoricalRangeComparison["comparability"]["status"],
      blockers: comparability.blockers as string[],
      warnings: comparability.warnings as string[],
      summary_policy_hash: comparability.summary_policy_hash as string | null,
      producer_code_hash: comparability.producer_code_hash as string | null,
      decision_use: "BUSINESS_VALIDATION_ONLY",
    },
    baseline: comparison.baseline as HistoricalRangeRecord,
    candidate: comparison.candidate as HistoricalRangeRecord,
    day_support: {
      baseline: daySupport.baseline as HistoricalRangeRecord,
      candidate: daySupport.candidate as HistoricalRangeRecord,
    },
    omitted_diagnostics: omittedCounts,
    metrics,
    interpretation: {
      delta_semantics: "CANDIDATE_MINUS_BASELINE",
      winner_declared: false,
      significance_claimed: false,
    },
  };
}

function r5Body(payload: unknown, headers?: HeadersInit): RequestInit {
  return { method: "POST", body: JSON.stringify(payload), headers };
}

export const historicalRangeApi = {
  async options(signal?: AbortSignal): Promise<HistoricalRangeOptions> {
    return requireHistoricalRangeOptions((await historicalRangeFetch<HistoricalRangeRecord>("/advisory/historical-range-options", { signal })).data);
  },
  async batches(cursor?: string | null, signal?: AbortSignal): Promise<{ rows: HistoricalRangeRecord[]; page: HistoricalRangePage }> {
    const query = cursor ? `?cursor=${encodeURIComponent(cursor)}` : "";
    const envelope = await historicalRangeFetch<{ batches: HistoricalRangeRecord[] }>(`/advisory/historical-range-batches${query}`, { signal });
    return { rows: requireHistoricalRangeRows(envelope.data.batches, "batches", { batch_id: "string", status: "string", row_version: "number" }), page: requireHistoricalRangePage(envelope, "batches") };
  },
  async create(payload: HistoricalRangeCreatePayload, idempotencyKey: string): Promise<HistoricalRangeMutationData> {
    return requireHistoricalRangeMutation((await historicalRangeFetch<HistoricalRangeRecord>(
      "/advisory/historical-range-batches",
      r5Body(payload, { "Idempotency-Key": idempotencyKey }),
    )).data, "create");
  },
  async batch(batchId: string, signal?: AbortSignal): Promise<HistoricalRangeRecord> {
    return requireHistoricalRangeFields(requireHistoricalRangeRecord((await historicalRangeFetch<HistoricalRangeRecord>(`/advisory/historical-range-batches/${encodeURIComponent(batchId)}`, { signal })).data.batch, "batch"), "batch", { batch_id: "string", status: "string", row_version: "number" });
  },
  async runs(batchId: string, cursor?: string | null, signal?: AbortSignal): Promise<{ rows: HistoricalRangeRecord[]; page: HistoricalRangePage }> {
    const query = cursor ? `?cursor=${encodeURIComponent(cursor)}` : "";
    const envelope = await historicalRangeFetch<{ runs: HistoricalRangeRecord[] }>(`/advisory/historical-range-batches/${encodeURIComponent(batchId)}/runs${query}`, { signal });
    return { rows: requireHistoricalRangeRows(envelope.data.runs, "runs", { range_run_id: "string", research_program_id: "string", status: "string", row_version: "number" }), page: requireHistoricalRangePage(envelope, "runs") };
  },
  async comparison(batchId: string, baselineRangeRunId: string, candidateRangeRunId: string, signal?: AbortSignal): Promise<HistoricalRangeComparison> {
    const query = new URLSearchParams({
      baseline_range_run_id: baselineRangeRunId,
      candidate_range_run_id: candidateRangeRunId,
    });
    const envelope = await historicalRangeFetch<{ comparison: HistoricalRangeRecord }>(
      `/advisory/historical-range-batches/${encodeURIComponent(batchId)}/comparison?${query.toString()}`,
      { signal },
    );
    return requireHistoricalRangeComparison(envelope.data.comparison);
  },
  async operations(batchId: string, cursor?: string | null, signal?: AbortSignal): Promise<{ rows: HistoricalRangeRecord[]; page: HistoricalRangePage }> {
    const query = cursor ? `?cursor=${encodeURIComponent(cursor)}` : "";
    const envelope = await historicalRangeFetch<{ operations: HistoricalRangeRecord[] }>(`/advisory/historical-range-batches/${encodeURIComponent(batchId)}/operations${query}`, { signal });
    return { rows: requireHistoricalRangeRows(envelope.data.operations, "operations", { operation_id: "string", operation_type: "string", status: "string", row_version: "number" }), page: requireHistoricalRangePage(envelope, "operations") };
  },
  async operation(operationId: string, signal?: AbortSignal): Promise<HistoricalRangeRecord> {
    return requireHistoricalRangeFields(requireHistoricalRangeRecord((await historicalRangeFetch<HistoricalRangeRecord>(`/advisory/historical-range-operations/${encodeURIComponent(operationId)}`, { signal })).data.operation, "operation"), "operation", { operation_id: "string", operation_type: "string", status: "string", row_version: "number" });
  },
  async days(rangeRunId: string, cursor?: string | null, signal?: AbortSignal): Promise<{ rows: HistoricalRangeRecord[]; page: HistoricalRangePage }> {
    const query = cursor ? `?cursor=${encodeURIComponent(cursor)}` : "";
    const envelope = await historicalRangeFetch<{ days: HistoricalRangeRecord[] }>(`/advisory/historical-range-runs/${encodeURIComponent(rangeRunId)}/days${query}`, { signal });
    return { rows: requireHistoricalRangeRows(envelope.data.days, "days", { day_run_id: "string", decision_trade_date: "string", status: "string", ordinal: "number" }), page: requireHistoricalRangePage(envelope, "days") };
  },
  async day(rangeRunId: string, tradeDate: string, cursor?: string | null, signal?: AbortSignal): Promise<{ day: HistoricalRangeRecord; rows: HistoricalRangeRecord[]; page: HistoricalRangePage }> {
    const query = cursor ? `?candidate_cursor=${encodeURIComponent(cursor)}` : "";
    const envelope = await historicalRangeFetch<{ day: HistoricalRangeRecord; candidates: HistoricalRangeRecord[] }>(`/advisory/historical-range-runs/${encodeURIComponent(rangeRunId)}/days/${encodeURIComponent(tradeDate)}${query}`, { signal });
    return { day: requireHistoricalRangeFields(requireHistoricalRangeRecord(envelope.data.day, "day"), "day", { day_run_id: "string", decision_trade_date: "string", status: "string", ordinal: "number" }), rows: requireHistoricalRangeRows(envelope.data.candidates, "candidates", { candidate_id: "string", symbol: "string" }), page: requireHistoricalRangePage(envelope, "candidates") };
  },
  async list(rangeRunId: string, tradeDate: string, cursor?: string | null, signal?: AbortSignal): Promise<{ list: HistoricalRangeRecord; rows: HistoricalRangeRecord[]; page: HistoricalRangePage }> {
    const query = cursor ? `?item_cursor=${encodeURIComponent(cursor)}` : "";
    const envelope = await historicalRangeFetch<{ list: HistoricalRangeRecord; items: HistoricalRangeRecord[] }>(`/advisory/historical-range-runs/${encodeURIComponent(rangeRunId)}/lists/${encodeURIComponent(tradeDate)}${query}`, { signal });
    return { list: requireHistoricalRangeFields(requireHistoricalRangeRecord(envelope.data.list, "list"), "list", { list_version_id: "string", range_run_id: "string" }), rows: requireHistoricalRangeRows(envelope.data.items, "list-items", { list_version_id: "string", symbol: "string", action: "string" }), page: requireHistoricalRangePage(envelope, "list-items") };
  },
  async outcomes(rangeRunId: string, cursor?: string | null, signal?: AbortSignal): Promise<{ rows: HistoricalRangeRecord[]; page: HistoricalRangePage }> {
    const query = cursor ? `?cursor=${encodeURIComponent(cursor)}` : "";
    const envelope = await historicalRangeFetch<{ outcomes: HistoricalRangeRecord[] }>(`/advisory/historical-range-runs/${encodeURIComponent(rangeRunId)}/outcomes${query}`, { signal });
    return { rows: requireHistoricalRangeRows(envelope.data.outcomes, "outcomes", { outcome_version_id: "string", subject_type: "string", subject_id: "string", horizon_trade_days: "number", maturity_status: "string" }), page: requireHistoricalRangePage(envelope, "outcomes") };
  },
  async summaries(rangeRunId: string, cursor?: string | null, signal?: AbortSignal): Promise<{ rows: HistoricalRangeRecord[]; page: HistoricalRangePage }> {
    const query = cursor ? `?cursor=${encodeURIComponent(cursor)}` : "";
    const envelope = await historicalRangeFetch<{ summaries: HistoricalRangeRecord[] }>(`/advisory/historical-range-runs/${encodeURIComponent(rangeRunId)}/summaries${query}`, { signal });
    return { rows: requireHistoricalRangeRows(envelope.data.summaries, "summaries", { summary_id: "string", summary_version: "number" }), page: requireHistoricalRangePage(envelope, "summaries") };
  },
  async command(batchId: string, action: "resume" | "cancel", payload: HistoricalRangeCommandPayload): Promise<HistoricalRangeMutationData> {
    return requireHistoricalRangeMutation((await historicalRangeFetch<HistoricalRangeRecord>(`/advisory/historical-range-batches/${encodeURIComponent(batchId)}/${action}`, r5Body(payload))).data, action);
  },
  async refreshOutcomes(batchId: string, payload: HistoricalRangeCommandPayload & { label_as_of_trade_date: string; range_run_ids: string[]; horizons: number[] }): Promise<HistoricalRangeMutationData> {
    return requireHistoricalRangeMutation((await historicalRangeFetch<HistoricalRangeRecord>(`/advisory/historical-range-batches/${encodeURIComponent(batchId)}/refresh-outcomes`, r5Body(payload))).data, "refresh-outcomes");
  },
  async buildBridge(batchId: string, payload: HistoricalRangeCommandPayload & { range_run_ids: string[]; requested_horizons: number[]; requested_maturity_statuses: Array<"COMPLETE" | "CENSORED" | "TERMINAL"> }): Promise<HistoricalRangeMutationData> {
    return requireHistoricalRangeMutation((await historicalRangeFetch<HistoricalRangeRecord>(`/advisory/historical-range-batches/${encodeURIComponent(batchId)}/build-dataset-bridge`, r5Body(payload))).data, "build-dataset-bridge");
  },
};

function body(payload: unknown, method = "POST"): RequestInit {
  return { method, body: globalThis.JSON["stringify"](payload) };
}

export const advisoryApi = {
  async universeOptions(): Promise<AdvisoryUniverseOptions> {
    return apiFetch<AdvisoryUniverseOptions>("/advisory/universe-options");
  },
  async deliveryPreflight(payload: AdvisoryDeliveryPreflightPayload): Promise<AdvisoryDeliveryPreflight> {
    return apiFetch<AdvisoryDeliveryPreflight>("/advisory/delivery-preflight", body(payload));
  },
  async programCatalog(includeArchived = false): Promise<{ programs: AdvisoryProgram[]; selection_controls_version?: string }> {
    return apiFetch(`/advisory/programs?include_archived=${includeArchived}`);
  },
  async programs(includeArchived = false): Promise<AdvisoryProgram[]> {
    const data = await apiFetch<{ programs: AdvisoryProgram[] }>(`/advisory/programs?include_archived=${includeArchived}`);
    return data.programs || [];
  },
  async createProgram(payload: CreateAdvisoryProgramPayload): Promise<AdvisoryProgram> {
    const data = await apiFetch<{ program: AdvisoryProgram }>("/advisory/programs", body(payload));
    return data.program;
  },
  async updateProgram(programId: string, payload: Partial<CreateAdvisoryProgramPayload> & { status?: string }): Promise<AdvisoryProgram> {
    const data = await apiFetch<{ program: AdvisoryProgram }>(`/advisory/programs/${encodeURIComponent(programId)}`, body(payload, "PATCH"));
    return data.program;
  },
  async enable(programId: string): Promise<AdvisoryProgram> {
    const data = await apiFetch<{ program: AdvisoryProgram }>(`/advisory/programs/${encodeURIComponent(programId)}/enable`, body({}));
    return data.program;
  },
  async pause(programId: string): Promise<AdvisoryProgram> {
    const data = await apiFetch<{ program: AdvisoryProgram }>(`/advisory/programs/${encodeURIComponent(programId)}/pause`, body({}));
    return data.program;
  },
  async archive(programId: string): Promise<AdvisoryProgram> {
    const data = await apiFetch<{ program: AdvisoryProgram }>(`/advisory/programs/${encodeURIComponent(programId)}/archive`, body({}));
    return data.program;
  },
  async clone(programId: string, programName?: string): Promise<AdvisoryProgram> {
    const data = await apiFetch<{ program: AdvisoryProgram }>(
      `/advisory/programs/${encodeURIComponent(programId)}/clone`,
      body({ program_name: programName }),
    );
    return data.program;
  },
  async leaderboard(sortBy = "win_rate"): Promise<AdvisoryLeaderboardRow[]> {
    const data = await apiFetch<{ leaderboard: AdvisoryLeaderboardRow[] }>(`/advisory/leaderboard?sort_by=${encodeURIComponent(sortBy)}`);
    return data.leaderboard || [];
  },
  async tradingDayDefaults(lookbackTradingDays = 10): Promise<AdvisoryTradingDayDefaults> {
    return apiFetch<AdvisoryTradingDayDefaults>(`/advisory/trading-days/defaults?lookback_trading_days=${lookbackTradingDays}`);
  },
  async activePool(programId: string): Promise<AdvisoryEpisode[]> {
    const data = await apiFetch<{ active_pool: AdvisoryEpisode[] }>(`/advisory/programs/${encodeURIComponent(programId)}/active-pool`);
    return data.active_pool || [];
  },
  async bindings(programId: string): Promise<AdvisoryStrategyBindingVersion[]> {
    const data = await apiFetch<{ bindings: AdvisoryStrategyBindingVersion[] }>(`/advisory/programs/${encodeURIComponent(programId)}/bindings`);
    return data.bindings || [];
  },
  async activeBinding(programId: string): Promise<AdvisoryStrategyBindingVersion> {
    const data = await apiFetch<{ binding: AdvisoryStrategyBindingVersion }>(`/advisory/programs/${encodeURIComponent(programId)}/bindings/active`);
    return data.binding;
  },
  async bindingDefaults(programId: string): Promise<AdvisoryBindingDefaults> {
    return apiFetch<AdvisoryBindingDefaults>(`/advisory/programs/${encodeURIComponent(programId)}/bindings/defaults`);
  },
  async applyBinding(programId: string, payload: AdvisoryBindingApplyPayload): Promise<AdvisoryBindingApplyResponse> {
    return apiFetch<AdvisoryBindingApplyResponse>(`/advisory/programs/${encodeURIComponent(programId)}/bindings/apply`, body(payload));
  },
  async reviews(programId: string, limit = 20, offset = 0): Promise<{ reviews: AdvisoryReviewDecision[]; total_count: number; limit: number; offset: number }> {
    const data = await apiFetch<{ reviews: AdvisoryReviewDecision[]; total_count?: number; limit?: number; offset?: number }>(
      `/advisory/programs/${encodeURIComponent(programId)}/reviews?limit=${encodeURIComponent(String(limit))}&offset=${encodeURIComponent(String(offset))}`,
    );
    const reviews = data.reviews || [];
    return {
      reviews,
      total_count: data.total_count ?? reviews.length,
      limit: data.limit ?? limit,
      offset: data.offset ?? offset,
    };
  },
  async returns(programId: string): Promise<{ returns: AdvisoryEpisode[]; metrics: JsonObject }> {
    return apiFetch<{ returns: AdvisoryEpisode[]; metrics: JsonObject }>(`/advisory/programs/${encodeURIComponent(programId)}/returns`);
  },
  async listVersions(programId: string, limit = 20, offset = 0): Promise<AdvisoryRecommendationListVersion[]> {
    const data = await apiFetch<{ list_versions: AdvisoryRecommendationListVersion[] }>(
      `/advisory/programs/${encodeURIComponent(programId)}/list-versions?limit=${encodeURIComponent(String(limit))}&offset=${encodeURIComponent(String(offset))}`,
    );
    return data.list_versions || [];
  },
  async listVersionDetail(listVersionId: string): Promise<AdvisoryListVersionDetail> {
    return apiFetch<AdvisoryListVersionDetail>(`/advisory/list-versions/${encodeURIComponent(listVersionId)}`);
  },
  async modelShadow(programId: string, targetTradeDate: string, priceContract: "legacy-v1" | "entry-v2" = "legacy-v1", entryListVersionId?: string): Promise<AdvisoryModelShadowResponse> {
    return apiFetch<AdvisoryModelShadowResponse>(
      `/advisory/programs/${encodeURIComponent(programId)}/model-shadow?target_trade_date=${encodeURIComponent(targetTradeDate)}&price_contract=${priceContract}${entryListVersionId ? `&entry_list_version_id=${encodeURIComponent(entryListVersionId)}` : ""}`,
    );
  },
  async economicEntryStatus(programId: string, targetTradeDate?: string): Promise<AdvisoryEconomicEntryStatus> {
    return apiFetch<AdvisoryEconomicEntryStatus>(`/advisory/programs/${encodeURIComponent(programId)}/entry-value/status${targetTradeDate ? `?target_trade_date=${encodeURIComponent(targetTradeDate)}` : ""}`);
  },
  async sectorEntryPrice(programId: string, targetTradeDate?: string, listVersionId?: string, signal?: AbortSignal): Promise<AdvisorySectorEntryDaily> {
    const query = new URLSearchParams();
    if (targetTradeDate) query.set("target_trade_date", targetTradeDate);
    if (listVersionId) query.set("list_version_id", listVersionId);
    const path = `/advisory/programs/${encodeURIComponent(programId)}/sector-entry-price${query.size ? `?${query}` : ""}`;
    if (signal?.aborted) throw new DOMException("Aborted", "AbortError");
    let read = sectorReads.get(path);
    if (!read) {
      const controller = new AbortController();
      const entry: SectorRead = { controller, readers: 0,
        promise: apiFetch<AdvisorySectorEntryDaily>(path, { signal: controller.signal }).finally(() => {
          if (sectorReads.get(path) === entry) sectorReads.delete(path);
        }) };
      read = entry;
      sectorReads.set(path, entry);
    }
    const active = read;
    active.readers += 1;
    let released = false;
    const release = () => {
      if (released) return;
      released = true;
      active.readers -= 1;
      // React strict effects may immediately subscribe again to the same identity.
      queueMicrotask(() => {
        if (active.readers === 0 && sectorReads.get(path) === active) {
          sectorReads.delete(path);
          active.controller.abort();
        }
      });
    };
    signal?.addEventListener("abort", release, { once: true });
    try { return await active.promise; }
    finally { signal?.removeEventListener("abort", release); release(); }
  },
  async economicEntryResearch(programId: string, bundleId: string, targetTradeDate: string): Promise<AdvisoryEconomicEntryResearch> {
    return apiFetch<AdvisoryEconomicEntryResearch>(`/advisory/programs/${encodeURIComponent(programId)}/entry-value/research?bundle_id=${encodeURIComponent(bundleId)}&target_trade_date=${encodeURIComponent(targetTradeDate)}`);
  },
  async forwardRuns(programId: string, limit = 20): Promise<AdvisoryForwardRun[]> {
    const data = await apiFetch<{ forward_runs: AdvisoryForwardRun[] }>(
      `/advisory/programs/${encodeURIComponent(programId)}/forward-runs?limit=${encodeURIComponent(String(limit))}`,
    );
    return data.forward_runs || [];
  },
  async forwardRunDetail(forwardRunId: string): Promise<AdvisoryForwardRunDetail> {
    return apiFetch<AdvisoryForwardRunDetail>(`/advisory/forward-runs/${encodeURIComponent(forwardRunId)}`);
  },
  async forwardModelMetrics(programId: string): Promise<AdvisoryForwardModelMetrics> {
    return apiFetch<AdvisoryForwardModelMetrics>(
      `/advisory/programs/${encodeURIComponent(programId)}/forward-model-metrics`,
    );
  },
  async previewReview(programId: string, payload: AdvisoryReviewPayload): Promise<AdvisoryReviewResult> {
    const data = await apiFetch<{ review: AdvisoryReviewResult }>(`/advisory/programs/${encodeURIComponent(programId)}/reviews/preview`, body(payload));
    return data.review;
  },
  async runReview(programId: string, payload: AdvisoryReviewPayload): Promise<AdvisoryReviewResult> {
    const data = await apiFetch<{ review: AdvisoryReviewResult }>(`/advisory/programs/${encodeURIComponent(programId)}/reviews/run`, body(payload));
    return data.review;
  },
  async replay(programId: string, payload: JsonObject): Promise<JsonObject> {
    const data = await apiFetch<{ replay: JsonObject }>(`/advisory/programs/${encodeURIComponent(programId)}/replay`, body(payload));
    return data.replay;
  },
  async qualityReport(records: JsonObject[], minBucketSize = 30): Promise<AdvisoryQualityReport> {
    const data = await apiFetch<{ report: AdvisoryQualityReport }>("/advisory/quality-report", body({ records, min_bucket_size: minBucketSize }));
    return data.report;
  },
  async reviewPreview(payload: AdvisoryReviewPreviewPayload): Promise<JsonObject[]> {
    const data = await apiFetch<{ records: JsonObject[] }>(
      "/selection-center/advisory/multi-package-review/preview",
      body(payload),
    );
    return data.records || [];
  },
  async watchlistCategories(): Promise<WatchlistCategory[]> {
    return apiFetch<WatchlistCategory[]>("/watchlist/categories");
  },
  async createWatchlistCategory(name: string, description?: string | null): Promise<WatchlistCategory> {
    const data = await apiFetch<{ id: number }>("/watchlist/categories", body({ name, description: description ?? null }));
    return { id: data.id, name, description: description ?? null };
  },
  async addWatchlistItems(codes: string[], categoryId: number): Promise<WatchlistBulkAddResponse> {
    return apiFetch<WatchlistBulkAddResponse>(
      "/watchlist/items/bulk-add",
      body({ codes, category_id: categoryId, on_conflict: "ignore" }),
    );
  },
  async tdxAvailable(): Promise<boolean> {
    const data = await apiFetch<{ available: boolean }>("/tdx-blocks/available");
    return data.available;
  },
  async tdxSyncFromCategory(categoryName: string): Promise<{ name: string; display_name: string; count: number; codes: string[] }> {
    return apiFetch(
      "/tdx-blocks/sync-from-category",
      body({ category_name: categoryName }),
    );
  },
};
