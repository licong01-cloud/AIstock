import { expect, test, type Page, type Route } from "@playwright/test";
import { advisoryApi, SELECTION_CONTROLS_VERSION, type AdvisoryEntryPrice } from "../../src/lib/api/advisory";
import { editPhase2PositionControls, manualBan, mockSw2Directory, selectionControlsReadback } from "./selection-controls-fixtures";

test("M1 snapshot client coalesces same identity and one cancelled reader cannot abort another", async () => {
  const original = globalThis.fetch;
  let calls = 0;
  let release!: () => void;
  let sharedSignal: AbortSignal | undefined;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  globalThis.fetch = async (_input, init) => {
    calls += 1;
    sharedSignal = init?.signal as AbortSignal;
    await gate;
    return new Response(JSON.stringify({ status: "NOT_CAPTURED" }));
  };
  try {
    const first = new AbortController();
    const second = new AbortController();
    const a = advisoryApi.sectorEntryPrice("unit-coalesce", "2026-08-28", "list", first.signal);
    const b = advisoryApi.sectorEntryPrice("unit-coalesce", "2026-08-28", "list", second.signal);
    expect(calls).toBe(1);
    first.abort();
    await Promise.resolve();
    expect(sharedSignal?.aborted).toBe(false);
    release();
    const values = await Promise.all([a, b]);
    expect(values.every((value) => value.status === "NOT_CAPTURED")).toBe(true);
    await advisoryApi.sectorEntryPrice("unit-coalesce", "2026-08-28", "list");
    expect(calls).toBe(2); // A later refresh performs a fresh DB GET.
  } finally { release(); globalThis.fetch = original; }
});

for (const [state, text] of [
  ["ACCEPTABLE_PRICE_SET", "9.95～9.96 CNY"],
  ["NO_ACCEPTABLE_PRICE", "未知节点不能判为不适合"],
  ["UNKNOWN_INPUT_OR_SUPPORT", "不能判为不推荐"],
  ["NOT_CONFIGURED", "不代表没有可盈利股票"],
  ["NOT_CAPTURED", "尚无已保存的价格区间"],
  ["GENERATING", "后台正在计算并保存价格区间"],
  ["FAILED", "后台将按调度重试"],
  ["MODEL_INPUT_INCOMPATIBLE", "不在此 M1 模型的适用范围"],
  ["IDENTITY_CONFLICT", "M1原名单、价格字段或角色不一致"],
] as const) {
  test(`M1 sector entry original-list presentation distinguishes ${state}`, async ({ page }) => {
    await mockShellApis(page);
    const accepted = state === "ACCEPTABLE_PRICE_SET";
    const unfinished = ["NOT_CAPTURED", "GENERATING", "FAILED", "MODEL_INPUT_INCOMPATIBLE"].includes(state);
    const sector: JsonObject = state === "NOT_CONFIGURED" ? {} : unfinished ? {
      status: state, candidates: [], unmodeled_items: [],
    } : {
      status: "COMPUTED", decision_date: "2026-06-04", target_date: "2026-06-05", model_sha256: "a".repeat(64),
      bundle_sha256: "b".repeat(64), config_sha256: "c".repeat(64), projection_sha256: "d".repeat(64),
      source_review_policy_sha256: "e".repeat(64), model_parent_policy_identity: "f".repeat(64), model_value_policy_identity: "a".repeat(64),
      candidate_receipt: { program_id: state === "IDENTITY_CONFLICT" ? "foreign" : PROGRAM_ID, binding_version_id: "unit-binding",
        list_version_id: "unit-list", review_run_id: "unit-review", selection_run_id: "unit-run", decision_date: "2026-06-04",
        target_date: "2026-06-05", candidate_scope: "ORIGINAL_PUBLISHED_TOP20", native_receipt_created: false,
        candidate_count: 1, original_list_item_count: 2, candidate_roster_sha256: "b".repeat(64),
        source_policy_state: "DECLARED_ORIGINAL", source_review_policy_sha256: "e".repeat(64), source_evidence: "UI_PRESENTATION_ONLY",
        universe_selection: { mode: "stock_universe", pool_ids: [] } },
      candidates: [{ instrument: "000001.SZ", selection_effective_rank: 1, status: state === "IDENTITY_CONFLICT" ? "UNKNOWN_INPUT_OR_SUPPORT" : state,
        legal_node_count: 8, unknown_node_count: state === "UNKNOWN_INPUT_OR_SUPPORT" || state === "IDENTITY_CONFLICT" ? 8 : 2,
        intervals: accepted ? [{ low_cny: 9.95, high_cny: 9.96, tick_cny: .01, node_count: 2, expected_net_bps_min: 20,
          expected_net_bps_max: 30, downside_q90_bps_max: 200 }, { low_cny: 9.98, high_cny: 9.99, tick_cny: .01, node_count: 2,
          expected_net_bps_min: 18, expected_net_bps_max: 28, downside_q90_bps_max: 220 }] : [] }],
      unmodeled_items: [{ instrument: "600001.SH", rank: 21, action: "WATCH", reason_code: "OUTSIDE_MODEL_TOP20_SCOPE" }],
    };
    const { calls } = await mockAdvisoryApis(page, { sectorEntryDaily: sector });
    await page.goto("/paper-v2/advisory/manage");
    const card = page.getByTestId("advisory-sector-entry-price");
    await expect(card).toContainText(text);
    await expect(card).toContainText("不保证成交或盈利");
    if (accepted) {
      await expect(card).toContainText("9.98～9.99 CNY");
      await expect(card).toContainText("模型范围外/非买入候选 1 项");
    }
    expect(calls.filter((call) => call.includes("/sector-entry-price")).every((call) => call.startsWith("GET "))).toBe(true);
  });
}

test("M1 sector entry original-list presentation discards late previous-list response", async ({ page }) => {
  await mockShellApis(page);
  const oldList = publishedListVersion("2026-06-10", "2026-06-09");
  const nextList = publishedListVersion("2026-06-09", "2026-06-08");
  await mockAdvisoryApis(page, { initialListVersions: [oldList, nextList] });
  let releaseOld!: () => void;
  let observedOld!: () => void;
  const release = new Promise<void>((resolve) => { releaseOld = resolve; });
  const observed = new Promise<void>((resolve) => { observedOld = resolve; });
  await page.route("**/api/v1/advisory/programs/*/sector-entry-price*", async (route) => {
    const url = new URL(route.request().url());
    const id = url.searchParams.get("list_version_id");
    const result: JsonObject = { ok: true, schema_version: "economic_sector_daily_service_v1", model_family: "M1_SECTOR_PRICE_VALUE_V1",
      program_id: PROGRAM_ID, requested_target_date: url.searchParams.get("target_trade_date"), requested_list_version_id: id,
      decision_use: "NAVIGATION_ONLY", deployable: false, economic_effectiveness: "NOT_CONFIRMED", fit_count: 0,
      database_written: false, outcomes_read: false, package_qualification_rechecked: false,
      status: "NOT_CONFIGURED", candidates: [], unmodeled_items: [] };
    if (id === oldList.list_version_id) { observedOld(); await release; }
    if (id === nextList.list_version_id) Object.assign(result, {
      status: "NO_CANDIDATES", decision_date: "2026-06-08", target_date: "2026-06-09",
      source_review_policy_sha256: null, model_sha256: "a".repeat(64), bundle_sha256: "b".repeat(64),
      config_sha256: "c".repeat(64), projection_sha256: "d".repeat(64), model_parent_policy_identity: "e".repeat(64),
      model_value_policy_identity: "f".repeat(64), candidate_receipt: { program_id: PROGRAM_ID, list_version_id: id,
        binding_version_id: "unit-binding", selection_run_id: "unit-run", review_run_id: "unit-review",
        candidate_scope: "ORIGINAL_PUBLISHED_TOP20", native_receipt_created: false, decision_date: "2026-06-08",
        target_date: "2026-06-09", candidate_count: 0, original_list_item_count: 0,
        candidate_roster_sha256: "a".repeat(64), source_review_policy_sha256: null },
    });
    return json(route, result);
  });
  try {
    await page.goto("/paper-v2/advisory/manage");
    await observed;
    await page.getByTestId(`advisory-view-list-version-${nextList.list_version_id}`).click();
    const card = page.getByTestId("advisory-sector-entry-price");
    await expect(card).toContainText("NO_CANDIDATES");
    releaseOld();
    // The old fetch is now aborted; there need not be an HTTP response event.
    await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    await expect(card).toContainText("NO_CANDIDATES");
    await expect(card).not.toContainText("NOT_CONFIGURED");
    await expect(card.getByRole("alert")).toHaveCount(0);
  } finally { releaseOld(); }
});

for (const [state, text] of [
  ["NO_ACCEPTABLE_PRICE", "已知条件下无合适价格"],
  ["PARTIAL_UNKNOWN", "仍有未知条件"],
  ["UNAVAILABLE", "不能视为不推荐"],
] as const) {
  test(`economic entry read-only research distinguishes ${state} without legacy ranking`, async ({ page }) => {
    const bundle = "adveserve_" + "a".repeat(24);
    await mockShellApis(page);
    const { calls } = await mockAdvisoryApis(page, {
      modelShadowByProgramId: { [PROGRAM_ID]: { status: "MODEL_UNAVAILABLE", candidates: [], shortlist_count: 0,
        candidate_count: 0, baselines: {}, hmm_unavailable: [], reason_code: "UNIT_LEGACY_UNAVAILABLE", price_range: null } },
      economicEntryResearch: { status: "RESEARCH_NAVIGATION", program_id: PROGRAM_ID, bundle_id: bundle,
        target_date: "2025-01-29", decision_date: "2025-01-28", evidence_state: "RESEARCH_NAVIGATION", decision_use: "NAVIGATION_ONLY", deployable: false,
        advice: [{ schema_version: "economic_entry_daily_projection_v1", role: "ENTRY_VALUE", objective_contract: "RISK_MANAGED_ADVISORY",
          decision_use: "NAVIGATION_ONLY", deployable: false, evidence_state: "RESEARCH_NAVIGATION", role_binding_sha256: null, recommendation_status: state,
          availability: state === "NO_ACCEPTABLE_PRICE" ? "COMPLETE" : state === "UNAVAILABLE" ? "UNAVAILABLE" : "PARTIAL",
          reason_code: null, prediction_input: { program_id: PROGRAM_ID, instrument: "000001.SZ", decision_date: "2025-01-28",
            binding_version_id: "unit-only-binding", run_id: null, list_id: null, restored_cohort_sha256: "e".repeat(64), selection_rank: 1,
            captured_at: "2026-10-02T00:00:00Z",
            target_date: "2025-01-29", source_evidence: "RECOVERED_LIMITED", evidence_level: "HISTORICAL_REPLAY", evidence_limitations: ["unit-only presentation fixture"] },
          acceptable_price_intervals: [], node_status_counts: {
            REJECTED: state === "UNAVAILABLE" ? 0 : 1, OUT_OF_SUPPORT: state === "NO_ACCEPTABLE_PRICE" ? 0 : state === "UNAVAILABLE" ? 2 : 1 },
          query_node_count: state === "NO_ACCEPTABLE_PRICE" ? 1 : 2,
          risk_budget: { maximum_loss_bps: 800, reference_use: "FIXED_RESEARCH_STOP_REFERENCE" }, model_bundle_sha256: "b".repeat(64),
          original_advice_sha256: "c".repeat(64), projection_sha256: "d".repeat(64) }] },
    });
    await page.goto("/paper-v2/advisory/manage");
    const card = page.getByTestId("advisory-economic-entry-value");
    await expect(card.getByTestId("economic-entry-role-status")).toContainText("NOT_CONFIGURED");
    await card.locator("summary").filter({ hasText: "只读查看" }).click();
    await page.getByLabel("经济价格研究bundle").fill(bundle);
    await page.getByLabel("经济价格研究目标日").fill("2025-01-29");
    await card.getByRole("button", { name: "读取探索产物" }).click();
    await expect(card.getByTestId("economic-entry-research-result")).toContainText(text);
    await expect(card).toContainText("不用于实盘");
    expect(calls.filter((call) => call.includes("/entry-value/")).every((call) => call.startsWith("GET "))).toBe(true);
  });
}

for (const state of ["PUBLISHED", "STALE", "IDENTITY_CONFLICT"] as const) {
  test(`economic entry qualified presentation distinguishes ${state}`, async ({ page }) => {
    // Presentation-only fixture, never real confirmation or activation evidence.
    await mockShellApis(page);
    const roleSha = "a".repeat(64);
    const status = state === "IDENTITY_CONFLICT" ? "PUBLISHED" : state;
    const economicStatus: JsonObject = {
      status, evidence_state: "CONFIRMED_ENTRY_VALUE", deployable: status === "PUBLISHED", decision_use: "ADVISORY_ONLY",
      automatic_capture_enabled: true, qualification_gaps: [], role_binding_sha256: roleSha, pointer_sha256: "b".repeat(64),
      bundle_id: "advecserve_" + "c".repeat(24), binding_version_id: "unit-only-binding", original_batch_sha256: "d".repeat(64),
      reason_code: status === "STALE" ? "D_ADVICE_EXPIRED_AT_T_OPEN" : null,
      advice: [{ schema_version: "economic_entry_daily_projection_v1", role: "ENTRY_VALUE", objective_contract: "RISK_MANAGED_ADVISORY",
        evidence_state: "CONFIRMED_ENTRY_VALUE", deployable: true, decision_use: "ADVISORY_ONLY", role_binding_sha256: state === "IDENTITY_CONFLICT" ? "f".repeat(64) : roleSha,
        recommendation_status: "ACCEPTABLE_PRICE_SET", availability: "PARTIAL", reason_code: null,
        prediction_input: { program_id: PROGRAM_ID, binding_version_id: "unit-only-binding", run_id: "unit-only-run", list_id: "unit-only-list",
          instrument: "000001.SZ", selection_rank: 1, restored_cohort_sha256: null, decision_date: "2026-06-08", target_date: "2026-06-09",
          captured_at: "2026-06-08T17:00:00+08:00", source_evidence: "NATIVE_COMPLETE", evidence_level: "PROSPECTIVE_INPUT", evidence_limitations: ["unit-only presentation fixture"] },
        acceptable_price_intervals: [{ minimum_cny: 9.95, maximum_cny: 9.97, grid_step_cny: .01, node_count: 3,
          expected_net_return_min_bps: 30, expected_net_return_max_bps: 45, entry_net_max_loss_q90_max_bps: 200 }],
        node_status_counts: { ACCEPTABLE: 3, OUT_OF_SUPPORT: 1 }, query_node_count: 4,
        risk_budget: { maximum_loss_bps: 800, reference_use: "EXPLICIT_BUSINESS_CONFIGURATION", configuration_sha256: "e".repeat(64) },
        model_bundle_sha256: "b".repeat(64), original_advice_sha256: "c".repeat(64), projection_sha256: "d".repeat(64) }],
    };
    const { calls } = await mockAdvisoryApis(page, { economicEntryStatus: economicStatus });
    await page.goto("/paper-v2/advisory/manage");
    const card = page.getByTestId("advisory-economic-entry-value");
    if (state === "IDENTITY_CONFLICT") {
      await expect(card.getByTestId("economic-entry-status-error")).toContainText("身份或证据不一致");
      await expect(card).not.toContainText("9.95");
      const validRow: JsonObject = { ...(economicStatus.advice as JsonObject[])[0], role_binding_sha256: roleSha };
      const interval = (validRow.acceptable_price_intervals as JsonObject[])[0];
      // Reuse the same presentation fixture: contradictory economics/counts and empty
      // PUBLISHED must fail closed, without adding another fixture or research trial.
      for (const advice of [
        [],
        [{ ...validRow, acceptable_price_intervals: [{ ...interval, expected_net_return_min_bps: -1 }] }],
        [{ ...validRow, node_status_counts: { ACCEPTABLE: 3, INVENTED_STATE: 1 } }],
      ]) {
        economicStatus.advice = advice;
        await page.reload();
        await expect(card.getByTestId("economic-entry-status-error")).toContainText("身份或证据不一致");
        await expect(card).not.toContainText("9.95");
      }
    } else {
      await expect(card.getByTestId("economic-entry-role-status")).toContainText(state);
      await expect(card).toContainText("9.95～9.97 CNY");
      if (state === "STALE") await expect(card).toContainText("不能作为当前买入建议");
    }
    expect(calls.filter((call) => call.includes("/entry-value/")).every((call) => call.startsWith("GET "))).toBe(true);
  });
}

type JsonObject = Record<string, unknown>;

const PROGRAM_ID = "adv_codex_smoke_20260604";
const REVIEW_COUNT = 35;
const OUTCOME_HORIZONS = [1, 3, 5, 10, 20] as const;
const ACTIVE_SORT_COLUMNS = [
  "symbol",
  "status",
  "signal_date",
  "effective_entry_date",
  "entry_price",
  "entry_rank",
  "current_rank",
  "holding_trading_days",
  "return_bps",
  "max_drawdown_bps",
  "price_quality_status",
  "exit_reason",
];

function outcomeCandidate(symbol: string) {
  return {
    symbol,
    horizons: OUTCOME_HORIZONS.map((horizon) => ({
      horizon_days: horizon,
      excess_return_q10: -horizon / 2000,
      excess_return_q50: horizon / 1000,
      excess_return_q90: horizon / 500,
      positive_probability: 0.6,
      signal_survival_probability: 0.55,
      path_mfe_q50: horizon / 800,
      path_mfe_q90: horizon / 400,
      path_mae_loss_q50: horizon / 1600,
      path_mae_loss_q90: horizon / 800,
    })),
    holding_period: {
      probabilities: { "1": 0.1, "3": 0.2, "5": 0.4, "10": 0.2, "20": 0.1 },
      mode_days: 5,
      range_low_days: 3,
      range_high_days: 10,
    },
  };
}

function calibratedOutcomeCandidate(symbol: string) {
  const candidate = outcomeCandidate(symbol);
  return {
    ...candidate,
    horizons: candidate.horizons.map((row) => ({
      ...row,
      excess_return_calibrated_q10: row.excess_return_q10 - 0.01,
      excess_return_calibrated_q50: row.excess_return_q50,
      excess_return_calibrated_q90: row.excess_return_q90 + 0.01,
      positive_probability_calibrated: 0.64,
      signal_survival_probability_calibrated: 0.58,
      path_mfe_calibrated_q50: row.path_mfe_q50,
      path_mfe_calibrated_q90: row.path_mfe_q90 + 0.02,
      path_mae_loss_calibrated_q50: row.path_mae_loss_q50,
      path_mae_loss_calibrated_q90: row.path_mae_loss_q90 + 0.02,
      positive_probability_calibration_state: "CALIBRATED",
      signal_survival_probability_calibration_state: "CALIBRATED",
      return_interval_calibration_state: "CALIBRATED",
      path_mfe_calibration_state: "CALIBRATED",
      path_mae_loss_calibration_state: "CALIBRATED",
    })),
    holding_period: { ...candidate.holding_period, calibration_state: "UNCALIBRATED" },
  };
}

function priceRangeCandidate(symbol: string) {
  return {
    symbol,
    status: "EXPERIMENTAL_SHADOW",
    availability_status: "AVAILABLE",
    projection_condition: "NEXT_TRADING_DAY_VALID_OPEN_AT_PREDICTED_ENTRY_MID",
    decision_reference_price: 10,
    decision_price_trade_date: "2026-08-12",
    target_raw_price_multiplier: 1,
    entry_price_range: { condition: "NEXT_TRADING_DAY_VALID_OPEN" as const, low: 9.9, mid: 10, high: 10.1 },
    calibrated_entry_price_range: null,
    entry_gap_calibration: {
      state: "UNCALIBRATED",
      method: null,
      delta: null,
      nominal_coverage: 0.8,
    },
    take_profit_price: { low: 11.1, high: 12.1, horizon_trade_days: 5 },
    protective_price: {
      status: "AVAILABLE_CONDITIONAL_ON_POLICY_ACTIVATION",
      policy_activation_price: 11.8,
      model_peak_low: 11.1,
      model_peak_high: 12.1,
      floor_low: 10.4,
      floor_high: 11.4,
    },
    stop_loss_price: { status: "AVAILABLE", low: 9.2, high: 9.6, hard_stop_price: 9.2 },
    tick_size: 0.01,
    regulatory_price_range: {
      status: "LIMITED" as const,
      low: 9,
      high: 11,
      rule_id: "MAIN_10PCT_V1",
      source: "DECISION_TIME_BOARD_ST_RULE" as const,
    },
    review_policy: {
      review_policy_sha256: "review_hash",
      stop_loss_bps: 800,
      take_profit_bps: 1800,
      trailing_stop_bps: 700,
      take_profit_mode: "trailing",
    },
    reason_code: null,
    message: null,
  };
}

function calibratedPriceRangeCandidate(symbol: string) {
  return {
    ...priceRangeCandidate(symbol),
    calibrated_entry_price_range: {
      condition: "NEXT_TRADING_DAY_VALID_OPEN" as const,
      low: 9.8,
      mid: 10,
      high: 10.2,
    },
    entry_gap_calibration: {
      state: "CALIBRATED" as const,
      method: "CQR_CENTRAL_80_NONNEGATIVE_EXPANSION",
      delta: 0.01,
      nominal_coverage: 0.8,
    },
  };
}

function forwardPredictionPayload(): JsonObject {
  return {
    status: "EXPERIMENTAL_SHADOW",
    calibration_state: "NOT_APPLICABLE_RANKING_SCORE",
    program_id: PROGRAM_ID,
    binding_version_id: activeBinding.binding_version_id,
    package_id: "pkg_codex_smoke",
    manifest_sha256: "a".repeat(64),
    decision_as_of_trade_date: "2026-08-12",
    target_trade_date: "2026-08-13",
    selection_runtime_semantics_hash: "b".repeat(64),
    model_version: "advmreq_forward",
    bundle_id: "bundle_forward",
    feature_schema_version: "advisory_feature_schema_v1",
    candidate_count: 2,
    shortlist_count: 2,
    candidates: [
      { symbol: "000002.SZ", selection_effective_rank: 2, selection_score: 0.6, advisory_model_rank: 1, advisory_model_score: 0.9, is_top5: true, top_feature_contributions: [] },
      { symbol: "000001.SZ", selection_effective_rank: 1, selection_score: 0.8, advisory_model_rank: 2, advisory_model_score: 0.8, is_top5: true, top_feature_contributions: [] },
    ],
    baselines: {},
    hmm_unavailable: [],
    outcome: {
      status: "EXPERIMENTAL_SHADOW",
      calibration_state: "UNCALIBRATED",
      outcome_bundle_id: "outcome_forward",
      parent_bundle_id: "bundle_forward",
      model_version: "advoutreq_forward",
      horizons: OUTCOME_HORIZONS,
      candidates: [outcomeCandidate("000002.SZ"), outcomeCandidate("000001.SZ")],
      reason_code: null,
      message: null,
    },
    price_range: {
      schema_version: "advisory_daily_price_envelope_v1",
      objective_contract: "RISK_MANAGED_ADVISORY",
      status: "EXPERIMENTAL_SHADOW",
      availability_status: "AVAILABLE",
      decision_as_of_trade_date: "2026-08-12",
      target_trade_date: "2026-08-13",
      calibration_state: "UNCALIBRATED",
      nominal_coverage: 0.8,
      package_id: "pkg_codex_smoke",
      package_manifest_sha256: "a".repeat(64),
      style_profile_hash: "b".repeat(64),
      price_range_bundle_id: "price_forward",
      parent_bundle_id: "bundle_forward",
      outcome_bundle_id: "outcome_forward",
      model_version: "advprreq_forward",
      price_basis: "UNADJUSTED_CNY_DECISION_CLOSE",
      review_policy_sha256: "c".repeat(64),
      source_bundle_schema_version: "advisory_price_range_bundle_v1",
      entry_admission_model_status: "RETIRED_NON_IDENTIFIABLE",
      candidates: [priceRangeCandidate("000002.SZ"), priceRangeCandidate("000001.SZ")],
      reason_code: null,
      message: null,
    },
    reason_code: null,
    message: null,
  };
}

const program = {
  program_id: PROGRAM_ID,
  program_name: "codex_smoke_20260604",
  status: "PAUSED",
  target_count: 20,
  package_mode: "single_package",
  package_ids: ["pkg_codex_smoke"],
  package_weights: { pkg_codex_smoke: 1 },
  review_policy: {},
  review_policy_sha256: "review_hash",
  entry_price_basis: "next_open_executable",
  exit_price_basis: "next_open_executable",
  review_schedule: { mode: "daily" },
  version: 1,
  enabled_since: "2026-06-04T11:16:00+08:00",
  last_review_status: "SUCCEEDED",
  latest_review_trade_date: "2026-06-03",
};


const selectablePackages = [
  {
    package_id: "pkg_codex_smoke",
    package_name: "Codex Smoke Top20",
    package_version: "v1",
    package_status: "ACTIVE",
    source_type: "qe_experiment",
    source_id: "qe_codex_smoke",
    manifest_sha256: "sha_codex_smoke",
    alpha_mode: "alphas158",
    alpha_count: 158,
    portfolio_topk: 20,
    metrics_summary: { ic: 0.06 },
    asset_eligibility: {},
    model_state: {},
    selection_health: { status: "RUNNABLE" },
    latest_selection_run: {
      run_id: "sel_codex_smoke_20260605",
      mode: "SINGLE_PACKAGE",
      trade_date: "2026-06-05",
      data_source: "DB_HISTORICAL",
      status: "SUCCEEDED",
      candidate_count: 20,
      completed_at: "2026-06-05T18:00:00+08:00",
    },
  },
  {
    package_id: "pkg_second_candidate",
    package_name: "Second Candidate Package",
    package_version: "v2",
    package_status: "ACTIVE",
    source_type: "qe_evolution_loop",
    source_id: "qe_second",
    manifest_sha256: "sha_second",
    alpha_mode: "custom",
    alpha_count: 12,
    portfolio_topk: 20,
    metrics_summary: {},
    asset_eligibility: {},
    model_state: {},
    selection_health: { status: "RUNNABLE" },
    latest_selection_run: null,
  },
];

const activePool = [
  {
    episode_id: "episode_002",
    program_id: PROGRAM_ID,
    symbol: "000002.SZ",
    stock_name: "万科A",
    status: "ACTIVE",
    signal_date: "2026-05-29",
    effective_entry_date: "2026-06-01",
    entry_price: 12.34,
    entry_price_basis: "next_open_executable",
    entry_rank: 2,
    current_rank: 1,
    holding_trading_days: 3,
    return_bps: 350,
    max_drawdown_bps: -120,
    price_quality_status: "OK",
    exit_reason: null,
  },
  {
    episode_id: "episode_001",
    program_id: PROGRAM_ID,
    symbol: "000001.SZ",
    stock_name: "平安银行",
    status: "ACTIVE",
    signal_date: "2026-05-28",
    effective_entry_date: "2026-05-29",
    entry_price: 10.2,
    entry_price_basis: "next_open_executable",
    entry_rank: 1,
    current_rank: 3,
    holding_trading_days: 4,
    return_bps: -120,
    max_drawdown_bps: -300,
    price_quality_status: "WARN",
    exit_reason: null,
  },
  {
    episode_id: "episode_003",
    program_id: PROGRAM_ID,
    symbol: "000003.SZ",
    stock_name: "测试三号",
    status: "ACTIVE",
    signal_date: "2026-06-02",
    effective_entry_date: "2026-06-03",
    entry_price: 8.88,
    entry_price_basis: "next_open_executable",
    entry_rank: 3,
    current_rank: 2,
    holding_trading_days: 1,
    return_bps: 80,
    max_drawdown_bps: -40,
    price_quality_status: "OK",
    exit_reason: null,
  },
];

const reviews = Array.from({ length: REVIEW_COUNT }, (_, index) => ({
  symbol: `000${String(index + 1).padStart(3, "0")}.SZ`,
  stock_name: `复评股票${index + 1}`,
  action: index % 5 === 0 ? "EXIT" : "HOLD",
  reason_code: index % 5 === 0 ? "TAKE_PROFIT" : "KEEP_TOPK",
  review_status: "SUCCEEDED",
  trade_date: `2026-06-${String(3 - (index % 3)).padStart(2, "0")}`,
  episode_id: `episode_review_${index}`,
  rank: index + 1,
  score: 100 - index,
  return_bps: index % 2 === 0 ? 120 : -80,
}));

const activeBinding = {
  binding_version_id: "advb_active_20260604",
  program_id: PROGRAM_ID,
  program_version: 1,
  package_mode: "single_package",
  package_ids: ["pkg_codex_smoke"],
  package_weights: { pkg_codex_smoke: 1 },
  fusion_method: null,
  package_set_hash: "pkg_hash",
  fusion_policy_sha256: null,
  runtime_config_json: { universe_selection: { mode: "stock_universe", pool_ids: [] } },
  universe_selection: { mode: "stock_universe", pool_ids: [] },
  effective_from_trade_date: null,
  effective_to_trade_date: null,
  activation_status: "ACTIVE",
  activation_reason: "initial advisory program binding",
  source_replay_run_id: null,
  created_by: "codex",
  created_at: "2026-06-04T11:16:00+08:00",
  activated_at: "2026-06-04T11:16:00+08:00",
};

const listVersions = [
  {
    list_version_id: "advlv_20260605",
    program_id: PROGRAM_ID,
    binding_version_id: activeBinding.binding_version_id,
    review_run_id: "advrun_20260605",
    trade_date: "2026-06-05",
    previous_list_version_id: "advlv_20260604",
    version_status: "PUBLISHED",
    target_count: 20,
    active_count: 20,
    entered_count: 2,
    held_count: 17,
    exited_count: 1,
    waiting_count: 0,
    changed_count: 3,
    turnover_rate: 0.15,
    overlap_rate: 0.85,
    target_trade_date: "2026-06-05",
    selection_as_of_trade_date: "2026-06-04",
    summary_json: {
      advisory_date_context: {
        target_trade_date: "2026-06-05",
        selection_as_of_trade_date: "2026-06-04",
      },
    },
    created_at: "2026-06-05T18:10:00+08:00",
  },
  {
    list_version_id: "advlv_20260604",
    program_id: PROGRAM_ID,
    binding_version_id: activeBinding.binding_version_id,
    review_run_id: "advrun_20260604",
    trade_date: "2026-06-04",
    previous_list_version_id: null,
    version_status: "PUBLISHED",
    target_count: 20,
    active_count: 20,
    entered_count: 20,
    held_count: 0,
    exited_count: 0,
    waiting_count: 0,
    changed_count: 20,
    turnover_rate: 1,
    overlap_rate: null,
    target_trade_date: "2026-06-04",
    selection_as_of_trade_date: "2026-06-03",
    summary_json: {
      advisory_date_context: {
        target_trade_date: "2026-06-04",
        selection_as_of_trade_date: "2026-06-03",
      },
    },
    created_at: "2026-06-04T18:10:00+08:00",
  },
];

const listItems = [
  {
    list_item_id: "advli_hold_000001",
    list_version_id: "advlv_20260605",
    program_id: PROGRAM_ID,
    binding_version_id: activeBinding.binding_version_id,
    episode_id: "episode_001",
    symbol: "000001.SZ",
    stock_name: "平安银行",
    item_state: "ACTIVE",
    action: "HOLD",
    previous_action: "ENTER",
    rank: 3,
    score: 0.73,
    previous_rank: 1,
    previous_score: 0.91,
    entry_price: 10.2,
    exit_price: null,
    price_basis: "next_open_executable",
    effective_trade_date: "2026-06-06",
    reason_code: "KEEP_TOPK",
    operation_advice_json: { advice_type: "HOLD", human_label: "keep in list", reason_summary: "KEEP_TOPK" },
    component_scores_json: {},
    evidence_json: {},
    created_at: "2026-06-05T18:10:00+08:00",
  },
  {
    list_item_id: "advli_exit_000099",
    list_version_id: "advlv_20260605",
    program_id: PROGRAM_ID,
    binding_version_id: activeBinding.binding_version_id,
    episode_id: "episode_exit",
    symbol: "000099.SZ",
    stock_name: "退出样本",
    item_state: "EXITED",
    action: "EXIT",
    previous_action: "HOLD",
    rank: 49,
    score: 0.12,
    previous_rank: 18,
    previous_score: 0.56,
    entry_price: 9.8,
    exit_price: 10.8,
    price_basis: "next_open_executable",
    effective_trade_date: "2026-06-06",
    reason_code: "TAKE_PROFIT",
    operation_advice_json: { advice_type: "EXIT", human_label: "exit from list", reason_summary: "TAKE_PROFIT" },
    component_scores_json: {},
    evidence_json: {},
    created_at: "2026-06-05T18:10:00+08:00",
  },
];

const initialListVersion = {
  list_version_id: "advlv_initial_20260608",
  program_id: PROGRAM_ID,
  binding_version_id: activeBinding.binding_version_id,
  review_run_id: "advrun_initial_20260608",
  trade_date: "2026-06-08",
  previous_list_version_id: null,
  version_status: "PUBLISHED",
  target_count: 20,
  active_count: 1,
  entered_count: 1,
  held_count: 0,
  exited_count: 0,
  waiting_count: 0,
  changed_count: 1,
  turnover_rate: 1,
  overlap_rate: null,
  target_trade_date: "2026-06-08",
  selection_as_of_trade_date: "2026-06-05",
  summary_json: {
    advisory_date_context: {
      target_trade_date: "2026-06-08",
      selection_as_of_trade_date: "2026-06-05",
    },
  },
  created_at: "2026-06-08T18:10:00+08:00",
};

function publishedListVersion(tradeDate: string, selectionAsOfDate: string, previousListVersionId: string | null = null): JsonObject {
  const suffix = tradeDate.replaceAll("-", "");
  return {
    ...initialListVersion,
    list_version_id: `advlv_${suffix}`,
    review_run_id: `advrun_${suffix}`,
    trade_date: tradeDate,
    target_trade_date: tradeDate,
    selection_as_of_trade_date: selectionAsOfDate,
    previous_list_version_id: previousListVersionId,
    summary_json: {
      advisory_date_context: {
        target_trade_date: tradeDate,
        selection_as_of_trade_date: selectionAsOfDate,
      },
    },
    created_at: `${tradeDate}T18:10:00+08:00`,
  };
}

const initialListItems = [
  {
    ...listItems[0],
    list_item_id: "advli_initial_000001",
    list_version_id: "advlv_initial_20260608",
    action: "ENTER",
    previous_action: null,
    operation_advice_json: { advice_type: "ENTER", human_label: "initial enter", reason_summary: "INITIAL_TOPK" },
  },
];

const returns = activePool.map((row, index) => ({
  ...row,
  status: index === 0 ? "EXITED" : row.status,
  exit_reason: index === 0 ? "TAKE_PROFIT" : null,
  is_win: row.return_bps > 0,
}));

test("Advisory return history bounds rendered rows without dropping records or issuing requests", async ({ page }) => {
  await mockShellApis(page);
  const history = Array.from({ length: 164 }, (_, index) => ({
    ...returns[index % returns.length], episode_id: `history-${index}`, stock_name: `历史样本${index}`,
  }));
  const { calls } = await mockAdvisoryApis(page, { returnsByProgramId: { [PROGRAM_ID]: history } });
  await page.goto("/paper-v2/advisory/manage");
  const section = page.locator("section").filter({ has: page.getByRole("heading", { name: "Episode 收益与胜率证据", exact: true }) });
  const rows = section.locator("tbody tr");
  await expect(rows).toHaveCount(25);
  await expect(section).toContainText("共 164 条");
  const returnCalls = calls.filter((call) => call.endsWith("/returns")).length;
  for (let offset = 0; offset < history.length; offset += 25) {
    await expect(rows).toHaveCount(Math.min(25, history.length - offset));
    for (let i = 0; i < Math.min(25, history.length - offset); i++) {
      await expect(rows.nth(i).locator("td strong").first()).toHaveText(`历史样本${offset + i}`);
    }
    if (offset + 25 < history.length) await section.getByRole("button", { name: "下一页", exact: true }).click();
  }
  await expect(section.getByRole("button", { name: "下一页", exact: true })).toBeDisabled();
  await section.getByRole("button", { name: "上一页", exact: true }).click();
  await expect(rows.first()).toContainText("历史样本125");
  await section.getByRole("button", { name: "首页", exact: true }).click();
  await expect(rows.first()).toContainText("历史样本0");
  await expect(section.getByRole("button", { name: "上一页", exact: true })).toBeDisabled();
  expect(calls.filter((call) => call.endsWith("/returns"))).toHaveLength(returnCalls);
  expect(calls.filter((call) => !call.startsWith("GET "))).toEqual([]);
});

test("Advisory return history resets across task and shorter refresh without stale rows", async ({ page }) => {
  await mockShellApis(page);
  const other = { ...program, program_id: "advp_returns_other", program_name: "另一收益任务" };
  const history = Array.from({ length: 51 }, (_, index) => ({ ...returns[0], episode_id: `history-${index}`, stock_name: `旧样本${index}` }));
  const byProgram: Record<string, JsonObject[]> = { [PROGRAM_ID]: history, [String(other.program_id)]: [] };
  await mockAdvisoryApis(page, { extraPrograms: [other], returnsByProgramId: byProgram });
  await page.goto("/paper-v2/advisory/manage");
  const section = page.locator("section").filter({ has: page.getByRole("heading", { name: "Episode 收益与胜率证据", exact: true }) });
  await expect(section).toContainText("共 51 条");
  await section.getByRole("button", { name: "末页", exact: true }).click();
  await expect(section.locator("tbody tr")).toHaveCount(1);
  await expect(section).toContainText("旧样本50");
  await page.getByRole("button", { name: "另一收益任务", exact: true }).click();
  await expect(section).toContainText("暂无 episode 收益");
  await expect(section).not.toContainText("旧样本");
  await page.getByRole("button", { name: String(program.program_name), exact: true }).click();
  await expect(section.locator("tbody tr")).toHaveCount(25);
  await expect(section).toContainText("第 1 / 3 页");
  await section.getByRole("button", { name: "末页", exact: true }).click();
  byProgram[PROGRAM_ID] = [{ ...returns[0], episode_id: "fresh", stock_name: "刷新样本" }];
  await page.getByRole("button", { name: "刷新", exact: true }).click();
  await expect(section).toContainText("刷新样本");
  await expect(section.locator("tbody tr")).toHaveCount(1);
  await expect(section).toContainText("第 1 / 1 页，共 1 条");
  await expect(section.getByRole("button", { name: "下一页", exact: true })).toBeDisabled();
});

function json(route: Route, data: unknown, status = 200) {
  return route.fulfill({
    status,
    contentType: "application/json",
    body: JSON.stringify(data),
  });
}

async function mockShellApis(page: Page, tradingDefaults: JsonObject = {}) {
  const watchlistCalls: string[] = [];
  const watchlistBodies: JsonObject[] = [];
  let watchlistCategories: JsonObject[] = [];
  await page.route("**/api/ingestion/**", async (route) => {
    const path = new URL(route.request().url()).pathname;
    return json(route, path.endsWith("/unack-count") ? { count: 0 } : { alerts: [] });
  });
  await page.route("**/api/v1/advisory/trading-days/defaults**", async (route) => json(route, {
    as_of_date: "2026-06-08",
    trading_day_status: {
      is_trading_day: true,
      previous_trading_day: "2026-06-05",
      next_trading_day: "2026-06-09",
    },
    lookback_trading_days: 10,
    latest_trading_day: "2026-06-08",
    trading_days: ["2026-06-05", "2026-06-08"],
    replay_start_date: "2026-05-25",
    replay_end_date: "2026-06-08",
    available_trading_day_count: 10,
    next_trading_day: "2026-06-09",
    ...tradingDefaults,
  }));
  await page.route("**/api/v1/selection-center/selectable-packages**", async (route) => json(route, {
    ok: true,
    packages: selectablePackages,
  }));
  await page.route("**/api/v1/watchlist/**", async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    const path = url.pathname;
    const method = request.method();
    watchlistCalls.push(`${method} ${path}`);
    if (path.endsWith("/api/v1/watchlist/categories") && method === "GET") {
      return json(route, watchlistCategories);
    }
    if (path.endsWith("/api/v1/watchlist/categories") && method === "POST") {
      const body = request.postDataJSON() as JsonObject;
      watchlistBodies.push(body);
      const category = {
        id: 700 + watchlistCategories.length,
        name: String(body.name || ""),
        description: body.description ?? null,
      };
      watchlistCategories = [...watchlistCategories, category];
      return json(route, { id: category.id });
    }
    if (path.endsWith("/api/v1/watchlist/items/bulk-add") && method === "POST") {
      const body = request.postDataJSON() as JsonObject;
      watchlistBodies.push(body);
      const codes = Array.isArray(body.codes) ? body.codes : [];
      return json(route, { added: codes.length, skipped: 0, moved: 0 });
    }
    return json(route, { detail: `unexpected watchlist route: ${method} ${path}` }, 404);
  });
  await page.route("**/api/v1/tdx-blocks/**", async (route) => {
    const request = route.request();
    const path = new URL(request.url()).pathname;
    const method = request.method();
    if (path.endsWith("/api/v1/tdx-blocks/available") && method === "GET") {
      return json(route, { ok: true, available: false });
    }
    return json(route, { detail: `unexpected tdx route: ${method} ${path}` }, 404);
  });
  return { watchlistCalls, watchlistBodies };
}

async function mockAdvisoryApis(page: Page, options: {
  initialProgramStatus?: string;
  selectionControls?: boolean;
  initialLatestReviewTradeDate?: string | null;
  initialLastReviewStatus?: string | null;
  initialListVersions?: JsonObject[];
  extraPrograms?: JsonObject[];
  extraLeaderboardRows?: JsonObject[];
  listVersionsByProgramId?: Record<string, JsonObject[]>;
  bindingsByProgramId?: Record<string, JsonObject[]>;
  modelShadowByProgramId?: Record<string, JsonObject>;
  economicEntryResearch?: JsonObject;
  economicEntryStatus?: JsonObject;
  sectorEntryDaily?: JsonObject;
  forwardRunsByProgramId?: Record<string, JsonObject[]>;
  forwardDetailsById?: Record<string, JsonObject>;
  forwardModelMetricsByProgramId?: Record<string, JsonObject>;
  forwardModelMetricsDelayMs?: number;
  leaderboardDelayMs?: number;
  detailDelayMs?: number;
  returnsByProgramId?: Record<string, JsonObject[]>;
  deliveryPreflight?: JsonObject | ((body: JsonObject) => JsonObject);
} = {}) {
  const calls: string[] = [];
  const reviewBodies: JsonObject[] = [];
  const replayBodies: JsonObject[] = [];
  const applyBindingBodies: JsonObject[] = [];
  const createBodies: JsonObject[] = [];
  const deliveryPreflightBodies: JsonObject[] = [];
  const wait = (ms = 0) => new Promise((resolve) => { setTimeout(resolve, ms); });
  let programStatus = options.initialProgramStatus ?? program.status;
  let latestReviewTradeDate = options.initialLatestReviewTradeDate ?? program.latest_review_trade_date;
  let lastReviewStatus = options.initialLastReviewStatus ?? program.last_review_status;
  let lastReviewTargetDate = "2026-06-08";
  const staticExtraPrograms = options.extraPrograms || [];
  const staticExtraLeaderboardRows = options.extraLeaderboardRows || [];
  const routeProgramId = (path: string) => decodeURIComponent(path.match(/\/api\/v1\/advisory\/programs\/([^/]+)/)?.[1] || "");
  const currentProgram = () => ({
    ...program,
    status: programStatus,
    last_review_status: lastReviewStatus,
    latest_review_trade_date: latestReviewTradeDate,
  });
  const enabledProgram = () => ({
    ...program,
    status: "ENABLED",
    last_review_status: lastReviewStatus,
    latest_review_trade_date: latestReviewTradeDate,
  });
  const reviewPayload = (preview: boolean, tradeDate = lastReviewTargetDate) => {
    const suffix = tradeDate.replaceAll("-", "");
    return ({
    ok: true,
    review: {
      program: enabledProgram(),
      trade_date: tradeDate,
      review_status: "SUCCEEDED",
      decisions: reviews.slice(0, 2).map((row) => ({ ...row, trade_date: tradeDate })),
      active_pool: activePool,
      metrics: { win_rate: 0.64 },
      preview,
      binding_version_id: activeBinding.binding_version_id,
      review_run_id: preview ? `advrun_preview_${suffix}` : `advrun_${suffix}`,
      list_version_id: preview ? `advlv_preview_${suffix}` : `advlv_${suffix}`,
      change_summary: { entered_count: 1, held_count: 1, exited_count: 0, waiting_count: 0, turnover_rate: 0.05, overlap_rate: 0.95 },
      list_items: listItems.slice(0, 1).map((item) => ({
        ...item,
        list_item_id: preview ? "advli_preview_000001" : "advli_run_000001",
        list_version_id: preview ? `advlv_preview_${suffix}` : `advlv_${suffix}`,
        action: preview ? "HOLD" : "ENTER",
        operation_advice_json: { advice_type: preview ? "HOLD" : "ENTER", human_label: preview ? "preview hold" : "enter list", reason_summary: "KEEP_TOPK" },
      })),
    },
  });
  };
  let currentListVersions: JsonObject[] = [...(options.initialListVersions || listVersions)];
  const listVersionsByProgramId: Record<string, JsonObject[]> = {
    [PROGRAM_ID]: currentListVersions,
    ...(options.listVersionsByProgramId || {}),
  };
  const bindingsByProgramId: Record<string, JsonObject[]> = {
    [PROGRAM_ID]: [{ ...activeBinding, program_id: PROGRAM_ID }],
    ...(options.bindingsByProgramId || {}),
  };
  const syncPrimaryVersions = () => {
    listVersionsByProgramId[PROGRAM_ID] = currentListVersions;
  };
  let detailByVersion: Record<string, { list_version: JsonObject; items: JsonObject[] }> = {
    advlv_20260605: { list_version: listVersions[0], items: listItems },
    advlv_20260604: { list_version: listVersions[1], items: initialListItems.map((item) => ({ ...item, list_version_id: "advlv_20260604" })) },
  };
  for (const versionRows of Object.values(listVersionsByProgramId)) for (const version of versionRows) {
    const listVersionId = String(version.list_version_id || "");
    if (!listVersionId || detailByVersion[listVersionId]) continue;
    detailByVersion[listVersionId] = {
      list_version: version,
      items: listItems.slice(0, 1).map((item) => ({ ...item, list_version_id: listVersionId })),
    };
  }
  await page.route("**/api/v1/advisory/**", async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    const path = url.pathname;
    const method = request.method();
    calls.push(`${method} ${path}${url.search}`);

    if (path.endsWith("/api/v1/advisory/workbench/quotes") && method === "GET") {
      const symbols = (url.searchParams.get("symbols") || "").split(",");
      return json(route, { schema_version: "advisory_display_quotes_v1", items: Object.fromEntries(symbols.map(symbol => [symbol, { symbol, price: 12.34, kind: "CLOSE", trade_date: "2026-10-28", observed_at: "2026-10-28T16:00:00+08:00" }])) });
    }

    if (path.endsWith("/api/v1/advisory/trading-days/defaults")) return route.fallback();

    if (path.endsWith("/api/v1/advisory/universe-options") && method === "GET") {
      return json(route, {
        ok: true,
        schema_version: "advisory_universe_selection_v1",
        default_selection: { mode: "stock_universe", pool_ids: [] },
        modes: ["stock_universe", "single_index", "index_union"],
        pools: [
          { pool_id: "csi300", index_code: "000300.SH", label: "沪深300", priority: "P0" },
          { pool_id: "csi500", index_code: "000905.SH", label: "中证500", priority: "P0" },
        ],
      });
    }
    if (path.endsWith("/api/v1/advisory/delivery-preflight") && method === "POST") {
      const body = request.postDataJSON() as JsonObject;
      deliveryPreflightBodies.push(body);
      const configured = typeof options.deliveryPreflight === "function"
        ? options.deliveryPreflight(body)
        : options.deliveryPreflight;
      return json(route, configured || {
        ok: true,
        schema_version: "advisory_delivery_preflight_v1",
        overall_status: "READY_BASELINE_ONLY",
        package: {
          package_id: body.package_id,
          manifest_sha256: "a".repeat(64),
          package_status: "SELECTION_ENABLED",
          source_type: "qe_experiment",
          source_id: "qe_test",
          asset_eligible: true,
          asset_blockers: [],
        },
        universe_compatibility: {
          status: "LEGACY_UNIVERSE_UNSPECIFIED",
          requested: body.universe_selection,
          source_declared: null,
          evidence_paths: [],
          evidence_errors: [],
        },
        policy_compatibility: {
          status: body.program_id ? "ACTIVE_POLICY_MATCH" : "NEW_POLICY_BINDING_REQUIRED",
          requested_target_count: body.target_count,
          active_target_count: body.program_id ? body.target_count : null,
          package_backtest_topk: 50,
          package_policy_authority: "DIAGNOSTIC_ONLY_NOT_ADVISORY_RUNTIME_AUTHORITY",
        },
        model_compatibility: {
          status: "REQUIRED_AFTER_BINDING",
          validation_stage: "PUBLICATION_FULL_RESOLUTION",
          binding_version_id: null,
        },
        blockers: [],
        warnings: ["PACKAGE_UNIVERSE_IDENTITY_UNSPECIFIED"],
      });
    }
    if (path.endsWith("/api/v1/advisory/programs") && method === "GET") {
      return json(route, {
        ok: true,
        programs: [currentProgram(), ...staticExtraPrograms],
        selection_controls_version: options.selectionControls ? SELECTION_CONTROLS_VERSION : undefined,
      });
    }
    if (path.endsWith("/api/v1/advisory/leaderboard") && method === "GET") {
      await wait(options.leaderboardDelayMs);
      return json(route, {
        ok: true,
        leaderboard: [{
          ...enabledProgram(),
          latest_recommendation_list_version_id: currentListVersions[0]?.list_version_id ?? null,
          latest_recommendation_trade_date: currentListVersions[0]?.trade_date ?? null,
          latest_recommendation_target_trade_date: currentListVersions[0]?.target_trade_date ?? currentListVersions[0]?.trade_date ?? null,
          latest_recommendation_selection_as_of_trade_date: currentListVersions[0]?.selection_as_of_trade_date ?? null,
          latest_recommendation_generated_at: currentListVersions[0]?.created_at ?? null,
          latest_recommendation_version_status: currentListVersions[0]?.version_status ?? null,
          published_recommendation_target_trade_dates: currentListVersions.map((version) => String(version.target_trade_date || version.trade_date)),
          entered_episode_count: 42,
          active_count: 3,
          take_profit_count: 5,
          stop_loss_count: 2,
          win_rate: 0.64,
          avg_return_bps: 235,
          median_return_bps: 120,
          max_drawdown_bps: -310,
          avg_holding_days: 4.5,
          metric_status: "READY",
          metric_evaluable_count: 3,
          open_mark_count: 3,
          missing_open_mark_count: 0,
          metric_mark_trade_date: "2026-06-05",
        }, ...staticExtraLeaderboardRows],
      });
    }
    if (path.includes("/api/v1/advisory/forward-runs/") && method === "GET") {
      const forwardRunId = decodeURIComponent(path.split("/").pop() || "");
      const detail = options.forwardDetailsById?.[forwardRunId];
      return detail
        ? json(route, { ok: true, ...detail })
        : json(route, { detail: `unknown forward run: ${forwardRunId}` }, 404);
    }
    const currentRouteProgramId = routeProgramId(path);
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/forward-runs`) && method === "GET") {
      return json(route, { ok: true, forward_runs: options.forwardRunsByProgramId?.[currentRouteProgramId] || [] });
    }
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/forward-model-metrics`) && method === "GET") {
      await wait(options.forwardModelMetricsDelayMs);
      return json(route, {
        ok: true,
        schema_version: "advisory_forward_model_metrics_response_v1",
        program_id: currentRouteProgramId,
        status: "EVIDENCE_IMMATURE",
        observation_count: 0,
        due_observation_count: 0,
        next_maturity_trade_date: null,
        reason_code: null,
        error: null,
        evaluation: null,
        ...(options.forwardModelMetricsByProgramId?.[currentRouteProgramId] || {}),
      });
    }
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/active-pool`) && method === "GET") {
      await wait(options.detailDelayMs);
      return json(route, { ok: true, active_pool: currentRouteProgramId === PROGRAM_ID ? activePool : [] });
    }
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/bindings`) && method === "GET") {
      await wait(options.detailDelayMs);
      return json(route, { ok: true, bindings: bindingsByProgramId[currentRouteProgramId] || [{ ...activeBinding, program_id: currentRouteProgramId }] });
    }
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/bindings/active`) && method === "GET") {
      const binding = (bindingsByProgramId[currentRouteProgramId] || []).find((item) => item.activation_status === "ACTIVE") || { ...activeBinding, program_id: currentRouteProgramId };
      return json(route, { ok: true, binding });
    }
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/sector-entry-price`) && method === "GET") {
      const configured = options.sectorEntryDaily || {};
      const receipt = configured.candidate_receipt as JsonObject | undefined;
      return json(route, { ok: true, schema_version: "economic_sector_daily_service_v1", model_family: "M1_SECTOR_PRICE_VALUE_V1",
        program_id: currentRouteProgramId, requested_target_date: url.searchParams.get("target_trade_date"),
        requested_list_version_id: url.searchParams.get("list_version_id"), decision_use: "NAVIGATION_ONLY", deployable: false,
        economic_effectiveness: "NOT_CONFIRMED", database_written: false, outcomes_read: false, package_qualification_rechecked: false,
        fit_count: 0, status: "NOT_CONFIGURED", candidates: [], unmodeled_items: [], ...configured,
        ...(receipt ? { candidate_receipt: { ...receipt, list_version_id: url.searchParams.get("list_version_id") || "unit-list" } } : {}) });
    }
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/entry-value/status`) && method === "GET") {
      const target = url.searchParams.get("target_trade_date");
      if (options.economicEntryStatus) {
        const advice = (options.economicEntryStatus.advice as JsonObject[] || []).map((row) => ({ ...row,
          prediction_input: { ...(row.prediction_input as JsonObject), target_date: target || "2026-06-09" } }));
        return json(route, { ok: true, schema_version: "economic_entry_consumer_status_v1", program_id: currentRouteProgramId,
          role: "ENTRY_VALUE", objective_contract: "RISK_MANAGED_ADVISORY", target_date: target, resolved_target_date: target || "2026-06-09",
          research_namespace_configured: true, ...options.economicEntryStatus, advice });
      }
      return json(route, { ok: true, schema_version: "economic_entry_consumer_status_v1", program_id: currentRouteProgramId,
        role: "ENTRY_VALUE", objective_contract: "RISK_MANAGED_ADVISORY", status: "NOT_CONFIGURED", target_date: url.searchParams.get("target_trade_date"),
        evidence_state: "UNCONFIRMED", deployable: false, advice: [], reason_code: "NO_QUALIFIED_ENTRY_VALUE_ROLE_BOUND",
        qualification_gaps: ["independent_economic_confirmation"], automatic_capture_enabled: false, research_namespace_configured: true });
    }
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/entry-value/research`) && method === "GET") {
      return json(route, { ok: true, ...options.economicEntryResearch });
    }
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/model-shadow`) && method === "GET") {
      const configured = options.modelShadowByProgramId?.[currentRouteProgramId];
      if (configured) return json(route, { ok: true, ...configured });
      if (currentRouteProgramId !== PROGRAM_ID) {
        return json(route, {
          ok: true,
          status: "MODEL_UNAVAILABLE",
          calibration_state: "UNCALIBRATED",
          program_id: currentRouteProgramId,
          target_trade_date: url.searchParams.get("target_trade_date"),
          candidate_count: 0,
          shortlist_count: 0,
          candidates: [],
          baselines: {},
          hmm_unavailable: [],
          outcome: {
            status: "OUTCOME_UNAVAILABLE",
            calibration_state: "UNCALIBRATED",
            outcome_bundle_id: null,
            parent_bundle_id: null,
            model_version: null,
            horizons: OUTCOME_HORIZONS,
            candidates: [],
            reason_code: "ADVISORY_OUTCOME_BUNDLE_NOT_AVAILABLE",
            message: "parent model unavailable",
          },
          price_range: {
            status: "PRICE_RANGE_UNAVAILABLE",
            calibration_state: "UNCALIBRATED",
            price_range_bundle_id: null,
            parent_bundle_id: null,
            outcome_bundle_id: null,
            model_version: null,
            price_basis: "UNADJUSTED_CNY_DECISION_CLOSE",
            candidates: [],
            reason_code: "ADVISORY_PRICE_RANGE_BUNDLE_NOT_AVAILABLE_FOR_PACKAGE",
            message: "parent model unavailable",
          },
          reason_code: "ADVISORY_MODEL_BUNDLE_NOT_AVAILABLE_FOR_PACKAGE",
          message: "no exact bundle",
        });
      }
      return json(route, {
        ok: true,
        status: "EXPERIMENTAL_SHADOW",
        calibration_state: "UNCALIBRATED",
        program_id: PROGRAM_ID,
        binding_version_id: activeBinding.binding_version_id,
        package_id: "pkg_codex_smoke",
        manifest_sha256: "a".repeat(64),
        decision_as_of_trade_date: "2026-06-04",
        target_trade_date: url.searchParams.get("target_trade_date"),
        selection_runtime_semantics_hash: "b".repeat(64),
        model_version: "advmreq_ui",
        bundle_id: "bundle_ui",
        feature_schema_version: "advisory_feature_schema_v1",
        candidate_count: 2,
        shortlist_count: 2,
        candidates: [
          {
            symbol: "000002.SZ",
            selection_effective_rank: 2,
            selection_score: 0.6,
            advisory_model_rank: 1,
            advisory_model_score: 0.9,
            is_top5: true,
            top_feature_contributions: [{ feature: "ret_5", contribution: 0.2 }],
          },
          {
            symbol: "000001.SZ",
            selection_effective_rank: 1,
            selection_score: 0.8,
            advisory_model_rank: 2,
            advisory_model_score: 0.1,
            is_top5: true,
            top_feature_contributions: [{ feature: "parent_rank_pct", contribution: -0.1 }],
          },
        ],
        baselines: {
          model_top5: { mean_excess_return_5: -0.001 },
          selection_rank_top5: { mean_excess_return_5: 0.008 },
          random_top5: { mean_excess_return_5: 0.004 },
        },
        hmm_unavailable: [{ l2_code_id: 10, reason_code: "ADVISORY_MODEL_REALTIME_DATA_UNAVAILABLE" }],
        outcome: {
          status: "EXPERIMENTAL_SHADOW",
          calibration_state: "UNCALIBRATED",
          outcome_bundle_id: "outcome_bundle_ui",
          parent_bundle_id: "bundle_ui",
          model_version: "advoutreq_ui",
          horizons: OUTCOME_HORIZONS,
          candidates: [outcomeCandidate("000002.SZ"), outcomeCandidate("000001.SZ")],
          reason_code: null,
          message: null,
        },
        price_range: {
          schema_version: "advisory_daily_price_envelope_v1",
          objective_contract: "RISK_MANAGED_ADVISORY",
          status: "EXPERIMENTAL_SHADOW",
          availability_status: "AVAILABLE",
          decision_as_of_trade_date: "2026-06-04",
          target_trade_date: url.searchParams.get("target_trade_date"),
          calibration_state: "UNCALIBRATED",
          nominal_coverage: 0.8,
          package_id: "pkg_codex_smoke",
          package_manifest_sha256: "a".repeat(64),
          style_profile_hash: "b".repeat(64),
          price_range_bundle_id: "price_range_bundle_ui",
          parent_bundle_id: "bundle_ui",
          outcome_bundle_id: "outcome_bundle_ui",
          model_version: "advprreq_ui",
          price_basis: "UNADJUSTED_CNY_DECISION_CLOSE",
          review_policy_sha256: "c".repeat(64),
          source_bundle_schema_version: "advisory_price_range_bundle_v1",
          entry_admission_model_status: "RETIRED_NON_IDENTIFIABLE",
          candidates: [priceRangeCandidate("000002.SZ"), priceRangeCandidate("000001.SZ")],
          reason_code: null,
          message: null,
        },
        reason_code: null,
        message: null,
      });
    }
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/list-versions`) && method === "GET") {
      await wait(options.detailDelayMs);
      return json(route, { ok: true, list_versions: listVersionsByProgramId[currentRouteProgramId] || [] });
    }
    if (path.includes("/api/v1/advisory/list-versions/") && method === "GET") {
      await wait(options.detailDelayMs);
      const listVersionId = decodeURIComponent(path.split("/").pop() || "");
      const detail = detailByVersion[listVersionId];
      if (detail) return json(route, { ok: true, ...detail });
      return json(route, { detail: `unknown list version: ${listVersionId}` }, 404);
    }
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/reviews`) && method === "GET") {
      await wait(options.detailDelayMs);
      const limit = Number(url.searchParams.get("limit") || "20");
      const offset = Number(url.searchParams.get("offset") || "0");
      return json(route, {
        ok: true,
        reviews: reviews.slice(offset, offset + limit),
        total_count: reviews.length,
        limit,
        offset,
      });
    }
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/returns`) && method === "GET") {
      await wait(options.detailDelayMs);
      return json(route, { ok: true, returns: options.returnsByProgramId?.[currentRouteProgramId] ?? (currentRouteProgramId === PROGRAM_ID ? returns : []), metrics: { win_rate: 0.64 } });
    }
    if (path.endsWith(`/api/v1/advisory/programs/${PROGRAM_ID}/enable`) && method === "POST") {
      programStatus = "ENABLED";
      return json(route, { ok: true, program: currentProgram() });
    }
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/reviews/preview`) && method === "POST") {
      const body = request.postDataJSON() as JsonObject;
      reviewBodies.push(body);
      lastReviewTargetDate = String(body.trade_date || lastReviewTargetDate);
      return json(route, reviewPayload(true, lastReviewTargetDate));
    }
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/reviews/run`) && method === "POST") {
      const body = request.postDataJSON() as JsonObject;
      reviewBodies.push(body);
      lastReviewTargetDate = String(body.trade_date || lastReviewTargetDate);
      if (currentRouteProgramId === PROGRAM_ID) {
        latestReviewTradeDate = lastReviewTargetDate;
        lastReviewStatus = "SUCCEEDED";
      }
      const suffix = lastReviewTargetDate.replaceAll("-", "");
      const previousVersions = currentRouteProgramId === PROGRAM_ID ? currentListVersions : (listVersionsByProgramId[currentRouteProgramId] || []);
      const nextVersion = {
        ...initialListVersion,
        list_version_id: `advlv_${suffix}`,
        review_run_id: `advrun_${suffix}`,
        program_id: currentRouteProgramId,
        trade_date: lastReviewTargetDate,
        target_trade_date: lastReviewTargetDate,
        selection_as_of_trade_date: (body.runtime_config as JsonObject | undefined)?.advisory_date_context
          ? String(((body.runtime_config as JsonObject).advisory_date_context as JsonObject).selection_as_of_trade_date || "")
          : null,
        summary_json: (body.runtime_config as JsonObject | undefined)?.advisory_date_context
          ? { advisory_date_context: (body.runtime_config as JsonObject).advisory_date_context }
          : {},
        previous_list_version_id: previousVersions[0]?.list_version_id || null,
      };
      if (currentRouteProgramId === PROGRAM_ID) {
        currentListVersions = [nextVersion, ...currentListVersions];
        syncPrimaryVersions();
      } else {
        listVersionsByProgramId[currentRouteProgramId] = [nextVersion, ...previousVersions];
      }
      detailByVersion = {
        ...detailByVersion,
        [`advlv_${suffix}`]: {
          list_version: nextVersion,
          items: listItems.slice(0, 1).map((item) => ({
            ...item,
            list_item_id: "advli_run_000001",
            list_version_id: `advlv_${suffix}`,
            program_id: currentRouteProgramId,
            action: "ENTER",
            operation_advice_json: { advice_type: "ENTER", human_label: "enter list", reason_summary: "KEEP_TOPK" },
          })),
        },
      };
      return json(route, reviewPayload(false, lastReviewTargetDate));
    }
    if (path.endsWith("/api/v1/advisory/programs") && method === "POST") {
      createBodies.push(request.postDataJSON() as JsonObject);
      return json(route, { ok: true, program: { ...program, status: "ENABLED" } });
    }
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/replay`) && method === "POST") {
      replayBodies.push(request.postDataJSON() as JsonObject);
      return json(route, {
        ok: true,
        replay: {
          replay_run: { replay_run_id: `advreplay_${currentRouteProgramId}`, status: "SUCCEEDED" },
          summary: { win_rate: 0.64, avg_return_bps: 188 },
        },
      });
    }
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/bindings/defaults`) && method === "GET") {
      const targetProgram = currentRouteProgramId === PROGRAM_ID
        ? currentProgram()
        : staticExtraPrograms.find((item) => item.program_id === currentRouteProgramId) || program;
      const targetBinding = bindingsByProgramId[currentRouteProgramId]?.[0] || activeBinding;
      return json(route, {
        ok: true,
        program_id: currentRouteProgramId,
        expected_program_version: targetProgram.version,
        expected_binding_version_id: targetBinding.binding_version_id,
        effective_from_trade_date: "2026-06-11",
        binding_interval_semantics: "LEFT_CLOSED_RIGHT_OPEN",
      });
    }
    if (currentRouteProgramId && path.endsWith(`/api/v1/advisory/programs/${currentRouteProgramId}/bindings/apply`) && method === "POST") {
      const body = request.postDataJSON() as JsonObject;
      applyBindingBodies.push(body);
      const bindingPayload = (body.binding || {}) as JsonObject;
      const nextBinding = {
        ...activeBinding,
        binding_version_id: `advb_applied_${currentRouteProgramId}`,
        program_id: currentRouteProgramId,
        program_version: 2,
        package_mode: bindingPayload.package_mode,
        package_ids: bindingPayload.package_ids,
        package_weights: bindingPayload.package_weights || {},
        universe_selection: bindingPayload.universe_selection || { mode: "stock_universe", pool_ids: [] },
        runtime_config_json: { universe_selection: bindingPayload.universe_selection || { mode: "stock_universe", pool_ids: [] } },
        activation_reason: body.activation_reason,
      };
      bindingsByProgramId[currentRouteProgramId] = [nextBinding];
      return json(route, {
        ok: true,
        program: {
          ...program,
          ...(currentRouteProgramId === PROGRAM_ID ? currentProgram() : staticExtraPrograms.find((item) => item.program_id === currentRouteProgramId) || {}),
          program_id: currentRouteProgramId,
          package_mode: bindingPayload.package_mode,
          package_ids: bindingPayload.package_ids,
          package_weights: bindingPayload.package_weights || {},
          version: 2,
        },
        binding: nextBinding,
      });
    }
    if (path.endsWith("/api/v1/advisory/quality-report") && method === "POST") {
      return json(route, {
        ok: true,
        report: { report_type: "quality", sample_count: 1, min_bucket_size: 1, metrics: {}, buckets: [], warnings: [] },
      });
    }
    return json(route, { detail: `unexpected advisory route: ${method} ${path}` }, 404);
  });
  return { calls, reviewBodies, replayBodies, applyBindingBodies, createBodies, deliveryPreflightBodies };
}

async function activeSymbols(page: Page) {
  const texts = await page.getByTestId("advisory-active-cell-symbol").allTextContents();
  return texts.map((text) => text.match(/\d{6}\.(?:SZ|SH|BJ)/)?.[0] ?? text.trim());
}

for (const calendarState of ["unavailable", "slow"] as const) {
  test(`Advisory calendar ${calendarState} preserves stored recommendations and blocks date-dependent writes`, async ({ page }) => {
    await mockShellApis(page);
    const { calls } = await mockAdvisoryApis(page);
    const retiredRequests: string[] = [];
    page.on("request", (request) => {
      if (request.url().includes("/paper-v2/trading-days/defaults")) retiredRequests.push(request.url());
    });
    let releaseCalendar = () => {};
    let failCalendar = calendarState === "unavailable";
    const calendarGate = new Promise<void>((resolve) => { releaseCalendar = resolve; });
    await page.route("**/api/v1/advisory/trading-days/defaults**", async (route) => {
      if (failCalendar) return json(route, { detail: { message: "official calendar unavailable" } }, 503);
      if (calendarState === "slow") await calendarGate;
      return route.fallback();
    });
    try {
      await page.goto("/paper-v2/advisory/manage");
      await expect(page.getByText("codex_smoke_20260604").first()).toBeVisible();
      await expect(page.getByTestId("advisory-list-version-summary")).toContainText("advlv_20260605");
      await expect(page.getByTestId("advisory-active-cell-symbol").first()).toBeVisible();
      await expect(page.getByTestId("advisory-selected-preview")).toBeDisabled();
      await expect(page.getByTestId("advisory-selected-run")).toBeDisabled();
      await expect(page.getByTestId("advisory-selected-catchup")).toBeDisabled();
      expect(calls.filter((call) => call.startsWith("POST "))).toEqual([]);
      expect(retiredRequests).toEqual([]);
      if (calendarState === "unavailable") {
        await expect(page.getByTestId("advisory-calendar-error")).toContainText("official calendar unavailable");
        failCalendar = false;
        await page.getByRole("button", { name: "刷新", exact: true }).click();
        await expect(page.getByTestId("advisory-calendar-error")).toHaveCount(0);
        await expect(page.getByTestId("advisory-review-target-select")).toBeEnabled();
      } else {
        releaseCalendar();
        await expect(page.getByTestId("advisory-review-target-select")).toBeEnabled();
      }
    } finally {
      releaseCalendar();
    }
  });
}

test("Advisory page renders task shell before slow leaderboard and detail endpoints complete", async ({ page }) => {
  const pageErrors: string[] = [];
  const badResponses: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("response", (response) => {
    if (response.url().includes("/api/v1/advisory/") && response.status() >= 400) {
      badResponses.push(`${response.status()} ${response.url()}`);
    }
  });

  await mockShellApis(page);
  await mockAdvisoryApis(page, { leaderboardDelayMs: 2500, detailDelayMs: 2500 });

  await page.goto("/paper-v2/advisory/manage");

  await expect(page.getByText("codex_smoke_20260604").first()).toBeVisible({ timeout: 1500 });
  await expect(page.getByTestId(`advisory-row-review-progress-${PROGRAM_ID}`)).toBeVisible({ timeout: 1500 });
  await expect(page.getByTestId("advisory-list-version-summary")).toContainText("advlv_20260605", { timeout: 6000 });

  expect(pageErrors).toEqual([]);
  expect(badResponses).toEqual([]);
});

test("Advisory saves SW2, ST and dated manual ban and requires consent to turn off binding HMM", async ({ page }) => {
  const dialogs: string[] = [];
  page.on("dialog", async (dialog) => { dialogs.push(dialog.message()); await dialog.dismiss(); });
  await mockShellApis(page);
  const { createBodies, applyBindingBodies, reviewBodies } = await mockAdvisoryApis(page, {
    initialProgramStatus: "ENABLED", selectionControls: true,
  });
  await mockSw2Directory(page);
  await page.route("**/api/v1/advisory/selection-controls?*", route => {
    const { searchParams } = new URL(route.request().url());
    const editing = Boolean(searchParams.get("program_id"));
    const locked = searchParams.get("package_id") === "pkg_second_candidate";
    const bindingVersion = applyBindingBodies.length ? `advb_applied_${PROGRAM_ID}` : activeBinding.binding_version_id;
    return json(route, {
      ...selectionControlsReadback({ locked, enabled: editing && !locked && !applyBindingBodies.length, phase2: true }),
      binding_version_id: editing ? bindingVersion : null,
    });
  });
  await page.goto("/paper-v2/advisory/manage");

  const creation = page.getByTestId("selection-runtime-controls");
  const mode = creation.getByLabel("名单模式");
  await mode.selectOption("default");
  await expect(creation).toContainText("新版本名单 801181.SI");
  await mode.selectOption("custom");
  await creation.getByLabel("申万二级行业").selectOption("801125.SI");
  await expect(creation).toContainText("新版本名单 801125.SI");
  await creation.getByRole("checkbox", { name: "附加 ST 禁买" }).check();
  await expect(creation).toContainText("全局 canonical PIT 资格始终生效");
  await editPhase2PositionControls(page.getByTestId("phase2-position-controls"));
  await page.getByTestId("advisory-create-program").click();
  await expect.poll(() => createBodies.at(-1)?.selection_controls).toEqual({
    industry_blacklist: ["801125.SI"], st_block_buy: true, manual_buy_blacklist: [manualBan], st_force_exit: true,
  });

  await page.getByTestId(`advisory-preview-${PROGRAM_ID}`).click();
  await expect.poll(() => reviewBodies.length).toBe(1);
  expect(reviewBodies[0]).not.toHaveProperty("runtime_config.runtime_profile.industry_blacklist");
  expect(reviewBodies[0]).not.toHaveProperty("runtime_config.runtime_profile.hmm");

  await page.getByTestId(`advisory-manage-strategy-${PROGRAM_ID}`).click();
  const edit = page.getByTestId(`advisory-strategy-manager-${PROGRAM_ID}`).getByTestId("selection-runtime-controls");
  await expect(edit).toContainText(/snapshot-exact.*preset_A/);
  await expect(edit).toContainText("缺少逐日冻结 HMM 凭证");
  const apply = page.getByTestId(`advisory-strategy-apply-${PROGRAM_ID}`);
  await expect(apply).toBeDisabled();
  await edit.getByLabel("名单模式").selectOption("off");
  await edit.getByRole("checkbox", { name: "在后继版本关闭 HMM" }).check();
  const editPositionControls = page.getByTestId(`advisory-strategy-manager-${PROGRAM_ID}`).getByTestId("phase2-position-controls");
  await editPhase2PositionControls(editPositionControls);
  await apply.click();
  await expect.poll(() => applyBindingBodies.at(-1)).toMatchObject({
    expected_binding_version_id: activeBinding.binding_version_id,
    effective_from_trade_date: "2026-06-11",
    binding: { selection_controls: { industry_blacklist: [], st_block_buy: false, disable_hmm: true,
      manual_buy_blacklist: [manualBan], st_force_exit: true } },
  });

  await page.getByTestId(`advisory-strategy-package-${PROGRAM_ID}-pkg-1`).selectOption("pkg_second_candidate");
  await expect(edit.getByLabel("名单模式")).toBeDisabled();
  await expect(edit.getByRole("checkbox", { name: "附加 ST 禁买" })).toBeDisabled();
  await expect(editPositionControls.getByRole("checkbox", { name: "已有持仓 ST 强退" })).toBeDisabled();
  expect(dialogs).toEqual([]);
});

test("Advisory page confirms enable, paginates reviews, sorts active pool, and hides raw payload editors", async ({ page }) => {
  const pageErrors: string[] = [];
  const consoleErrors: string[] = [];
  const badResponses: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("console", (message) => {
    if (message.type() === "error") consoleErrors.push(message.text());
  });
  page.on("response", (response) => {
    if (response.url().includes("/api/v1/advisory/") && response.status() >= 400) {
      badResponses.push(`${response.status()} ${response.url()}`);
    }
  });

  const shell = await mockShellApis(page);
  const { calls, reviewBodies, createBodies, deliveryPreflightBodies } = await mockAdvisoryApis(page);
  await page.goto("/paper-v2/advisory/manage");

  await expect(page.getByRole("heading", { name: "运行中的荐股任务排行榜" })).toBeVisible();
  await expect(page.getByText("codex_smoke_20260604").first()).toBeVisible();
  await expect(page.getByText("高级候选")).toHaveCount(0);
  await expect(page.getByText("高级行情")).toHaveCount(0);
  await expect(page.getByText("选股运行 ID")).toHaveCount(0);
  await expect(page.locator("textarea")).toHaveCount(0);
  await expect(page.getByPlaceholder("strategy_package_id")).toHaveCount(0);
  await expect(page.getByTestId("advisory-package-select-pkg-1")).toBeVisible();
  await expect(page.getByTestId("advisory-universe-mode")).toBeVisible();
  await expect(page.getByTestId("advisory-package-select-pkg-1").locator("option[value=\"pkg_codex_smoke\"]")).toHaveText(/Codex Smoke Top20/);
  await expect(page.locator("body")).not.toContainText("JSON");
  await expect(page.getByTestId("advisory-review-target-date")).toHaveText("2026-06-08");
  await expect(page.getByTestId("advisory-review-data-cutoff")).toContainText("2026-06-05");
  await expect(page.getByTestId("advisory-review-progress-summary")).toContainText("当前连续复评到 2026-06-05");
  await expect(page.getByTestId("advisory-review-missing-dates")).toContainText("2026-06-08");
  await expect(page.getByTestId("advisory-review-execution-scope")).toContainText("不是一次性补全所有漏评日");
  await expect(page.getByTestId(`advisory-row-latest-context-${PROGRAM_ID}`)).toContainText("预测目标：2026-06-05");
  await expect(page.getByTestId(`advisory-row-latest-context-${PROGRAM_ID}`)).toContainText("数据截止：2026-06-04");
  await expect(page.getByTestId("advisory-selected-latest-context")).toContainText("预测目标 2026-06-05");
  await expect(page.getByTestId("advisory-visible-list-date-context")).toContainText("预测目标交易日：2026-06-05");
  await expect(page.getByTestId("advisory-visible-list-date-context")).toContainText("选股数据截止日：2026-06-04");
  await expect(page.getByText("盯市 2026-06-05")).toBeVisible();
  await expect(page.getByText("样本 3/3")).toBeVisible();
  await expect(page.getByTestId("advisory-list-versions-table").locator("tbody tr")).toHaveCount(2);
  await expect(page.getByTestId("advisory-list-version-summary")).toContainText("advlv_20260605");
  await expect(page.getByTestId("advisory-list-items-table")).toContainText("平安银行");
  await expect(page.getByTestId("advisory-list-items-table")).toContainText("000099.SZ");
  await expect(page.getByTestId("advisory-list-items-table")).toContainText("退出样本");
  await expect(page.getByTestId("advisory-list-items-table")).toContainText("EXIT");
  await expect(page.getByTestId("advisory-list-items-table")).toContainText("exit from list");
  await expect(page.getByTestId("advisory-model-shadow")).toContainText("EXPERIMENTAL_SHADOW");
  await expect(page.getByTestId("advisory-model-shadow")).toContainText("UNCALIBRATED");
  await expect(page.getByTestId("advisory-model-shadow-table").locator("tbody tr")).toHaveCount(2);
  await expect(page.getByTestId("advisory-model-shadow-table").locator("tbody tr").first()).toContainText("000002.SZ");
  await expect(page.getByTestId("advisory-model-shadow-baselines")).toContainText("-0.1%");
  await expect(page.getByTestId("advisory-outcome-shadow")).toContainText("EXPERIMENTAL_SHADOW");
  await expect(page.getByTestId("advisory-outcome-table").locator("tbody tr")).toHaveCount(2);
  await expect(page.getByTestId("advisory-outcome-table").locator("tbody tr").first()).toContainText("0.5%");
  await expect(page.getByTestId("advisory-outcome-table").locator("tbody tr").first()).toContainText("3-10日（5日）");
  await page.getByTestId("advisory-outcome-horizon-20").click();
  await expect(page.getByTestId("advisory-outcome-table").locator("tbody tr").first()).toContainText("2.0%");
  await expect(page.getByTestId("advisory-price-range-shadow")).toContainText("EXPERIMENTAL_SHADOW");
  await expect(page.getByTestId("advisory-price-range-shadow")).toContainText("日级价格区间");
  await expect(page.getByTestId("advisory-price-range-basis")).toContainText("未复权 CNY");
  await expect(page.getByTestId("advisory-price-range-basis")).toContainText("目标日 2026-06-05");
  await expect(page.getByTestId("advisory-price-range-basis")).toContainText("不表示最佳分钟");
  await expect(page.getByTestId("advisory-price-range-table")).not.toContainText("可执行概率");
  await expect(page.getByTestId("advisory-price-range-source")).toContainText("price_range_bu...");
  await expect(page.getByTestId("advisory-price-range-source")).toContainText("outcome_bundle...");
  await expect(page.getByTestId("advisory-price-range-table").locator("tbody tr")).toHaveCount(2);
  await expect(page.getByTestId("advisory-price-range-table").locator("tbody tr").first()).toContainText("9.90 - 10.10");
  await expect(page.getByTestId("advisory-price-range-table").locator("tbody tr").first()).toContainText("9.20");
  await expect(page.getByTestId("advisory-price-range-table").locator("tbody tr").first()).toContainText("MAIN_10PCT_V1");

  await page.getByTestId(`advisory-preview-${PROGRAM_ID}`).click();
  await expect.poll(() => calls.filter((entry) => entry.endsWith(`/programs/${PROGRAM_ID}/reviews/preview`)).length).toBe(1);
  await expect(page.getByTestId("advisory-list-version-summary")).toContainText("advlv_preview_20260608");
  await expect(page.getByTestId("advisory-list-items-table")).toContainText("preview hold");
  expect(reviewBodies.at(-1)).toMatchObject({
    trade_date: "2026-06-08",
    target_trade_date: "2026-06-08",
    selection_as_of_trade_date: "2026-06-05",
    runtime_config: {
      advisory_date_context: {
        target_trade_date: "2026-06-08",
        selection_as_of_trade_date: "2026-06-05",
      },
      selection_artifact_config: {
        auto_generate: true,
        pit_mode: "PREVIOUS_TRADING_DAY_CLOSE",
        cutoff_date: "2026-06-05",
      },
    },
  });
  expect(reviewBodies.at(-1)).not.toHaveProperty("selection_run_id");

  await page.getByTestId(`advisory-run-${PROGRAM_ID}`).click();
  await expect.poll(() => calls.filter((entry) => entry.endsWith(`/programs/${PROGRAM_ID}/reviews/run`)).length).toBe(1);
  await expect(page.getByTestId(`advisory-row-review-progress-${PROGRAM_ID}`)).toContainText("本行待执行目标：2026-06-09");
  await expect(page.getByTestId(`advisory-run-${PROGRAM_ID}`)).toBeEnabled();
  await expect(page.getByTestId(`advisory-run-${PROGRAM_ID}`)).toHaveText("执行复评");
  await expect(page.getByTestId("advisory-list-version-summary")).toContainText("advlv_20260608");
  await expect(page.getByTestId("advisory-list-items-table")).toContainText("enter list");

  await page.getByTestId("advisory-view-list-version-advlv_20260605").click();
  await expect(page.getByTestId("advisory-view-list-version-advlv_20260605")).toHaveText("当前明细");
  await expect(page.getByTestId("advisory-list-version-row-advlv_20260605")).toHaveAttribute("aria-selected", "true");
  await expect(page.getByTestId("advisory-list-version-summary")).toContainText("手动查看版本");
  await expect(page.getByTestId("advisory-list-version-summary")).toContainText("advlv_20260605");
  await expect(page.getByTestId("advisory-list-items-table")).toContainText("exit from list");
  await expect(page.getByTestId("advisory-list-items-table")).not.toContainText("enter list");
  await expect(page.getByTestId("advisory-watchlist-category-hint")).toContainText("codex_smoke_20260604 2026-06-05");
  page.once("dialog", async (dialog) => {
    expect(dialog.message()).toContain("自选股票池分类");
    expect(dialog.message()).toContain("codex_smoke_20260604 2026-06-05");
    await dialog.accept();
  });
  await page.getByTestId("advisory-add-final-watchlist").click();
  await expect.poll(() => shell.watchlistCalls.filter((entry) => entry === "POST /api/v1/watchlist/items/bulk-add").length).toBe(1);
  expect(shell.watchlistBodies.at(-1)).toMatchObject({
    codes: ["000001.SZ"],
    on_conflict: "ignore",
  });

  await expect(page.getByTestId("advisory-review-page-size").locator("option")).toHaveText(["20", "50", "100"]);
  await expect(page.getByTestId("advisory-review-row")).toHaveCount(20);
  await expect(page.getByText(`第 1 / 2 页，共 ${REVIEW_COUNT} 条`)).toBeVisible();
  const reviewSection = page.locator("section").filter({
    has: page.getByRole("heading", { name: "只追加决策记录", exact: true }),
  });
  await reviewSection.getByRole("button", { name: "下一页", exact: true }).click();
  await expect(page.getByTestId("advisory-review-row")).toHaveCount(15);
  await expect(page.getByText(`第 2 / 2 页，共 ${REVIEW_COUNT} 条`)).toBeVisible();
  await page.getByTestId("advisory-review-page-size").selectOption("50");
  await expect(page.getByTestId("advisory-review-row")).toHaveCount(REVIEW_COUNT);
  await expect(page.getByText(`第 1 / 1 页，共 ${REVIEW_COUNT} 条`)).toBeVisible();

  for (const column of ACTIVE_SORT_COLUMNS) {
    await expect(page.getByTestId(`advisory-active-sort-${column}`)).toBeVisible();
  }
  await expect(page.getByTestId("advisory-active-table")).toContainText("平安银行");
  await expect(page.getByTestId("advisory-active-table")).toContainText("000001.SZ");
  await expect.poll(() => activeSymbols(page)).toEqual(["000002.SZ", "000001.SZ", "000003.SZ"]);
  await page.getByTestId("advisory-active-sort-symbol").click();
  await expect.poll(() => activeSymbols(page)).toEqual(["000001.SZ", "000002.SZ", "000003.SZ"]);
  await page.getByTestId("advisory-active-sort-symbol").click();
  await expect.poll(() => activeSymbols(page)).toEqual(["000003.SZ", "000002.SZ", "000001.SZ"]);
  await page.getByTestId("advisory-active-sort-symbol").click();
  await expect.poll(() => activeSymbols(page)).toEqual(["000002.SZ", "000001.SZ", "000003.SZ"]);

  const enableCallsBefore = calls.filter((entry) => entry.includes("/enable")).length;
  page.once("dialog", async (dialog) => {
    expect(dialog.message()).toContain("确认启用荐股任务");
    await dialog.dismiss();
  });
  await page.getByTestId(`advisory-enable-${PROGRAM_ID}`).click();
  await expect.poll(() => calls.filter((entry) => entry.includes("/enable")).length).toBe(enableCallsBefore);

  page.once("dialog", async (dialog) => {
    expect(dialog.message()).toContain("确认启用荐股任务");
    await dialog.accept();
  });
  await page.getByTestId(`advisory-enable-${PROGRAM_ID}`).click();
  await expect.poll(() => calls.filter((entry) => entry.includes("/enable")).length).toBe(enableCallsBefore + 1);

  page.once("dialog", async (dialog) => {
    expect(dialog.message()).toContain("确认创建并启用荐股任务");
    await dialog.accept();
  });
  await expect(page.getByTestId("advisory-package-select-pkg-1")).toBeVisible();
  await page.getByTestId("advisory-package-select-pkg-1").selectOption("pkg_codex_smoke");
  await page.getByTestId("advisory-universe-mode").selectOption("index_union");
  await page.getByTestId("advisory-universe-pools").selectOption(["csi300", "csi500"]);
  await page.getByRole("button", { name: "创建并启用" }).click();
  await expect.poll(() => calls.filter((entry) => entry === "POST /api/v1/advisory/programs").length).toBe(1);
  expect(deliveryPreflightBodies.at(-1)).toEqual({
    package_id: "pkg_codex_smoke",
    universe_selection: { mode: "index_union", pool_ids: ["csi300", "csi500"] },
    target_count: 20,
  });
  await expect(page.getByTestId("advisory-create-delivery-preflight")).toContainText("旧策略包未声明冻结股票池身份");
  expect(createBodies[0]?.universe_selection).toEqual({ mode: "index_union", pool_ids: ["csi300", "csi500"] });
  await page.getByTestId("advisory-target-count").fill("5");
  await expect(page.getByTestId("advisory-create-delivery-preflight")).toHaveCount(0);

  expect(pageErrors).toEqual([]);
  expect(consoleErrors).toEqual([]);
  expect(badResponses).toEqual([]);
});

test("Advisory delivery preflight blocks an incompatible package before create mutation", async ({ page }) => {
  await mockShellApis(page);
  const { calls, createBodies, deliveryPreflightBodies } = await mockAdvisoryApis(page, {
    deliveryPreflight: {
      ok: true,
      schema_version: "advisory_delivery_preflight_v1",
      overall_status: "BLOCKED",
      package: {
        package_id: "pkg_codex_smoke",
        manifest_sha256: "b".repeat(64),
        package_status: "SELECTION_ENABLED",
        source_type: "qe_experiment",
        source_id: "qe_restricted",
        asset_eligible: true,
        asset_blockers: [],
      },
      universe_compatibility: {
        status: "PACKAGE_IDENTITY_MISMATCH",
        requested: { mode: "stock_universe", pool_ids: [] },
        source_declared: { mode: "single_index", pool_ids: ["csi300"] },
        evidence_paths: ["backtest_context.daily_strategy.custom_params.universe_selection"],
        evidence_errors: [],
      },
      policy_compatibility: {
        status: "NEW_POLICY_BINDING_REQUIRED",
        requested_target_count: 20,
        active_target_count: null,
        package_backtest_topk: 20,
        package_policy_authority: "DIAGNOSTIC_ONLY_NOT_ADVISORY_RUNTIME_AUTHORITY",
      },
      model_compatibility: {
        status: "NOT_APPLICABLE",
        validation_stage: "NOT_APPLICABLE",
        binding_version_id: null,
      },
      blockers: ["PACKAGE_UNIVERSE_IDENTITY_MISMATCH"],
      warnings: [],
    },
  });
  let dialogCount = 0;
  page.on("dialog", async (dialog) => {
    dialogCount += 1;
    await dialog.dismiss();
  });

  await page.goto("/paper-v2/advisory/manage");
  await page.getByTestId("advisory-package-select-pkg-1").selectOption("pkg_codex_smoke");
  await page.getByTestId("advisory-create-program").click();

  await expect(page.getByTestId("advisory-create-delivery-preflight")).toContainText("交付预检未通过");
  await expect(page.getByTestId("advisory-create-delivery-preflight")).toContainText("策略包股票池不能覆盖目标荐股股票池");
  expect(deliveryPreflightBodies).toHaveLength(1);
  expect(createBodies).toHaveLength(0);
  expect(calls.filter((entry) => entry === "POST /api/v1/advisory/programs")).toHaveLength(0);
  expect(dialogCount).toBe(0);
});

test("Advisory calibrated outcome shows calibrated and raw values without hiding M4", async ({ page }) => {
  await mockShellApis(page);
  await mockAdvisoryApis(page, {
    modelShadowByProgramId: {
      [PROGRAM_ID]: {
        status: "EXPERIMENTAL_SHADOW",
        calibration_state: "UNCALIBRATED",
        program_id: PROGRAM_ID,
        target_trade_date: "2026-06-05",
        candidate_count: 1,
        shortlist_count: 1,
        candidates: [{
          symbol: "000002.SZ",
          selection_effective_rank: 2,
          selection_score: 0.6,
          advisory_model_rank: 1,
          advisory_model_score: 0.9,
          is_top5: true,
          top_feature_contributions: [],
        }],
        baselines: {},
        hmm_unavailable: [],
        outcome: {
          status: "EXPERIMENTAL_SHADOW",
          calibration_state: "PARTIAL",
          calibration_policy_version: "advisory_outcome_calibration_policy_v1",
          parent_outcome_bundle_id: "outcome_bundle_v1",
          binary_calibration_state: "CALIBRATED",
          return_interval_calibration_state: "CALIBRATED",
          path_upper_calibration_state: "CALIBRATED",
          holding_calibration_state: "UNCALIBRATED",
          outcome_bundle_id: "outcome_bundle_v2",
          parent_bundle_id: "bundle_ui",
          model_version: "advoutcal_ui",
          horizons: OUTCOME_HORIZONS,
          candidates: [calibratedOutcomeCandidate("000002.SZ")],
          reason_code: null,
          message: null,
        },
        price_range: {
          status: "EXPERIMENTAL_SHADOW",
          calibration_state: "UNCALIBRATED",
          price_range_bundle_id: "price_range_bundle_ui",
          parent_bundle_id: "bundle_ui",
          outcome_bundle_id: "outcome_bundle_v1",
          model_version: "advprreq_ui",
          price_basis: "UNADJUSTED_CNY_DECISION_CLOSE",
          candidates: [priceRangeCandidate("000002.SZ")],
          reason_code: null,
          message: null,
        },
        reason_code: null,
        message: null,
      },
    },
  });

  await page.goto("/paper-v2/advisory/manage");
  const row = page.getByTestId("advisory-outcome-table").locator("tbody tr").first();
  await expect(page.getByTestId("advisory-outcome-shadow")).toContainText("PARTIAL");
  await expect(row).toContainText("校准");
  await expect(row).toContainText("raw");
  await expect(row).toContainText("64.0%");
  await expect(row).toContainText("60.0%");
  await expect(row).toContainText("UNCALIBRATED");
  await expect(page.getByTestId("advisory-price-range-shadow")).toContainText("EXPERIMENTAL_SHADOW");
});


test("Advisory calibrated daily entry interval keeps the raw interval visible", async ({ page }) => {
  await mockShellApis(page);
  await mockAdvisoryApis(page, {
    modelShadowByProgramId: {
      [PROGRAM_ID]: {
        status: "EXPERIMENTAL_SHADOW",
        calibration_state: "UNCALIBRATED",
        program_id: PROGRAM_ID,
        target_trade_date: "2026-06-05",
        candidate_count: 1,
        shortlist_count: 1,
        candidates: [],
        baselines: {},
        hmm_unavailable: [],
        outcome: {
          status: "EXPERIMENTAL_SHADOW",
          calibration_state: "UNCALIBRATED",
          outcome_bundle_id: "outcome_bundle_ui",
          parent_bundle_id: "bundle_ui",
          model_version: "advoutreq_ui",
          horizons: OUTCOME_HORIZONS,
          candidates: [outcomeCandidate("000002.SZ")],
          reason_code: null,
          message: null,
        },
        price_range: {
          status: "EXPERIMENTAL_SHADOW",
          calibration_state: "CALIBRATED_INTERVAL",
          price_range_bundle_id: "price_range_bundle_v2_ui",
          parent_bundle_id: "bundle_ui",
          outcome_bundle_id: "outcome_bundle_ui",
          model_version: "advprcal_ui",
          price_basis: "UNADJUSTED_CNY_DECISION_CLOSE",
          candidates: [calibratedPriceRangeCandidate("000002.SZ")],
          reason_code: null,
          message: null,
        },
        reason_code: null,
        message: null,
      },
    },
  });

  await page.goto("/paper-v2/advisory/manage");
  const row = page.getByTestId("advisory-price-range-table").locator("tbody tr").first();
  await expect(page.getByTestId("advisory-price-range-shadow")).toContainText(
    "CALIBRATED_INTERVAL",
  );
  await expect(row).toContainText("9.80 - 10.20");
  await expect(row).toContainText("9.90 - 10.10");
  await expect(row).toContainText("AVAILABLE");
  await expect(row).not.toContainText("可执行概率");
});


test("Advisory model unavailability preserves independent entry prices and the persisted rule list", async ({ page }) => {
  const price = calibratedPriceRangeCandidate("000001.SZ");
  const auxiliary = { status: "UNAVAILABLE" as const, payload: null, source_identity: null, reason_code: "OUTCOME_ROLE_UNAVAILABLE" };
  const badResponses: string[] = [];
  page.on("response", (response) => {
    if (response.url().includes("/api/v1/advisory/") && response.status() >= 400) {
      badResponses.push(`${response.status()} ${response.url()}`);
    }
  });
  await mockShellApis(page);
  await mockAdvisoryApis(page, {
    modelShadowByProgramId: {
      [PROGRAM_ID]: {
        status: "MODEL_UNAVAILABLE",
        calibration_state: "UNCALIBRATED",
        program_id: PROGRAM_ID,
        target_trade_date: "2026-06-05",
        candidate_count: 0,
        shortlist_count: 0,
        candidates: [],
        baselines: {},
        hmm_unavailable: [],
        reason_code: "ADVISORY_MODEL_ROOT_NOT_CONFIGURED",
        message: "model root is not configured",
        entry_price: {
          schema_version: "advisory_entry_price_envelope_v2", role: "ENTRY_PRICE",
          projection_producer_version: "advisory_entry_price_core_v1",
          objective_contract: "RISK_MANAGED_ADVISORY", evidence_state: "CONFIRMED_PRICE_DISTRIBUTION",
          availability_status: "AVAILABLE", auxiliary_availability: "UNAVAILABLE",
          program_id: PROGRAM_ID, binding_version_id: activeBinding.binding_version_id, package_id: "pkg_codex_smoke",
          package_manifest_sha256: "a".repeat(64), style_profile_hash: "b".repeat(64), review_policy_sha256: "c".repeat(64),
          universe_identity_sha256: "d".repeat(64), candidate_projection_sha256: "e".repeat(64), feature_schema_sha256: "f".repeat(64),
          training_lineage: { parent_bundle_id: "1".repeat(64), outcome_bundle_id: "2".repeat(64) },
          role_binding_sha256: "3".repeat(64), price_range_bundle_id: "4".repeat(64), price_range_bundle_manifest_sha256: "5".repeat(64),
          decision_as_of_trade_date: "2026-06-04", price_basis: "UNADJUSTED_CNY_DECISION_CLOSE",
          nominal_coverage: 0.8, calibration_state: "CALIBRATED_INTERVAL", reason_code: null, message: null,
          target_trade_date: "2026-06-05", candidate_count: 1, available_count: 1, unavailable_count: 0,
          candidates: [{
            symbol: "000001.SZ", decision_reference_price: 10, decision_price_trade_date: "2026-06-04",
            target_raw_price_multiplier: 1, tick_size: 0.01, regulatory_price_range: price.regulatory_price_range,
            entry_price: { status: "AVAILABLE", raw_range: price.entry_price_range, calibrated_range: price.calibrated_entry_price_range,
              calibration: price.entry_gap_calibration, reason_code: null, message: null },
            take_profit: auxiliary, protective: auxiliary, stop_loss: auxiliary,
          }],
        } satisfies AdvisoryEntryPrice,
      },
    },
  });

  await page.goto("/paper-v2/advisory/manage");

  await expect(page.getByTestId("advisory-model-shadow-unavailable")).toContainText(
    "ADVISORY_MODEL_ROOT_NOT_CONFIGURED",
  );
  await expect(page.getByTestId("advisory-list-items-table")).toContainText("000001.SZ");
  await expect(page.getByTestId("advisory-model-shadow-table")).toHaveCount(0);
  await expect(page.getByTestId("advisory-entry-price-row")).toContainText("9.80 - 10.20 / 10.00");
  await expect(page.getByTestId("advisory-entry-evidence")).toContainText("不代表收益验证通过");
  await expect(page.getByTestId("advisory-entry-price-row")).toContainText("止盈未验证");
  expect(badResponses).toEqual([]);
});

test("Advisory outcome unavailability preserves the M2 ranking table", async ({ page }) => {
  await mockShellApis(page);
  await mockAdvisoryApis(page, {
    modelShadowByProgramId: {
      [PROGRAM_ID]: {
        status: "EXPERIMENTAL_SHADOW",
        calibration_state: "UNCALIBRATED",
        program_id: PROGRAM_ID,
        target_trade_date: "2026-06-05",
        candidate_count: 1,
        shortlist_count: 1,
        candidates: [{
          symbol: "000001.SZ",
          selection_effective_rank: 1,
          selection_score: 0.8,
          advisory_model_rank: 1,
          advisory_model_score: 0.9,
          is_top5: true,
          top_feature_contributions: [],
        }],
        baselines: {},
        hmm_unavailable: [],
        outcome: {
          status: "OUTCOME_UNAVAILABLE",
          calibration_state: "UNCALIBRATED",
          outcome_bundle_id: null,
          parent_bundle_id: null,
          model_version: null,
          horizons: OUTCOME_HORIZONS,
          candidates: [],
          reason_code: "ADVISORY_OUTCOME_BUNDLE_NOT_AVAILABLE",
          message: "no exact outcome binding",
        },
        reason_code: null,
        message: null,
      },
    },
  });

  await page.goto("/paper-v2/advisory/manage");

  await expect(page.getByTestId("advisory-model-shadow-table").locator("tbody tr")).toHaveCount(1);
  await expect(page.getByTestId("advisory-outcome-unavailable")).toContainText(
    "ADVISORY_OUTCOME_BUNDLE_NOT_AVAILABLE",
  );
  await expect(page.getByTestId("advisory-list-items-table")).toContainText("000001.SZ");
});

test("Advisory missing outcome response is explicit and preserves M2 ranking", async ({ page }) => {
  await mockShellApis(page);
  await mockAdvisoryApis(page, {
    modelShadowByProgramId: {
      [PROGRAM_ID]: {
        status: "EXPERIMENTAL_SHADOW",
        calibration_state: "UNCALIBRATED",
        program_id: PROGRAM_ID,
        target_trade_date: "2026-06-05",
        candidate_count: 1,
        shortlist_count: 1,
        candidates: [{
          symbol: "000001.SZ",
          selection_effective_rank: 1,
          selection_score: 0.8,
          advisory_model_rank: 1,
          advisory_model_score: 0.9,
          is_top5: true,
          top_feature_contributions: [],
        }],
        baselines: {},
        hmm_unavailable: [],
        reason_code: null,
        message: null,
      },
    },
  });

  await page.goto("/paper-v2/advisory/manage");

  await expect(page.getByTestId("advisory-model-shadow-table").locator("tbody tr")).toHaveCount(1);
  await expect(page.getByTestId("advisory-outcome-unavailable")).toContainText(
    "ADVISORY_OUTCOME_RESPONSE_MISSING",
  );
});

test("Advisory model shadow does not create page overflow across approved viewports", async ({ page }) => {
  const pageErrors: string[] = [];
  const badResponses: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("response", (response) => {
    if (response.url().includes("/api/v1/advisory/") && response.status() >= 400) {
      badResponses.push(`${response.status()} ${response.url()}`);
    }
  });
  await mockShellApis(page);
  await mockAdvisoryApis(page);

  for (const viewport of [
    { width: 375, height: 812 },
    { width: 768, height: 1024 },
    { width: 1440, height: 900 },
  ]) {
    await page.setViewportSize(viewport);
    await page.goto("/paper-v2/advisory/manage");
    await expect(page.getByTestId("advisory-model-shadow")).toContainText("EXPERIMENTAL_SHADOW");
    const pageOverflow = await page.evaluate(
      () => document.documentElement.scrollWidth > document.documentElement.clientWidth,
    );
    expect(pageOverflow, `${viewport.width}x${viewport.height} page overflow`).toBe(false);
    const bounds = await page.getByTestId("advisory-model-shadow").boundingBox();
    expect(bounds).not.toBeNull();
    expect(bounds!.x).toBeGreaterThanOrEqual(0);
    expect(bounds!.x + bounds!.width).toBeLessThanOrEqual(viewport.width + 1);
  }
  expect(pageErrors).toEqual([]);
  expect(badResponses).toEqual([]);
});

test("Advisory review defaults to next target date after current target was published", async ({ page }) => {
  const pageErrors: string[] = [];
  const badResponses: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("response", (response) => {
    if (response.url().includes("/api/v1/advisory/") && response.status() >= 400) {
      badResponses.push(`${response.status()} ${response.url()}`);
    }
  });

  await mockShellApis(page, {
    as_of_date: "2026-06-09",
    latest_trading_day: "2026-06-09",
    data_ready_latest_date: "2026-06-09",
    trading_days: ["2026-06-09", "2026-06-10"],
    replay_end_date: "2026-06-09",
    next_trading_day: "2026-06-10",
    trading_day_status: {
      is_trading_day: true,
      previous_trading_day: "2026-06-08",
      next_trading_day: "2026-06-10",
    },
  });
  const { calls, reviewBodies } = await mockAdvisoryApis(page, {
    initialProgramStatus: "ENABLED",
    initialLatestReviewTradeDate: "2026-06-09",
    initialLastReviewStatus: "SUCCEEDED",
    initialListVersions: [publishedListVersion("2026-06-09", "2026-06-08")],
  });

  await page.goto("/paper-v2/advisory/manage");

  await expect(page.getByTestId("advisory-review-target-date")).toHaveText("2026-06-10");
  await expect(page.getByTestId("advisory-review-progress-summary")).toContainText("最新已发布目标日 2026-06-09");
  await expect(page.getByTestId("advisory-review-missing-dates")).toContainText("无");
  await expect(page.getByTestId("advisory-review-execution-scope")).toContainText("本次按钮只执行目标交易日 2026-06-10");
  await expect(page.getByTestId("advisory-review-data-cutoff")).toContainText("2026-06-09");
  await expect(page.getByTestId(`advisory-run-${PROGRAM_ID}`)).toBeEnabled();

  await page.getByTestId(`advisory-run-${PROGRAM_ID}`).click();
  await expect.poll(() => calls.filter((entry) => entry.endsWith(`/programs/${PROGRAM_ID}/reviews/run`)).length).toBe(1);
  expect(reviewBodies.at(-1)).toMatchObject({
    trade_date: "2026-06-10",
    target_trade_date: "2026-06-10",
    selection_as_of_trade_date: "2026-06-09",
    runtime_config: {
      advisory_date_context: {
        target_trade_date: "2026-06-10",
        selection_as_of_trade_date: "2026-06-09",
      },
      selection_artifact_config: {
        cutoff_date: "2026-06-09",
        cutoff_policy: "FIXED_CUTOFF",
      },
    },
  });
  await expect(page.getByTestId(`advisory-run-${PROGRAM_ID}`)).toBeDisabled();
  await expect(page.getByTestId("advisory-list-version-summary")).toContainText("advlv_20260610");

  expect(pageErrors).toEqual([]);
  expect(badResponses).toEqual([]);
});

test("Advisory review defaults to earliest missing target date and keeps catch-up enabled", async ({ page }) => {
  const pageErrors: string[] = [];
  const badResponses: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("response", (response) => {
    if (response.url().includes("/api/v1/advisory/") && response.status() >= 400) {
      badResponses.push(`${response.status()} ${response.url()}`);
    }
  });

  await mockShellApis(page, {
    as_of_date: "2026-06-10",
    latest_trading_day: "2026-06-09",
    data_ready_latest_date: "2026-06-09",
    replay_end_date: "2026-06-09",
    next_trading_day: "2026-06-11",
    trading_days: ["2026-06-08", "2026-06-09"],
    trading_day_status: {
      is_trading_day: true,
      previous_trading_day: "2026-06-09",
      next_trading_day: "2026-06-11",
    },
  });
  const { calls, reviewBodies } = await mockAdvisoryApis(page, {
    initialProgramStatus: "ENABLED",
    initialLatestReviewTradeDate: "2026-06-09",
    initialLastReviewStatus: "SUCCEEDED",
    initialListVersions: [publishedListVersion("2026-06-09", "2026-06-08")],
  });

  await page.goto("/paper-v2/advisory/manage");

  await expect(page.getByTestId("advisory-review-target-date")).toHaveText("2026-06-10");
  await expect(page.getByTestId("advisory-review-target-select").locator("option").first()).toHaveText(/待补跑目标日 2026-06-10/);
  await expect(page.getByTestId("advisory-review-missing-dates")).toContainText("2026-06-10");
  await expect(page.getByTestId("advisory-review-execution-scope")).toContainText("不是一次性补全所有漏评日");
  await expect(page.getByTestId("advisory-review-data-cutoff")).toContainText("2026-06-09");
  await expect(page.getByTestId(`advisory-run-${PROGRAM_ID}`)).toBeEnabled();
  await expect(page.getByTestId(`advisory-run-${PROGRAM_ID}`)).toHaveText("执行复评");

  await page.getByTestId(`advisory-run-${PROGRAM_ID}`).click();
  await expect.poll(() => calls.filter((entry) => entry.endsWith(`/programs/${PROGRAM_ID}/reviews/run`)).length).toBe(1);
  expect(reviewBodies.at(-1)).toMatchObject({
    trade_date: "2026-06-10",
    target_trade_date: "2026-06-10",
    selection_as_of_trade_date: "2026-06-09",
    runtime_config: {
      advisory_date_context: {
        target_trade_date: "2026-06-10",
        selection_as_of_trade_date: "2026-06-09",
      },
      selection_artifact_config: {
        cutoff_date: "2026-06-09",
        cutoff_policy: "FIXED_CUTOFF",
      },
    },
  });
  await expect(page.getByTestId("advisory-review-target-date")).toHaveText("2026-06-11");
  await expect(page.getByTestId(`advisory-run-${PROGRAM_ID}`)).toBeEnabled();
  await expect(page.getByTestId(`advisory-run-${PROGRAM_ID}`)).toHaveText("执行复评");
  await expect(page.getByTestId("advisory-list-version-summary")).toContainText("advlv_20260610");

  expect(pageErrors).toEqual([]);
  expect(badResponses).toEqual([]);
});

test("Advisory leaderboard keeps legacy manual multi-package rows readable but retired", async ({ page }) => {
  const pageErrors: string[] = [];
  const badResponses: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("response", (response) => {
    if (response.url().includes("/api/v1/advisory/") && response.status() >= 400) {
      badResponses.push(`${response.status()} ${response.url()}`);
    }
  });

  const rowProgramId = "adv_dual_package_program";
  const rowVersions: JsonObject[] = [
    { ...publishedListVersion("2026-06-10", "2026-06-09"), program_id: rowProgramId },
    { ...publishedListVersion("2026-06-09", "2026-06-08"), program_id: rowProgramId },
  ];
  const rowProgram = {
    ...program,
    program_id: rowProgramId,
    program_name: "每日 Top20 荐股任务双策略包",
    status: "ENABLED",
    package_mode: "weighted_rank_fusion",
    package_ids: ["pkg_codex_smoke", "pkg_second_candidate"],
    package_weights: { pkg_codex_smoke: 0.6, pkg_second_candidate: 0.4 },
    latest_review_trade_date: "2026-06-09",
    last_review_status: "SUCCEEDED",
  };
  const rowLeaderboard = {
    ...rowProgram,
    latest_recommendation_list_version_id: rowVersions[0]["list_version_id"],
    latest_recommendation_trade_date: rowVersions[0]["trade_date"],
    latest_recommendation_target_trade_date: rowVersions[0]["target_trade_date"],
    latest_recommendation_selection_as_of_trade_date: rowVersions[0]["selection_as_of_trade_date"],
    latest_recommendation_generated_at: rowVersions[0]["created_at"],
    latest_recommendation_version_status: rowVersions[0]["version_status"],
    published_recommendation_target_trade_dates: rowVersions.map((version) => String(version["target_trade_date"] || version["trade_date"])),
    entered_episode_count: 21,
    active_count: 20,
    take_profit_count: 0,
    stop_loss_count: 1,
    win_rate: 0.381,
    avg_return_bps: -183,
    metric_status: "READY",
    metric_evaluable_count: 21,
    metric_mark_trade_date: "2026-06-10",
  };

  await mockShellApis(page, {
    as_of_date: "2026-06-10",
    latest_trading_day: "2026-06-10",
    data_ready_latest_date: "2026-06-10",
    replay_end_date: "2026-06-10",
    next_trading_day: "2026-06-11",
    trading_days: ["2026-06-08", "2026-06-09", "2026-06-10"],
    trading_day_status: {
      is_trading_day: true,
      previous_trading_day: "2026-06-09",
      next_trading_day: "2026-06-11",
    },
  });
  const { calls } = await mockAdvisoryApis(page, {
    initialProgramStatus: "ENABLED",
    initialLatestReviewTradeDate: "2026-06-08",
    initialLastReviewStatus: "SUCCEEDED",
    initialListVersions: [publishedListVersion("2026-06-08", "2026-06-05")],
    extraPrograms: [rowProgram],
    extraLeaderboardRows: [rowLeaderboard],
    listVersionsByProgramId: { [rowProgramId]: rowVersions },
  });

  await page.goto("/paper-v2/advisory/manage");

  await expect(page.getByTestId("advisory-review-target-date")).toHaveText("2026-06-09");
  await expect(page.getByTestId(`advisory-row-latest-context-${rowProgramId}`)).toContainText("预测目标：2026-06-10");
  await expect(page.getByTestId(`advisory-row-review-progress-${rowProgramId}`)).toContainText("本行待执行目标：2026-06-11");
  await expect(page.getByTestId(`advisory-row-review-progress-${rowProgramId}`)).toContainText("缺失：无");
  await expect(page.getByTestId(`advisory-run-${rowProgramId}`)).toBeDisabled();
  await expect(page.getByTestId(`advisory-run-${rowProgramId}`)).toHaveText("已退役");
  await expect(page.getByText("历史手工多包任务只保留查询；请改用经过回测验证的原生多 Alpha 父包。", { exact: true })).toBeVisible();
  expect(calls.filter((entry) => entry.endsWith(`/programs/${rowProgramId}/reviews/run`))).toHaveLength(0);

  expect(pageErrors).toEqual([]);
  expect(badResponses).toEqual([]);
});

test("Advisory catch-up uses the nearest previous data-ready trading day for a missed historical target", async ({ page }) => {
  const pageErrors: string[] = [];
  const badResponses: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("response", (response) => {
    if (response.url().includes("/api/v1/advisory/") && response.status() >= 400) {
      badResponses.push(`${response.status()} ${response.url()}`);
    }
  });

  await mockShellApis(page, {
    as_of_date: "2026-06-10",
    latest_trading_day: "2026-06-10",
    data_ready_latest_date: "2026-06-10",
    replay_end_date: "2026-06-10",
    next_trading_day: "2026-06-11",
    trading_days: ["2026-06-05", "2026-06-08", "2026-06-09", "2026-06-10"],
    trading_day_status: {
      is_trading_day: true,
      previous_trading_day: "2026-06-09",
      next_trading_day: "2026-06-11",
    },
  });
  const { reviewBodies } = await mockAdvisoryApis(page, {
    initialProgramStatus: "ENABLED",
    initialLatestReviewTradeDate: "2026-06-09",
    initialLastReviewStatus: "SUCCEEDED",
    initialListVersions: [
      publishedListVersion("2026-06-09", "2026-06-08"),
      publishedListVersion("2026-06-05", "2026-06-04"),
    ],
  });

  await page.goto("/paper-v2/advisory/manage");

  await expect(page.getByTestId("advisory-review-target-date")).toHaveText("2026-06-08");
  await expect(page.getByTestId("advisory-review-target-select").locator("option").first()).toHaveText(/待补跑目标日 2026-06-08/);
  await expect(page.getByTestId("advisory-review-progress-summary")).toContainText("当前连续复评到 2026-06-05");
  await expect(page.getByTestId("advisory-review-missing-dates")).toContainText("2026-06-08");
  await expect(page.getByTestId("advisory-review-missing-dates")).toContainText("2026-06-10");
  await expect(page.getByTestId("advisory-review-data-cutoff")).toContainText("2026-06-05");

  await page.getByTestId(`advisory-run-${PROGRAM_ID}`).click();
  expect(reviewBodies.at(-1)).toMatchObject({
    trade_date: "2026-06-08",
    target_trade_date: "2026-06-08",
    selection_as_of_trade_date: "2026-06-05",
    runtime_config: {
      advisory_date_context: {
        target_trade_date: "2026-06-08",
        selection_as_of_trade_date: "2026-06-05",
      },
      selection_artifact_config: {
        cutoff_date: "2026-06-05",
        cutoff_policy: "FIXED_CUTOFF",
      },
    },
  });

  expect(pageErrors).toEqual([]);
  expect(badResponses).toEqual([]);
});

test("Advisory catch-up all runs missing target dates sequentially", async ({ page }) => {
  const pageErrors: string[] = [];
  const badResponses: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("response", (response) => {
    if (response.url().includes("/api/v1/advisory/") && response.status() >= 400) {
      badResponses.push(`${response.status()} ${response.url()}`);
    }
  });

  await mockShellApis(page, {
    as_of_date: "2026-06-10",
    latest_trading_day: "2026-06-10",
    data_ready_latest_date: "2026-06-10",
    replay_end_date: "2026-06-10",
    next_trading_day: "2026-06-11",
    trading_days: ["2026-06-05", "2026-06-08", "2026-06-09", "2026-06-10"],
    trading_day_status: {
      is_trading_day: true,
      previous_trading_day: "2026-06-09",
      next_trading_day: "2026-06-11",
    },
  });
  const { calls, reviewBodies } = await mockAdvisoryApis(page, {
    initialProgramStatus: "ENABLED",
    initialLatestReviewTradeDate: "2026-06-09",
    initialLastReviewStatus: "SUCCEEDED",
    initialListVersions: [
      publishedListVersion("2026-06-09", "2026-06-08"),
      publishedListVersion("2026-06-05", "2026-06-04"),
    ],
  });

  await page.goto("/paper-v2/advisory/manage");

  await expect(page.getByTestId("advisory-review-missing-dates")).toContainText("2026-06-08");
  await expect(page.getByTestId("advisory-review-missing-dates")).toContainText("2026-06-10");
  await expect(page.getByTestId("advisory-selected-catchup")).toHaveText("补齐全部缺失复评（2 天）");

  const runCallsBefore = calls.filter((entry) => entry.endsWith(`/programs/${PROGRAM_ID}/reviews/run`)).length;
  await page.getByTestId("advisory-selected-catchup").click();
  await expect.poll(() => calls.filter((entry) => entry.endsWith(`/programs/${PROGRAM_ID}/reviews/run`)).length).toBe(runCallsBefore + 2);
  const catchUpBodies = reviewBodies.slice(-2);
  expect(catchUpBodies.map((body) => body.trade_date)).toEqual(["2026-06-08", "2026-06-10"]);
  expect(catchUpBodies.map((body) => body.selection_as_of_trade_date)).toEqual(["2026-06-05", "2026-06-09"]);
  expect(catchUpBodies[0]).toMatchObject({
    runtime_config: {
      advisory_date_context: {
        target_trade_date: "2026-06-08",
        selection_as_of_trade_date: "2026-06-05",
      },
    },
  });
  expect(catchUpBodies[1]).toMatchObject({
    runtime_config: {
      advisory_date_context: {
        target_trade_date: "2026-06-10",
        selection_as_of_trade_date: "2026-06-09",
      },
    },
  });

  expect(pageErrors).toEqual([]);
  expect(badResponses).toEqual([]);
});

test("Advisory native multi-alpha parent binding is scoped per active program", async ({ page }) => {
  const pageErrors: string[] = [];
  const badResponses: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("response", (response) => {
    if (response.url().includes("/api/v1/advisory/") && response.status() >= 400) {
      badResponses.push(`${response.status()} ${response.url()}`);
    }
  });

  const rowProgramId = "adv_native_parent_program";
  const rowBinding = {
    ...activeBinding,
    binding_version_id: "advb_native_active",
    program_id: rowProgramId,
    package_mode: "single_package",
    package_ids: ["pkg_codex_smoke"],
    package_weights: { pkg_codex_smoke: 1 },
  };
  const rowVersions: JsonObject[] = [
    { ...publishedListVersion("2026-06-10", "2026-06-09"), program_id: rowProgramId, binding_version_id: rowBinding.binding_version_id, list_version_id: "advlv_dual_20260610" },
  ];
  const rowProgram = {
    ...program,
    program_id: rowProgramId,
    program_name: "每日 Top20 原生多 Alpha 父包",
    status: "ENABLED",
    package_mode: "single_package",
    package_ids: ["pkg_codex_smoke"],
    package_weights: { pkg_codex_smoke: 1 },
    latest_review_trade_date: "2026-06-10",
    last_review_status: "SUCCEEDED",
  };
  const rowLeaderboard = {
    ...rowProgram,
    latest_recommendation_list_version_id: rowVersions[0]["list_version_id"],
    latest_recommendation_trade_date: rowVersions[0]["trade_date"],
    latest_recommendation_target_trade_date: rowVersions[0]["target_trade_date"],
    latest_recommendation_selection_as_of_trade_date: rowVersions[0]["selection_as_of_trade_date"],
    latest_recommendation_generated_at: rowVersions[0]["created_at"],
    latest_recommendation_version_status: rowVersions[0]["version_status"],
    published_recommendation_target_trade_dates: ["2026-06-10"],
    entered_episode_count: 21,
    active_count: 20,
    take_profit_count: 1,
    stop_loss_count: 0,
    win_rate: 0.52,
    avg_return_bps: 188,
    metric_status: "READY",
    metric_evaluable_count: 21,
    metric_mark_trade_date: "2026-06-10",
  };

  await mockShellApis(page, {
    as_of_date: "2026-06-10",
    latest_trading_day: "2026-06-10",
    data_ready_latest_date: "2026-06-10",
    replay_start_date: "2026-06-05",
    replay_end_date: "2026-06-10",
    next_trading_day: "2026-06-11",
    trading_days: ["2026-06-05", "2026-06-08", "2026-06-09", "2026-06-10"],
    trading_day_status: {
      is_trading_day: true,
      previous_trading_day: "2026-06-09",
      next_trading_day: "2026-06-11",
    },
  });
  const { calls, applyBindingBodies, deliveryPreflightBodies } = await mockAdvisoryApis(page, {
    initialProgramStatus: "ENABLED",
    initialLatestReviewTradeDate: "2026-06-09",
    initialLastReviewStatus: "SUCCEEDED",
    initialListVersions: [publishedListVersion("2026-06-09", "2026-06-08")],
    extraPrograms: [rowProgram],
    extraLeaderboardRows: [rowLeaderboard],
    listVersionsByProgramId: { [rowProgramId]: rowVersions },
    bindingsByProgramId: { [rowProgramId]: [rowBinding] },
  });

  await page.goto("/paper-v2/advisory/manage");

  await expect(page.getByTestId(`advisory-manage-strategy-${rowProgramId}`)).toBeVisible();
  await page.getByTestId(`advisory-manage-strategy-${rowProgramId}`).click();
  await expect(page.getByTestId(`advisory-strategy-manager-${rowProgramId}`)).toContainText("只作用于本荐股任务");
  await expect(page.getByTestId(`advisory-strategy-package-${rowProgramId}-pkg-1`).locator("option[value=\"pkg_codex_smoke\"]")).toHaveText(/Codex Smoke Top20/);
  await expect(page.getByPlaceholder("strategy_package_id")).toHaveCount(0);
  await expect(page.getByText("选股运行 ID")).toHaveCount(0);

  await page.getByTestId(`advisory-strategy-package-${rowProgramId}-pkg-1`).selectOption("pkg_second_candidate");
  await page.getByTestId(`advisory-strategy-universe-mode-${rowProgramId}`).selectOption("index_union");
  await page.getByTestId(`advisory-strategy-universe-pools-${rowProgramId}`).selectOption(["csi300", "csi500"]);
  await page.getByTestId(`advisory-strategy-apply-${rowProgramId}`).click();
  await expect.poll(() => calls.filter((entry) => entry.endsWith(`/programs/${rowProgramId}/bindings/apply`)).length).toBe(1);
  expect(deliveryPreflightBodies.at(-1)).toEqual({
    package_id: "pkg_second_candidate",
    universe_selection: { mode: "index_union", pool_ids: ["csi300", "csi500"] },
    target_count: 20,
    program_id: rowProgramId,
  });
  expect(calls.filter((entry) => entry.endsWith(`/programs/${PROGRAM_ID}/bindings/apply`))).toHaveLength(0);
  expect(applyBindingBodies.at(-1)).toMatchObject({
    binding: {
      package_mode: "single_package",
      package_ids: ["pkg_second_candidate"],
      package_weights: { pkg_second_candidate: 1 },
      target_count: 20,
      universe_selection: { mode: "index_union", pool_ids: ["csi300", "csi500"] },
    },
    source_replay_run_id: null,
    expected_program_version: 1,
    expected_binding_version_id: "advb_native_active",
    effective_from_trade_date: "2026-06-11",
  });
  await expect(page.getByTestId(`advisory-strategy-apply-result-${rowProgramId}`)).toContainText("已应用新策略绑定");
  await expect(page.getByTestId(`advisory-strategy-delivery-preflight-${rowProgramId}`)).toContainText("基线可用");
  await page.getByTestId(`advisory-strategy-target-count-${rowProgramId}`).fill("5");
  await expect(page.getByTestId(`advisory-strategy-delivery-preflight-${rowProgramId}`)).toHaveCount(0);
  await expect(page.getByTestId(`advisory-row-latest-context-${PROGRAM_ID}`)).toContainText("预测目标：2026-06-09");
  await expect(page.getByTestId(`advisory-row-latest-context-${rowProgramId}`)).toContainText("预测目标：2026-06-10");

  expect(pageErrors).toEqual([]);
  expect(badResponses).toEqual([]);
});

test("Advisory page exposes initial list generation when a new program has no list versions", async ({ page }) => {
  const newProgramId = "adv_new_initial_program";
  const calls: string[] = [];
  const reviewBodies: JsonObject[] = [];
  const pageErrors: string[] = [];
  const badResponses: string[] = [];
  let latestReviewTradeDate: string | null = null;
  let lastReviewStatus: string | null = null;
  let initialTargetDate = "2026-06-08";
  let currentListVersions: JsonObject[] = [];
  let detailByVersion: Record<string, { list_version: JsonObject; items: JsonObject[] }> = {};
  const newBinding = { ...activeBinding, program_id: newProgramId, binding_version_id: "advb_new_initial" };
  const enabledProgram = () => ({
    ...program,
    program_id: newProgramId,
    program_name: "新建荐股任务",
    status: "ENABLED",
    latest_review_trade_date: latestReviewTradeDate,
    last_review_status: lastReviewStatus,
  });
  const initialPayload = (preview: boolean, tradeDate = initialTargetDate) => {
    const suffix = tradeDate.replaceAll("-", "");
    const listVersionId = preview ? `advlv_preview_initial_${suffix}` : `advlv_initial_${suffix}`;
    return {
      ok: true,
      review: {
        program: enabledProgram(),
        trade_date: tradeDate,
        review_status: "SUCCEEDED",
        decisions: reviews.slice(0, 1).map((row) => ({ ...row, trade_date: tradeDate, action: "ENTER" })),
        active_pool: [],
        metrics: {},
        preview,
        binding_version_id: newBinding.binding_version_id,
        review_run_id: preview ? "advrun_preview_initial_20260608" : "advrun_initial_20260608",
        list_version_id: listVersionId,
        change_summary: { entered_count: 1, held_count: 0, exited_count: 0, waiting_count: 0, turnover_rate: 1, overlap_rate: null },
        list_items: initialListItems.map((item) => ({
          ...item,
          program_id: newProgramId,
          binding_version_id: newBinding.binding_version_id,
          list_version_id: listVersionId,
          operation_advice_json: { advice_type: "ENTER", human_label: preview ? "initial preview" : "initial enter", reason_summary: "INITIAL_TOPK" },
        })),
      },
    };
  };

  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("response", (response) => {
    if (response.url().includes("/api/v1/advisory/") && response.status() >= 400) {
      badResponses.push(`${response.status()} ${response.url()}`);
    }
  });

  await mockShellApis(page);
  await mockAdvisoryApis(page, { extraPrograms: [enabledProgram()] });
  await page.route("**/api/v1/advisory/**", async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    const path = url.pathname;
    const method = request.method();
    calls.push(`${method} ${path}${url.search}`);

    if (path.endsWith("/api/v1/advisory/trading-days/defaults")) return route.fallback();

    if (path.endsWith("/api/v1/advisory/universe-options") && method === "GET") {
      return json(route, {
        ok: true,
        schema_version: "advisory_universe_selection_v1",
        default_selection: { mode: "stock_universe", pool_ids: [] },
        modes: ["stock_universe", "single_index", "index_union"],
        pools: [
          { pool_id: "csi300", index_code: "000300.SH", label: "沪深300", priority: "P0" },
          { pool_id: "csi500", index_code: "000905.SH", label: "中证500", priority: "P0" },
        ],
      });
    }

    if (path.endsWith("/api/v1/advisory/programs") && method === "GET") {
      return json(route, { ok: true, programs: [enabledProgram()] });
    }
    if (path.endsWith("/api/v1/advisory/leaderboard") && method === "GET") {
      return json(route, {
        ok: true,
        leaderboard: [{
          ...enabledProgram(),
          latest_recommendation_list_version_id: currentListVersions[0]?.list_version_id ?? null,
          latest_recommendation_trade_date: currentListVersions[0]?.trade_date ?? null,
          latest_recommendation_target_trade_date: currentListVersions[0]?.target_trade_date ?? currentListVersions[0]?.trade_date ?? null,
          latest_recommendation_selection_as_of_trade_date: currentListVersions[0]?.selection_as_of_trade_date ?? null,
          latest_recommendation_generated_at: currentListVersions[0]?.created_at ?? null,
          latest_recommendation_version_status: currentListVersions[0]?.version_status ?? null,
          published_recommendation_target_trade_dates: currentListVersions.map((version) => String(version.target_trade_date || version.trade_date)),
          entered_episode_count: 0,
          active_count: 0,
          take_profit_count: 0,
          stop_loss_count: 0,
          win_rate: null,
          avg_return_bps: null,
          median_return_bps: null,
          max_drawdown_bps: null,
          avg_holding_days: null,
        }],
      });
    }
    if (path.endsWith(`/api/v1/advisory/programs/${newProgramId}/active-pool`) && method === "GET") {
      return json(route, { ok: true, active_pool: [] });
    }
    if (path.endsWith(`/api/v1/advisory/programs/${newProgramId}/bindings`) && method === "GET") {
      return json(route, { ok: true, bindings: [newBinding] });
    }
    if (path.endsWith(`/api/v1/advisory/programs/${newProgramId}/sector-entry-price`) && method === "GET") {
      return json(route, { ok: true, schema_version: "economic_sector_daily_service_v1", model_family: "M1_SECTOR_PRICE_VALUE_V1",
        program_id: newProgramId, requested_target_date: url.searchParams.get("target_trade_date"),
        requested_list_version_id: url.searchParams.get("list_version_id"), decision_use: "NAVIGATION_ONLY", deployable: false,
        economic_effectiveness: "NOT_CONFIRMED", database_written: false, outcomes_read: false, package_qualification_rechecked: false,
        fit_count: 0, status: "NOT_CONFIGURED", candidates: [], unmodeled_items: [] });
    }
    if (path.endsWith(`/api/v1/advisory/programs/${newProgramId}/entry-value/status`) && method === "GET") {
      return json(route, { ok: true, schema_version: "economic_entry_consumer_status_v1", program_id: newProgramId,
        role: "ENTRY_VALUE", objective_contract: "RISK_MANAGED_ADVISORY", status: "NOT_CONFIGURED", target_date: url.searchParams.get("target_trade_date"),
        evidence_state: "UNCONFIRMED", deployable: false, advice: [], reason_code: "NO_QUALIFIED_ENTRY_VALUE_ROLE_BOUND",
        qualification_gaps: ["independent_economic_confirmation"], automatic_capture_enabled: false, research_namespace_configured: true });
    }
    if (path.endsWith(`/api/v1/advisory/programs/${newProgramId}/list-versions`) && method === "GET") {
      return json(route, { ok: true, list_versions: currentListVersions });
    }
    if (path.includes("/api/v1/advisory/list-versions/") && method === "GET") {
      const listVersionId = decodeURIComponent(path.split("/").pop() || "");
      const detail = detailByVersion[listVersionId];
      if (detail) return json(route, { ok: true, ...detail });
      return json(route, { detail: `unknown list version: ${listVersionId}` }, 404);
    }
    if (path.endsWith(`/api/v1/advisory/programs/${newProgramId}/reviews`) && method === "GET") {
      return json(route, { ok: true, reviews: [], total_count: 0, limit: 20, offset: 0 });
    }
    if (path.endsWith(`/api/v1/advisory/programs/${newProgramId}/returns`) && method === "GET") {
      return json(route, { ok: true, returns: [], metrics: {} });
    }
    if (path.endsWith(`/api/v1/advisory/programs/${newProgramId}/forward-model-metrics`) && method === "GET") {
      return json(route, {
        ok: true,
        schema_version: "advisory_forward_model_metrics_response_v1",
        program_id: newProgramId,
        status: "EVIDENCE_IMMATURE",
        observation_count: 0,
        due_observation_count: 0,
        next_maturity_trade_date: null,
        evaluation: null,
      });
    }
    if (path.endsWith(`/api/v1/advisory/programs/${newProgramId}/forward-runs`) && method === "GET") {
      return json(route, { ok: true, forward_runs: [] });
    }
    if (path.endsWith(`/api/v1/advisory/programs/${newProgramId}/model-shadow`) && method === "GET") {
      return json(route, {
        ok: true,
        status: "MODEL_UNAVAILABLE",
        calibration_state: "UNCALIBRATED",
        program_id: newProgramId,
        target_trade_date: url.searchParams.get("target_trade_date"),
        candidate_count: 0,
        shortlist_count: 0,
        candidates: [],
        baselines: {},
        hmm_unavailable: [],
        outcome: {
          status: "OUTCOME_UNAVAILABLE",
          calibration_state: "UNCALIBRATED",
          outcome_bundle_id: null,
          parent_bundle_id: null,
          model_version: null,
          horizons: OUTCOME_HORIZONS,
          candidates: [],
          reason_code: "ADVISORY_OUTCOME_BUNDLE_NOT_AVAILABLE",
          message: "parent model unavailable",
        },
        price_range: {
          status: "PRICE_RANGE_UNAVAILABLE",
          calibration_state: "UNCALIBRATED",
          price_range_bundle_id: null,
          parent_bundle_id: null,
          outcome_bundle_id: null,
          model_version: null,
          price_basis: "UNADJUSTED_CNY_DECISION_CLOSE",
          candidates: [],
          reason_code: "ADVISORY_PRICE_RANGE_BUNDLE_NOT_AVAILABLE_FOR_PACKAGE",
          message: "parent model unavailable",
        },
        reason_code: "ADVISORY_MODEL_BUNDLE_NOT_AVAILABLE_FOR_PACKAGE",
        message: "no exact bundle",
      });
    }
    if (path.endsWith(`/api/v1/advisory/programs/${newProgramId}/reviews/preview`) && method === "POST") {
      const body = request.postDataJSON() as JsonObject;
      reviewBodies.push(body);
      initialTargetDate = String(body.trade_date || initialTargetDate);
      return json(route, initialPayload(true, initialTargetDate));
    }
    if (path.endsWith(`/api/v1/advisory/programs/${newProgramId}/reviews/run`) && method === "POST") {
      const body = request.postDataJSON() as JsonObject;
      reviewBodies.push(body);
      initialTargetDate = String(body.trade_date || initialTargetDate);
      latestReviewTradeDate = initialTargetDate;
      lastReviewStatus = "SUCCEEDED";
      const published = {
        ...initialListVersion,
        list_version_id: `advlv_initial_${initialTargetDate.replaceAll("-", "")}`,
        trade_date: initialTargetDate,
        target_trade_date: initialTargetDate,
        selection_as_of_trade_date: (body.runtime_config as JsonObject | undefined)?.advisory_date_context
          ? String(((body.runtime_config as JsonObject).advisory_date_context as JsonObject).selection_as_of_trade_date || "")
          : null,
        summary_json: (body.runtime_config as JsonObject | undefined)?.advisory_date_context
          ? { advisory_date_context: (body.runtime_config as JsonObject).advisory_date_context }
          : {},
        program_id: newProgramId,
        binding_version_id: newBinding.binding_version_id,
      };
      const publishedItems = initialListItems.map((item) => ({
        ...item,
        program_id: newProgramId,
        binding_version_id: newBinding.binding_version_id,
      }));
      currentListVersions = [published];
      detailByVersion = { [String(published.list_version_id)]: { list_version: published, items: publishedItems } };
      return json(route, initialPayload(false, initialTargetDate));
    }
    return route.fallback();
  });

  await page.goto("/paper-v2/advisory/manage");

  await expect(page.getByTestId("advisory-selected-preview")).toHaveText("预览初始列表");
  await expect(page.getByTestId("advisory-selected-run")).toHaveText("生成初始列表");
  await expect(page.getByTestId("advisory-list-version-summary")).toContainText("尚未生成初始列表");
  await expect(page.getByTestId("advisory-list-versions-table")).toContainText("暂无列表版本");
  await expect(page.getByPlaceholder("strategy_package_id")).toHaveCount(0);
  await expect(page.getByText("选股运行 ID")).toHaveCount(0);

  await page.getByTestId("advisory-selected-preview").click();
  await expect.poll(() => calls.filter((entry) => entry.endsWith(`/programs/${newProgramId}/reviews/preview`)).length).toBe(1);
  await expect(page.getByTestId("advisory-list-version-summary")).toContainText("刚刚执行结果");
  await expect(page.getByTestId("advisory-list-version-summary")).toContainText("advlv_preview_initial_");
  await expect(page.getByTestId("advisory-list-items-table")).toContainText("initial preview");
  expect(reviewBodies.at(-1)).toMatchObject({
    runtime_config: {
      selection_artifact_config: {
        auto_generate: true,
      },
    },
  });
  expect(reviewBodies.at(-1)).not.toHaveProperty("selection_run_id");

  await page.getByTestId("advisory-selected-run").click();
  await expect.poll(() => calls.filter((entry) => entry.endsWith(`/programs/${newProgramId}/reviews/run`)).length).toBe(1);
  await expect(page.getByTestId("advisory-selected-run")).toHaveText("已复评");
  await expect(page.getByTestId("advisory-list-version-summary")).toContainText("advlv_initial_20260609");
  await expect(page.getByTestId("advisory-list-items-table")).toContainText("initial enter");
  await expect(page.getByTestId("advisory-list-versions-table").locator("tbody tr")).toHaveCount(1);

  expect(pageErrors).toEqual([]);
  expect(badResponses).toEqual([]);
});

test("Advisory forward panel renders the frozen observation instead of the on-demand shadow", async ({ page }) => {
  const pageErrors: string[] = [];
  const badResponses: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.message));
  page.on("response", (response) => {
    if (response.url().includes("/api/v1/advisory/") && response.status() >= 400) {
      badResponses.push(`${response.status()} ${response.url()}`);
    }
  });
  const forwardRun = {
    forward_run_id: "advfwd_ui_20260813",
    program_id: PROGRAM_ID,
    decision_as_of_trade_date: "2026-08-12",
    target_trade_date: "2026-08-13",
    publication_status: "PUBLISHED",
    settlement_status: "SETTLED",
    last_stage: "TARGET_OPEN_SETTLE",
    last_reason_code: null,
    published_at: "2026-08-12T16:31:00+08:00",
    settled_at: "2026-08-13T09:31:00+08:00",
  };
  await mockShellApis(page);
  await mockAdvisoryApis(page, {
    forwardModelMetricsDelayMs: 1500,
    forwardRunsByProgramId: { [PROGRAM_ID]: [forwardRun] },
    forwardDetailsById: {
      advfwd_ui_20260813: {
        forward_run: forwardRun,
        model_observation: {
          observation_id: "advobs_ui_20260813",
          forward_run_id: forwardRun.forward_run_id,
          status: "EXPERIMENTAL_SHADOW",
          reason_code: null,
          bundle_id: "bundle_forward",
          outcome_bundle_id: "outcome_forward",
          price_range_bundle_id: "price_forward",
          maturity_trade_date: "2026-09-10",
          candidate_count: 2,
          shortlist_count: 2,
          prediction_payload_json: forwardPredictionPayload(),
        },
      },
    },
    forwardModelMetricsByProgramId: {
      [PROGRAM_ID]: {
        status: "READY",
        observation_count: 4,
        due_observation_count: 2,
        evaluation: {
          evaluation_id: "adveval_ui",
          model_descriptor_sha256: "d".repeat(64),
          bundle_id: "e".repeat(64),
          first_target_trade_date: "2026-08-13",
          as_of_trade_date: "2026-09-10",
          last_due_maturity_trade_date: "2026-09-10",
          observation_count: 4,
          due_observation_count: 2,
          matured_outcome_count: 2,
          metrics_json: {
            exited_episode_count: 3,
            completed_episode_hit_rate: 2 / 3,
            mean_daily_net_return_bps: 12.5,
            mean_daily_net_excess_return_bps: 5.5,
            maximum_drawdown: -0.021,
            mean_turnover_fraction: 0.2,
            coverage: 1,
          },
        },
      },
    },
  });

  await page.setViewportSize({ width: 375, height: 812 });
  await page.goto("/paper-v2/advisory/manage");
  await expect(page.getByTestId("advisory-forward-latest")).toContainText("目标日 2026-08-13");
  await expect(page.getByTestId("advisory-forward-model-metrics")).toContainText("LOADING");
  await expect(page.getByTestId("advisory-forward-model-metrics")).not.toContainText("EVIDENCE_IMMATURE");
  await expect(page.getByTestId("advisory-forward-model-identity")).toContainText("Top5 2/2");
  await expect(page.getByTestId("advisory-forward-child-status")).toContainText("收益/周期 EXPERIMENTAL_SHADOW");
  await expect(page.getByTestId("advisory-forward-prediction-row")).toHaveCount(2);
  await expect(page.getByTestId("advisory-forward-prediction-table")).toContainText("000002.SZ");
  await expect(page.getByTestId("advisory-forward-prediction-table")).toContainText("3-10日");
  await expect(page.getByTestId("advisory-forward-prediction-table")).toContainText("9.90 - 10.10");
  await expect(page.getByTestId("advisory-forward-model-metrics")).toContainText("READY");
  await expect(page.getByTestId("advisory-forward-model-metrics")).toContainText("成熟 observation 2/2");
  const overflow = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
  expect(overflow).toBeLessThanOrEqual(1);
  expect(pageErrors).toEqual([]);
  expect(badResponses).toEqual([]);
});
