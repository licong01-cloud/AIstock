import { expect, test, type Page, type Route } from "@playwright/test";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { SELECTION_CONTROLS_VERSION } from "../../src/lib/api/advisory";
import {
  cutoverBlockerText,
  cutoverDiagnosticItems,
  replayDiagnosticItems,
  replayPresentation,
  schedulerDiagnosticItems,
  summarizeAccountReplays,
} from "../../src/lib/simulation/localsim/presentation";
import type { LocalSimAccount, LocalSimCutoverReadiness, LocalSimReplay, LocalSimSchedulerVerification } from "../../src/lib/simulation/localsim/types";
import { editPhase2PositionControls, manualBan, mockSw2Directory, selectionControlsReadback } from "./selection-controls-fixtures";


const account: LocalSimAccount = {
  schema_version: "simulation_account_v1",
  account_id: "simacct_ui_contract",
  account_hash: "a".repeat(64),
  account_name: "LocalSIM UI Contract",
  broker_backend: "local_sim",
  package_id: "pkg_ui_contract",
  manifest_sha256: "b".repeat(64),
  admission_receipt_id: "admission_ui_contract",
  initial_capital: 1_000_000,
  status: "ACTIVE",
  version: 1,
  created_at: "2026-08-31T00:00:00Z",
  updated_at: "2026-08-31T00:00:00Z",
};

const profile = {
  profile_id: "lsprofile_ui_contract",
  profile_hash: "c".repeat(64),
  package_id: account.package_id,
  manifest_sha256: account.manifest_sha256,
  profile_name: "UI Contract",
  status: "ACTIVE",
  version: 1,
  created_at: account.created_at,
  updated_at: account.updated_at,
};

const profileVersion = {
  profile_version_id: "lsprofilever_ui_contract",
  profile_version_hash: "d".repeat(64),
  profile_id: profile.profile_id,
  package_id: account.package_id,
  manifest_sha256: account.manifest_sha256,
  version_no: 1,
  config_json: {},
  config_sha256: "e".repeat(64),
  daily_strategy_profile_version_id: "daily_ui_contract",
  validation_status: "VALIDATED",
  validation_evidence: {},
  created_at: account.created_at,
};

const selectionBaseBinding = {
  binding_id: "simbind_selection_base", release_id: "srr_selection_base",
  approval_state: "SIM_PASSED", effective_to: null,
};

const replay: LocalSimReplay = {
  schema_version: "localsim_replay_job_v1",
  replay_job_id: "lsreplay_ui_contract",
  replay_hash: "f".repeat(64),
  simulation_account_id: account.account_id,
  release_id: "srr_ui_contract",
  binding_id: "simbind_ui_contract",
  start_trade_date: "2026-02-27",
  end_trade_date: "2026-08-28",
  historical_source_id: "market.kline_minute_raw.v1",
  status: "CREATED",
  next_trade_date: "2026-02-27",
  completed_trade_date: null,
  activation_trade_date: null,
  version: 1,
  created_at: account.created_at,
  updated_at: account.updated_at,
};

const readiness: LocalSimCutoverReadiness = {
  schema_version: "localsim_cutover_readiness_v1",
  ready: true,
  checked_at: account.updated_at,
  blockers: [],
  retained_legacy_account_ids: [],
  missing_lineage_account_ids: [],
  legacy_active_session_count: 0,
  legacy_auto_run_count: 0,
  legacy_sentinel_count: 0,
  in_flight_economic_run_count: 0,
};

type MockState = {
  readiness?: LocalSimCutoverReadiness;
  scheduler?: LocalSimSchedulerVerification;
  accounts?: LocalSimAccount[];
  selectionProfile?: typeof profileVersion;
  savedSelectionProfile?: typeof profileVersion;
  readinessStatus?: number;
  readinessGate?: () => Promise<void>;
  replaysGate?: () => Promise<void>;
  packagesStatus?: number;
  accountsStatus?: number;
  replayStatus?: number;
  replayCursorLoop?: boolean;
  schedulerStatus?: number;
  preparedAccount?: LocalSimAccount & { account_config_json: { replay_preparation_sha256: string } };
  replays?: LocalSimReplay[];
};

const list = (items: unknown[]) => ({
  ok: true,
  schema_version: "localsim_list_response_v1",
  items,
  next_cursor: null,
  limit: 200,
});

async function json(route: Route, payload: unknown, status = 200) {
  await route.fulfill({ status, contentType: "application/json", body: JSON.stringify(payload) });
}

async function mockLocalSimApi(page: Page, requests: Array<{ method: string; path: string; body?: unknown }>, state: MockState = {}) {
  await page.route("**/api/v1/**", async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    const path = url.pathname.replace(/^\/api\/v1/, "");
    const method = request.method();
    const body = request.postDataJSON?.();
    requests.push({ method, path, body });
    if (method === "GET" && path === "/simulation-runtime/localsim/workbench/overview") return json(route, {items:[],complete:true,generated_at:new Date().toISOString(),included_count:0,excluded_count:0,curve:[]});
    if (method === "GET" && path === "/simulation-runtime/localsim/cutover-readiness") {
      await state.readinessGate?.();
      if (state.readinessStatus) return json(route, { detail: { code: "READBACK_UNAVAILABLE", message: "切流核验暂不可用" } }, state.readinessStatus);
      return json(route, { readiness: state.readiness || readiness });
    }
    if (method === "GET" && path === "/simulation-runtime/scheduler/verification-status") {
      expect(url.searchParams.get("broker_backend")).toBe("local_sim");
      if (state.schedulerStatus) return json(route, { detail: { code: "SCHEDULER_UNAVAILABLE", message: "调度核验暂不可用" } }, state.schedulerStatus);
      return json(route, { ok: true, scheduler: state.scheduler || {
        running: true, thread_alive: true,
        scheduler_loop_health: { status: "HEALTHY", reason_code: "SIMULATION_BACKGROUND_SCHEDULER_RUN_LOOP_OK", consecutive_failure_count: 0 },
        current_trade_date_blockers: { trade_date: "2026-10-17", status: "CLEAR", blocker_count: 0 },
        effective_runtime_health: "NO_CURRENT_DAY_BLOCKER",
      } });
    }
    if (method === "GET" && path === "/strategy-packages") {
      if (state.packagesStatus) return json(route, { detail: { code: "PACKAGES_UNAVAILABLE", message: "策略包列表读取失败" } }, state.packagesStatus);
      return json(route, { ok: true, packages: [{
        package_id: account.package_id,
        package_name: "UI Contract Package",
        package_status: "ACTIVE",
      }, ...(state.selectionProfile ? [{ package_id: "pkg_r2719", package_name: "R2719", package_status: "ACTIVE" }] : [])] });
    }
    if (method === "GET" && path === "/trading-calendar/status") {
      return json(route, {
        ok: true,
        as_of_date: url.searchParams.get("as_of_date") || "2026-08-31",
        is_trading_day: true,
        latest_completed_trading_day: url.searchParams.get("as_of_date")?.startsWith("2026-02")
          ? "2026-02-27"
          : "2026-08-28",
        previous_trading_day: "2026-08-28",
        next_trading_day: "2026-09-01",
      });
    }
    if (method === "GET" && path === "/simulation-runtime/localsim/accounts") {
      if (state.accountsStatus) return json(route, { detail: { code: "ACCOUNTS_UNAVAILABLE", message: "账户目录暂不可用" } }, state.accountsStatus);
      return json(route, list(state.accounts || [account]));
    }
    if (method === "GET" && path === "/simulation-runtime/localsim/runtime-profiles") {
      return json(route, list(url.searchParams.get("package_id") === "pkg_r2719" ? [] : [profile]));
    }
    if (method === "GET" && path === `/simulation-runtime/localsim/runtime-profiles/${profile.profile_id}/versions`) {
      const versions = [state.selectionProfile ?? profileVersion];
      if (state.savedSelectionProfile) versions.push(state.savedSelectionProfile);
      return json(route, list(versions));
    }
    if (method === "POST" && path === `/simulation-runtime/localsim/runtime-profiles/${profile.profile_id}/versions` && state.selectionProfile) {
      state.savedSelectionProfile = { ...profileVersion, profile_version_id: "rule-successor", version_no: 2 };
      return json(route, { profile, version: state.savedSelectionProfile });
    }
    if (state.selectionProfile && method === "GET" && path === `/simulation-runtime/localsim/accounts/${account.account_id}/bindings`) {
      return json(route, list([selectionBaseBinding]));
    }
    if (state.selectionProfile && method === "POST" && path === `/simulation-runtime/localsim/accounts/${account.account_id}/successor-releases`) {
      return json(route, {
        release: { release_id: "srr_selection_successor" },
        binding: { binding_id: "simbind_selection_successor", release_id: "srr_selection_successor", effective_from: "2026-09-01" },
      });
    }
    if (method === "GET" && path === `/strategy-packages/${account.package_id}/execution-policies`) {
      return json(route, { ok: true, execution_policies: [{
        policy_id: "execpol_ui_contract",
        policy_name: "TWAP",
        algo_code: "TWAP",
      }] });
    }
    if (method === "POST" && path === "/simulation-runtime/localsim/accounts") {
      return json(route, { ok: true, schema_version: "localsim_control_response_v1", account });
    }
    if (method === "GET" && path === "/simulation-runtime/localsim/replays") {
      await state.replaysGate?.();
      if (state.replayStatus) return json(route, { detail: { code: "REPLAYS_UNAVAILABLE", message: "回放记录暂不可用" } }, state.replayStatus);
      if (state.replayCursorLoop) {
        return json(route, { ok: true, schema_version: "localsim_list_response_v1", items: state.replays || [replay], next_cursor: "cursor_loop", limit: 100 });
      }
      return json(route, list(state.replays || [replay]));
    }
    if (method === "GET" && path.startsWith("/simulation-runtime/localsim/replays/")) {
      if (state.replayStatus) return json(route, { detail: { code: "REPLAY_UNAVAILABLE", message: "回放记录暂不可用" } }, state.replayStatus);
      return json(route, { ok: true, replay: state.replays?.[0] || replay, account: state.preparedAccount });
    }
    if (method === "POST" && path === "/simulation-runtime/localsim/replays") {
      return json(route, { ok: true, schema_version: "localsim_control_response_v1", account, replay });
    }
    if (method === "POST" && path === "/simulation-runtime/localsim/replays/prepare") {
      state.preparedAccount = {
        ...account, status: "PAUSED", account_config_json: { replay_preparation_sha256: "a".repeat(64) },
      };
      return json(route, { ok: true, schema_version: "localsim_control_response_v1", account: state.preparedAccount, replay });
    }
    if (method === "POST" && path === `/simulation-runtime/localsim/accounts/${account.account_id}/resume` && state.preparedAccount) {
      state.preparedAccount = { ...state.preparedAccount, status: "ACTIVE", version: 2 };
      return json(route, { ok: true, schema_version: "localsim_control_response_v1", account: state.preparedAccount });
    }
    return json(route, { detail: { code: "UNMOCKED", message: `${method} ${path}` } }, 404);
  });
}

test("LocalSIM saves a successor rule with SW2, ST, dated manual ban and explicit HMM disable", async ({ page }) => {
  test.setTimeout(60_000);
  const requests: Array<{ method: string; path: string; body?: unknown }> = [];
  const dialogs: string[] = [];
  page.on("dialog", async (dialog) => { dialogs.push(dialog.message()); await dialog.dismiss(); });
  await mockLocalSimApi(page, requests, {
    readiness: { ...readiness, selection_controls_version: SELECTION_CONTROLS_VERSION },
    selectionProfile: {
      ...profileVersion,
      config_json: {
        daily_strategy: {
          strategy_id: "selection", strategy_version: "v1", top_k: 20,
          industry_filters: ["801125.SI"], sector_filters: ["801181.SI"], parameters: {},
        },
        risk_policy: { max_position_weight: 0.17 },
        fee_policy: { commission_bps: 3 },
        hmm: { enabled: true, snapshot_id: "snapshot-exact", model_version: "snapshot-exact", preset: "preset_A" },
      },
    },
  });
  await mockSw2Directory(page);
  await page.route("**/api/v1/simulation-runtime/localsim/selection-controls?*", route => {
    const { searchParams } = new URL(route.request().url());
    const locked = searchParams.get("package_id") === "pkg_r2719";
    return json(route, selectionControlsReadback({
      locked, enabled: !locked && searchParams.get("profile_version_id") === profileVersion.profile_version_id,
      localSim: true, phase2: true,
    }));
  });
  await page.goto("/simulation/localsim/configure");

  const fields = page.getByTestId("selection-runtime-controls");
  await expect(fields).toContainText(/snapshot-exact.*preset_A/);
  await expect(fields).toContainText("HMM_FROZEN_PIT_DAY_ADMISSION_REQUIRED");
  await expect(page.getByTestId("phase2-position-controls")).toContainText("逐日准入需核对资产及 PIT 证据");
  await expect(page.getByTestId("phase2-position-controls")).toContainText("snapshot-file · file-coefficients");
  await expect(page.getByTestId("phase2-position-controls")).toContainText("snapshot-db · db-coefficients");
  await expect(page.getByRole("button", { name: "创建模拟账户" })).toBeDisabled();
  const releaseSection = page.locator("section").filter({ has: page.getByRole("heading", { name: "发布账户后继 release" }) });
  await releaseSection.locator("select").selectOption(account.account_id);
  await expect(releaseSection).toContainText(`承接 release ${selectionBaseBinding.release_id}`);
  const publish = releaseSection.getByRole("button", { name: "发布后继 release" });
  await expect(publish).toBeDisabled();
  const mode = fields.getByLabel("名单模式");
  await mode.selectOption("default");
  await expect(fields).toContainText("新版本名单 801181.SI");
  await mode.selectOption("off");
  await expect(fields.getByText("新版本名单", { exact: false })).toHaveCount(0);
  await fields.getByRole("checkbox", { name: "附加 ST 禁买" }).check();
  await expect(fields).toContainText("全局 canonical PIT 资格始终生效");
  await editPhase2PositionControls(page.getByTestId("phase2-position-controls"));

  const legacyFee = page.getByRole("alert").filter({ hasText: "commission_bps" });
  await expect(legacyFee).toBeVisible();
  await page.getByRole("button", { name: "移除新版本的旧费用字段" }).click();
  await expect(legacyFee).toHaveCount(0);
  const save = page.getByRole("button", { name: "验证并创建版本" });
  await expect(save).toBeDisabled();
  await fields.getByRole("checkbox", { name: "在后继版本关闭 HMM" }).check();
  await expect(save).toBeEnabled();
  await save.click();
  await expect(page.getByText(/规则版本 rule-successor 已保存/)).toBeVisible();
  expect(requests.filter(request => request.method === "POST")).toMatchObject([{
    path: `/simulation-runtime/localsim/runtime-profiles/${profile.profile_id}/versions`,
    body: {
      expected_profile_version: profile.version,
      config: {
        selection_controls: { industry_blacklist: [], st_block_buy: true, disable_hmm: true,
          manual_buy_blacklist: [manualBan], st_force_exit: true },
        risk_policy: { max_position_weight: 0.17 },
      },
    },
  }]);

  await expect(publish).toBeDisabled();
  await page.getByLabel("绑定规则版本").selectOption("rule-successor");
  await expect(publish).toBeEnabled();
  await publish.click();
  await expect(page.getByText(/release srr_selection_successor 已登记，生效交易日 2026-09-01/)).toBeVisible();
  expect(requests.filter(request => request.method === "POST").at(-1)).toMatchObject({
    path: `/simulation-runtime/localsim/accounts/${account.account_id}/successor-releases`,
    body: {
      base_binding_id: selectionBaseBinding.binding_id,
      base_release_id: selectionBaseBinding.release_id,
      runtime_profile_version_id: "rule-successor",
      effective_from: "2026-09-01",
    },
  });

  await page.locator('select:has(option[value="pkg_r2719"])').selectOption("pkg_r2719");
  await expect(fields.getByLabel("名单模式")).toBeDisabled();
  await expect(fields.getByRole("checkbox", { name: "附加 ST 禁买" })).toBeDisabled();
  await expect(page.getByTestId("phase2-position-controls").getByRole("checkbox", { name: "已有持仓 ST 强退" })).toBeDisabled();
  expect(dialogs).toEqual([]);
});

test("LocalSIM UI uses only the successor control plane and never calls session or scheduler mutations", async ({ page }) => {
  const requests: Array<{ method: string; path: string; body?: unknown }> = [];
  await mockLocalSimApi(page, requests);

  await page.goto("/simulation/localsim?package_id=pkg_ui_contract&top_k=30");
  await expect(page.getByRole("heading", { name: "模拟账户创建与配置" })).toBeVisible();
  await expect(page.getByRole("button", { name: "创建模拟账户" })).toBeEnabled();
  await page.getByRole("button", { name: "创建模拟账户" }).click();
  const create = requests.find((item) => item.method === "POST" && item.path.endsWith("/localsim/accounts"));
  expect(create?.body).toMatchObject({
    schema_version: "localsim_account_create_request_v1",
    package_id: account.package_id,
    runtime_profile_version_id: profileVersion.profile_version_id,
  });
  expect(JSON.stringify(create?.body)).not.toMatch(/manifest_sha256|admission_receipt_id|release_id|binding_id|ledger_scope|policy_json|execution_policy_version_id/);
  expect(requests.some((item) => item.path.endsWith("/execution-policies"))).toBe(false);

  await page.goto("/simulation/localsim/replays?package_id=pkg_ui_contract");
  await expect(page.getByRole("heading", { name: "历史回放", exact: true })).toBeVisible();
  await expect(page.getByRole("button", { name: "准备回放" })).toBeEnabled();
  await page.getByRole("button", { name: "准备回放" }).click();
  await expect(page.getByText("回放准备完成，等待启动。")).toBeVisible();
  const replayCreate = requests.find((item) => item.method === "POST" && item.path.endsWith("/localsim/replays/prepare"));
  expect(replayCreate?.body).toMatchObject({
    schema_version: "localsim_replay_prepare_request_v1",
    end_trade_date: "2026-08-28",
  });
  expect(JSON.stringify(replayCreate?.body)).not.toMatch(/historical_source_id|selection_input_source_mode|source_sha256|calendar_snapshot|day_engine|cursor|safe_boundary|runtime_profile_version_id|execution_policy_version_id/);

  await page.getByRole("button", { name: "查看本次回放" }).click();
  await expect(page.getByText("已准备，待启动")).toBeVisible();
  expect(requests.filter(item => item.method === "POST" && item.path.endsWith("/resume"))).toEqual([]);
  await page.getByRole("button", { name: "开始回放" }).click();
  await expect(page.getByRole("button", { name: "开始回放" })).toHaveCount(0);
  expect(requests.filter(item => item.method === "POST" && item.path.endsWith("/resume"))).toHaveLength(1);

  const inventory = requests.map((item) => `${item.method} ${item.path}`);
  expect(inventory.join("\n")).not.toMatch(/\/paper-v2\/(portfolios|sessions|replay|auto-run|scheduler)/);
  expect(inventory.join("\n")).not.toMatch(/\/simulation-runtime\/scheduler\/(start|stop|tick)/);
});

test("retired LocalSIM pages have no compatibility route", async ({ request }) => {
  for (const path of ["/paper-v2", "/paper-v2/portfolios", "/paper-v2/running", "/paper-v2/simulation-runtime"]) {
    const response = await request.get(path);
    expect(response.status(), path).toBe(404);
  }
});

test("remaining Selection and MiniQMT pages do not call the retired Paper control plane", () => {
  const miniQmtSource = readFileSync(resolve(process.cwd(), "src/app/paper-v2/miniqmt-sim/page.tsx"), "utf8");
  const selectionSource = readFileSync(resolve(process.cwd(), "src/app/paper-v2/selection/page.tsx"), "utf8");

  expect(miniQmtSource).not.toContain("paperV2Api");
  expect(miniQmtSource).not.toMatch(/auto-run|miniqmtPortfolios|PaperPortfolio|recoverAutoRun/);
  expect(miniQmtSource).toContain("simulationRuntimeApi.listRuns");
  expect(selectionSource).not.toContain("tradingDayDefaults");
  expect(selectionSource).toContain("tradingDayStatus");
});

for (const path of ["/simulation/localsim/configure", "/simulation/localsim/replays"]) {
  test(`${path} follows economic in-flight changes without reloading or resetting form edits`, async ({ page }) => {
    await page.clock.install();
    const requests: Array<{ method: string; path: string }> = [];
    const state: MockState = { readiness: { ...readiness, ready: false, blockers: ["in_flight_economic_run_count:1"], in_flight_economic_run_count: 1 } };
    await mockLocalSimApi(page, requests, state);
    await page.goto(path);
    await expect(page.getByText("切流条件 · 有 1 个交易日正在执行，切流暂时等待", { exact: true })).toBeVisible();
    const isReplayPage = path.endsWith("replays");
    const create = page.getByRole("button", { name: isReplayPage ? "准备回放" : "创建模拟账户", exact: true });
    await expect(create).toBeEnabled();
    await page.getByLabel("账户名称", { exact: true }).fill("保持我的输入");
    await expect(page.getByText("in_flight_economic_run_count:1", { exact: false })).not.toBeVisible();
    state.readiness = { ...readiness };
    await page.clock.runFor(5_100);
    await expect(page.getByText("切流条件 · 切流前置检查通过", { exact: true })).toBeVisible();
    await expect(create).toBeEnabled();
    await expect(page.getByLabel("账户名称", { exact: true })).toHaveValue("保持我的输入");
    state.readiness = { ...readiness, ready: false, blockers: ["in_flight_economic_run_count:1", "orphan_ledger_scope_count:2"], in_flight_economic_run_count: 1 };
    await page.clock.runFor(5_100);
    await expect(page.getByText("切流条件 · 切流存在阻塞", { exact: true })).toBeVisible();
    await expect(page.getByText("存在未关联的账本记录：2")).toBeVisible();
    await expect(create).toBeDisabled();
    expect(requests.filter((request) => request.method !== "GET")).toEqual([]);
  });
}

test("failed readiness invalidates controls and a successful read clears the error", async ({ page }) => {
  await page.clock.install();
  const requests: Array<{ method: string; path: string }> = [];
  const state: MockState = {};
  await mockLocalSimApi(page, requests, state);
  await page.goto("/simulation/localsim/configure");
  const create = page.getByRole("button", { name: "创建模拟账户", exact: true });
  await expect(create).toBeEnabled();
  state.readinessStatus = 503;
  await page.clock.runFor(5_100);
  await expect(page.getByText("切流条件 · 切流状态读取失败", { exact: true })).toBeVisible();
  await expect(create).toBeDisabled();
  await expect(page.getByText("当日调度核验 · 未发现当日调度阻塞", { exact: true })).toBeVisible();
  state.readinessStatus = undefined;
  await page.getByRole("button", { name: "刷新运行状态" }).click();
  await expect(page.getByText("切流条件 · 切流前置检查通过", { exact: true })).toBeVisible();
  await expect(page.getByText("切流条件 · 切流状态读取失败", { exact: true })).not.toBeVisible();
  await expect(create).toBeEnabled();
  expect(requests.filter((request) => request.method !== "GET")).toEqual([]);
});

test("returning to a page refreshes readiness independently of package-list failures", async ({ page }) => {
  const requests: Array<{ method: string; path: string }> = [];
  const state: MockState = { packagesStatus: 503 };
  await mockLocalSimApi(page, requests, state);
  await page.goto("/simulation/localsim/replays");
  await expect(page.getByText("切流条件 · 切流前置检查通过", { exact: true })).toBeVisible();
  await expect(page.getByText("策略目录读取失败，请刷新重试。", { exact: true })).toBeVisible();
  state.readiness = { ...readiness, ready: false, blockers: ["in_flight_economic_run_count:1"], in_flight_economic_run_count: 1 };
  await page.evaluate(() => { window.dispatchEvent(new Event("focus")); });
  await expect(page.getByText("切流条件 · 有 1 个交易日正在执行，切流暂时等待", { exact: true })).toBeVisible();
  expect(requests.filter((request) => request.method !== "GET")).toEqual([]);
});

test("contradictory readiness cannot enable controls or masquerade as normal in-flight waiting", async ({ page }) => {
  const state: MockState = { readiness: { ...readiness, ready: true, blockers: ["in_flight_economic_run_count:1"], in_flight_economic_run_count: 1 } };
  await mockLocalSimApi(page, [], state);
  await page.goto("/simulation/localsim/configure");
  await expect(page.getByText("切流条件 · 切流状态读取失败", { exact: true })).toBeVisible();
  await expect(page.getByRole("button", { name: "创建模拟账户", exact: true })).toBeDisabled();
});

test("replay polling separates known asynchronous inference from real historical failures", async ({ page }, testInfo) => {
  await page.clock.install();
  const requests: Array<{ method: string; path: string }> = [];
  const state: MockState = { replays: [{ ...replay, status: "FAILED_RETRYABLE", failure_code: "DataUnavailableError", failure_context: { reason_code: "SIMULATION_SELECTION_INFERENCE_IN_PROGRESS" } }] };
  await mockLocalSimApi(page, requests, state);
  await page.goto("/simulation/localsim/replays");
  await expect(page.getByText("等待选股推理（自动接续）", { exact: true })).toBeVisible();
  state.replays = [{ ...replay, status: "FAILED_TERMINAL", completed_trade_date: "2026-07-09", next_trade_date: "2026-07-10", failure_code: "BrokerConnectivityError", failure_context: { message: "LocalSim could not load minute market data", trade_date: "2026-07-10" } }];
  await page.clock.runFor(5_100);
  await expect(page.getByText("回放已终止，需诊断", { exact: true })).toBeVisible();
  await expect(page.getByText("历史分钟行情读取失败，需要核对数据及交易资格；尚未完成该交易日。", { exact: true })).toBeVisible();
  await expect(page.getByText("下一日 2026-07-10", { exact: true })).toBeVisible();
  await expect(page.getByText("当日调度核验 · 未发现当日调度阻塞", { exact: true })).toBeVisible();
  await expect(page.getByText("等待选股推理（自动接续）", { exact: true })).not.toBeVisible();
  state.replays = [{ ...replay, status: "FAILED_RETRYABLE", failure_code: "DataUnavailableError", failure_context: { reason_code: "REFERENCE_CLOSE_MISSING", message: "真实参考价缺失" } }];
  await page.clock.runFor(5_100);
  await expect(page.getByText("执行受阻，等待自动重试", { exact: true })).toBeVisible();
  await expect(page.getByText("真实参考价缺失，需要核对合法估值依据。", { exact: true })).toBeVisible();
  state.readiness = { ...readiness, ready: false, blockers: ["in_flight_economic_run_count:1"], in_flight_economic_run_count: 1 };
  state.replays = [
    { ...replay, replay_job_id: "lsreplay_lstm_contract", status: "FAILED_RETRYABLE", failure_context: { reason_code: "SIMULATION_SELECTION_INFERENCE_IN_PROGRESS" } },
    { ...replay, replay_job_id: "lsreplay_tcn_contract", status: "FAILED_TERMINAL", completed_trade_date: "2026-07-09", next_trade_date: "2026-07-10", failure_code: "BrokerConnectivityError", failure_context: { message: "LocalSim could not load minute market data" } },
  ];
  await page.getByRole("button", { name: "刷新运行状态" }).click();
  await expect(page.getByText("等待选股推理（自动接续）", { exact: true })).toBeVisible();
  await expect(page.getByText("回放已终止，需诊断", { exact: true })).toBeVisible();
  await expect(page.getByText("切流条件 · 有 1 个交易日正在执行，切流暂时等待", { exact: true })).toBeVisible();
  await page.screenshot({ path: testInfo.outputPath("localsim-replay-status.png"), fullPage: true });
  expect(requests.filter((request) => request.method !== "GET")).toEqual([]);
});

test("replay detail clears read errors after recovery without issuing lifecycle mutations", async ({ page }) => {
  const requests: Array<{ method: string; path: string }> = [];
  const state: MockState = { replayStatus: 503 };
  await mockLocalSimApi(page, requests, state);
  await page.goto(`/simulation/localsim/replays/${replay.replay_job_id}`);
  await expect(page.getByText("本次读取失败，保留上次成功结果；请按账户与发生时间核查。", { exact: true })).toBeVisible();
  state.replayStatus = undefined;
  await page.getByRole("button", { name: "刷新回放状态" }).click();
  await expect(page.getByText("等待开始", { exact: true })).toBeVisible();
  await expect(page.getByText("本次读取失败，保留上次成功结果；请按账户与发生时间核查。", { exact: true })).not.toBeVisible();
  expect(requests.filter((request) => request.method !== "GET")).toEqual([]);
});

test("slow readback is serial, times out visibly, then resumes polling", async ({ page }) => {
  await page.clock.install();
  const requests: Array<{ method: string; path: string }> = [];
  const state: MockState = {};
  await mockLocalSimApi(page, requests, state);
  await page.goto("/simulation/localsim/configure");
  const create = page.getByRole("button", { name: "创建模拟账户", exact: true });
  await expect(create).toBeEnabled();
  const count = () => requests.filter((request) => request.path.endsWith("cutover-readiness")).length;
  const before = count();
  let release!: () => void;
  const barrier = new Promise<void>((resolve) => { release = resolve; });
  state.readinessGate = () => barrier;
  try {
    await page.clock.runFor(5_100);
    await expect.poll(count).toBe(before + 1);
    await page.evaluate(() => { for (let i = 0; i < 5; i++) window.dispatchEvent(new Event("focus")); });
    expect(count()).toBe(before + 1);
    await page.clock.runFor(12_100);
    await expect(page.getByText("切流条件 · 切流状态读取失败", { exact: true })).toBeVisible();
    await expect(page.getByText(/读取超时，请重试/)).toBeVisible();
    await expect(create).toBeDisabled();
  } finally {
    state.readinessGate = undefined;
    release();
  }
  await page.clock.runFor(5_100);
  await expect(create).toBeEnabled();
  expect(requests.filter((request) => request.method !== "GET")).toEqual([]);
});

test("hidden pages stop polling and invalidate old readiness before resuming", async ({ page }) => {
  await page.clock.install();
  const requests: Array<{ method: string; path: string }> = [];
  await mockLocalSimApi(page, requests);
  await page.goto("/simulation/localsim/configure");
  const create = page.getByRole("button", { name: "创建模拟账户", exact: true });
  await expect(create).toBeEnabled();
  const before = requests.filter((request) => request.path.endsWith("cutover-readiness")).length;
  await page.evaluate(() => {
    Object.defineProperty(document, "visibilityState", { configurable: true, value: "hidden" });
    document.dispatchEvent(new Event("visibilitychange"));
  });
  await page.clock.runFor(30_000);
  expect(requests.filter((request) => request.path.endsWith("cutover-readiness"))).toHaveLength(before);
  await expect(create).toBeDisabled();
  await page.evaluate(() => {
    Object.defineProperty(document, "visibilityState", { configurable: true, value: "visible" });
    document.dispatchEvent(new Event("visibilitychange"));
  });
  await expect(create).toBeEnabled();
});

test("scheduler read failures remain visible without overriding backend cutover authority", async ({ page }) => {
  const state: MockState = { schedulerStatus: 503 };
  await mockLocalSimApi(page, [], state);
  await page.goto("/simulation/localsim/configure");
  await expect(page.getByText("当日调度核验 · 当日调度核验读取失败", { exact: true })).toBeVisible();
  await expect(page.getByText("切流条件 · 切流前置检查通过", { exact: true })).toBeVisible();
  await expect(page.getByRole("button", { name: "创建模拟账户", exact: true })).toBeEnabled();
  state.schedulerStatus = undefined;
  await page.getByRole("button", { name: "刷新运行状态" }).click();
  await expect(page.getByText("当日调度核验 · 未发现当日调度阻塞", { exact: true })).toBeVisible();
});

test("detail rejects a different replay identity and keeps controls unavailable", async ({ page }) => {
  await mockLocalSimApi(page, []);
  await page.goto("/simulation/localsim/replays/lsreplay_different_contract");
  await expect(page.getByText("本次读取失败，保留上次成功结果；请按账户与发生时间核查。", { exact: true })).toBeVisible();
  await expect(page.getByRole("button", { name: "取消回放" })).not.toBeVisible();
});

test("diagnostics formatters convert readiness, scheduler and replay payloads into readable Chinese without raw JSON", () => {
  const readyPayload: LocalSimCutoverReadiness = {
    ...readiness,
    relation_presence: { "paper_v2.simulation_account_v1": true, "paper_v2.run": true },
    runtime_fk_count: 2,
    orphan_ledger_scope_count: 0,
    invalid_ledger_scope_count: 0,
  };
  const readyItems = cutoverDiagnosticItems(readyPayload, 0);
  expect(readyItems.find((item) => item.label === "全局前置结论")?.value).toContain("已全部满足");
  expect(readyItems.find((item) => item.label === "核心数据结构")?.value).toContain("2 / 2 项");
  expect(readyItems.map((item) => item.value).join("\n")).not.toMatch(/schema_version|paper_v2\.|simacct_|\{/);

  const readyWithBlockedItems = cutoverDiagnosticItems(readyPayload, 2);
  expect(readyWithBlockedItems.find((item) => item.label === "全局前置结论")?.value).toContain("仍有 2 个账户回放受阻");
  expect(readyWithBlockedItems.find((item) => item.label === "全局前置结论")?.tone).toBe("warning");

  const failedPayload: LocalSimCutoverReadiness = {
    ...readiness,
    ready: false,
    blockers: ["required_relation_missing:paper_v2.run", "orphan_ledger_scope_count:3", "legacy_active_session_count:1"],
    relation_presence: { "paper_v2.simulation_account_v1": true, "paper_v2.run": false },
    runtime_fk_count: 1,
    orphan_ledger_scope_count: 3,
    invalid_ledger_scope_count: 1,
    retained_legacy_account_ids: ["legacy_a", "legacy_b"],
    missing_lineage_account_ids: ["legacy_b"],
    legacy_active_session_count: 1,
  };
  expect(cutoverBlockerText("orphan_ledger_scope_count:3")).toBe("存在未关联的账本记录：3 项");
  const failedItems = cutoverDiagnosticItems(failedPayload, 0);
  expect(failedItems.find((item) => item.label === "全局前置结论")?.value).toContain("存在 3 项前置阻塞");
  expect(failedItems.find((item) => item.label === "核心数据结构")?.value).toContain("缺失 1 项");
  expect(failedItems.find((item) => item.label === "账本外键约束")?.value).toContain("1 / 2 项");
  expect(failedItems.find((item) => item.label === "账本范围核验")?.value).toContain("未关联账本 3 项");
  expect(failedItems.find((item) => item.label === "历史账户迁移关联")?.value).toContain("1 个缺少迁移关联");
  expect(failedItems.map((item) => item.value).join("\n")).not.toMatch(/legacy_a|legacy_b|paper_v2\.|\{/);

  const unhealthyScheduler: LocalSimSchedulerVerification = {
    running: false,
    thread_alive: false,
    scheduler_loop_health: { status: "DEGRADED", reason_code: "SIMULATION_BACKGROUND_SCHEDULER_STOPPED", consecutive_failure_count: 4 },
    current_trade_date_blockers: { trade_date: "2026-10-19", status: "BLOCKED", blocker_count: 2 },
    effective_runtime_health: "SCHEDULER_UNHEALTHY",
  };
  const schedulerItems = schedulerDiagnosticItems(unhealthyScheduler);
  expect(schedulerItems.find((item) => item.label === "调度器与线程")?.value).toContain("已停止");
  expect(schedulerItems.find((item) => item.label === "调度循环健康度")?.value).toContain("连续失败 4 次");
  expect(schedulerItems.find((item) => item.label === "当日阻塞核验")?.value).toContain("2 项");
  expect(schedulerItems.find((item) => item.label === "当日综合结论")?.value).toBe("后台调度器状态异常");

  const terminalReplay: LocalSimReplay = {
    ...replay,
    replay_job_id: "lsreplay_terminal_unit",
    status: "FAILED_TERMINAL",
    completed_trade_date: "2026-07-09",
    next_trade_date: "2026-07-10",
    failure_code: "PRIVATE_ERROR_CODE",
    failure_context: { message: "C:/private/secret.json", trade_date: "2026-07-10" },
  };
  const view = replayPresentation(terminalReplay);
  expect(view.blocked).toBe(true);
  expect(view.category).toBe("blocked_terminal");
  expect(view.nextStep).toContain("正式恢复流程");
  const replayItems = replayDiagnosticItems(terminalReplay);
  expect(replayItems.find((item) => item.label === "受阻交易日")?.value).toBe("2026-07-10");
  expect(replayItems.map((item) => item.value).join("\n")).not.toMatch(/PRIVATE_ERROR_CODE|C:\/private|lsreplay_|\{/);

  const multiAccounts: LocalSimAccount[] = [
    { ...account, account_id: "simacct_alpha", account_name: "沪深增强账户甲", created_at: "2026-08-01T00:00:00Z" },
    { ...account, account_id: "simacct_beta", account_name: "中证精选账户乙", created_at: "2026-08-02T00:00:00Z" },
    { ...account, account_id: "simacct_gamma", account_name: "稳健实盘账户丙", created_at: "2026-08-03T00:00:00Z" },
  ];
  const summary = summarizeAccountReplays([
    { ...replay, replay_job_id: "lsreplay_live", simulation_account_id: "simacct_gamma", status: "LIVE_ACTIVE", activation_trade_date: "2026-08-31" },
    { ...replay, replay_job_id: "lsreplay_retry", simulation_account_id: "simacct_beta", status: "FAILED_RETRYABLE", next_trade_date: "2026-07-11", failure_code: "DataUnavailableError", failure_context: { reason_code: "REFERENCE_CLOSE_MISSING", trade_date: "2026-07-11" } },
    { ...replay, replay_job_id: "lsreplay_term", simulation_account_id: "simacct_alpha", status: "FAILED_TERMINAL", completed_trade_date: "2026-07-09", next_trade_date: "2026-07-10", failure_code: "BrokerConnectivityError", failure_context: { message: "LocalSim could not load minute market data", trade_date: "2026-07-10" } },
  ], multiAccounts);
  expect(summary.accountCount).toBe(3);
  expect(summary.blockedAccountCount).toBe(2);
  expect(summary.blockedCount).toBe(2);
  expect(summary.terminalBlockedCount).toBe(1);
  expect(summary.retryableBlockedCount).toBe(1);
  expect(summary.liveAccountCount).toBe(1);
  expect(summary.liveActiveCount).toBe(1);
  expect(summary.items.map((item) => item.accountLabel)).toEqual(["沪深增强账户甲", "中证精选账户乙", "稳健实盘账户丙"]);

  // One account owning two blocked replay jobs counts as 1 blocked account (2 blocked tasks) with stable task labels.
  const sameAccountSummary = summarizeAccountReplays([
    { ...replay, replay_job_id: "lsreplay_a2", simulation_account_id: "simacct_alpha", status: "FAILED_TERMINAL", created_at: "2026-08-10T00:00:00Z", updated_at: "2026-08-12T00:00:00Z" },
    { ...replay, replay_job_id: "lsreplay_a1", simulation_account_id: "simacct_alpha", status: "FAILED_RETRYABLE", created_at: "2026-08-05T00:00:00Z", updated_at: "2026-08-11T00:00:00Z" },
  ], multiAccounts);
  expect(sameAccountSummary.accountCount).toBe(1);
  expect(sameAccountSummary.blockedAccountCount).toBe(1);
  expect(sameAccountSummary.blockedCount).toBe(2);
  expect(sameAccountSummary.items.map((item) => item.accountLabel)).toEqual(["沪深增强账户甲 · 任务 2", "沪深增强账户甲 · 任务 1"]);

  // Distinct accounts sharing the same display name keep stable numbering even when replay priority/updated_at flips.
  const duplicateNameAccounts: LocalSimAccount[] = [
    { ...account, account_id: "simacct_dup_1", account_name: "策略同名账户", created_at: "2026-08-01T00:00:00Z" },
    { ...account, account_id: "simacct_dup_2", account_name: "策略同名账户", created_at: "2026-08-02T00:00:00Z" },
  ];
  const beforeFlip = summarizeAccountReplays([
    { ...replay, replay_job_id: "lsreplay_d1", simulation_account_id: "simacct_dup_1", status: "LIVE_ACTIVE", updated_at: "2026-08-10T00:00:00Z" },
    { ...replay, replay_job_id: "lsreplay_d2", simulation_account_id: "simacct_dup_2", status: "FAILED_TERMINAL", updated_at: "2026-08-11T00:00:00Z" },
  ], duplicateNameAccounts);
  const afterFlip = summarizeAccountReplays([
    { ...replay, replay_job_id: "lsreplay_d1", simulation_account_id: "simacct_dup_1", status: "FAILED_TERMINAL", updated_at: "2026-08-12T00:00:00Z" },
    { ...replay, replay_job_id: "lsreplay_d2", simulation_account_id: "simacct_dup_2", status: "LIVE_ACTIVE", updated_at: "2026-08-11T00:00:00Z" },
  ], duplicateNameAccounts);
  expect(beforeFlip.items.find((item) => item.accountId === "simacct_dup_1")?.accountLabel).toBe("策略同名账户（账户 1）");
  expect(beforeFlip.items.find((item) => item.accountId === "simacct_dup_2")?.accountLabel).toBe("策略同名账户（账户 2）");
  expect(afterFlip.items.find((item) => item.accountId === "simacct_dup_1")?.accountLabel).toBe("策略同名账户（账户 1）");
  expect(afterFlip.items.find((item) => item.accountId === "simacct_dup_2")?.accountLabel).toBe("策略同名账户（账户 2）");

  const emptySummary = summarizeAccountReplays([], []);
  expect(emptySummary.total).toBe(0);
  expect(emptySummary.accountCount).toBe(0);
  expect(emptySummary.blockedAccountCount).toBe(0);

  const unverifiedCutover = cutoverDiagnosticItems(readyPayload, 0, { replayState: "unverified" });
  expect(unverifiedCutover.find((item) => item.label === "全局前置结论")?.value).toContain("各账户回放状态待核验");
  expect(unverifiedCutover.find((item) => item.label === "全局前置结论")?.tone).toBe("warning");
});

for (const path of ["/simulation/localsim/configure", "/simulation/localsim/replays"]) {
  test(`${path} surfaces per-account replay blockers alongside passed cutover readiness and renders human-readable diagnostics`, async ({ page }) => {
    const multiAccounts: LocalSimAccount[] = [
      { ...account, account_id: "simacct_alpha", account_name: "沪深增强账户甲" },
      { ...account, account_id: "simacct_beta", account_name: "中证精选账户乙" },
      { ...account, account_id: "simacct_gamma", account_name: "稳健实盘账户丙" },
    ];
    const state: MockState = {
      readiness: {
        ...readiness,
        ready: true,
        relation_presence: { "paper_v2.simulation_account_v1": true, "paper_v2.run": true },
        runtime_fk_count: 2,
        orphan_ledger_scope_count: 0,
        invalid_ledger_scope_count: 0,
      },
      accounts: multiAccounts,
      replays: [
        {
          ...replay,
          replay_job_id: "lsreplay_gamma_live",
          simulation_account_id: "simacct_gamma",
          status: "LIVE_ACTIVE",
          completed_trade_date: "2026-08-28",
          next_trade_date: null,
          activation_trade_date: "2026-08-31",
        },
        {
          ...replay,
          replay_job_id: "lsreplay_beta_retry",
          simulation_account_id: "simacct_beta",
          status: "FAILED_RETRYABLE",
          completed_trade_date: "2026-07-10",
          next_trade_date: "2026-07-11",
          failure_code: "DataUnavailableError",
          failure_context: { reason_code: "REFERENCE_CLOSE_MISSING", trade_date: "2026-07-11" },
        },
        {
          ...replay,
          replay_job_id: "lsreplay_alpha_term",
          simulation_account_id: "simacct_alpha",
          status: "FAILED_TERMINAL",
          completed_trade_date: "2026-07-09",
          next_trade_date: "2026-07-10",
          failure_code: "BrokerConnectivityError",
          failure_context: { message: "LocalSim could not load minute market data", trade_date: "2026-07-10" },
        },
      ],
    };
    await mockLocalSimApi(page, [], state);
    await page.goto(path);

    await expect(page.getByText("切流条件 · 切流前置检查通过", { exact: true })).toBeVisible();
    await expect(page.getByText("全局前置条件已满足，但当前有 2 个账户回放受阻", { exact: false })).toBeVisible();

    const overview = page.getByRole("alert", { name: "各账户回放与接续状态" });
    await expect(overview).toBeVisible();
    await expect(overview).toContainText("各账户回放与接续状态 · 2 个账户回放受阻");
    const rows = overview.locator("li");
    await expect(rows).toHaveCount(3);
    await expect(rows.nth(0)).toContainText("沪深增强账户甲");
    await expect(rows.nth(0)).toContainText("回放阶段：已终止（需排查）");
    await expect(rows.nth(0)).toContainText("受阻日 2026-07-10");
    await expect(rows.nth(0)).toContainText("历史分钟行情读取失败");
    await expect(rows.nth(1)).toContainText("中证精选账户乙");
    await expect(rows.nth(1)).toContainText("回放阶段：受阻待自动重试");
    await expect(rows.nth(1)).toContainText("真实参考价缺失");
    await expect(rows.nth(2)).toContainText("稳健实盘账户丙");
    await expect(rows.nth(2)).toContainText("回放阶段：已接续实时模拟盘");
    await expect(rows.nth(2)).toContainText("实时接续 2026-08-31");

    await page.getByText("查看切流结构化诊断", { exact: true }).click();
    await expect(page.getByText("全局前置条件已满足，但仍有 2 个账户回放受阻", { exact: true })).toBeVisible();
    await expect(page.getByText("已全部就绪（2 / 2 项）", { exact: true })).toBeVisible();

    await page.getByText("查看调度结构化诊断", { exact: true }).click();
    await expect(page.getByText("当日无调度阻塞", { exact: true })).toBeVisible();

    if (path.endsWith("/replays")) {
      await page.getByText("查看回放诊断说明", { exact: true }).first().click();
      await expect(page.getByText("行情数据库").first()).toBeVisible();
    }

    const mainText = await page.locator(".app-main").innerText();
    expect(mainText).not.toMatch(/schema_version|failure_context|in_flight_economic_run_count|simacct_|lsreplay_|PRIVATE_ERROR_CODE|C:\/private|\{\s*"/);
  });
}

test("all-live ready state, stale/failed replay readback, empty list, cursor loop and account directory recovery", async ({ page }) => {
  await page.clock.install();
  const multiAccounts: LocalSimAccount[] = [
    { ...account, account_id: "simacct_live_a", account_name: "红利增强账户甲", created_at: "2026-08-01T00:00:00Z" },
    { ...account, account_id: "simacct_live_b", account_name: "成长精选账户乙", created_at: "2026-08-02T00:00:00Z" },
  ];
  const state: MockState = {
    accounts: multiAccounts,
    replays: [
      { ...replay, replay_job_id: "lsreplay_live_1", simulation_account_id: "simacct_live_a", status: "LIVE_ACTIVE", completed_trade_date: "2026-08-28", next_trade_date: null, activation_trade_date: "2026-08-31" },
      { ...replay, replay_job_id: "lsreplay_live_2", simulation_account_id: "simacct_live_b", status: "LIVE_ACTIVE", completed_trade_date: "2026-08-28", next_trade_date: null, activation_trade_date: "2026-08-31" },
    ],
  };
  await mockLocalSimApi(page, [], state);
  await page.goto("/simulation/localsim/configure");

  await expect(page.getByText("切流条件 · 切流前置检查通过", { exact: true })).toBeVisible();
  await expect(page.getByText("各账户回放与接续状态 · 全部 2 个账户已接续实时模拟盘", { exact: true })).toBeVisible();

  // When replays read fails (503) while readiness stays ready=true, neither card may claim "no blockers".
  state.replayStatus = 503;
  await page.getByRole("button", { name: "刷新运行状态" }).click();
  await expect(page.getByText("各账户回放与接续状态 · 回放进度读取失败", { exact: true })).toBeVisible();
  await expect(page.getByText("各账户回放结论待核验", { exact: false })).toBeVisible();
  await expect(page.getByText("以下为上次成功读取", { exact: false })).toBeVisible();
  await expect(page.getByText("当前无账户回放阻塞", { exact: false })).toHaveCount(0);
  await expect(page.getByText("全局前置条件已满足，但各账户回放状态尚未取得最新核验；请刷新运行状态并确认下方各账户无阻塞。", { exact: true })).toBeVisible();

  // Combined failure state with cutover blockers + unhealthy scheduler + duplicate-cursor loop guard.
  state.readiness = {
    ...readiness,
    ready: false,
    blockers: ["orphan_ledger_scope_count:2", "legacy_active_session_count:1"],
    orphan_ledger_scope_count: 2,
    legacy_active_session_count: 1,
  };
  state.scheduler = {
    running: false,
    thread_alive: false,
    scheduler_loop_health: { status: "DEGRADED", reason_code: "SIMULATION_BACKGROUND_SCHEDULER_STOPPED", consecutive_failure_count: 3 },
    current_trade_date_blockers: { trade_date: "2026-10-19", status: "BLOCKED", blocker_count: 1 },
    effective_runtime_health: "SCHEDULER_UNHEALTHY",
  };
  state.replayStatus = undefined;
  state.replayCursorLoop = true;

  await page.getByRole("button", { name: "刷新运行状态" }).click();
  await expect(page.getByText("切流条件 · 切流存在阻塞", { exact: true })).toBeVisible();
  await expect(page.getByText("存在未关联的账本记录：2 项", { exact: true })).toBeVisible();
  await expect(page.getByText("旧版交易会话尚未结束：1 项", { exact: true })).toBeVisible();
  await expect(page.getByText("当日调度核验 · 当日调度状态需要检查", { exact: true })).toBeVisible();
  await expect(page.getByText("各账户回放与接续状态 · 回放进度读取失败", { exact: true })).toBeVisible();

  await page.getByText("查看调度结构化诊断", { exact: true }).click();
  await expect(page.getByText("后台调度器状态异常", { exact: true })).toBeVisible();

  // Recover to empty replay list.
  state.readiness = { ...readiness };
  state.scheduler = undefined;
  state.replayCursorLoop = false;
  state.replays = [];
  await page.getByRole("button", { name: "刷新运行状态" }).click();
  await expect(page.getByText("各账户回放与接续状态 · 暂无历史回放任务", { exact: true })).toBeVisible();

  const statusSectionText = await page.getByRole("region", { name: "LocalSIM 运行状态" }).innerText();
  expect(statusSectionText).not.toMatch(/schema_version|SCHEDULER_UNHEALTHY|orphan_ledger_scope_count|\{\s*"/);
});

test("configure page surfaces account directory read failures, recovers on refresh, and loads names for polled new accounts", async ({ page }) => {
  await page.clock.install();
  const initialAccount: LocalSimAccount = {
    ...account,
    account_id: "simacct_dir_a",
    account_name: "量化均衡账户甲",
    created_at: "2026-08-01T00:00:00Z",
  };
  const addedAccount: LocalSimAccount = {
    ...account,
    account_id: "simacct_dir_b",
    account_name: "动量成长账户乙",
    created_at: "2026-08-02T00:00:00Z",
  };
  const state: MockState = {
    accountsStatus: 503,
    accounts: [initialAccount],
    replays: [
      { ...replay, replay_job_id: "lsreplay_dir_1", simulation_account_id: "simacct_dir_a", status: "FAILED_TERMINAL", failure_code: "BrokerConnectivityError", failure_context: { message: "LocalSim could not load minute market data", trade_date: "2026-07-10" } },
    ],
  };
  await mockLocalSimApi(page, [], state);
  await page.goto("/simulation/localsim/configure");

  const overview = page.getByRole("alert", { name: "各账户回放与接续状态" });
  await expect(overview).toContainText("账户名称目录读取失败，暂以默认名称展示");
  await expect(overview).toContainText("历史模拟账户");

  // Refresh retries account directory and resolves the real name.
  state.accountsStatus = undefined;
  await page.getByRole("button", { name: "刷新运行状态" }).click();
  await expect(overview).toContainText("量化均衡账户甲");
  await expect(overview).not.toContainText("账户名称目录读取失败");

  // Polling discovers a newly added account's replay and automatically fetches its display name.
  state.accounts = [initialAccount, addedAccount];
  state.replays = [
    ...state.replays!,
    { ...replay, replay_job_id: "lsreplay_dir_2", simulation_account_id: "simacct_dir_b", status: "FAILED_RETRYABLE", failure_code: "DataUnavailableError", failure_context: { reason_code: "REFERENCE_CLOSE_MISSING", trade_date: "2026-07-11" } },
  ];
  await page.clock.runFor(5_100);
  await expect(overview).toContainText("各账户回放与接续状态 · 2 个账户回放受阻");
  await expect(overview).toContainText("动量成长账户乙");
});

test("cutover card stays unverified while initial replays response is in-flight before resolving blocked task", async ({ page }) => {
  let releaseReplays!: () => void;
  const firstReplaysGate = new Promise<void>((resolve) => {
    releaseReplays = resolve;
  });
  let replayRequestCount = 0;
  const blockedAccount: LocalSimAccount = {
    ...account,
    account_id: "simacct_delayed_a",
    account_name: "延迟回放账户甲",
    created_at: "2026-08-01T00:00:00Z",
  };
  const state: MockState = {
    readiness: { ...readiness, ready: true },
    accounts: [blockedAccount],
    replays: [
      {
        ...replay,
        replay_job_id: "lsreplay_delayed_term",
        simulation_account_id: "simacct_delayed_a",
        status: "FAILED_TERMINAL",
        completed_trade_date: "2026-07-09",
        next_trade_date: "2026-07-10",
        failure_code: "BrokerConnectivityError",
        failure_context: { message: "LocalSim could not load minute market data", trade_date: "2026-07-10" },
      },
    ],
    replaysGate: async () => {
      replayRequestCount += 1;
      if (replayRequestCount === 1) await firstReplaysGate;
    },
  };
  await mockLocalSimApi(page, [], state);
  await page.goto("/simulation/localsim/configure");

  const cutoverCard = page.getByRole("alert").filter({ hasText: "切流条件 · 切流前置检查通过" });
  await expect(cutoverCard).toBeVisible();
  await expect(cutoverCard).toContainText("全局前置条件已满足，但各账户回放状态尚未取得最新核验；请刷新运行状态并确认下方各账户无阻塞。");
  await expect(cutoverCard).toHaveClass(/statusWaiting/);
  await expect(cutoverCard).not.toHaveClass(/statusSuccess/);

  const overview = page.getByRole("alert", { name: "各账户回放与接续状态" });
  await expect(overview).toContainText("各账户回放与接续状态 · 正在读取各账户回放进度");

  await cutoverCard.getByText("查看切流结构化诊断", { exact: true }).click();
  await expect(cutoverCard).toContainText("全局前置条件已满足，但各账户回放状态待核验");
  await expect(cutoverCard).not.toContainText("全局切流前置条件已全部满足");

  releaseReplays();

  await expect(cutoverCard).toContainText("全局前置条件已满足，但当前有 1 个账户回放受阻");
  await expect(cutoverCard).toContainText("全局前置条件已满足，但仍有 1 个账户回放受阻");
  await expect(cutoverCard).toHaveClass(/statusWaiting/);
  await expect(cutoverCard).not.toHaveClass(/statusSuccess/);
  await expect(overview).toContainText("各账户回放与接续状态 · 1 个账户回放受阻");
  await expect(overview).toContainText("延迟回放账户甲");
});
