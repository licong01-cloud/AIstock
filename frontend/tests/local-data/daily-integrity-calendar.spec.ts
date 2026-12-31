import { expect, test } from "@playwright/test";
import { createHash } from "node:crypto";
import { datasetLabel, datasetName } from "../../src/app/local-data/datasetLabels";

test("calendar dataset names do not expose internal identifiers", () => {
  expect(datasetName("daily_basic")).toBe("股票每日指标");
  expect(datasetName("bak_basic")).toBe("备用基础信息");
  expect(datasetName("_stk_alert_morning")).toBe("个股重点提示·晨间补采");
  expect(datasetName("unknown_source")).toBe("未知数据集");
  expect(datasetName(undefined)).toBe("未指定数据集");
});

test("dataset labels include Chinese names without replacing technical keys", () => {
  for (const [key, name] of Object.entries({
    daily_basic: "股票每日指标", stk_shock: "个股异常波动",
    stk_high_shock: "个股严重异常波动", stk_alert: "个股重点提示",
    idx_anns: "指数公司公告", stk_seasoned: "增发进程",
    stock_daily_afterhours: "股票盘后成交量额", vix_index: "VIX美国日频指数",
    _stk_alert_morning: "个股重点提示·晨间补采",
    _vix_index_midday: "VIX美国日频指数·午间补采",
  })) expect(datasetLabel(key)).toBe(`${name}（${key}）`);
  expect(datasetLabel("not_registered")).toBe("未知数据集（not_registered）");
  expect(datasetLabel("vendor_key", "供应商数据")).toBe("供应商数据（vendor_key）");
  expect(datasetLabel(undefined)).toBe("未指定数据集");
});

const states = ["NOT_TRADING", "UNVERIFIED", "IN_PROGRESS", "PARTIAL", "ERROR", "COMPLETE"];
const calendar = {
  month: "2026-10", as_of: "2026-10-27T20:00:00+08:00",
  trading_day_count: 5, recovered_day_count: 1,
  counts: Object.fromEntries(states.map(state => [state, 1])),
  days: states.map((state, i) => ({ fact_date: `2026-10-${String(i + 1).padStart(2, "0")}`, state,
    watermark: String(i), revision: i, all_sync_complete: state === "COMPLETE",
    completion_kind: state === "COMPLETE" ? "RECOVERED" : null })),
};

test("calendar closes same-day work, flags overdue data, then shows full source completion", async ({ page }) => {
  await page.clock.install({ time: new Date("2026-11-18T14:00:00Z") });
  let phase = 0;
  const date = "2026-11-18";
  const day = () => ({
    fact_date: date,
    state: ["IN_PROGRESS", "PARTIAL", "COMPLETE"][phase],
    same_day_complete: phase === 0,
    next_session_pending_count: phase === 0 ? 2 : phase === 1 ? 1 : 0,
    all_sync_complete: phase === 2,
    watermark: String(phase),
    completion_kind: phase === 2 ? "RECOVERED" : null,
    release_contains_revision: false,
    release_coverage_state: "OUTSIDE_CUTOFF",
  });
  await page.route("**/api/v1/local-data/integrity/calendar?*", route => route.fulfill({ json: {
    month: "2026-11", as_of: "2026-11-19T09:00:00+08:00", days: [day()],
    counts: Object.fromEntries(states.map(state => [state, Number(state === day().state)])),
  } }));
  const validated = { data_revision: 2, validated_revision: 2 };
  await page.route(`**/api/v1/local-data/integrity/days/${date}`, route => route.fulfill({ json: {
    ...day(), partitions: [
      { dataset: "daily_basic", state: "VALID", source_complete: true, ...validated },
      { dataset: "etf_share_size", state: ["NOT_DUE", "INCOMPLETE", "VALID"][phase],
        due_at: "2026-11-19T08:30:00+08:00", overdue: phase > 0, source_complete: phase === 2,
        ...validated },
      { dataset: "margin_detail", state: phase === 2 ? "VALID" : "NOT_DUE",
        due_at: "2026-11-19T19:10:00+08:00", overdue: false, source_complete: phase === 2,
        ...validated },
    ],
  } }));

  await page.goto("/local-data");
  const card = page.getByTestId("daily-integrity-calendar");
  const completeToday = card.getByRole("button", { name: `${date} 当日已完成 2 项次日待发布` });
  await completeToday.focus();
  await page.keyboard.press("Enter");
  await expect(card.getByText(/当日已完成 · 2 项次日待发布 · 全源完整：否/)).toBeVisible();
  await expect(card.getByText(/同步或等待 0.*当日已完成 1/)).toBeVisible();
  const etf = card.locator('tr[data-dataset="etf_share_size"]');
  await expect(etf.getByText("已逾应到时间")).toHaveCount(0);

  phase = 1;
  await card.getByRole("button", { name: "刷新状态" }).click();
  await expect(card.getByRole("button", { name: `${date} 部分完成` })).toBeVisible();
  await expect(etf.getByText("已逾应到时间")).toBeVisible();
  await expect(card.locator('tr[data-dataset="margin_detail"]').getByText("已逾应到时间")).toHaveCount(0);

  phase = 2;
  await card.getByRole("button", { name: "刷新状态" }).click();
  await expect(card.getByRole("button", { name: `${date} 全源完整 补齐` })).toBeVisible();
  await expect(card.getByText(/全源完整：是/)).toBeVisible();
  await expect(etf.getByText("已逾应到时间")).toHaveCount(0);
});

test("calendar exposes real states, null counts, release boundary and revision paging", async ({ page }) => {
  await page.clock.install({ time: new Date("2026-10-27T12:00:00Z") });
  await page.route("**/api/v1/local-data/integrity/calendar?*", route => route.fulfill({ json: calendar }));
  await page.route("**/api/v1/local-data/integrity/days/2026-10-04", route => route.fulfill({ json: {
    ...calendar.days[3], release_contains_revision: false, release_coverage_state: "OUTSIDE_CUTOFF", partitions: [
      { dataset: "daily_basic", state: "VALID", data_revision: 2, validated_revision: 2,
        due_at: "2026-10-06T23:59:00+08:00", next_retry_at: null,
        metadata: { validation: { counts: [{ unit: "security_date", expected: null,
          valid: 3, missing: null, invalid: 0, legal_na: null, unverified: null }] } } },
      { dataset: "bak_basic", state: "INCOMPLETE", data_revision: 1, validated_revision: 1,
        due_at: null, metadata: { validation: { counts: [{ unit: "security_date", expected: 4,
          valid: 3, missing: 1, invalid: 0, legal_na: 0, unverified: 0 }] } } },
    ],
  } }));
  await page.route("**/api/v1/local-data/integrity/days/*/gaps?*", route => route.fulfill({ json: {
    dataset: "bak_basic", groups: [{ classification: "MISSING", symbol: "000001.SZ" }], group_count: 101,
    next_cursor: new URL(route.request().url()).searchParams.has("cursor") ? null : "revision-bound-cursor",
  } }));
  await page.goto("/local-data");
  const card = page.getByTestId("daily-integrity-calendar");
  await expect(card.getByText("交易日 5 · 补齐 1")).toBeVisible();
  await expect(card.getByRole("button", { name: "2026-10-04 部分完成" })).toBeVisible();
  await card.getByRole("button", { name: "2026-10-04 部分完成" }).focus();
  await page.keyboard.press("Enter");
  await expect(card.getByText("股票每日指标", { exact: true })).toBeVisible();
  const normal = card.locator('tr[data-dataset="daily_basic"]');
  const missing = card.locator('tr[data-dataset="bak_basic"]');
  await expect(normal.getByRole("button", { name: "查看缺口" })).toHaveCount(0);
  await expect(missing).toHaveAttribute("data-gap-status", "known-gap");
  await expect(card.getByRole("button", { name: "查看缺口" })).toHaveCount(1);
  await expect(card.getByTestId("partition-summary")).toContainText("备用基础信息");
  await expect(card.getByText("daily_basic", { exact: true })).toHaveCount(0);
  await expect(card.getByText("security_date：应有 未知", { exact: false })).toBeVisible();
  await expect(card.getByText("已包含于活动发布：未覆盖", { exact: false })).toBeVisible();
  await card.getByRole("button", { name: "查看缺口" }).click();
  await expect(card.getByRole("button", { name: "下一页缺口" })).toBeVisible();
  await card.getByRole("button", { name: "下一页缺口" }).click();
  await expect(card.getByRole("button", { name: "下一页缺口" })).toHaveCount(0);
});

test("only current known gaps are highlighted; legal NA, pending, stale and failed checks stay distinct", async ({ page }) => {
  await page.clock.install({ time: new Date("2026-10-27T12:00:00Z") });
  let recovered = false;
  await page.route("**/api/v1/local-data/integrity/calendar?*", route => route.fulfill({ json: {
    ...calendar, days: calendar.days.map(day => day.fact_date === "2026-10-04"
      ? { ...day, watermark: recovered ? "recovered" : "initial" } : day),
  } }));
  const partition = (dataset: string, state: string, missing: number | null = 0, invalid = 0) => ({
    dataset, state, data_revision: 1, validated_revision: 1, due_at: null,
    metadata: { validation: { counts: [{ unit: "security_date", missing, invalid }] } },
  });
  await page.route("**/api/v1/local-data/integrity/days/2026-10-04", route => route.fulfill({ json: {
    ...calendar.days[3], partitions: [
      { ...partition("daily_basic", "VALID"), data_revision: 0, validated_revision: 0,
        metadata: { validation: { counts: [{ unit: "field_cell", missing: 0, invalid: 0, legal_na: 1 }],
          gaps: [{ classification: "LEGAL_NA", symbols: ["001381.SZ"] }] } } },
      partition("bak_basic", recovered ? "VALID" : "INCOMPLETE", recovered ? 0 : 1),
      partition("index_daily", "INCOMPLETE", 0, 1),
      { ...partition("sector_data", "INCOMPLETE", 4), data_revision: 2 },
      partition("moneyflow_ts", "UNVERIFIED", null),
      { dataset: "margin_detail", state: "NOT_DUE", due_at: null },
      partition("cyq_perf", "ERROR", null),
      { ...partition("stk_limit", "INCOMPLETE", null),
        metadata: { validation: { gaps: [{ classification: "MISSING", symbols: ["000001.SZ"] }] } } },
    ],
  } }));
  await page.goto("/local-data");
  const card = page.getByTestId("daily-integrity-calendar");
  await card.getByRole("button", { name: "2026-10-04 部分完成" }).focus();
  await page.keyboard.press("Enter");
  await expect(card.getByRole("button", { name: "查看缺口" })).toHaveCount(3);
  for (const key of ["bak_basic", "index_daily", "stk_limit"])
    await expect(card.locator(`tr[data-dataset="${key}"]`)).toHaveAttribute("data-gap-status", "known-gap");
  for (const key of ["daily_basic", "sector_data", "moneyflow_ts", "margin_detail", "cyq_perf"])
    await expect(card.locator(`tr[data-dataset="${key}"]`).getByRole("button")).toHaveCount(0);
  await expect(card.locator('tr[data-dataset="sector_data"]')).toContainText("待重新核验");
  await expect(card.locator('tr[data-dataset="margin_detail"]')).toContainText("未到期");
  await expect(card.locator('tr[data-dataset="cyq_perf"]')).toContainText("检查异常");
  const badColor = await card.locator('tr[data-dataset="bak_basic"]').evaluate(el => getComputedStyle(el).backgroundColor);
  const normalColor = await card.locator('tr[data-dataset="daily_basic"]').evaluate(el => getComputedStyle(el).backgroundColor);
  expect(badColor).not.toBe(normalColor);
  recovered = true;
  await card.getByRole("button", { name: "刷新状态" }).click();
  await expect(card.locator('tr[data-dataset="bak_basic"]')).toHaveAttribute("data-gap-status", "none-confirmed");
  await expect(card.locator('tr[data-dataset="bak_basic"]').getByRole("button")).toHaveCount(0);
  await expect(card.getByRole("button", { name: "查看缺口" })).toHaveCount(2);
  await expect(card.getByTestId("partition-summary")).not.toContainText("备用基础信息");
});

test("failed refresh keeps last read visibly stale and never manufactures persistent red", async ({ page }) => {
  await page.clock.install({ time: new Date("2026-10-27T12:00:00Z") });
  let failed = false;
  let calls = 0;
  await page.route("**/api/v1/local-data/integrity/calendar?*", route => {
    calls += 1;
    return failed ? route.fulfill({ status: 503, json: { reason_code: "DAILY_INTEGRITY_READ_UNAVAILABLE" } })
      : route.fulfill({ json: calendar });
  });
  await page.goto("/local-data");
  const card = page.getByTestId("daily-integrity-calendar");
  await expect(card.getByRole("button", { name: "2026-10-06 全源完整 补齐" })).toBeVisible();
  failed = true;
  await card.getByRole("button", { name: "刷新状态" }).click();
  await expect(card.getByRole("alert")).toContainText("仅为上次读回");
  await expect(card.getByRole("button", { name: /检查异常/ })).toHaveCount(1);
  const before = calls;
  await page.evaluate(() => {
    Object.defineProperty(document, "hidden", { configurable: true, value: true });
    document.dispatchEvent(new Event("visibilitychange"));
  });
  await page.clock.runFor(31000);
  expect(calls).toBe(before);
  await page.evaluate(() => {
    Object.defineProperty(document, "hidden", { configurable: true, value: false });
    document.dispatchEvent(new Event("visibilitychange"));
  });
  await expect.poll(() => calls).toBeGreaterThan(before);
});

test.describe("Jobs and logs parity", () => {
  const timestamp = "2026-01-01T00:00:00Z";
  test.use({ timezoneId: "Asia/Shanghai" });
  test.beforeEach(async ({ page }) => {
    await page.route("**/*", async route => {
      const url = new URL(route.request().url());
      if (url.pathname.startsWith("/api/")) return route.fulfill({ json: {} });
      if (url.origin === new URL(test.info().project.use.baseURL!).origin)
        return route.continue();
      await route.abort();
    });
  });

  for (const scenario of [
    { name: "retry alone", pdfLimit: 200, retryFailed: false },
    { name: "retry then PDF limit", pdfLimit: 201, retryFailed: true },
    { name: "retry then active filter", pdfLimit: 200, activeOnly: false, retryFailed: true },
    { name: "retry then job limit", pdfLimit: 200, jobLimit: 60, retryFailed: true },
    { name: "clear retry after PDF limit then toggle filter", pdfLimit: 201, clearRetry: true, activeOnly: false, retryFailed: false },
  ]) {
    test(`PDF download options: ${scenario.name}`, async ({ page }) => {
      await page.goto("/local-data");
      await page.getByText("任务监视器", { exact: true }).first().click();
      const retry = page.getByRole("checkbox", { name: "同时重试上次失败记录" });
      await retry.check();
      await expect(retry).toBeChecked();
      if (scenario.pdfLimit === 201) {
        await page.locator('input[type="number"][max="5000"]').fill("201");
      }
      if (scenario.clearRetry) await retry.uncheck();
      if (scenario.activeOnly === false) {
        await page.getByLabel("仅显示运行中/排队").uncheck();
      }
      if (scenario.jobLimit) await page.getByLabel("最多显示").fill(String(scenario.jobLimit));
      const request = page.waitForRequest(req =>
        req.method() === "POST" && new URL(req.url()).pathname === "/api/ingestion/run"
      );
      await page.getByText("开始下载公告 PDF", { exact: true }).click();
      expect((await request).postDataJSON().options).toEqual({
        limit: scenario.pdfLimit, sleep: 0, timeout: 25, retry_failed: scenario.retryFailed
      });
    });
  }

  test("jobs and logs preserve controls, requests and rendered tables", async ({ page }) => {
    const writes: unknown[] = [];
    const reads: string[] = [];
    await page.route("**/api/**", async route => {
      const req = route.request();
      const { pathname, search } = new URL(req.url());
      if (req.method() !== "GET") {
        if (req.postData()) expect(req.headers()["content-type"]).toBe("application/json");
        writes.push([req.method(), pathname, req.postDataJSON()]);
        return route.fulfill({ json: {} });
      }
      if (/^\/api\/(ingestion|testing\/runs|v1\/qmt)/.test(pathname)) reads.push(pathname + search);
      if (pathname.endsWith("/tasks")) return route.fulfill({ json: { tasks: [{ task_id: "qmt12345" }] } });
      if (pathname.endsWith("/progress")) return route.fulfill({ json: { logs: [{ message: "progress-ok" }] } });
      if (pathname.endsWith("/jobs")) return route.fulfill({ json: { items: [
        { job_id: "job01", status: "running", meta: { go_task_id: "test" } }
      ] } });
      if (pathname.endsWith("/logs")) return route.fulfill({ json: {
        items: [{ run_id: "run1", timestamp, level: "info", dataset: "fixture" }], total: 101
      } });
      await route.fulfill({ json: {} });
    });
    page.setDefaultTimeout(8000);
    const click = (name: string) => page.getByText(name, { exact: true }).first().click();
    const snapshots: string[][] = [];
    const snapshot = async () => {
      const panel = page.locator("h3").filter({ hasText: /任务监视器|执行日志/ }).locator("..").first();
      const digest = (data: Buffer | string) => createHash("sha256").update(data).digest("hex");
      snapshots.push([digest(await panel.innerHTML()), digest(await panel.screenshot())]);
    };
    await page.goto("/local-data");
    await click("任务监视器");
    await expect(page.getByText("详情", { exact: true })).toBeVisible();
    await snapshot();
    await click("日志");
    await expect(page.getByText("progress-ok")).toBeVisible();
    await click("关闭");
    await click("详情");
    await expect(page.getByText(/运行日志详情/)).toBeVisible();
    await click("关闭");
    await click("同时重试上次失败记录");
    await page.locator('input[type="number"][max="5000"]').fill("201");
    await click("开始下载公告 PDF");
    await expect(page.getByText("手动刷新")).toBeEnabled();
    page.once("dialog", dialog => dialog.dismiss());
    await click("删除");
    expect(writes).toHaveLength(1);
    page.on("dialog", dialog => dialog.accept());
    for (const action of ["停止", "删除", "清除排队任务"]) {
      await click(action);
      await expect(page.getByText("手动刷新")).toBeEnabled();
    }
    await click("运行日志");
    await expect(page.getByText("第 1 / 3 页")).toBeVisible();
    await snapshot();
    await page.getByText("下一页", { exact: true }).last().click();
    await expect(page.getByText("第 2 / 3 页")).toBeVisible();
    for (const action of ["本页全选", "删除选中日志", "清空全部入库日志", "清空测试执行记录"]) {
      await click(action);
      await expect(page.getByText("刷新日志")).toBeEnabled();
    }
    // Only enforce pixel digests on the same Windows browser/font stack as the baseline.
    if (process.env.LOCAL_DATA_COMPARE_BASELINE === "1") {
      expect(snapshots).toEqual([
        ["794c472cd3e1052258c01ad7495507ea1d33c63f92e08f7857c8bacecbe835ee","47b2231d0d4e25d79293c0c9e945ac4a6fb9de721d778687dcf3c166c68c1807"],
        ["788ad90c83ed9b7e8c26faf01c91ecbb63129adbecb5e407d666aca8c6141212","7a35c1a85798b8101767c54e1934f82d7613d2bd2b14d4a6bb6cecb38125c8a1"],
      ]);
    }
    const jobs = "/api/ingestion/jobs?limit=50&active_only=true";
    const first = ["/api/testing/runs?limit=30&offset=0", "/api/ingestion/logs?limit=50&offset=0"];
    const second = [first[0], "/api/ingestion/logs?limit=50&offset=50"];
    await expect.poll(() => reads.filter(path => !path.includes("/alerts/"))).toEqual([
      "/api/v1/qmt/data/tasks?active_only=true&limit=50", jobs,
      "/api/v1/qmt/data/tasks?active_only=true&limit=50", jobs,
      "/api/v1/qmt/data/tasks/qmt12345/progress",
      "/api/ingestion/logs?job_id=job01&limit=500&offset=0",
      jobs, jobs, jobs, jobs,
      ...first, ...first, ...second, ...second, ...second, ...second,
    ]);
    expect(writes).toEqual([
      ["POST", "/api/ingestion/run", { dataset: "anns_pdf", mode: "init", options: {
        limit: 201, sleep: 0, timeout: 25, retry_failed: true
      }, triggered_by: "manual" }],
      ["POST", "/api/ingestion/job/job01/cancel", null],
      ["DELETE", "/api/ingestion/job/job01", null],
      ["DELETE", "/api/ingestion/jobs/queued", null],
      ["DELETE", "/api/ingestion/logs", { items: [{ job_id: "run1", ts: timestamp }], delete_all: false }],
      ["DELETE", "/api/ingestion/logs", { delete_all: true }],
      ["DELETE", "/api/testing/runs", { delete_all: true }],
    ]);
    await click("数据源测试");
    await expect(page.getByText("刷新日志")).toHaveCount(0);
  });

  test("late job responses cannot overwrite the latest filter or end its loading state", async ({ page }) => {
    await page.addInitScript(() => {
      const original = window.fetch;
      const pending: Array<{ signal: AbortSignal; finish: (response: Response) => void }> = [];
      Object.assign(window, { pending });
      window.fetch = async (input, init) => {
        if (!String(input).includes("/api/ingestion/jobs?")) return original(input, init);
        // Simulate a transport that completes even after cancellation.
        return new Promise<Response>(finish => pending.push({ signal: init!.signal!, finish }));
      };
    });
    await page.goto("/local-data");
    await page.getByText("任务监视器", { exact: true }).click();
    const filter = page.getByLabel("仅显示运行中/排队");
    const count = () => page.evaluate(() => (window as any).pending.length);
    await expect.poll(count).toBeGreaterThan(0);
    const initial = await count();
    await filter.click();
    await expect.poll(count).toBe(initial + 1);
    await filter.click();
    await expect.poll(count).toBe(initial + 2);
    const settle = (index: number, status: number) => page.evaluate(({ index, status }) => {
      const pending = (window as any).pending;
      const entry = pending.at(index);
      entry.finish(Response.json({ items: [{ job_id: "visible", status: "running" }] }, { status }));
      return entry.signal.aborted;
    }, { index, status });
    expect(await settle(-2, 503)).toBe(true);
    await expect(page.getByText("刷新中...", { exact: true }).first()).toBeDisabled();
    expect(await settle(-1, 200)).toBe(false);
    await expect(page.getByText("详情", { exact: true })).toBeVisible();
    expect(await settle(-3, 500)).toBe(true);
    await expect(page.getByText(/HTTP 50[03]/)).toHaveCount(0);
    await filter.click();
    await expect.poll(count).toBe(initial + 3);
    await page.getByText("运行日志", { exact: true }).click();
    expect(await page.evaluate(() => (window as any).pending.at(-1).signal.aborted)).toBe(true);
  });

  test("jobs poll once at five seconds and stop when disabled", async ({ page }) => {
    let jobs = 0;
    let tasks = 0;
    await page.route("**/api/ingestion/jobs?**", route => {
      jobs++;
      return route.fulfill({ json: { items: [{ job_id: "timer", status: "queued" }] } });
    });
    await page.route("**/api/v1/qmt/data/tasks?**", route => {
      tasks++;
      return route.fulfill({ json: {} });
    });
    await page.clock.install();
    await page.goto("/local-data");
    await page.clock.pauseAt(new Date(Date.now() + 30000));
    await page.getByText("任务监视器", { exact: true }).click();
    await expect(page.getByText("详情", { exact: true })).toBeVisible();
    expect(jobs).toBeGreaterThan(0);
    const initial = jobs;
    const initialTasks = tasks;
    await page.clock.runFor(4999);
    expect(jobs).toBe(initial);
    await page.clock.runFor(1);
    await expect.poll(() => jobs).toBe(initial + 1);
    await page.getByLabel("自动刷新", { exact: true }).uncheck();
    await page.clock.runFor(60001);
    expect(jobs).toBe(initial + 1);
    expect(tasks).toBe(initialTasks);
  });

  test("a late response body cannot mix testing runs and ingestion logs across page sizes", async ({ page }) => {
    await page.addInitScript(() => {
      const original = window.fetch;
      const bodies: Array<{ signal: AbortSignal; resolve: (body: string) => void }> = [];
      Object.assign(window, { bodies });
      window.fetch = async (input, init) => {
        const url = String(input);
        if (url.includes("/api/testing/runs?")) {
          return Response.json({ total: 1, items: [{ run_id: "test-pair" }] });
        }
        if (url.includes("/api/ingestion/logs?limit=")) {
          const response = new Response("{}");
          response.text = () => new Promise(resolve => bodies.push({ signal: init!.signal!, resolve }));
          return response;
        }
        return original(input, init);
      };
    });
    await page.goto("/local-data");
    await page.getByText("运行日志", { exact: true }).click();
    const count = () => page.evaluate(() => (window as any).bodies.length);
    await expect.poll(count).toBeGreaterThan(0);
    const before = await count();
    await expect(page.getByText("test-pair")).toHaveCount(0);
    await page.getByLabel("日志条数").fill("40");
    await expect.poll(count).toBeGreaterThan(before);
    const resolveBody = (index: number, id: string) => page.evaluate(({ index, id }) => {
      const body = (window as any).bodies.at(index);
      body.resolve(JSON.stringify({ total: 1, items: [{ run_id: id, timestamp: "2026-01-01" }] }));
      return body.signal.aborted;
    }, { index, id });
    expect(await resolveBody(-1, "current-pair")).toBe(false);
    await expect(page.getByText("current-pair")).toBeVisible();
    await expect(page.getByText("test-pair")).toBeVisible();
    expect(await resolveBody(before - 1, "old-pair")).toBe(true);
    await expect(page.getByText("old-pair")).toHaveCount(0);
    await expect(page.getByText("current-pair")).toBeVisible();
  });

  test("an active job read reports the original ten-minute timeout", async ({ page }) => {
    await page.clock.install();
    await page.addInitScript(() => {
      const original = window.fetch;
      window.fetch = async (input, init) => {
        if (!String(input).includes("/api/ingestion/jobs?")) return original(input, init);
        return new Promise<Response>((_, reject) => {
          init!.signal!.addEventListener("abort", () => reject(init!.signal!.reason), { once: true });
        });
      };
    });
    await page.goto("/local-data");
    await page.clock.pauseAt(new Date(Date.now() + 30000));
    await page.getByText("任务监视器", { exact: true }).click();
    await expect(page.getByText("刷新中...", { exact: true }).first()).toBeDisabled();
    await page.clock.fastForward(599999);
    await expect(page.getByText("请求已超时或被中断，请稍后重试。")).toHaveCount(0);
    await page.clock.fastForward(1);
    await expect(page.getByText("请求已超时或被中断，请稍后重试。")).toBeVisible();
  });
});
