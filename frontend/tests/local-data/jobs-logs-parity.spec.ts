import { expect, test } from "@playwright/test";
import { createHash } from "node:crypto";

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
