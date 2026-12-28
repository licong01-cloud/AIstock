import { expect, test, type Locator, type Page } from "@playwright/test";

test.beforeEach(async ({ page }) => {
  await page.route("**/api/**", route => {
    const path = new URL(route.request().url()).pathname;
    if (path.includes("/ingestion/alerts/")) return route.fulfill({ json: { alerts: [], count: 7 } });
    if (/\/(dispatch\/(nodes|tasks)|watchlist\/categories)$/.test(path)) return route.fulfill({ json: [] });
    if (path.endsWith("/dispatch/dashboard")) return route.fulfill({ json: { node_stats: {}, task_stats: {} } });
    if (path.endsWith("/watchlist/items")) return route.fulfill({ json: { items: [], total: 0 } });
    if (path.endsWith("/tdx-blocks/available")) return route.fulfill({ json: { available: false } });
    return route.fulfill({ status: 503, json: { detail: "offline" } });
  });
});

async function open(page: Page, path: string, width: number) {
  await page.setViewportSize({ width, height: 768 });
  await page.goto(path);
  await expect(page.locator('aside.sidebar [title="未确认告警 7 条"]')).toBeVisible();
  await expect(page.locator(".app-shell")).toHaveCSS("background-color", "rgb(244, 246, 249)");
}

async function checkContrast(text: Locator) {
  await expect(text).toBeVisible();
  const ratio = await text.evaluate(element => {
    // Composite the actual solid / transparent CSS layers before comparing relative luminance.
    const ctx = document.createElement("canvas").getContext("2d")!;
    const layers: CSSStyleDeclaration[] = [];
    for (let node: Element | null = element; node; node = node.parentElement) {
      const style = getComputedStyle(node);
      if (style.backgroundImage !== "none" || style.opacity !== "1") throw new Error("Expected flat, full-opacity layers");
      layers.unshift(style);
    }
    function luminance() {
      const [r, g, b] = Array.from(ctx.getImageData(0, 0, 1, 1).data, channel => {
        const c = channel / 255;
        return c <= 0.04045 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4;
      });
      return 0.2126 * r + 0.7152 * g + 0.0722 * b;
    }
    for (const layer of layers) {
      ctx.fillStyle = layer.backgroundColor;
      ctx.fillRect(0, 0, 1, 1);
    }
    const bg = luminance();
    ctx.fillStyle = getComputedStyle(element).color;
    ctx.fillRect(0, 0, 1, 1);
    const fg = luminance();
    return (Math.max(fg, bg) + 0.05) / (Math.min(fg, bg) + 0.05);
  });
  expect(ratio, text.toString()).toBeGreaterThanOrEqual(4.5);
}

test("浅灰外框下实验设计及待启动编辑标题、说明可读", async ({ page }) => {
  await open(page, "/quantevolver/compose", 1024);
  await checkContrast(page.getByRole("heading", { name: "QE实验设计", exact: true }));
  await checkContrast(page.getByText(/^双轨驱动/));
  await open(page, "/quantevolver/compose?edit_experiment_id=42", 1024);
  await checkContrast(page.getByRole("heading", { name: "编辑待启动 QE 实验" }));
  await checkContrast(page.getByText(/^正在编辑 42/));
});

test("多模型配置标题、说明、选中与未选标签可读", async ({ page }) => {
  await open(page, "/config/rdagent-llm", 1024);
  await checkContrast(page.getByRole("heading", { name: /多模型LLM配置管理/ }));
  await checkContrast(page.getByText(/^管理RD-Agent的LLM/));
  await page.setViewportSize({ width: 1366, height: 768 });
  for (const name of ["服务商管理", "模型管理", "阶段映射配置", "变更记录"]) {
    await checkContrast(page.getByRole("button", { name, exact: true }));
  }
});

test("自选股未刷新提示与分页价格状态可读", async ({ page }) => {
  await open(page, "/watchlist", 900);
  await checkContrast(page.getByText("*需先刷新价格", { exact: true }));
  await checkContrast(page.getByText("全部分类 · 第 1/1 页 · 价格未刷新", { exact: true }));
});

async function checkWidth(page: Page, path: string, width: number, sidebar: number) {
  await expect(page.locator("aside.sidebar")).toHaveCSS("width", `${sidebar}px`);
  await expect.poll(() => page.evaluate(() => document.documentElement.scrollWidth), {
    message: `${path} at ${width}px with ${sidebar}px navigation`,
  }).toBeLessThanOrEqual(width);
  if (path === "/rdagent/dispatch") {
    const button = page.getByRole("button", { name: "高级配置", exact: true });
    await button.click();
    await expect(page.getByRole("button", { name: "V25", exact: true })).toBeVisible();
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(width);
    await page.getByRole("button", { name: "收起", exact: true }).click();
    return;
  }

  const tables = page.locator('.pv2-table, [data-testid="watchlist-items-table"]');
  await expect(tables.first()).toBeVisible();
  const results = await tables.evaluateAll(nodes => nodes.map(table => {
    const last = table.querySelector("thead th:last-child")!;
    let frame = table.parentElement;
    while (frame && !["auto", "scroll"].includes(getComputedStyle(frame).overflowX)) frame = frame.parentElement;
    if (frame) frame.scrollLeft = frame.scrollWidth;
    const { left, right } = last.getBoundingClientRect();
    const bounds = frame?.getBoundingClientRect();
    const reachable = left >= (bounds?.left ?? 0) - 1 && right <= Math.min(innerWidth, bounds?.right ?? innerWidth) + 1;
    const scrolled = Boolean(frame?.scrollLeft);
    if (frame) frame.scrollLeft = 0;
    return { reachable, scrolled };
  }));
  expect(results.every(result => result.reachable), path).toBe(true);
  if (width === 900 && sidebar === 280) expect(results.some(result => result.scrolled), path).toBe(true);
}

for (const path of ["/qe-archive", "/paper-v2/model-hmm", "/paper-v2/selection", "/qmt/virtual-strategies",
  "/rdagent/dispatch", "/watchlist", "/qe-archive/prediction-store"]) {
  test(`${path} 展开、折叠及手机宽度无页面级横向溢出，末列或高级配置可达`, async ({ page }) => {
    for (const width of [1280, 1024, 900]) {
      await open(page, path, width);
      await checkWidth(page, path, width, 280);
    }
    await page.getByRole("button", { name: "收起菜单", exact: true }).click();
    await checkWidth(page, path, 900, 60);
    await page.getByRole("button", { name: "展开菜单", exact: true }).click();
    await page.setViewportSize({ width: 768, height: 768 });
    await checkWidth(page, path, 768, 280);
    await page.setViewportSize({ width: 390, height: 768 });
    await checkWidth(page, path, 390, 60);
  });
}
