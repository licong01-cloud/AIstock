import { createHash } from "node:crypto";
import { expect, test, type Page } from "@playwright/test";
import { NAV_GROUPS } from "../../src/lib/navigation/nav-groups";
import { matchRoute, searchRoutes, sidebarGroups } from "../../src/lib/navigation/sidebar";

test("导航与 ba8d8c939 的 11 个分组、54 条路由逐项一致，子路由只选最长路径段", () => {
  // Pin the complete ordered directory, including original labels, emoji and group membership.
  expect(createHash("sha256").update(JSON.stringify(NAV_GROUPS)).digest("hex"))
    .toBe("09867a19048f7305aa4068d83079b9ed9a97683435c9752f3012ec5361c26fe7");
  expect(sidebarGroups).toHaveLength(11);
  const routes = sidebarGroups.flatMap(group => group.items);
  expect(new Set(routes.map(item => item.href)).size).toBe(54);
  for (const [index, group] of sidebarGroups.entries()) {
    expect(group.Icon).toBeDefined();
    expect(group.title).not.toMatch(/\p{Extended_Pictographic}/u);
    expect(group.items.map(item => item.href)).toEqual(NAV_GROUPS[index].items.map(item => item.href));
    for (const item of group.items) {
      expect(item.Icon).toBeDefined();
      expect(item.label).not.toMatch(/\p{Extended_Pictographic}/u);
      expect(matchRoute(item.href)).toBe(item);
      expect(matchRoute(item.href + "/detail/42")).toBe(item);
    }
  }
  expect(matchRoute("/analysis-trending")).toBeUndefined();
  expect(matchRoute("/quantevolver/factors-old")?.href).toBe("/quantevolver");
  expect(matchRoute("/rdagent/dispatch/db-monitor/42")?.title).toBe("系统与数据");
  expect(searchRoutes("  hMm ").map(item => item.href))
    .toEqual(["/hmm-evolution", "/hmm-risk", "/paper-v2/model-hmm"]);
  expect(searchRoutes("系统与数据")).toEqual(sidebarGroups[4].items);
  expect(searchRoutes("没有这样的菜单")).toEqual([]);
});

async function openDashboard(page: Page) {
  const errors: string[] = [];
  page.on("pageerror", error => errors.push(error.message));
  page.on("console", message => {
    if (message.type() === "error" || /hydration|did not match/i.test(message.text())) errors.push(message.text());
  });
  await page.route("**/api/**", route => {
    const path = new URL(route.request().url()).pathname;
    return route.fulfill({ json: path.includes("/hmm-evolution/")
      ? { status: "ok", data: [], trace_id: "sidebar" }
      : { count: 7, alerts: [], total: 0 } });
  });
  await page.goto("/quantevolver");
  await expect(page.locator('aside.sidebar [title="未确认告警 7 条"]')).toBeVisible();
  return errors;
}

test("HMM 演进实验室默认可达，全站检索可直达并同步分组与告警", async ({ page }) => {
  const errors = await openDashboard(page);
  const nav = page.locator("aside.sidebar");
  const rail = nav.getByRole("navigation", { name: "工作区" });
  await expect(rail.getByRole("button")).toHaveCount(11);
  const hmm = rail.getByRole("button", { name: "HMM 研究工作台" });
  await hmm.click();
  await expect(nav.getByRole("link", { name: "演进实验室" })).toHaveAttribute("href", "/hmm-evolution");
  const input = nav.getByRole("textbox");
  await page.keyboard.press("Control+k");
  await expect(input).toBeFocused();
  await input.fill("HMM");
  await expect(nav.getByRole("link")).toHaveCount(3);
  await expect(nav.getByRole("link").last()).toContainText("策略包与模拟交易");
  await page.keyboard.press("Escape");
  await expect(nav.getByRole("link")).toHaveCount(2);
  await input.fill("本地数据");
  await expect(nav.getByRole("link")).toContainText("7");
  await input.fill("演进实验室");
  await nav.getByRole("link").click();
  await expect(page).toHaveURL(/\/hmm-evolution$/);
  await expect(nav.locator('[aria-current="page"]')).toHaveAttribute("href", "/hmm-evolution");
  await page.goBack();
  await expect(rail.getByRole("button", { name: "QuantEvolver" })).toHaveAttribute("aria-pressed", "true");
  expect(errors).toEqual([]);
});

test("折叠后刷新无水合错误，快捷键和窄屏抽屉保持可用", async ({ page }) => {
  const errors = await openDashboard(page);
  const nav = page.locator("aside.sidebar");
  await nav.getByRole("button", { name: "收起子菜单" }).click();
  await expect(nav).toHaveCSS("width", "60px");
  await page.reload();
  await expect(nav).toHaveCSS("width", "60px");
  await expect(nav.getByRole("link")).toHaveCount(0);
  await page.keyboard.press("Meta+k");
  await expect(nav.getByRole("textbox")).toBeFocused();
  await expect(nav).toHaveCSS("width", "280px");
  await nav.getByRole("button", { name: "收起菜单", exact: true }).click();
  await expect(nav).toHaveCSS("width", "60px");
  await nav.getByRole("button", { name: "策略包与模拟交易" }).click();
  await expect(nav.getByRole("link", { name: "荐股" })).toBeVisible();
  for (const height of [1080, 900, 768]) {
    await page.setViewportSize({ width: 1366, height });
    const rail = nav.getByRole("navigation", { name: "工作区" });
    await expect(rail.getByRole("button").last()).toBeInViewport({ ratio: 1 });
  }
  await page.setViewportSize({ width: 390, height: 680 });
  await expect(nav).toHaveCSS("width", "60px");
  await nav.getByRole("button", { name: "HMM 研究工作台" }).click();
  await expect(nav.getByRole("link", { name: "演进实验室" })).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(nav.getByRole("textbox")).toBeHidden();
  await page.setViewportSize({ width: 1200, height: 768 });
  await expect(nav).toHaveCSS("width", "280px");
  expect(errors).toEqual([]);
});

test("系统与数据和本地数据管理同步轮询，失败保留上次值并标记，归零清除", async ({ page }) => {
  await page.clock.install();
  const errors = await openDashboard(page);
  const nav = page.locator("aside.sidebar");
  await nav.getByRole("button", { name: "系统与数据" }).click();
  await expect(nav.getByTitle("未确认告警 7 条")).toHaveCount(2);
  let polls = 0;
  await page.route("**/api/ingestion/alerts/unack-count", route =>
    route.fulfill({ json: { count: ++polls === 1 ? null : 0 } }));
  await page.clock.fastForward(60_000);
  await expect(nav.getByTitle("上次未确认告警 7 条，更新失败")).toHaveCount(2);
  await page.clock.fastForward(60_000);
  await expect(nav.getByTitle(/未确认告警/)).toHaveCount(0);
  expect(polls).toBe(2);
  expect(errors).toEqual([]);
});
