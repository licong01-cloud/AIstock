import { expect, type Locator, type Page } from "@playwright/test";
import type { SelectionControlsReadback } from "../../src/lib/api/advisory";

export async function mockSw2Directory(page: Page) {
  await page.route("**/api/v1/selection-center/industry-tree*", route => route.fulfill({
    json: { tree: [{
      l1_code: "801120.SI", l1_name: "食品饮料",
      children: [{ l2_code: "801125.SI", l2_name: "白酒Ⅱ" }],
    }] },
  }));
  await page.route("**/api/v1/quantevolver/stock-pool/blacklist*", route => route.fulfill({
    json: { items: [{ sw2_code: "801181.SI", status: "blocked", is_active: true, effective_from: null, effective_to: null }] },
  }));
}

export function selectionControlsReadback({
  locked = false, enabled = false, localSim = false, phase2 = false,
}: { locked?: boolean; enabled?: boolean; localSim?: boolean; phase2?: boolean } = {}): SelectionControlsReadback {
  return {
    status: locked ? "ROLE_LOCKED" : "SUPPORTED",
    industry_blacklist: enabled ? ["801125.SI"] : [],
    st_enabled: false,
    st_actions: [],
    ...(phase2 ? { phase2_supported: true, manual_buy_blacklist: [], st_force_exit: false } : {}),
    hmm: {
      enabled,
      model_config_id: enabled ? "hmm-config" : null,
      snapshot_id: enabled ? "snapshot-exact" : null,
      preset: enabled ? "preset_A" : null,
      ...(phase2 && localSim && enabled ? { frozen_versions: [
        { source: "DATASET_FILES" as const, snapshot_id: "snapshot-file", asset_id: "file-coefficients",
          model_sha256: "a".repeat(64), coefficient_sha256: "b".repeat(64), effective_from: "2025-12-01", effective_to: "2025-12-03" },
        { source: "DB_HISTORICAL" as const, snapshot_id: "snapshot-db", asset_id: "db-coefficients",
          model_sha256: "c".repeat(64), coefficient_sha256: "d".repeat(64), effective_from: "2025-12-04", effective_to: "2025-12-05" },
      ] } : {}),
      admission: {
        DB_HISTORICAL: {
          status: locked ? "ROLE_LOCKED" : "BLOCKED",
          reason_code: locked ? "SELECTION_ACCOUNT_ROLE_CONTRACT" : "HMM_DAILY_ADMISSION_NOT_AVAILABLE",
        },
        DATASET_FILES: {
          status: locked ? "ROLE_LOCKED" : "BLOCKED",
          reason_code: locked ? "SELECTION_ACCOUNT_ROLE_CONTRACT"
            : phase2 && localSim && enabled ? "HMM_FROZEN_PIT_DAY_ADMISSION_REQUIRED"
            : localSim ? "FROZEN_DATASET_HMM_INPUT_UNCOVERED" : "ADVISORY_HR_HMM_FROZEN_EVIDENCE_UNAVAILABLE",
        },
      },
    },
  };
}

export const manualBan = { symbol: "000001.SZ", effective_from: "2025-12-02", effective_to: "2025-12-04", reason: "manual risk review" };

export async function editPhase2PositionControls(fields: Locator) {
  await fields.getByRole("button", { name: "添加个股禁买" }).click();
  await fields.getByLabel("证券 ID 1").fill(manualBan.symbol);
  await fields.getByLabel("生效起日").fill(manualBan.effective_from);
  await fields.getByLabel("失效日（当天解除）").fill(manualBan.effective_to);
  await fields.getByLabel("禁买原因").fill(manualBan.reason);
  await fields.getByLabel("规则状态核对交易日").fill("2025-12-01");
  await expect(fields).toContainText("禁买规则 1 · 尚未生效");
  await fields.getByLabel("规则状态核对交易日").fill("2025-12-02");
  await expect(fields).toContainText("禁买规则 1 · 禁买区间内");
  await fields.getByLabel("规则状态核对交易日").fill("2025-12-04");
  await expect(fields).toContainText("禁买规则 1 · 已解除");
  await fields.getByRole("checkbox", { name: "已有持仓 ST 强退" }).check();
}
