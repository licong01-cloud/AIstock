import type { Page } from "@playwright/test";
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
  locked = false, enabled = false, localSim = false,
}: { locked?: boolean; enabled?: boolean; localSim?: boolean } = {}): SelectionControlsReadback {
  return {
    status: locked ? "ROLE_LOCKED" : "SUPPORTED",
    industry_blacklist: enabled ? ["801125.SI"] : [],
    st_enabled: false,
    st_actions: [],
    hmm: {
      enabled,
      model_config_id: enabled ? "hmm-config" : null,
      snapshot_id: enabled ? "snapshot-exact" : null,
      preset: enabled ? "preset_A" : null,
      admission: {
        DB_HISTORICAL: {
          status: locked ? "ROLE_LOCKED" : "BLOCKED",
          reason_code: locked ? "SELECTION_ACCOUNT_ROLE_CONTRACT" : "HMM_DAILY_ADMISSION_NOT_AVAILABLE",
        },
        DATASET_FILES: {
          status: locked ? "ROLE_LOCKED" : "BLOCKED",
          reason_code: locked ? "SELECTION_ACCOUNT_ROLE_CONTRACT"
            : localSim ? "FROZEN_DATASET_HMM_INPUT_UNCOVERED" : "ADVISORY_HR_HMM_FROZEN_EVIDENCE_UNAVAILABLE",
        },
      },
    },
  };
}
