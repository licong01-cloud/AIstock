"""Offline read-only preview and claim-guarded CLI for manual_offline_sim (C01/C08)."""

from __future__ import annotations

import argparse
from datetime import date
import json
from pathlib import Path
import sys
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from backend.services.manual_offline_sim.archive_bridge import validate_manual_sim_claim_id  # noqa: E402
from backend.services.manual_offline_sim.compiler import ManualPlanCompiler  # noqa: E402
from backend.services.manual_offline_sim.contracts import BaseRuleContractV1  # noqa: E402
from backend.services.manual_offline_sim.ten_accounts_catalog import compile_ten_accounts  # noqa: E402


def _default_base_contract() -> BaseRuleContractV1:
    return BaseRuleContractV1(
        contract_id="BASE_ROOT_R2719_QE_HMM_V2_20261130_V1",
        dataset_release="qe_hmm_full_v2_20261130",
        dataset_manifest_sha256="f003224d" + "0" * 56,
        upstream_selection_sha256="a" * 64,
        date_start=date(2026, 1, 6),
        date_end=date(2026, 11, 30),
        security_registry_sha256="b" * 64,
        corporate_action_asset_sha256="c" * 64,
    )


def _cmd_preview_ten_accounts(args: argparse.Namespace) -> int:
    base = (
        BaseRuleContractV1.model_validate(json.loads(Path(args.base_contract).read_text(encoding="utf-8")))
        if args.base_contract
        else _default_base_contract()
    )
    compiled = compile_ten_accounts(base)
    compiler = ManualPlanCompiler()
    ref_plan = compiled["02"]
    summary: dict[str, Any] = {
        "zero_economic_accounts": True,
        "base_rule_contract_sha256": base.base_rule_contract_sha256,
        "accounts": {},
    }
    for slot, plan in compiled.items():
        diff = compiler.preview_diff(ref_plan, plan)
        summary["accounts"][slot] = {
            "scenario_id": plan.scenario.scenario_id,
            "mode": plan.scenario.mode,
            "manual_semantic_identity_sha256": plan.manual_semantic_identity_sha256,
            "config_sha256": plan.config_sha256,
            "changed_fields_vs_02": sorted(diff.changed_fields.keys()),
        }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


def _cmd_validate_claim(args: argparse.Namespace) -> int:
    claim_id = validate_manual_sim_claim_id(args.claim_id)
    print(json.dumps({"ok": True, "manual_sim_claim_id": claim_id}, ensure_ascii=False))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Offline pure-manual trading simulation CLI (zero live/QMT access)")
    sub = parser.add_subparsers(dest="command", required=True)

    p_preview = sub.add_parser("preview-ten-accounts", help="Compile 01-10 declarative plans (zero economic accounts)")
    p_preview.add_argument("--base-contract", type=str, default=None, help="Optional BaseRuleContractV1 JSON file")
    p_preview.set_defaults(func=_cmd_preview_ten_accounts)

    p_claim = sub.add_parser("validate-claim", help="Validate mandatory Hub manual_sim_claim_id")
    p_claim.add_argument("--claim-id", type=str, required=True)
    p_claim.set_defaults(func=_cmd_validate_claim)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
