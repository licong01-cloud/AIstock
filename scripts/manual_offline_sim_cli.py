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

from backend.services.manual_offline_sim.archive_bridge import (  # noqa: E402
    ManualSimArchiveBridge,
    _bundle_from_dict,
    validate_manual_sim_claim_id,
)
from backend.services.manual_offline_sim.compiler import ManualPlanCompiler  # noqa: E402
from backend.services.manual_offline_sim.contracts import BaseRuleContractV1  # noqa: E402
from backend.services.manual_offline_sim.report_generator import render_account_report_markdown  # noqa: E402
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


def _cmd_verify_bundle(args: argparse.Namespace) -> int:
    saved = ManualSimArchiveBridge.verify_sealed_bundle_file(Path(args.bundle))
    bundle = saved["bundle"]
    print(
        json.dumps(
            {
                "ok": True,
                "manual_sim_claim_id": bundle["manual_sim_claim_id"],
                "account_slot": bundle["account_slot"],
                "manual_semantic_identity_sha256": bundle["manual_semantic_identity_sha256"],
                "bundle_sha256": bundle["bundle_sha256"],
                "economic_validity_state": bundle["three_state"]["economic_validity_state"],
            },
            ensure_ascii=False,
        )
    )
    return 0


def _cmd_render_report(args: argparse.Namespace) -> int:
    saved = ManualSimArchiveBridge.verify_sealed_bundle_file(Path(args.bundle))
    bundle = _bundle_from_dict(saved["bundle"])
    md = render_account_report_markdown(bundle, evidence_label=args.evidence_label)
    if args.output:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(md, encoding="utf-8")
        print(json.dumps({"ok": True, "output": str(out_path), "bytes": len(md.encode("utf-8"))}, ensure_ascii=False))
    else:
        print(md)
    return 0


def _cmd_backfill(args: argparse.Namespace) -> int:
    from backend.services.manual_offline_sim.controlled_writer import backfill

    approved = None
    if args.allow_db_write:
        import hashlib
        import os

        if not args.authorization:
            raise ValueError("Missing DEV authorization manifest")
        manifest = Path(args.authorization).read_bytes()
        if hashlib.sha256(manifest).hexdigest() != os.environ.get("MANUAL_SIM_DEV_AUTH_SHA256"):
            raise ValueError("Unpinned DEV authorization manifest")
        approved = json.loads(manifest)
    receipt = backfill(Path(args.bundle), allow_db_write=args.allow_db_write, authorization=approved)
    print(json.dumps(receipt, ensure_ascii=False))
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

    p_verify = sub.add_parser("verify-bundle", help="Verify cryptographic seal & binding of a sealed simulation bundle")
    p_verify.add_argument("--bundle", type=str, required=True)
    p_verify.set_defaults(func=_cmd_verify_bundle)

    p_report = sub.add_parser("render-report", help="Render human-readable Markdown report from a verified sealed bundle")
    p_report.add_argument("--bundle", type=str, required=True)
    p_report.add_argument("--output", type=str, default=None)
    p_report.add_argument("--evidence-label", type=str, default="ENGINEERING_FIXTURE_NON_ECONOMIC")
    p_report.set_defaults(func=_cmd_render_report)
    archive = sub.add_parser("archive-only", help="Verify or append a sealed DEV account")
    archive.add_argument("--bundle", required=True)
    archive.add_argument("--allow-db-write", action="store_true")
    archive.add_argument("--authorization", help="Operator-pinned DEV scope JSON")
    archive.set_defaults(func=_cmd_backfill)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
