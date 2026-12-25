"""C01 declarative compiler, 10-ledger catalog, and AST isolation guard tests."""

from __future__ import annotations

import ast
from datetime import time
from pathlib import Path
import pytest

from backend.services.manual_offline_sim.compiler import ManualConfigValidationError, ManualPlanCompiler
from backend.services.manual_offline_sim.contracts import ManualScenarioConfigV1
from backend.services.manual_offline_sim.ten_accounts_catalog import (
    TEN_ACCOUNT_SLOTS,
    build_ten_account_scenarios,
    compile_ten_accounts,
)
from ._fixtures import make_base_contract


REPO_ROOT = Path(__file__).resolve().parents[2]
FORBIDDEN_IMPORT_FRAGMENTS = (
    "minqmtsim", "miniqmt", "qmt_client", "qmt_strategy_ledger", "tdx_adapter",
    "TDX_REALTIME", "live_session", "simulation_runtime.scheduler",
    "native_research", "human_operation", "human_portfolio",
)


def test_ten_account_matrix_compiles_with_ten_distinct_identities() -> None:
    compiled = compile_ten_accounts(make_base_contract())
    assert tuple(sorted(compiled.keys())) == TEN_ACCOUNT_SLOTS
    assert compiled["01"].scenario.mode == "twap_matched"
    for slot in TEN_ACCOUNT_SLOTS[1:]:
        assert compiled[slot].scenario.mode == "manual_offline"
        assert compiled[slot].semantic_identity.factor_list == []
    assert len({p.manual_semantic_identity_sha256 for p in compiled.values()}) == 10


def test_zero_code_extension_and_zero_economic_account_diff_preview() -> None:
    base = make_base_contract()
    scenarios = build_ten_account_scenarios(base.contract_id)
    compiler = ManualPlanCompiler(templates={"SLOT_02_BASELINE_MANUAL": scenarios["02"].model_dump(mode="python")})
    ref_plan = compiler.compile(base, scenarios["02"])

    renamed_raw = {**scenarios["02"].model_dump(mode="python"), "scenario_id": "SLOT_02_ALIAS", "display_name_zh": "改名副本"}
    assert compiler.compile(base, renamed_raw).manual_semantic_identity_sha256 == ref_plan.manual_semantic_identity_sha256

    custom_plan = compiler.compile(
        base,
        {
            "scenario_id": "CUSTOM_0945_SELL_1430_WAIT300",
            "display_name_zh": "09:45 卖出自定义纯人工场景",
            "base_contract_ref": base.contract_id,
            "extends_template": "SLOT_02_BASELINE_MANUAL",
            "normal_window": {
                "sell_start_time": time(9, 45, 0),
                "no_normal_sell_anchor_time": time(14, 30, 0),
                "buy_wait_after_anchor_seconds": 300,
                "terminal_cutoff_time": time(14, 57, 0),
            },
        },
    )
    assert custom_plan.manual_semantic_identity_sha256 != ref_plan.manual_semantic_identity_sha256
    preview = compiler.preview_diff(ref_plan, custom_plan)
    assert preview.zero_economic_accounts is True and preview.economically_identical is False
    assert preview.synthetic_preview_summary["economic_accounts_consumed"] == 0
    assert "normal_window.sell_start_time" in preview.changed_fields


def test_compiler_rejects_illegal_overrides_cycles_after_hours_and_qe_slots() -> None:
    base = make_base_contract()
    compiler = ManualPlanCompiler()
    for bad, code in (
        ({"scenario_id": "X", "display_name_zh": "X", "base_contract_ref": base.contract_id, "commission_rate": "0.0001"}, "FORBIDDEN_SCENARIO_OVERRIDE"),
        ({"scenario_id": "X", "display_name_zh": "X", "base_contract_ref": base.contract_id, "script": "1+1"}, "FORBIDDEN_SCENARIO_OVERRIDE"),
        ({"scenario_id": "X", "display_name_zh": "X", "base_contract_ref": base.contract_id, "normal_window": {"terminal_cutoff_time": "15:05:00"}}, "SCHEMA_VALIDATION_FAILED"),
    ):
        with pytest.raises(ManualConfigValidationError, match=code):
            compiler.compile(base, bad)

    cyclic = ManualPlanCompiler(
        templates={
            "T_A": {"extends_template": "T_B", "base_contract_ref": base.contract_id},
            "T_B": {"extends_template": "T_A", "base_contract_ref": base.contract_id},
        }
    )
    with pytest.raises(ManualConfigValidationError, match="TEMPLATE_INHERITANCE_CYCLE"):
        cyclic.compile(base, {"scenario_id": "C", "display_name_zh": "C", "base_contract_ref": base.contract_id, "extends_template": "T_A"})

    with pytest.raises(Exception):
        ManualScenarioConfigV1(scenario_id="BAD_11", account_slot="11", display_name_zh="非法11账", base_contract_ref=base.contract_id)


def test_ast_isolation_guard_forbids_live_qmt_and_native_step_imports() -> None:
    py_files = [*sorted((REPO_ROOT / "backend" / "services" / "manual_offline_sim").glob("*.py")), REPO_ROOT / "scripts" / "manual_offline_sim_cli.py"]
    assert len(py_files) >= 13
    violations: list[str] = []
    for path in py_files:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            names = [a.name for a in node.names] if isinstance(node, ast.Import) else (
                [node.module or "", *(a.name for a in node.names)] if isinstance(node, ast.ImportFrom) else []
            )
            for name in names:
                for banned in FORBIDDEN_IMPORT_FRAGMENTS:
                    if banned in name:
                        violations.append(f"{path.name}: {name}")
    assert violations == [], f"Forbidden imports detected: {violations}"
