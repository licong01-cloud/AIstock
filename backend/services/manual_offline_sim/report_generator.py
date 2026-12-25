"""Human-readable per-account and 10-account Markdown report generator (C07 / C08).

Strictly separates engineering fixture verification from economic strategy performance
and preserves uncertainty-gated ranking verdicts (`NO_DEFINITIVE_WINNER` on any
`PARTIAL_UNKNOWN` / `INVALID` / `UNKNOWN_RECOVERY` state).
"""

from __future__ import annotations

from decimal import Decimal
from typing import Mapping

from .archive_bridge import SimulationAccountBundle
from .attribution_engine import AccountAttributionSummary, AccountReturnInput, AttributionEngine


def _fmt_pct(value: float | Decimal | None) -> str:
    if value is None:
        return "N/A"
    return f"{float(value) * 100.0:.4f}%"


def render_account_report_markdown(
    bundle: SimulationAccountBundle,
    *,
    attribution: AccountAttributionSummary | None = None,
    evidence_label: str = "ENGINEERING_FIXTURE_NON_ECONOMIC",
) -> str:
    """Render a deterministic human-readable Markdown report for a single account bundle."""
    m = bundle.metrics
    ts = bundle.three_state
    lines: list[str] = [
        f"# Manual Offline Simulation Account Report — Slot `{bundle.account_slot}` (`{bundle.scenario_id}`)",
        "",
        f"> **Evidence Classification**: `{evidence_label}` (Engineering Chain Verification != Economic Strategy Performance)",
        "",
        "## 1. Identity & Governance",
        f"- **Claim ID**: `{bundle.manual_sim_claim_id}`",
        f"- **Auth Group**: `{bundle.auth_group_id}`",
        f"- **External Run ID**: `{bundle.external_run_id}`",
        f"- **Semantic Identity SHA-256**: `{bundle.manual_semantic_identity_sha256}`",
        f"- **Config SHA-256**: `{bundle.config_sha256}`",
        f"- **Sealed Bundle SHA-256**: `{bundle.bundle_sha256}`",
        f"- **Run Status**: `{bundle.status}`",
        (
            f"- **Three-Dimensional State**: warehouse=`{ts.warehouse_archive_state}`, "
            f"hub=`{ts.hub_acceptance_state}`, economic_validity=`{ts.economic_validity_state}`"
        ),
        "",
        "## 2. Fee-Adjusted Accounting, Drawdown & Reconciliation",
        "| Metric | Value |",
        "|---|---|",
        f"| Initial Cash (CNY) | `{m.get('initial_cash_cny', 'N/A')}` |",
        f"| Final Verified NAV (CNY) | `{m.get('final_nav_cny', 'N/A')}` |",
        f"| Fee-Adjusted Net Return | `{_fmt_pct(m.get('total_return'))}` |",
        f"| Max Drawdown (MDD) | `{_fmt_pct(m.get('max_drawdown', 0.0))}` |",
        f"| MDD Peak / Trough Date | `{m.get('mdd_peak_date') or 'N/A'}` -> `{m.get('mdd_trough_date') or 'N/A'}` |",
        f"| Trading Days | `{m.get('trading_days', 0)}` |",
        f"| Total Fills | `{m.get('total_fills', 0)}` |",
        f"| Total Fees (CNY) | `{m.get('total_fees_cny', '0.00')}` |",
        f"| Commission / Stamp Tax / Transfer Fee (CNY) | `{m.get('total_commission_cny', '0.00')}` / `{m.get('total_stamp_tax_cny', '0.00')}` / `{m.get('total_transfer_fee_cny', '0.00')}` |",
        f"| Max Daily Conservation Residual (CNY) | `{m.get('max_conservation_residual_cny', '0.00')}` |",
        "",
        "## 3. Single-Operator Human Workload",
        "| Workload Metric | Value |",
        "|---|---|",
        f"| Executed Click Count | `{m.get('operator_click_count', 0)}` |",
        f"| Active Operation Time (sec) | `{m.get('operator_active_seconds', 0)}` |",
        f"| Missed (Operator Busy) | `{m.get('operator_missed_busy_count', 0)}` |",
        f"| Missed (Cutoff 14:57) | `{m.get('operator_missed_cutoff_count', 0)}` |",
    ]

    if attribution is not None:
        lines.extend(
            [
                "",
                "## 4. Attribution vs Baseline (`02`) & Same-Source TWAP (`01`)",
                f"- **Manual Gain vs `02` (`M - H`)**: `{_fmt_pct(attribution.manual_gain_vs_02)}`",
                f"- **Signed Gap to `01` (`M - T`)**: `{_fmt_pct(attribution.signed_gap_to_twap_01)}`",
                f"- **Abs Gap to `01` (`|M - T|`)**: `{_fmt_pct(attribution.abs_gap_to_twap_01)}`",
                f"- **Directional Gap Closure Ratio**: `{attribution.directional_gap_closure_ratio if attribution.directional_gap_closure_ratio is not None else 'GATED (' + str(attribution.gap_closure_gated_reason) + ')'}`",
            ]
        )

    lines.extend(["", "## 5. Daily Verified NAV Trajectory", "| Trade Date | Cash Avail (CNY) | Verified NAV (CNY) |", "|---|---|---|"])
    for row in bundle.daily_navs:
        lines.append(f"| `{row['trade_date']}` | `{row['cash_avail']}` | `{row['nav_verified']}` |")

    if bundle.non_success_reason:
        lines.extend(["", f"- **Non-Success Reason**: `{bundle.non_success_reason}`"])
    lines.append("")
    return "\n".join(lines)


def render_ten_account_summary_markdown(
    bundles: Mapping[str, SimulationAccountBundle],
    *,
    attribution_engine: AttributionEngine | None = None,
    evidence_label: str = "ENGINEERING_FIXTURE_NON_ECONOMIC",
) -> str:
    """Render a deterministic cross-account comparison & interaction summary across slots `01-10`."""
    engine = attribution_engine or AttributionEngine()
    ordered_slots = sorted(bundles.keys())
    lines: list[str] = [
        "# Pure-Manual Offline Simulation — Cross-Account Summary (`01-10`)",
        "",
        f"> **Evidence Classification**: `{evidence_label}` (Engineering Verification Only; Not Economic Strategy Performance)",
        "",
        "| Slot | Scenario | Validity | Net Return | MDD | Fills | Fees (CNY) | Max Residual | Op Clicks | Op Active (s) | Semantic Identity (16c) |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]

    rank_inputs: list[AccountReturnInput] = []
    returns_by_slot: dict[str, Decimal] = {}
    for slot in ordered_slots:
        b = bundles[slot]
        m = b.metrics
        ret_dec = Decimal(str(m.get("total_return", 0.0)))
        mdd_dec = Decimal(str(m.get("max_drawdown", 0.0)))
        returns_by_slot[slot] = ret_dec
        has_unknown = b.three_state.economic_validity_state != "VALID"
        rank_inputs.append(
            AccountReturnInput(
                account_slot=slot,
                cumulative_return=ret_dec,
                max_drawdown=mdd_dec,
                has_unknown_recovery=has_unknown,
                has_missing_evidence=has_unknown,
                unprovable_upper_bound=has_unknown,
            )
        )
        lines.append(
            f"| `{slot}` | `{b.scenario_id}` | `{b.three_state.economic_validity_state}` | "
            f"`{_fmt_pct(ret_dec)}` | `{_fmt_pct(mdd_dec)}` | `{m.get('total_fills', 0)}` | "
            f"`{m.get('total_fees_cny', '0.00')}` | `{m.get('max_conservation_residual_cny', '0.00')}` | "
            f"`{m.get('operator_click_count', 0)}` | `{m.get('operator_active_seconds', 0)}` | "
            f"`{b.manual_semantic_identity_sha256[:16]}` |"
        )

    ranking = engine.rank_accounts_with_uncertainty(rank_inputs)
    lines.extend(
        [
            "",
            "## Uncertainty-Gated Ranking",
            f"- **Verdict**: `{ranking.verdict}`",
            f"- **Ranked Slots**: `{list(ranking.ranked_slots)}`",
        ]
    )
    if ranking.blocking_reasons:
        lines.append(f"- **Blocking Reasons**: `{list(ranking.blocking_reasons)}`")

    required_interaction_slots = {"02", "03", "04", "05", "06", "07", "08", "09", "10"}
    if required_interaction_slots.issubset(returns_by_slot.keys()):
        inter = engine.compute_interactions(returns_by_slot)
        lines.extend(
            [
                "",
                "## Interaction Decomposition (Slots `02-10`)",
                f"- `I_early` (`R05 - R03 - R04 + R02`): `{_fmt_pct(inter['I_early'])}`",
                f"- `I_res` (`R08 - R06 - R07 + R02`): `{_fmt_pct(inter['I_res'])}`",
                f"- `I_all` (`R09 - R05 - R08 + R02`): `{_fmt_pct(inter['I_all'])}`",
                f"- `delta_repl` (`R10 - R09`): `{_fmt_pct(inter['delta_repl'])}`",
            ]
        )

    lines.append("")
    return "\n".join(lines)
