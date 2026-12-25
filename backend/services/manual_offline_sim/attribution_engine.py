"""Return attribution, interaction decomposition, and uncertainty-gated ranking (C07 / D-04)."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Literal, Mapping, Sequence


UNFILLED_REASON_BUCKETS: tuple[str, ...] = (
    "LIMIT_UP_BUY_BLOCKED",
    "LIMIT_DOWN_SELL_BLOCKED",
    "SUSPENDED",
    "CAPACITY_1PCT_BOUND",
    "SERIAL_OPERATOR_BUSY_OR_MISSED",
    "INSUFFICIENT_CASH",
    "NO_FREE_SEAT",
    "T1_LOCKED",
    "UNRECONCILED_OR_UNKNOWN",
    "CUTOFF_1457",
)


@dataclass(frozen=True)
class AccountReturnInput:
    account_slot: str
    cumulative_return: Decimal
    max_drawdown: Decimal = Decimal("0")
    has_unknown_recovery: bool = False
    has_missing_evidence: bool = False
    zero_recovery_return: Decimal | None = None
    dated_last_close_return: Decimal | None = None
    dated_last_close_as_of: str | None = None
    unprovable_upper_bound: bool = False
    unfilled_bucket_shares: Mapping[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class AccountAttributionSummary:
    account_slot: str
    manual_gain_vs_02: Decimal
    signed_gap_to_twap_01: Decimal
    abs_gap_to_twap_01: Decimal
    directional_gap_closure_ratio: Decimal | None
    exceeded_twap_benchmark: bool
    gap_closure_gated_reason: str | None


@dataclass(frozen=True)
class RankingUncertaintyResult:
    verdict: Literal["DEFINITIVE_RANKING", "NO_DEFINITIVE_WINNER"]
    ranked_slots: tuple[str, ...]
    blocking_reasons: tuple[str, ...]
    sensitivity_scenarios: dict[str, dict[str, Any]]


@dataclass(frozen=True)
class FirstDivergenceReport:
    last_identical_date: str | None
    first_divergence_date: str | None
    first_divergence_event: dict[str, Any] | None
    propagation_chain: tuple[dict[str, Any], ...]


class AttributionEngine:
    """Computes manual gains, TWAP gaps, 3 interactions, 4-layer breakdowns, and uncertainty-gated rankings."""

    def __init__(self, *, epsilon_ident: Decimal = Decimal("0.0005")) -> None:
        self.epsilon_ident = epsilon_ident

    def rule_unification_impact(
        self,
        *,
        r01_unified_twap: Decimal,
        r_hist_twap: Decimal,
        r02_unified_manual: Decimal,
        r_hist_manual: Decimal,
    ) -> dict[str, Decimal]:
        """List rule-unification shifts separately so TWAP drops are NEVER misattributed to manual gains."""
        return {
            "delta_twap_rule": r01_unified_twap - r_hist_twap,
            "delta_manual_rule": r02_unified_manual - r_hist_manual,
        }

    def evaluate_candidate(
        self,
        *,
        r01: Decimal,
        r02: Decimal,
        candidate_slot: str,
        r_i: Decimal,
    ) -> AccountAttributionSummary:
        manual_gain = r_i - r02
        signed_gap = r_i - r01
        abs_gap = abs(signed_gap)
        denom = r01 - r02
        if denom > self.epsilon_ident:
            ratio = manual_gain / denom
            exceeded = ratio > Decimal("1")
            gated_reason = None
        else:
            ratio = None
            exceeded = False
            gated_reason = "TWAP_MINUS_MANUAL_NOT_SIGNIFICANTLY_POSITIVE"
        return AccountAttributionSummary(
            account_slot=candidate_slot,
            manual_gain_vs_02=manual_gain,
            signed_gap_to_twap_01=signed_gap,
            abs_gap_to_twap_01=abs_gap,
            directional_gap_closure_ratio=ratio,
            exceeded_twap_benchmark=exceeded,
            gap_closure_gated_reason=gated_reason,
        )

    @staticmethod
    def compute_interactions(returns_by_slot: Mapping[str, Decimal]) -> dict[str, Decimal]:
        r02 = returns_by_slot["02"]
        r03 = returns_by_slot["03"]
        r04 = returns_by_slot["04"]
        r05 = returns_by_slot["05"]
        r06 = returns_by_slot["06"]
        r07 = returns_by_slot["07"]
        r08 = returns_by_slot["08"]
        r09 = returns_by_slot["09"]
        r10 = returns_by_slot["10"]
        return {
            "I_early": r05 - r03 - r04 + r02,
            "I_res": r08 - r06 - r07 + r02,
            "I_all": r09 - r05 - r08 + r02,
            "delta_repl": r10 - r09,
        }

    @staticmethod
    def verify_mutually_exclusive_unfilled_buckets(
        *,
        total_unfilled_shares: int,
        bucket_shares: Mapping[str, int],
    ) -> dict[str, Any]:
        unknown_keys = sorted(set(bucket_shares.keys()) - set(UNFILLED_REASON_BUCKETS))
        if unknown_keys:
            raise ValueError(f"unsupported unfilled attribution buckets: {unknown_keys}")
        normalized = {bucket: int(bucket_shares.get(bucket, 0)) for bucket in UNFILLED_REASON_BUCKETS}
        if any(v < 0 for v in normalized.values()):
            raise ValueError("unfilled bucket shares must be non-negative")
        bucket_sum = sum(normalized.values())
        if bucket_sum != total_unfilled_shares:
            raise ValueError(
                f"unfilled buckets sum={bucket_sum} disagrees with deduplicated denominator={total_unfilled_shares}"
            )
        return {"denominator_shares": total_unfilled_shares, "buckets": normalized}

    @staticmethod
    def track_first_divergence(
        ref_timeline: Sequence[Mapping[str, Any]],
        cand_timeline: Sequence[Mapping[str, Any]],
    ) -> FirstDivergenceReport:
        last_identical: str | None = None
        first_div_date: str | None = None
        first_div_event: dict[str, Any] | None = None
        chain: list[dict[str, Any]] = []

        for ref_day, cand_day in zip(ref_timeline, cand_timeline):
            day_str = str(ref_day["trade_date"])
            if first_div_date is None and ref_day == cand_day:
                last_identical = day_str
                continue
            if first_div_date is None:
                first_div_date = day_str
                first_div_event = {"trade_date": day_str, "ref": dict(ref_day), "candidate": dict(cand_day)}
            chain.append(
                {
                    "trade_date": day_str,
                    "ref_cash": ref_day.get("cash"),
                    "cand_cash": cand_day.get("cash"),
                    "ref_nav": ref_day.get("nav"),
                    "cand_nav": cand_day.get("nav"),
                }
            )
        return FirstDivergenceReport(
            last_identical_date=last_identical,
            first_divergence_date=first_div_date,
            first_divergence_event=first_div_event,
            propagation_chain=tuple(chain),
        )

    @staticmethod
    def rank_accounts_with_uncertainty(
        accounts: Sequence[AccountReturnInput],
    ) -> RankingUncertaintyResult:
        """Rank accounts ONLY when missing evidence or UNKNOWN_RECOVERY cannot flip conclusion.

        Zero recovery and dated last close are strictly dated sensitivity scenarios (never
        treated as a provable upper bound). If any account has UNKNOWN_RECOVERY / missing
        evidence without provable disjoint bounds, returns NO_DEFINITIVE_WINNER.
        """
        if not accounts:
            return RankingUncertaintyResult(
                verdict="NO_DEFINITIVE_WINNER",
                ranked_slots=(),
                blocking_reasons=("EMPTY_ACCOUNT_SET",),
                sensitivity_scenarios={},
            )

        sensitivity: dict[str, dict[str, Any]] = {}
        blocking_reasons: list[str] = []

        for acc in accounts:
            if acc.has_unknown_recovery or acc.has_missing_evidence or acc.unprovable_upper_bound:
                sensitivity[acc.account_slot] = {
                    "reported_return": str(acc.cumulative_return),
                    "zero_recovery_scenario": (
                        str(acc.zero_recovery_return) if acc.zero_recovery_return is not None else "UNKNOWN"
                    ),
                    "dated_last_close_reference_scenario": (
                        str(acc.dated_last_close_return) if acc.dated_last_close_return is not None else "UNKNOWN"
                    ),
                    "dated_last_close_as_of": acc.dated_last_close_as_of,
                    "is_provable_upper_bound": False,
                    "provable_bounds_status": "UNKNOWN",
                }
                if acc.has_unknown_recovery or acc.unprovable_upper_bound:
                    blocking_reasons.append(f"{acc.account_slot}:UNKNOWN_RECOVERY_UNPROVABLE_BOUNDS")
                if acc.has_missing_evidence:
                    blocking_reasons.append(f"{acc.account_slot}:MISSING_EVIDENCE_CAN_FLIP_RANKING")

        if blocking_reasons:
            return RankingUncertaintyResult(
                verdict="NO_DEFINITIVE_WINNER",
                ranked_slots=(),
                blocking_reasons=tuple(sorted(set(blocking_reasons))),
                sensitivity_scenarios=sensitivity,
            )

        ordered = sorted(accounts, key=lambda a: (-a.cumulative_return, a.account_slot))
        return RankingUncertaintyResult(
            verdict="DEFINITIVE_RANKING",
            ranked_slots=tuple(a.account_slot for a in ordered),
            blocking_reasons=(),
            sensitivity_scenarios=sensitivity,
        )
