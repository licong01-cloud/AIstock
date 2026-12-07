"""Native Advisory adapter to shared role inference and account decision rules."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date
from math import isfinite
from pathlib import Path
from typing import Any

from backend.services.strategy_package.runtime_variant import canonical_json_sha256, derive_locked_core_hash
from backend.services.advisory_historical_range.canonical import canonical_json_sha256 as receipt_sha256
from backend.services.trading_core.errors import DataUnavailableError, RuntimeConfigInvalidError
from .contracts import AccountDecisionBinding, AdvisoryAccountSnapshot, require_account_binding
from .repository import AdvisoryAccountSnapshotRepository

DECISION_KEY = "advisory_account_decision_receipt"


@dataclass(frozen=True)
class AdvisoryAccountDecision:
    snapshot: AdvisoryAccountSnapshot
    plan: Any
    main_scores: dict[str, float]
    last_buy_scores: dict[str, float]
    receipt: dict[str, Any]


class AdvisoryAccountDecisionService:
    def __init__(
        self, *, package_repository=None, snapshots=None, worker=None, worker_factory=None, repository_root=None
    ):
        from backend.services.strategy_package.repository import StrategyPackageRepository

        self.packages = package_repository or StrategyPackageRepository()
        self.snapshots = snapshots or AdvisoryAccountSnapshotRepository()
        self._worker = worker
        self._worker_factory = worker_factory
        self.repository_root = repository_root or Path(__file__).resolve().parents[3]

    @property
    def worker(self):
        if self._worker is None:
            if self._worker_factory is not None:
                self._worker = self._worker_factory()
            else:
                from backend.services.strategy_package.account_decision_worker import AccountDecisionWorker

                self._worker = AccountDecisionWorker(
                    temporary_root=Path("X:/AIstock_temp/ADVISORY/account-decision"),
                    repo_root=self.repository_root,
                )
        return self._worker

    def resolve(self, *, package_id: str, config: dict, target_count: int | None = None):
        from backend.services.strategy_package.account_decision_contract import account_decision_roles
        from backend.services.strategy_package.frozen_runtime_self_check import require_runtime_asset_admission

        binding = require_account_binding(config)
        manifest = self.packages.get(package_id).current_manifest()
        account_decision_roles(manifest)
        require_runtime_asset_admission(manifest)
        variant = self.packages.get_runtime_variant(package_id, binding.runtime_variant_id)
        core = derive_locked_core_hash(manifest)
        variant_hash = canonical_json_sha256(
            {
                "package_id": manifest.package_id,
                "manifest_sha256": manifest.manifest_sha256,
                "locked_core_hash": core,
                "variant_kind": variant.variant_kind.value,
                "variant_config": variant.variant_config,
            }
        )
        if (
            package_id != binding.package_id
            or manifest.manifest_sha256 != binding.manifest_sha256
            or variant.package_id != package_id
            or variant.manifest_sha256 != binding.manifest_sha256
            or variant.locked_core_hash != core
            or variant.variant_hash != binding.runtime_variant_hash
            or variant_hash != variant.variant_hash
        ):
            raise RuntimeConfigInvalidError(
                "Advisory account decision package/variant binding changed",
                context={"reason_code": "ADVISORY_ACCOUNT_VARIANT_MISMATCH"},
            )
        strategy = variant.variant_config.get("strategy_config") or {}
        source = (manifest.source_evidence or {}).get("r2719") or {}
        original = source.get("accounts", {}).get(strategy.get("dividend_settlement"))
        if original is None or original["original_profile"] != variant.variant_config:
            raise RuntimeConfigInvalidError("Advisory requires the role contract's verified runtime variant")
        topk = variant.variant_config["portfolio_policy"]["topk"]
        if target_count is not None and topk != target_count:
            raise RuntimeConfigInvalidError(
                "Advisory target count differs from its account decision variant",
                context={"reason_code": "ADVISORY_ACCOUNT_TARGET_COUNT_MISMATCH", "variant_topk": topk},
            )
        self._require_native_profile(config, topk)
        return manifest, variant, binding

    @staticmethod
    def _require_native_profile(config, topk):
        from backend.services.selection_center.runtime_profile import parse_selection_runtime_profile

        profile = parse_selection_runtime_profile(config)
        universe = config.get("universe_selection") or {}
        if (
            profile.hmm.enabled
            or profile.risk_policy.enabled
            or profile.risk_policy.score_overlay.enabled
            or profile.industry_blacklist
            or profile.selection.daily_strategy_id is not None
            or profile.selection.daily_strategy_params
            or profile.selection.top_k not in (None, topk)
            or universe.get("mode", "stock_universe") != "stock_universe"
            or universe.get("pool_ids")
        ):
            raise RuntimeConfigInvalidError(
                "Advisory role decisions require the original account profile and complete dated PIT pool",
                context={"reason_code": "ADVISORY_ACCOUNT_NATIVE_PROFILE_CONFLICT"},
            )

    def prepare(self, *, manifest, source_plan: dict, clocks: tuple):
        """Prepare role scores before any account-specific lists; source groups stay separate."""
        result = self.worker.run_roles(manifest=manifest, plan=source_plan, clocks=clocks)
        if set(result.get("days", {})) != {str(clock.decision_date) for clock in clocks}:
            raise DataUnavailableError(
                "Advisory role prediction block omitted a requested date",
                context={"reason_code": "ADVISORY_ACCOUNT_ROLE_BLOCK_INCOMPLETE"},
            )
        self._verify_input_receipt(result, source_plan, clocks, phase="lstm")
        return {
            **result,
            "advisory_prediction_binding": {
                "manifest_sha256": manifest.manifest_sha256,
                "source_plan_sha256": source_plan["plan_hash"],
                "clocks": [clock.to_dict() for clock in clocks],
                "worker_result_sha256": canonical_json_sha256(result),
            },
        }

    @staticmethod
    def _verify_input_receipt(result, source_plan, clocks, *, phase):
        from backend.services.advisory_historical_range.input_source_plan import digest, resolve_prediction_source

        routes = [resolve_prediction_source(source_plan, clock) for clock in clocks]
        receipt = result.get("receipt") or {}
        if (
            not routes
            or len({route["source"] for route in routes}) != 1
            or receipt.get("source") != routes[-1]["source"]
            or receipt.get("source_routes_sha256") != digest(routes)
            or receipt.get("file_binding_hash") != routes[-1].get("file_binding_hash")
            or receipt.get("phase") != phase
            or receipt.get("source") == "DATABASE"
            and not receipt.get("database_revision")
        ):
            raise DataUnavailableError(
                "Advisory role inputs differ from the sealed source routes",
                context={"reason_code": "ADVISORY_ACCOUNT_ROLE_SOURCE_MISMATCH"},
            )
        from backend.services.strategy_package.account_decision_input_identity import KEY, verify_role_input_identity
        if KEY in receipt:
            verify_role_input_identity(receipt, receipt)

    def decide(
        self,
        *,
        package_id: str,
        config: dict,
        source_plan: dict,
        clocks,
        prepared=None,
        target_count: int | None = None,
        historical_snapshot: AdvisoryAccountSnapshot | None = None,
        historical_state: dict | None = None,
        recommendation_snapshot=None,
    ) -> AdvisoryAccountDecision:
        from backend.services.strategy_package.r2719_account_decision import (
            AccountDecisionHolding,
            build_account_decision,
        )
        from backend.services.strategy_package.r2719_policy import EntryQuote, GraphPair

        manifest, variant, binding = self.resolve(package_id=package_id, config=config, target_count=target_count)
        if config.get("advisory_recommendation_policy_version") == "advisory_recommendation_signal_v1":
            if recommendation_snapshot is None:
                raise DataUnavailableError("Advisory role recommendations require their own frozen membership state")
            from .signal import decide_signal
            return decide_signal(self, manifest=manifest, variant=variant, binding=binding,
                                 snapshot=recommendation_snapshot, source_plan=source_plan,
                                 clocks=clocks, prepared=prepared)
        snapshot = (
            historical_snapshot
            if historical_snapshot is not None
            else self.snapshots.load(binding=binding, clocks=clocks)
        )
        if (historical_snapshot is None) != (historical_state is None):
            raise RuntimeConfigInvalidError(
                "Historical Advisory snapshot and immutable reference state must be supplied together"
            )
        # Revalidate even when a caller injected a typed but subsequently mutated mapping.
        # The persisted representation sorts mappings. Normalize before the
        # shared core as well: floating cash/mark summation must not depend on
        # whether this snapshot came from memory or a restored day receipt.
        from backend.services.advisory_historical_range.canonical import canonicalize

        snapshot = AdvisoryAccountSnapshot.model_validate(canonicalize(snapshot.model_dump(mode="json")))
        snapshot.require_binding(binding, clocks)
        result = (
            prepared
            if prepared is not None
            else self.prepare(manifest=manifest, source_plan=source_plan, clocks=(clocks,))
        )
        prediction_binding = result["advisory_prediction_binding"]
        if (
            prediction_binding["manifest_sha256"] != manifest.manifest_sha256
            or prediction_binding["source_plan_sha256"] != source_plan["plan_hash"]
            or clocks.to_dict() not in prediction_binding["clocks"]
            or prediction_binding["worker_result_sha256"]
            != canonical_json_sha256({k: v for k, v in result.items() if k != "advisory_prediction_binding"})
        ):
            raise DataUnavailableError(
                "Prepared Advisory role outputs differ from their manifest/source/clock",
                context={"reason_code": "ADVISORY_ACCOUNT_PREPARED_IDENTITY_MISMATCH"},
            )
        day = result["days"][str(clocks.decision_date)]
        main = day["main_lstm_2026"]
        last_buy = day["last_buy_lstm_2024"]
        if (
            not main
            or any(not isfinite(v) for v in main.values())
            or not set(main) <= set(result["receipt"]["source_members"][str(clocks.data_cutoff)])
        ):
            raise DataUnavailableError(
                "Advisory main-role scores do not cover a valid dated PIT pool",
                context={"reason_code": "ADVISORY_ACCOUNT_MAIN_SCORES_INVALID"},
            )
        ranking = tuple(sorted(main, key=lambda symbol: (-main[symbol], symbol)))
        profile = variant.variant_config
        params = {**profile["strategy_config"]["params"], "topk": profile["portfolio_policy"]["topk"]}
        needed_quotes = set(ranking[: params["topk"]]) - set(snapshot.holdings) - set(snapshot.buy_blocked)
        if not needed_quotes <= snapshot.buy_quotes.keys():
            raise DataUnavailableError(
                "Advisory buy seats lack authoritative raw close/lot facts",
                context={
                    "reason_code": "ADVISORY_ACCOUNT_BUY_QUOTES_REQUIRED",
                    "symbols": sorted(needed_quotes - snapshot.buy_quotes.keys()),
                },
            )
        lot = profile["execution_policy"]["exchange"]["trade_unit"]
        if any(quote.minimum_shares != lot for quote in snapshot.buy_quotes.values()):
            raise RuntimeConfigInvalidError("Advisory account quote lots differ from the original runtime variant")
        graph_receipt = None

        def load_graph(pair):
            nonlocal graph_receipt
            if any(symbol in snapshot.sell_blocked for symbol in pair):
                graph_receipt = {
                    "status": "NOT_APPLICABLE",
                    "reason_code": "SELL_PAIR_NOT_TRADABLE",
                    "pair": list(pair),
                }
                return None
            graph_result = self.worker.run_roles(manifest=manifest, plan=source_plan, clocks=(clocks,), graph_pair=pair)
            self._verify_input_receipt(graph_result, source_plan, (clocks,), phase="graph")
            if graph_result.get("pair") != list(pair):
                raise DataUnavailableError(
                    "Advisory graph roles returned a different sell pair",
                    context={"reason_code": "ADVISORY_ACCOUNT_GRAPH_PAIR_CHANGED"},
                )
            before, after = result["receipt"], graph_result["receipt"]
            from backend.services.strategy_package.account_decision_input_identity import verify_role_input_identity
            try:
                verify_role_input_identity(before, after)
            except DataUnavailableError as exc:
                raise DataUnavailableError(
                    "Advisory role models observed different input revisions",
                    context={"reason_code": "ADVISORY_ACCOUNT_ROLE_SOURCE_CHANGED"},
                ) from exc
            graph_receipt = {
                "request_sha256": graph_result["request_sha256"],
                "pair": list(pair),
                "input_receipt": {k: v for k, v in after.items() if k != "source_members"},
                "graph": graph_result["graph"],
            }
            graph = graph_result["graph"]
            return (
                GraphPair(
                    tuple(tuple(row) for row in graph["residuals"]),
                    tuple(graph["breadth"]) if graph["breadth"] is not None else None,
                )
                if graph is not None
                else None
            )

        native = build_account_decision(
            signal_date=clocks.data_cutoff,
            scores=main,
            ranking=ranking,
            last_buy_scores=last_buy,
            holdings={s: AccountDecisionHolding(**h.model_dump()) for s, h in snapshot.holdings.items()},
            spendable_cash_cny=snapshot.spendable_cash_cny,
            receivable_value_cny=snapshot.corporate_actions.receivable_value_cny,
            buy_quotes={s: EntryQuote(**q.model_dump()) for s, q in snapshot.buy_quotes.items()},
            forced_exits=set(snapshot.forced_exits),
            sell_blocked=set(snapshot.sell_blocked),
            graph_pair=load_graph,
            params=params,
        )
        receipt = {
            "schema_version": "advisory_account_decision_receipt_v1",
            "decision_method": manifest.alpha_combination_policy.method,
            "package_id": package_id,
            "manifest_sha256": manifest.manifest_sha256,
            "binding": binding.model_dump(mode="json"),
            "snapshot": snapshot.model_dump(mode="json"),
            "clocks": clocks.to_dict(),
            "source_plan_sha256": source_plan["plan_hash"],
            "role_request_sha256": result["request_sha256"],
            "role_scores_sha256": canonical_json_sha256(day),
            "source_receipt": {k: v for k, v in result["receipt"].items() if k != "source_members"},
            "pit_universe_sha256": canonical_json_sha256(
                sorted(result["receipt"]["source_members"][str(clocks.data_cutoff)])
            ),
            "pit_universe_count": len(result["receipt"]["source_members"][str(clocks.data_cutoff)]),
            "graph_lookup": graph_receipt,
            "plan": asdict(native),
            "execution_evidence_level": "RECOMMENDATION_ONLY_NOT_EXECUTED",
        }
        if historical_state is not None:
            receipt["historical_account"] = historical_state
        from backend.services.strategy_package import r2719_account_decision, r2719_policy
        from hashlib import sha256

        receipt["decision_source_sha256"] = {
            module.__name__: sha256(Path(module.__file__).read_bytes()).hexdigest()
            for module in [r2719_account_decision, r2719_policy]
        }
        receipt["receipt_sha256"] = receipt_sha256(receipt)
        return AdvisoryAccountDecision(snapshot, native, dict(main), dict(last_buy), receipt)

    def verify_receipt(self, receipt: dict, *, conn=None):
        from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1

        digest = receipt_sha256({k: v for k, v in receipt.items() if k != "receipt_sha256"})
        if digest != receipt["receipt_sha256"]:
            raise DataUnavailableError(
                "Advisory account decision receipt changed", context={"reason_code": "ADVISORY_ACCOUNT_RECEIPT_CORRUPT"}
            )
        binding = AccountDecisionBinding.model_validate(receipt["binding"])
        clocks = SelectionSignalDayV1(
            *(date.fromisoformat(receipt["clocks"][k]) for k in ["decision_date", "data_cutoff", "target_trade_date"])
        )
        if receipt.get("recommendation_policy_version") == "advisory_recommendation_signal_v1":
            from .signal import verify_signal_snapshot
            snapshot = verify_signal_snapshot(receipt, binding, clocks)
            if conn is not None and snapshot.program_id:
                with conn.cursor() as cur:
                    cur.execute("SELECT list_version_id FROM app.advisory_recommendation_list_version "
                                "WHERE program_id=%s AND version_status='PUBLISHED' AND trade_date<%s "
                                "AND binding_version_id=%s "
                                "ORDER BY trade_date DESC,created_at DESC LIMIT 1",
                                (snapshot.program_id, snapshot.target_trade_date, snapshot.strategy_binding_version_id))
                    row = cur.fetchone()
                if (row[0] if row else None) != snapshot.previous_list_version_id:
                    raise DataUnavailableError("Advisory recommendation predecessor changed before publication")
            return snapshot
        if "historical_account" in receipt:
            state = receipt["historical_account"]
            current = AdvisoryAccountSnapshot.model_validate(receipt["snapshot"])
            current.require_binding(binding, clocks)
            if (
                current.source_kind != "VIRTUAL_PORTFOLIO"
                or current.owner_scope != "ADVISORY"
                or state["account_id"] != binding.account_id
                or state["source_plan_sha256"] != receipt["source_plan_sha256"]
                or state["decision_date"] != str(clocks.decision_date)
                or state["day_run_id"] != current.source_snapshot_id
                or receipt_sha256(state) != current.source_ledger_sha256
            ):
                raise DataUnavailableError("Sealed historical Advisory reference account identity differs")
            return current
        current = self.snapshots.load(binding=binding, clocks=clocks, conn=conn)
        if current.snapshot_sha256 != receipt["snapshot"]["snapshot_sha256"]:
            raise DataUnavailableError(
                "Advisory decision account input changed before publication",
                context={"reason_code": "ADVISORY_ACCOUNT_SNAPSHOT_CHANGED"},
            )
        return current
