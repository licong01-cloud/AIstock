"""Owned, hash-verified role blocks: batch scores before sequential account decisions."""

from datetime import date
import json
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from backend.services.advisory_historical_range.inference_session import inference_output_lease
from backend.services.advisory_historical_range.input_source_plan import (
    digest,
    prediction_date_blocks,
    resolve_prediction_source,
)
from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
from backend.services.trading_core.errors import DataUnavailableError


def role_clock(plan, day):
    row = next(row for row in plan["days"] if row["decision_date"] == str(day))
    return SelectionSignalDayV1(
        *(date.fromisoformat(row[key]) for key in ("decision_date", "data_cutoff", "target_trade_date"))
    )


class AdvisoryRolePredictionCache:
    def __init__(self, *, root, service):
        self.root = Path(root) / "account-role-predictions"
        self.service = service

    @staticmethod
    def blocks(plan):
        dates = tuple(date.fromisoformat(row["decision_date"]) for row in plan["days"])
        for block in prediction_date_blocks(dates, block_size=32, source_plan=plan, native_file_block_size=32):
            if resolve_prediction_source(plan, role_clock(plan, block[0]))["source"] == "DATABASE":
                yield from ((day,) for day in block)
            else:
                yield block

    def prepare(self, *, manifest, plan, dates=None):
        requested = set(dates) if dates is not None else None
        receipts = []
        for block in self.blocks(plan):
            if requested is None or set(block) & requested:
                _, receipt = self.block(manifest=manifest, plan=plan, dates=block)
                receipts.append(receipt)
        return receipts

    def for_day(self, *, manifest, plan, day):
        block = next(block for block in self.blocks(plan) if day in block)
        return self.block(manifest=manifest, plan=plan, dates=block)[0]

    def block(self, *, manifest, plan, dates):
        clocks = tuple(role_clock(plan, day) for day in dates)
        identity = digest(
            {
                "schema": "advisory_role_block_v1",
                "manifest": manifest.manifest_sha256,
                "plan": plan["plan_hash"],
                "clocks": [c.to_dict() for c in clocks],
                "producer": self.service.worker._code_sha256,
            }
        )
        self.root.mkdir(parents=True, exist_ok=True)
        target = self.root / (identity + ".json")
        started = perf_counter()
        with inference_output_lease(target):
            reused = target.is_file()
            if reused:
                body = json.loads(target.read_bytes())
                if body.get("identity") != identity or digest(body["result"]) != body.get("result_sha256"):
                    raise DataUnavailableError("Advisory role prediction block changed after sealing")
                result = body["result"]
                self.service._verify_input_receipt(result, plan, clocks, phase="lstm")
            else:
                result = self.service.prepare(manifest=manifest, source_plan=plan, clocks=clocks)
                body = {"identity": identity, "result": result, "result_sha256": digest(result)}
                pending = target.with_suffix("." + uuid4().hex + ".pending")
                with pending.open("x", encoding="utf-8") as handle:
                    json.dump(body, handle, ensure_ascii=False, allow_nan=False)
                pending.replace(target)
        return result, {
            "identity": identity,
            "path": str(target),
            "days": [str(day) for day in dates],
            "reused": reused,
            "seconds": perf_counter() - started,
            "result_sha256": body["result_sha256"],
        }
