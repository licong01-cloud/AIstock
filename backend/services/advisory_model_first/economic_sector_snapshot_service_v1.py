"""M1 producer on existing scheduler; browser reads PostgreSQL snapshots only."""
from copy import deepcopy
from datetime import datetime, time, timezone
import os
from time import perf_counter
from zoneinfo import ZoneInfo

from .economic_sector_snapshot_repository_v1 import FAMILY, SectorSnapshotError, SectorSnapshotRepository
from .economic_sector_list_source_v1 import _day
from backend.services.strategy_package.runtime_variant import canonical_json_sha256 as sha


def error_record(exc):
    return dict(schema_version="sector_snapshot_error_v1", error_type=type(exc).__name__,
                reason_code=getattr(exc, "reason_code", "ADVISORY_SECTOR_SNAPSHOT_UNAVAILABLE"))


def empty(program_id, target, list_id, status, **extra):
    return dict(schema_version="economic_sector_daily_service_v1", model_family=FAMILY,
                program_id=program_id, requested_target_date=target, requested_list_version_id=list_id,
                status=status, decision_use="NAVIGATION_ONLY", deployable=False,
                economic_effectiveness="NOT_CONFIRMED", package_qualification_rechecked=False,
                database_written=False, outcomes_read=False, fit_count=0, candidates=[], unmodeled_items=[], **extra)


class AdvisorySectorSnapshotService:
    def __init__(self, *, repository=None, config_path=None, config_loader=None, producer=None, now=None):
        self.repo = repository or SectorSnapshotRepository()
        self.path = config_path if config_path is not None else os.getenv("AISTOCK_ADVISORY_SECTOR_PRICE_CONFIG", "").strip()
        self.loader, self.producer = config_loader, producer
        self.now = now or (lambda: datetime.now(timezone.utc))

    def read_day(self, *, program_id, target_date=None, list_version_id=None):
        """No filesystem, inference, enqueue, lazy writes, or current-quote lookups."""
        if not isinstance(program_id, str) or not program_id.strip():
            raise ValueError("M1 program id is required")
        target = _day(target_date).isoformat() if target_date is not None else None
        if not self.path:
            return empty(program_id, target, list_version_id, "NOT_CONFIGURED")
        binding = self.repo.binding()
        if not binding:
            return empty(program_id, target, list_version_id, "NOT_CAPTURED")
        if binding["status"] != "READY":
            return empty(program_id, target, list_version_id, "INPUT_UNAVAILABLE", error=binding["error_json"])
        if binding["program_id"] != program_id:
            return empty(program_id, target, list_version_id, "MODEL_INPUT_INCOMPATIBLE")
        row = self.repo.read(program_id=program_id, list_version_id=list_version_id,
                             target_date=target, config_identity=binding["config_identity"])
        if not row:
            return empty(program_id, target, list_version_id, "NOT_CAPTURED")
        metadata = dict(storage="POSTGRES", snapshot_id=row["snapshot_id"],
                        status=row["status"], config_identity=row["config_identity"],
                        source_revision_sha256=row["source_revision_sha256"],
                        captured_at=row["captured_at"].isoformat() if row["captured_at"] else None,
                        completed_at=row["completed_at"].isoformat() if row["completed_at"] else None,
                        source_evidence="RECONSTRUCTED_DAILY_INPUTS_NOT_NATIVE_CAPTURE")
        if row["status"] != "READY":
            state = ("MODEL_INPUT_INCOMPATIBLE" if (row["error_json"] or {}).get("reason_code")
                     == "ADVISORY_SECTOR_MODEL_INPUT_INCOMPATIBLE" else row["status"])
            return empty(program_id, target, list_version_id, state, snapshot=metadata, error=row["error_json"])
        result = deepcopy(row["payload_json"])
        if (sha(result) != row["payload_sha256"] or result["program_id"] != program_id
                or result["candidate_receipt"]["list_version_id"] != row["list_version_id"]
                or result["target_date"] != str(row["target_date"])
                or list_version_id is not None and row["list_version_id"] != list_version_id
                or target is not None and result["target_date"] != target):
            raise SectorSnapshotError("stored M1 snapshot hash or original-list identity differs", "ADVISORY_SECTOR_SNAPSHOT_STORED_IDENTITY_CHANGED")
        result.update(requested_target_date=target, requested_list_version_id=list_version_id, snapshot=metadata)
        result.pop("projection_sha256", None)
        result["projection_sha256"] = sha(result)
        return result

    def run_once(self):
        """At most one computation on one existing published list per scheduler cycle."""
        if not self.path:
            return {"status": "NOT_CONFIGURED"}
        config = job = None
        began = perf_counter()
        try:
            from .economic_sector_configuration_cache_v1 import cached_sector_configuration
            from .economic_sector_daily_service_v1 import AdvisorySectorDailyServiceV1
            config = (self.loader or cached_sector_configuration)(self.path)
            loaded_at = perf_counter()
            program_id, identity = config.bundle.scope["program_id"], config.source_identity
            self.repo.set_binding(program_id=program_id, config_identity=identity)
            for position, version in enumerate(self.repo.lists(program_id, identity)):
                if position:
                    self.repo.scanned(version["list_version_id"], identity)
                sources = self.repo.sources(version)
                job = self.repo.claim(program_id=program_id, list_version_id=version["list_version_id"],
                                      target_date=version["target_trade_date"], config_identity=identity, sources=sources)
                if job is None:
                    continue
                started = self.now()
                compute_at = perf_counter()
                producer = self.producer or AdvisorySectorDailyServiceV1(config_path=self.path,
                                                                         config_loader=lambda _: config)
                result = producer.read_day(program_id=program_id, target_date=_day(version["target_trade_date"]),
                                           list_version_id=version["list_version_id"])
                config.verify_unchanged()
                if sha(self.repo.sources(version)) != sha(sources):
                    raise SectorSnapshotError("M1 source versions changed during computation", "ADVISORY_SECTOR_SNAPSHOT_SOURCE_CHANGED")
                result = deepcopy(result)
                result["collection_timing"] = dict(schema_version="sector_snapshot_timing_v1",
                    configuration_seconds=round(loaded_at-began, 6),
                    version_and_claim_seconds=round(compute_at-loaded_at, 6),
                    computation_and_recheck_seconds=round(perf_counter()-compute_at, 6))
                result.pop("projection_sha256", None)
                result["projection_sha256"] = sha(result)
                self.repo.complete(job, result, captured_at=started)
                target_open = datetime.combine(_day(version["target_trade_date"]), time(9, 30), ZoneInfo("Asia/Shanghai"))
                return dict(status="READY", snapshot_id=job["snapshot_id"], program_id=program_id,
                            list_version_id=version["list_version_id"],
                            historical_reconstruction=started >= target_open,
                            source_evidence="RECONSTRUCTED_DAILY_INPUTS_NOT_NATIVE_CAPTURE",
                            total_seconds=round(perf_counter()-began, 6),
                            fit_count=0)
            return {"status": "UP_TO_DATE_OR_LEASED", "fit_count": 0}
        except Exception as exc:
            error = error_record(exc)
            if job is not None:
                self.repo.fail(job, error)
            else:
                self.repo.set_binding(program_id=config.bundle.scope["program_id"] if config else None,
                                      config_identity=config.source_identity if config else None, error=error)
            return {"status": "FAILED", **error}
