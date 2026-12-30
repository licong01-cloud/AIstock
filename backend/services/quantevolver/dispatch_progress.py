"""Local ingestion-job projections shared by the two factor schedulers."""


def build_counters(status: str, progress: int) -> dict[str, int]:
    base = {
        "total": 1,
        "done": 0,
        "running": 0,
        "pending": 0,
        "failed": 0,
        "success": 0,
        "progress": max(0, min(100, int(progress))),
    }
    if status == "queued":
        base["pending"] = 1
    elif status == "running":
        base["running"] = 1
    elif status == "success":
        base.update({"done": 1, "success": 1, "progress": 100})
    elif status in {"failed", "canceled"}:
        base.update({"done": 1, "failed": 1})
    return base


def map_dispatch_status(status: str) -> str:
    if status in {"pending", "queued"}:
        return "queued"
    if status in {"running", "paused"}:
        return "running"
    if status in {"success", "failed", "canceled"}:
        return status
    return "running"
