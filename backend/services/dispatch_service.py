"""
DispatchService — 多节点任务调度核心服务。

职责:
- 计算节点 CRUD + 健康状态管理
- RDAgent / QE 任务的创建、提交、暂停、恢复、取消
- 任务状态同步与进度跟踪
- 日志采集与持久化
- 任务删除（含日志 + workspace 清理）
"""

from __future__ import annotations

import asyncio
import copy
import json
import logging
import os
import shutil
import threading
import time
import uuid
from collections import OrderedDict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional

import aiofiles

from psycopg2.extras import RealDictCursor

from ..db.pg_pool import get_conn
from ..infra import g12_recovery as recovery
from ..infra.compute_node_client import ComputeNodeClient
from .quantevolver.qe_active_dataset_profile import (
    resolve_active_dataset_node_binding,
)
from .dataset_release.active_task_binding import (
    encode_qe_dataset_identity_roots,
    freeze_explicit_dataset_task_binding,
    freeze_optional_active_dataset_task_binding,
    frozen_dataset_environment,
    require_frozen_dataset_task_binding,
)

logger = logging.getLogger("aistock.dispatch_service")

# 日志存储根目录
_PROJECT_ROOT = Path(__file__).resolve().parents[2]
DISPATCH_LOGS_DIR = _PROJECT_ROOT / "dispatch_logs"

# task_type → rdagent 命令映射
_TASK_TYPE_COMMANDS = {
    "fin_factor": "fin_factor",
    "fin_model": "fin_model",
    "fin_quant": "fin_quant",
    "fin_factor_report": "fin_factor_report",
}

_CUSTOM_TASK_TYPES = {"correlation_compute", "official_evaluation", "official_factor_full_compute"}
_TASK_TYPE_DATASET_CONSUMER = {
    "fin_factor": "factor_research",
    "fin_factor_report": "factor_research",
    "fin_model": "selection",
    "fin_quant": "unified_backtest",
    "correlation_compute": "factor_research",
    "official_evaluation": "factor_research",
    "official_factor_full_compute": "factor_research",
}
_REMOTE_CONDA_ENV = "rdagent-gpu"
_SECRET_ENV_MARKERS = ("KEY", "TOKEN", "SECRET", "PASSWORD", "CREDENTIAL")


def _int_env(name: str, default: int) -> int:
    try:
        return max(1, int(os.getenv(name, str(default))))
    except (TypeError, ValueError):
        return default


def _stringify_env_value(value: Any) -> str:
    if isinstance(value, bool):
        return "1" if value else "0"
    return str(value)


def _normalize_env_overrides(value: Any) -> Dict[str, str]:
    if not isinstance(value, dict):
        return {}
    env: Dict[str, str] = {}
    for key, raw in value.items():
        key_s = str(key).strip()
        if not key_s or raw is None:
            continue
        env[key_s] = _stringify_env_value(raw)
    return env


def _derive_linux_home_from_node(node: Dict[str, Any]) -> str:
    """Infer the Linux home directory used by RD-Agent worker nodes."""
    for key in (
        "qlib_rdagent_root",
        "qlib_data_path",
        "qlib_minute_path",
        "workspace_base",
        "factor_data_dir",
    ):
        value = node.get(key)
        if not isinstance(value, str) or not value.startswith("/home/"):
            continue
        parts = value.split("/")
        if len(parts) >= 3 and parts[2]:
            return f"/home/{parts[2]}"
    explicit_home = str(node.get("linux_home") or node.get("ssh_home") or "").strip()
    if explicit_home:
        return explicit_home.rstrip("/")
    raise RuntimeError(
        "compute node must provide a Linux home path or one of qlib_rdagent_root/"
        "qlib_data_path/qlib_minute_path/workspace_base/factor_data_dir under /home/<user>"
    )


def _default_rdagent_conda_path(node: Dict[str, Any]) -> str:
    home = _derive_linux_home_from_node(node)
    return ":".join(
        [
            f"{home}/miniconda3/envs/{_REMOTE_CONDA_ENV}/bin",
            f"{home}/miniconda3/condabin",
            f"{home}/miniconda3/bin",
            "/usr/local/sbin",
            "/usr/local/bin",
            "/usr/sbin",
            "/usr/bin",
            "/sbin",
            "/bin",
        ]
    )


def _redact_env_for_log(env: Dict[str, Any]) -> Dict[str, Any]:
    redacted: Dict[str, Any] = {}
    for key, value in env.items():
        key_s = str(key)
        if any(marker in key_s.upper() for marker in _SECRET_ENV_MARKERS):
            redacted[key_s] = "***REDACTED***"
        else:
            redacted[key_s] = value
    return redacted


def _redact_scheduler_payload_for_log(payload: Dict[str, Any]) -> Dict[str, Any]:
    safe = dict(payload)
    env = safe.get("env_overrides")
    if isinstance(env, dict):
        safe["env_overrides"] = _redact_env_for_log(env)
    return safe


def _loop_has_metric(loop: Dict[str, Any]) -> bool:
    metric_keys = (
        "valid_score",
        "test_score",
        "mle_score",
        "ic",
        "rank_ic",
        "annualized_return",
        "max_drawdown",
        "information_ratio",
        "sharpe",
    )
    return any(loop.get(key) is not None for key in metric_keys)


def _loop_has_success_evidence(loop: Dict[str, Any]) -> bool:
    return bool(loop.get("feedback") is True or loop.get("is_sota") is True or _loop_has_metric(loop))


def _normalize_running_task_ids(metrics: Optional[Dict[str, Any]]) -> list[str]:
    if not metrics:
        return []
    running_tasks = metrics.get("running_tasks")
    if not running_tasks:
        return []
    if isinstance(running_tasks, (str, int)):
        running_tasks = [running_tasks]
    if not isinstance(running_tasks, list):
        return []

    normalized: list[str] = []
    for item in running_tasks:
        if item is None:
            continue
        task_id = str(item).strip()
        if not task_id or task_id.lower() in {"none", "null", "nan"}:
            continue
        normalized.append(task_id)
    return normalized


def build_rdagent_env_overrides(
    *,
    data: Dict[str, Any],
    node: Dict[str, Any],
    config: Dict[str, Any],
    frozen_dataset_binding: Mapping[str, Any] | None = None,
) -> Dict[str, str]:
    """Build the actual env passed to the remote RD-Agent scheduler.

    The dispatch UI stores app_tpl/costeer/multiproc in task config, but RD-Agent
    only consumes them through environment variables.
    """
    env = _normalize_env_overrides(data.get("custom_env"))
    active_binding: Mapping[str, Any] | None = None

    if frozen_dataset_binding is not None:
        active_env = frozen_dataset_environment(frozen_dataset_binding)
    else:
        active_binding = resolve_active_dataset_node_binding(node_id=str(node.get("node_id") or ""))
        active_env = None if active_binding is None else {
            "AISTOCK_DATASET_ROOT": active_binding["candidate_root"],
            "QE_DATASET_IDENTITY_ROOTS": encode_qe_dataset_identity_roots(
                node_id=node.get("node_id"),
                root=active_binding["candidate_root"],
            ),
            "QE_QLIB_DATA_PATH": active_binding["qlib_data_path"],
            "QLIB_DAY_DATA": active_binding["qlib_data_path"],
            "QLIB_DATA_PATH_WSL": active_binding["qlib_data_path"],
            "QLIB_MINUTE_DATA": active_binding["qlib_minute_path"],
            "QLIB_MINUTE_PATH_WSL": active_binding["qlib_minute_path"],
            "RDAGENT_FACTOR_DATA_WSL": active_binding["factor_data_dir"],
        }
        if active_binding is not None and active_binding.get("sector_context_dir"):
            active_env["AISTOCK_SECTOR_CONTEXT_DIR"] = active_binding["sector_context_dir"]
    _merge_dataset_environment(env, active_env)

    app_tpl = config.get("app_tpl")
    if app_tpl:
        env.setdefault("RD_AGENT_SETTINGS__APP_TPL", _stringify_env_value(app_tpl))

    multi_proc_n = config.get("multi_proc_n")
    if multi_proc_n is not None:
        env.setdefault("RD_AGENT_SETTINGS__MULTI_PROC_N", _stringify_env_value(multi_proc_n))

    costeer_max_loop = config.get("costeer_max_loop")
    if costeer_max_loop is not None:
        max_loop_s = _stringify_env_value(costeer_max_loop)
        env.setdefault("CoSTEER_MAX_LOOP", max_loop_s)
        env.setdefault("FACTOR_CoSTEER_MAX_LOOP", max_loop_s)
        env.setdefault("MODEL_CoSTEER_MAX_LOOP", max_loop_s)

    if active_env is None and node.get("qlib_data_path"):
        env.setdefault("QLIB_DAY_DATA", _stringify_env_value(node["qlib_data_path"]))
        env.setdefault("QLIB_DATA_PATH_WSL", _stringify_env_value(node["qlib_data_path"]))
    if active_env is None and node.get("qlib_minute_path"):
        env.setdefault("QLIB_MINUTE_DATA", _stringify_env_value(node["qlib_minute_path"]))
        env.setdefault("QLIB_MINUTE_PATH_WSL", _stringify_env_value(node["qlib_minute_path"]))
    if node.get("qlib_rdagent_root"):
        env.setdefault("QLIB_RDAGENT_ROOT_WSL", _stringify_env_value(node["qlib_rdagent_root"]))

    # Scheduler services are often launched without interactive shell startup files.
    # RD-Agent's QlibCondaEnv then cannot find `conda`/`python` unless PATH is explicit.
    home = _derive_linux_home_from_node(node)
    env.setdefault("PATH", _default_rdagent_conda_path(node))
    env.setdefault("CONDA_DEFAULT_ENV", _REMOTE_CONDA_ENV)
    env.setdefault("QLIB_WSL_CONDA_ENV", _REMOTE_CONDA_ENV)
    env.setdefault("QLIB_WSL_CONDA_SH", f"{home}/miniconda3/etc/profile.d/conda.sh")
    env.setdefault("QLIB_SCRIPTS_SUBDIR", "scripts")

    return env


def _merge_dataset_environment(
    env: Dict[str, str],
    active_env: Mapping[str, str] | None,
) -> None:
    if active_env is None:
        return
    conflicts = {
        key: {"requested": env[key], "active": value}
        for key, value in active_env.items()
        if key in env and env[key] != value
    }
    if conflicts:
        raise ValueError(
            "custom_env dataset paths differ from the active dataset profile: "
            + json.dumps(
                conflicts,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            )
        )
    env.update(active_env)


def _freeze_dispatch_dataset_binding(
    *,
    task_type: str,
    node_id: str,
    explicit_profile_path: str | None = None,
    frozen_binding: Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    consumer_id = _TASK_TYPE_DATASET_CONSUMER.get(task_type)
    if consumer_id is None:
        raise ValueError(f"task type has no registered dataset consumer: {task_type}")
    if explicit_profile_path and frozen_binding is not None:
        raise ValueError("explicit profile and frozen dataset binding are mutually exclusive")
    active = freeze_optional_active_dataset_task_binding(consumer_id=consumer_id, node_id=node_id)
    if frozen_binding is not None:
        selected = require_frozen_dataset_task_binding(frozen_binding, consumer_id=consumer_id, node_id=node_id)
    elif explicit_profile_path:
        if task_type not in {"official_factor_full_compute", "correlation_compute"}:
            raise ValueError(f"explicit dataset profile is not supported for task type {task_type}")
        selected = freeze_explicit_dataset_task_binding(
            profile_path=explicit_profile_path, consumer_id=consumer_id, node_id=node_id,
        )
    else:
        return active
    if active is not None and selected != active:
        raise ValueError("DATASET_BINDING_NOT_ACTIVE: new task must use the global active dataset")
    return active or selected


def _require_active_dispatch_payload(payload: Mapping[str, Any], env: Mapping[str, str]) -> None:
    # Worker payload paths must not shadow the frozen environment.
    expected = {"qlib_bin_path": env["QE_QLIB_DATA_PATH"], "factor_data_dir": env["RDAGENT_FACTOR_DATA_WSL"]}
    for key, path in expected.items():
        if payload.get(key) not in (None, "", path):
            raise ValueError(f"DATASET_PAYLOAD_PATH_NOT_ACTIVE: {key}")


class DispatchService:
    """调度中心核心服务。"""

    # 模块级日志采集器追踪（跨实例共享，因为 DispatchService 是无状态的）
    _active_collectors: Dict[str, asyncio.Task] = {}

    # 任务进度同步连续失败计数（task_id → 连续失败次数）
    _sync_fail_counts: Dict[str, int] = {}
    _SYNC_FAIL_THRESHOLD = _int_env("AISTOCK_DISPATCH_SYNC_FAIL_THRESHOLD", 3)
    # Custom jobs can be CPU/IO bound for minutes while still writing logs/results.
    _CUSTOM_SYNC_FAIL_THRESHOLD = _int_env("AISTOCK_CUSTOM_TASK_SYNC_FAIL_THRESHOLD", 10)

    # Process-local observation bus.  Background observation is the only
    # producer for remote progress; business monitors consume these snapshots
    # instead of independently polling PostgreSQL and the compute nodes.
    _observation_condition = threading.Condition(threading.RLock())
    _observation_generation = 0
    _task_observations: "OrderedDict[str, Dict[str, Any]]" = OrderedDict()
    _node_observations: "OrderedDict[str, Dict[str, Any]]" = OrderedDict()
    _OBSERVATION_CACHE_LIMIT = _int_env("AISTOCK_DISPATCH_OBSERVATION_CACHE_LIMIT", 2048)

    @classmethod
    def _publish_observation(
        cls,
        bucket: "OrderedDict[str, Dict[str, Any]]",
        key: str,
        value: Dict[str, Any],
        *,
        fingerprint_value: Optional[Dict[str, Any]] = None,
    ) -> int:
        fingerprint = json.dumps(
            fingerprint_value if fingerprint_value is not None else value,
            ensure_ascii=False,
            sort_keys=True,
            default=str,
            separators=(",", ":"),
        )
        with cls._observation_condition:
            previous = bucket.get(key)
            if previous and previous.get("fingerprint") == fingerprint:
                previous["value"] = copy.deepcopy(value)
                bucket.move_to_end(key)
                return int(previous["generation"])
            cls._observation_generation += 1
            generation = cls._observation_generation
            bucket[key] = {
                "generation": generation,
                "fingerprint": fingerprint,
                "value": copy.deepcopy(value),
            }
            bucket.move_to_end(key)
            while len(bucket) > cls._OBSERVATION_CACHE_LIMIT:
                bucket.popitem(last=False)
            cls._observation_condition.notify_all()
            return generation

    @classmethod
    def publish_task_observation(cls, task: Dict[str, Any]) -> int:
        task_id = str(task.get("task_id") or "").strip()
        if not task_id:
            raise ValueError("dispatch observation requires task_id")
        return cls._publish_observation(cls._task_observations, task_id, task)

    @classmethod
    def publish_node_observation(cls, node: Dict[str, Any]) -> int:
        node_id = str(node.get("node_id") or "").strip()
        if not node_id:
            raise ValueError("dispatch observation requires node_id")
        stable = {
            "node_id": node_id,
            "status": node.get("status"),
            "online": bool(node.get("online")),
            "busy": bool(node.get("busy")),
            "error": node.get("error"),
            "reason": node.get("reason"),
            "observation": node.get("observation"),
        }
        return cls._publish_observation(
            cls._node_observations,
            node_id,
            node,
            fingerprint_value=stable,
        )

    @classmethod
    def get_task_observation(cls, task_id: str) -> tuple[int, Optional[Dict[str, Any]]]:
        with cls._observation_condition:
            item = cls._task_observations.get(str(task_id))
            if item is None:
                return 0, None
            cls._task_observations.move_to_end(str(task_id))
            return int(item["generation"]), copy.deepcopy(item["value"])

    @classmethod
    def get_node_observation(cls, node_id: str) -> tuple[int, Optional[Dict[str, Any]]]:
        with cls._observation_condition:
            item = cls._node_observations.get(str(node_id))
            if item is None:
                return 0, None
            cls._node_observations.move_to_end(str(node_id))
            return int(item["generation"]), copy.deepcopy(item["value"])

    @classmethod
    def _overlay_node_observation(cls, node: Dict[str, Any]) -> Dict[str, Any]:
        generation, observation = cls.get_node_observation(str(node.get("node_id") or ""))
        if observation is None:
            return node
        result = dict(node)
        result["status"] = observation.get("status", result.get("status"))
        result["observed_at"] = observation.get("observed_at")
        result["observation_generation"] = generation
        result["observation_error"] = observation.get("error")
        for key in ("observation", "reason", "admission_held", *recovery.IDENTITY):
            if key in observation:
                result[key] = observation[key]
        return result

    @classmethod
    def wait_for_task_observation(
        cls,
        task_id: str,
        *,
        after_generation: int = 0,
        timeout: float = 65.0,
    ) -> tuple[int, Optional[Dict[str, Any]]]:
        deadline = time.monotonic() + max(0.0, float(timeout))
        task_key = str(task_id)
        with cls._observation_condition:
            while True:
                item = cls._task_observations.get(task_key)
                if item is not None and int(item["generation"]) > int(after_generation):
                    cls._task_observations.move_to_end(task_key)
                    return int(item["generation"]), copy.deepcopy(item["value"])
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    if item is None:
                        return int(after_generation), None
                    return int(item["generation"]), copy.deepcopy(item["value"])
                cls._observation_condition.wait(timeout=remaining)

    @classmethod
    def forget_task_observation(cls, task_id: str) -> None:
        with cls._observation_condition:
            cls._task_observations.pop(str(task_id), None)

    @classmethod
    def forget_node_observation(cls, node_id: str) -> None:
        with cls._observation_condition:
            cls._node_observations.pop(str(node_id), None)

    # ━━━━━━━━━━━━━━━━━━━━━━
    # 节点管理
    # ━━━━━━━━━━━━━━━━━━━━━━

    def list_nodes(self) -> List[Dict[str, Any]]:
        with get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM infra.compute_nodes ORDER BY created_at")
                rows = [dict(r) for r in cur.fetchall()]
        return [self._overlay_node_observation(row) for row in rows]

    def get_node(self, node_id: str) -> Optional[Dict[str, Any]]:
        with get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM infra.compute_nodes WHERE node_id = %s", (node_id,))
                row = cur.fetchone()
                return self._overlay_node_observation(dict(row)) if row else None

    def create_node(self, data: Dict[str, Any]) -> Dict[str, Any]:
        with get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    INSERT INTO infra.compute_nodes
                        (node_id, display_name, api_base_url, gpu_model, gpu_vram_mb,
                         capabilities, grafana_dashboard_url, prometheus_target,
                         workspace_base, factor_data_dir, qlib_data_path,
                         qlib_minute_path, qlib_rdagent_root, callback_url,
                         ssh_user)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING *
                """,
                    (
                        data["node_id"],
                        data["display_name"],
                        data["api_base_url"],
                        data.get("gpu_model"),
                        data.get("gpu_vram_mb"),
                        json.dumps(data.get("capabilities", [])),
                        data.get("grafana_dashboard_url"),
                        data.get("prometheus_target"),
                        data.get("workspace_base"),
                        data.get("factor_data_dir"),
                        data.get("qlib_data_path"),
                        data.get("qlib_minute_path"),
                        data.get("qlib_rdagent_root"),
                        data.get("callback_url"),
                        data.get("ssh_user"),
                    ),
                )
                return dict(cur.fetchone())

    def update_node(self, node_id: str, data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        allowed = {
            "display_name",
            "api_base_url",
            "gpu_model",
            "gpu_vram_mb",
            "capabilities",
            "grafana_dashboard_url",
            "prometheus_target",
            "workspace_base",
            "factor_data_dir",
            "qlib_data_path",
            "qlib_minute_path",
            "qlib_rdagent_root",
            "callback_url",
            "ssh_user",
        }
        sets = []
        vals = []
        for k, v in data.items():
            if k in allowed:
                if k == "capabilities":
                    v = json.dumps(v)
                sets.append(f"{k} = %s")
                vals.append(v)
        if not sets:
            return self.get_node(node_id)
        vals.append(node_id)
        with get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    f"UPDATE infra.compute_nodes SET {', '.join(sets)} WHERE node_id = %s RETURNING *",
                    vals,
                )
                row = cur.fetchone()
                return dict(row) if row else None

    def delete_node(self, node_id: str) -> bool:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM infra.compute_nodes WHERE node_id = %s", (node_id,))
                deleted = cur.rowcount > 0
        if deleted:
            self.forget_node_observation(node_id)
        return deleted

    def update_node_status(
        self,
        node_id: str,
        status: str,
        metrics: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """Persist an explicit node transition, never an unchanged heartbeat."""
        with get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    UPDATE infra.compute_nodes
                    SET status = %s, last_heartbeat = NOW(), metrics_snapshot = %s
                    WHERE node_id = %s
                      AND (
                        status IS DISTINCT FROM %s
                        OR metrics_snapshot IS DISTINCT FROM %s::jsonb
                      )
                    RETURNING *
                """,
                    (
                        status,
                        json.dumps(metrics) if metrics is not None else None,
                        node_id,
                        status,
                        json.dumps(metrics) if metrics is not None else None,
                    ),
                )
                row = cur.fetchone()
        if row:
            self.publish_node_observation(
                {
                    **dict(row),
                    "online": status != "offline",
                    "busy": status == "busy",
                }
            )
            return True
        return False

    def update_node_observed_status(self, node: Dict[str, Any], status: str) -> bool:
        """Change-only background write fenced by the observed persisted state."""
        node_id = str(node["node_id"])
        expected_status = str(node.get("status") or "unknown")
        with recovery.ledger.fence(node_id, node.get("api_base_url")), get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    UPDATE infra.compute_nodes
                    SET status = %s, last_heartbeat = NOW(), metrics_snapshot = NULL
                    WHERE node_id = %s
                      AND status IS NOT DISTINCT FROM %s
                      AND status IS DISTINCT FROM %s
                    RETURNING *
                """,
                    (status, node_id, expected_status, status),
                )
                row = cur.fetchone()
        if not row:
            return False
        self.publish_node_observation(
            {
                **dict(row),
                "online": status != "offline",
                "busy": status == "busy",
            }
        )
        return True

    async def probe_node(self, node_id: str) -> Dict[str, Any]:
        node = self.get_node(node_id)
        if not node:
            raise ValueError(f"节点不存在: {node_id}")
        if recovery.target(node_id, node["api_base_url"]):
            snapshot = await asyncio.to_thread(self.load_observer_snapshot)
            if self._check_unconfirmed(snapshot):
                raise recovery.Held("DISPATCH_UNCONFIRMED")
        client = ComputeNodeClient(node["api_base_url"])
        result = await client.probe_health(node_id=node_id)
        if recovery.target(node_id, node["api_base_url"]) and result["admission_held"]:
            return {**result, "status": "offline", "metrics": None}
        new_status = "online" if result["online"] else "offline"
        # 尝试获取系统指标
        metrics = None
        if result["online"]:
            try:
                metrics = await client.get_system_metrics()
                running_tasks = _normalize_running_task_ids(metrics)
                metrics["running_tasks"] = running_tasks
                if running_tasks:
                    new_status = "busy"
            except Exception as e:
                logger.warning("获取节点 %s 系统指标失败: %s", node_id, e)
        with recovery.ledger.fence(node_id, node["api_base_url"]):
            self.update_node_status(node_id, new_status, metrics)
        return {**result, "status": new_status, "metrics": metrics}

    def get_node_client(self, node_id: str) -> ComputeNodeClient:
        node = self.get_node(node_id)
        if not node:
            raise ValueError(f"节点不存在: {node_id}")
        if recovery.target(node_id, node["api_base_url"]) and (
                node.get("status") == "offline" or node.get("admission_held")):
            recovery.hold("NODE_OFFLINE")
        client = ComputeNodeClient(node["api_base_url"])
        client.node_id = node_id
        return client

    def load_observer_snapshot(self) -> Dict[str, List[Dict[str, Any]]]:
        """Read nodes and active tasks with one aggregate PostgreSQL statement."""
        with get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("""
                    SELECT
                      COALESCE((
                        SELECT jsonb_agg(
                          jsonb_build_object(
                            'node_id', node.node_id,
                            'api_base_url', node.api_base_url,
                            'status', node.status,
                            'current_task_id', node.current_task_id,
                            'created_at', node.created_at
                          ) ORDER BY node.created_at
                        )
                        FROM infra.compute_nodes AS node
                      ), '[]'::jsonb) AS nodes,
                      COALESCE((
                        SELECT jsonb_agg(
                          jsonb_build_object(
                            'task_id', task.task_id,
                            'task_name', task.task_name,
                            'task_type', task.task_type,
                            'node_id', task.node_id,
                            'status', task.status,
                            'current_loop', task.current_loop,
                            'total_loops', task.total_loops,
                            'progress_pct', task.progress_pct,
                            'remote_task_id', task.remote_task_id,
                            'best_ic', task.best_ic,
                            'best_sharpe', task.best_sharpe,
                            'best_ann_return', task.best_ann_return,
                            'best_max_dd', task.best_max_dd,
                            'log_tail', task.log_tail,
                            'started_at', task.started_at,
                            'finished_at', task.finished_at,
                            'updated_at', task.updated_at
                          ) ORDER BY task.created_at
                        )
                        FROM infra.dispatch_tasks AS task
                        WHERE task.status IN ('running', 'queued', 'paused')
                           OR (task.status = 'pending' AND NULLIF(BTRIM(task.remote_task_id), '') IS NULL
                               AND task.task_type <> 'qe_evolution')
                      ), '[]'::jsonb) AS tasks
                """)
                row = dict(cur.fetchone() or {})
        return {
            "nodes": [dict(item) for item in (row.get("nodes") or [])],
            "tasks": [dict(item) for item in (row.get("tasks") or [])],
        }

    @staticmethod
    def _check_unconfirmed(snapshot, *, admitting=False):
        urls = {n["node_id"]: n.get("api_base_url") for n in snapshot["nodes"]}
        for task in snapshot["tasks"]:
            node = task.get("node_id")
            if (recovery.target(node, urls.get(node)) and task.get("task_type") != "qe_evolution"
                    and task.get("status") in {"pending", "running", "queued", "paused"}
                    and not str(task.get("remote_task_id") or "").strip()):
                if not admitting and task["status"] == "pending":
                    try:
                        with recovery.ledger.dispatch_slot():
                            pass
                    except recovery.Held:
                        # The submitter still owns the pending row. Skip the entire local cycle.
                        return True
                recovery.ledger.observe(reason="MISSING_REMOTE_ID")
                return True
        return False

    async def observe_node_health(
        self,
        node: Dict[str, Any],
        *,
        busy: bool,
    ) -> bool:
        """Read only health and the optional local recovery contract."""
        protected = recovery.target(node["node_id"], node["api_base_url"])
        result = {}
        client = ComputeNodeClient(str(node["api_base_url"]))
        error: Optional[str] = None
        error_type: Optional[str] = None
        latency_ms = None
        http_status = None
        try:
            result = await client.probe_health(node_id=node["node_id"]) if protected else await client.probe_health()
            online = result.get("online") is True
            if protected and (not online or result.get("status") != "ok"
                              or any(result.get(key, False) is not False for key in recovery.FLAGS)):
                recovery.ledger.observe(reason=result.get("reason") or "INVALID_HEALTH")
            latency_ms = result.get("latency_ms")
            http_status = result.get("http_status")
            if not online:
                error = str(result.get("error") or "node health probe reported offline")
                error_type = str(result.get("error_type") or "NodeHealthReportedOffline")
        except Exception as exc:
            online = False
            error = str(exc) or type(exc).__name__
            error_type = type(exc).__name__
        if protected and not online:
            recovery.ledger.observe(reason="UNREACHABLE")
        if not online:
            logger.warning(
                "node health probe failed: node=%s error_type=%s http_status=%s latency_ms=%s error=%s",
                node["node_id"], error_type, http_status, latency_ms, error,
            )
        status = "busy" if online and busy else ("online" if online else "offline")
        observation = {
            "node_id": str(node["node_id"]),
            "status": status,
            "online": online,
            "busy": bool(online and busy),
            "error": error,
            "error_type": error_type,
            "http_status": http_status,
            "latency_ms": latency_ms,
            "observed_at": datetime.now(timezone.utc).isoformat(),
        }
        if protected:
            reason = recovery.ledger.view(limit=0)["reason"]
            observation.update({key: result[key] for key in recovery.IDENTITY if key in result})
            observation.update(reason=reason, admission_held=bool(reason),
                               observation=("RECOVERY_HELD" if online else "UNKNOWN") if reason else "HEALTHY")
            if reason:
                self.publish_node_observation({**observation, "status": "offline"})
                return False
        self.publish_node_observation(observation)
        if str(node.get("status") or "unknown") == status:
            return False
        return await asyncio.to_thread(self.update_node_observed_status, node, status)

    def _sync_fail_threshold_for_task(self, task: Dict[str, Any]) -> int:
        if task.get("task_type") in _CUSTOM_TASK_TYPES:
            return self._CUSTOM_SYNC_FAIL_THRESHOLD
        return self._SYNC_FAIL_THRESHOLD

    # ━━━━━━━━━━━━━━━━━━━━━━
    # 任务管理
    # ━━━━━━━━━━━━━━━━━━━━━━

    def list_tasks(
        self,
        status: Optional[str] = None,
        node_id: Optional[str] = None,
        task_type: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        conditions = []
        params: list = []
        if status:
            conditions.append("status = %s")
            params.append(status)
        if node_id:
            conditions.append("node_id = %s")
            params.append(node_id)
        if task_type:
            conditions.append("task_type = %s")
            params.append(task_type)
        where = (" WHERE " + " AND ".join(conditions)) if conditions else ""
        params.extend([limit, offset])
        with get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    f"SELECT * FROM infra.dispatch_tasks{where} ORDER BY created_at DESC LIMIT %s OFFSET %s",
                    params,
                )
                return [dict(r) for r in cur.fetchall()]

    def get_task(self, task_id: str) -> Optional[Dict[str, Any]]:
        with get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM infra.dispatch_tasks WHERE task_id = %s", (task_id,))
                row = cur.fetchone()
                return dict(row) if row else None

    def _insert_task(self, data: Dict[str, Any]) -> Dict[str, Any]:
        task_id = data.get("task_id") or str(uuid.uuid4())
        config = data.get("config", {})
        monthly = (data["task_type"] == "official_factor_full_compute"
                   and bool(config.get("payload", {}).get("monthly_binding")))
        transaction = {"autocommit": False, "manage_transaction": True} if monthly or data.get("_insert_metrics_job") else {}
        with recovery.ledger.fence(data["node_id"], data.get("_node_url")), get_conn(**transaction) as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                if monthly:
                    if conn.autocommit:
                        raise RuntimeError("official compute admission requires a transaction")
                    from .quantevolver.factor_compute_preflight import lock_compute_submission

                    lock_compute_submission(cur, data["node_id"], config["payload"], data.get("retry_source"),
                                            data.get("verified_ancestors"))
                if data.get("_insert_metrics_job") is not None:
                    data["_insert_metrics_job"](cur, task_id)
                cur.execute(
                    """
                    INSERT INTO infra.dispatch_tasks
                        (task_id, task_name, task_type, node_id, status,
                         config, env_overrides, total_loops, time_limit)
                    VALUES (%s, %s, %s, %s, 'pending', %s, %s, %s, %s)
                    RETURNING *
                """,
                    (
                        task_id,
                        data["task_name"],
                        data["task_type"],
                        data["node_id"],
                        json.dumps(config),
                        json.dumps(data.get("env_overrides", {})),
                        data.get("total_loops"),
                        data.get("time_limit"),
                    ),
                )
                row = dict(cur.fetchone())
        self.publish_task_observation(dict(row, _node_url=data.get("_node_url")))
        return row

    def _update_task_fields(self, task_id: str, *, _submitted=None, **fields: Any) -> None:
        if not fields:
            return
        sets = []
        vals = []
        for k, v in fields.items():
            sets.append(f"{k} = %s")
            if isinstance(v, (dict, list)):
                vals.append(json.dumps(v))
            else:
                vals.append(v)
        vals.append(task_id)
        predicate = ""
        pointer_conflict = False
        transaction = {}
        if _submitted:
            task, node = _submitted
        if _submitted and recovery.target(node["node_id"], node["api_base_url"]):
            predicate = " AND node_id = %s AND status = 'pending' AND remote_task_id IS NULL AND updated_at IS NOT DISTINCT FROM %s"
            vals.extend((node["node_id"], task.get("updated_at")))
            transaction = {"autocommit": False, "manage_transaction": True}
        with get_conn(**transaction) as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    f"UPDATE infra.dispatch_tasks SET {', '.join(sets)} WHERE task_id = %s{predicate} RETURNING *",
                    vals,
                )
                row = cur.fetchone()
                if _submitted and not predicate:
                    cur.execute(
                        "UPDATE infra.compute_nodes SET current_task_id = %s WHERE node_id = %s",
                        (task_id, node["node_id"]),
                    )
                elif _submitted:
                    if not row:
                        raise recovery.Held("STALE_SUBMISSION")
                    cur.execute(
                        """UPDATE infra.compute_nodes SET current_task_id = %s WHERE node_id = %s
                           AND current_task_id IS NOT DISTINCT FROM %s AND api_base_url = %s""",
                        (task_id, node["node_id"], node.get("current_task_id"), node["api_base_url"]),
                    )
                    pointer_conflict = cur.rowcount != 1
        if pointer_conflict:
            # The accepted remote ID has committed. Never discard it or start a second collector.
            task.update(dict(row))
            reason = recovery.ledger.observe(reason="SUBMISSION_POINTER_CONFLICT")
            conflict = recovery.Held(reason or "SUBMISSION_POINTER_CONFLICT")
            conflict.detail.update(task_id=task_id, remote_task_id=task["remote_task_id"], pointer_bound=False)
            raise conflict
        if row:
            if _submitted and predicate:
                task.update(dict(row))
            observation = dict(row)
            if _submitted and predicate:
                observation["_node_url"] = node["api_base_url"]
            self.publish_task_observation(observation)

    def _update_observed_task_fields(
        self,
        task: Dict[str, Any],
        **fields: Any,
    ) -> Optional[Dict[str, Any]]:
        """Persist changed remote observations without overwriting newer control state."""
        if not fields:
            return None
        assignments: list[str] = []
        assignment_values: list[Any] = []
        difference_terms: list[str] = []
        difference_values: list[Any] = []
        for key, raw_value in fields.items():
            value = json.dumps(raw_value) if isinstance(raw_value, (dict, list)) else raw_value
            assignments.append(f"{key} = %s")
            assignment_values.append(value)
            difference_terms.append(f"{key} IS DISTINCT FROM %s")
            difference_values.append(value)
        task_id = str(task["task_id"])
        expected_status = task.get("status")
        expected_remote_task_id = task.get("remote_task_id")
        protected = recovery.target(task.get("node_id"), task.get("_node_url"))
        version_clause = "AND node_id = %s AND updated_at IS NOT DISTINCT FROM %s" if protected else ""
        if protected:
            version_clause += """ AND EXISTS (SELECT 1 FROM infra.compute_nodes
                WHERE node_id = %s AND api_base_url = %s"""
            if task.get("_control"):
                version_clause += " AND current_task_id = %s"
            version_clause += " FOR UPDATE)"
        # The compact observation snapshot intentionally omits the payload.
        # Fence a structured exit against its worker key at the existing CAS write.
        exit_worker = task.get("_exit_worker_task_id")
        worker_clause = "AND config #>> '{payload,task_id}' = %s" if exit_worker is not None else ""
        params = [
            *assignment_values,
            task_id,
            expected_status,
            expected_remote_task_id,
            *([task["node_id"], task["updated_at"], task["node_id"], task["_node_url"]] if protected else []),
            *([task_id] if protected and task.get("_control") else []),
            *([str(exit_worker)] if exit_worker is not None else []),
            *difference_values,
        ]
        transaction = {"autocommit": False, "manage_transaction": True} if protected else {}
        with recovery.ledger.fence(task.get("node_id"), task.get("_node_url")), get_conn(**transaction) as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    f"""
                    UPDATE infra.dispatch_tasks
                    SET {", ".join(assignments)}, updated_at = NOW()
                    WHERE task_id = %s
                      AND status IS NOT DISTINCT FROM %s
                      AND remote_task_id IS NOT DISTINCT FROM %s
                      {version_clause}
                      {worker_clause}
                      AND ({" OR ".join(difference_terms)})
                    RETURNING *
                    """,
                    params,
                )
                row = cur.fetchone()
                if row and protected and "finished_at" in fields:
                    cur.execute(
                        """UPDATE infra.compute_nodes SET current_task_id = NULL
                           WHERE node_id = %s AND current_task_id = %s AND api_base_url = %s""",
                        (task["node_id"], task_id, task["_node_url"]),
                    )
                    if task.get("_control") and cur.rowcount != 1:
                        recovery.hold("CONTROL_POINTER_CONFLICT")
                if row and protected and task.get("_control"):
                    cur.execute("INSERT INTO infra.dispatch_task_events (task_id, event_type) VALUES (%s, %s)",
                                (task_id, task["_control"]))
        if not row:
            return None
        result = dict(row)
        self.publish_task_observation(dict(result, _node_url=task["_node_url"]) if protected else result)
        return result

    def _add_event(self, task_id: str, event_type: str, event_data: Any = None) -> None:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO infra.dispatch_task_events (task_id, event_type, event_data)
                    VALUES (%s, %s, %s)
                """,
                    (task_id, event_type, json.dumps(event_data) if event_data else None),
                )

    # ── 日志采集 ──

    _LOG_COLLECTOR_MAX_RETRIES = 30  # 最多重连次数
    _LOG_COLLECTOR_RETRY_INTERVAL = 10  # 重连间隔（秒）

    def _append_local_log_line(self, task_id: str, line: str) -> None:
        log_dir = DISPATCH_LOGS_DIR / task_id
        log_dir.mkdir(parents=True, exist_ok=True)
        log_file = log_dir / "output.log"
        with open(log_file, "a", encoding="utf-8") as f:
            f.write(line.rstrip("\n") + "\n")

    def _start_collector(self, task_id: str, client: "ComputeNodeClient", remote_task_id: str) -> None:
        """启动日志采集器（带去重）。"""
        existing = self._active_collectors.get(task_id)
        if existing is not None and not existing.done():
            return  # 已有活跃采集器
        t = asyncio.get_running_loop().create_task(self._log_collector(task_id, client, remote_task_id))
        self._active_collectors[task_id] = t
        t.add_done_callback(lambda _: self._active_collectors.pop(task_id, None))

    async def _log_collector(
        self,
        task_id: str,
        client: "ComputeNodeClient",
        remote_task_id: str,
    ) -> None:
        """后台持续采集节点 SSE 日志并写入本地文件。支持断连重试和 task_ended 检测。"""
        log_dir = DISPATCH_LOGS_DIR / task_id
        log_dir.mkdir(parents=True, exist_ok=True)
        log_file = log_dir / "output.log"
        retries = 0
        while retries < self._LOG_COLLECTOR_MAX_RETRIES:
            if recovery.blocked(None, client.base_url):
                return
            try:
                async with aiofiles.open(str(log_file), "a", encoding="utf-8") as f:
                    await f.write(
                        f"[dispatch] attaching remote log stream: "
                        f"{client.base_url}/scheduler/tasks/{remote_task_id}/logs/stream\n"
                    )
                    await f.flush()
                    async for line in client.stream_logs(remote_task_id):
                        if recovery.blocked(None, client.base_url):
                            return
                        stripped = line.strip()
                        if not stripped.startswith("data: "):
                            continue
                        try:
                            payload = json.loads(stripped[6:])
                        except json.JSONDecodeError:
                            logger.warning("SSE JSON 解析失败 (task=%s): %s", task_id, stripped[:200])
                            continue
                        if "line" in payload:
                            await f.write(payload["line"] + "\n")
                            await f.flush()
                            retries = 0  # 收到有效数据，重置重试计数
                        if payload.get("event") == "task_ended":
                            logger.info("日志采集完成 (task=%s): 节点报告任务已结束", task_id)
                            return
                # SSE 流正常关闭 — 检查任务是否已完成
                task = self.get_task(task_id)
                if task and task["status"] in ("success", "failed", "canceled"):
                    logger.info("日志采集完成 (task=%s): 任务状态=%s", task_id, task["status"])
                    return
                # 流意外关闭但任务还在跑，重连
                retries += 1
                logger.warning(
                    "SSE 流关闭，准备重连 (task=%s, retry=%d/%d)", task_id, retries, self._LOG_COLLECTOR_MAX_RETRIES
                )
                await asyncio.sleep(self._LOG_COLLECTOR_RETRY_INTERVAL)
            except asyncio.CancelledError:
                return
            except Exception as e:
                # 检查任务是否已完成（节点 offline 等场景）
                task = self.get_task(task_id)
                if task and task["status"] in ("success", "failed", "canceled"):
                    logger.info("日志采集完成 (task=%s): 任务状态=%s", task_id, task["status"])
                    return
                retries += 1
                logger.warning(
                    "日志采集异常 (task=%s, retry=%d/%d): %s", task_id, retries, self._LOG_COLLECTOR_MAX_RETRIES, e
                )
                await asyncio.sleep(self._LOG_COLLECTOR_RETRY_INTERVAL)
        logger.error("日志采集放弃重连 (task=%s): 已达最大重试次数 %d", task_id, self._LOG_COLLECTOR_MAX_RETRIES)

    # ── 创建并提交任务 ──

    async def create_and_submit_task(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """创建调度任务并提交到目标节点。"""
        node_id = data["node_id"]

        # 验证节点存在
        node = self.get_node(node_id)
        if not node:
            raise ValueError(f"节点不存在: {node_id}")

        if recovery.target(node_id, node["api_base_url"]):
            if node.get("status") == "offline" or node.get("admission_held"):
                recovery.hold("NODE_OFFLINE")
            recovery.require(node_id, node["api_base_url"])
            with recovery.ledger.dispatch_slot():
                snapshot = await asyncio.to_thread(self.load_observer_snapshot)
                if self._check_unconfirmed(snapshot, admitting=True):
                    raise recovery.Held("MISSING_REMOTE_ID")
                if not any(n["node_id"] == node_id and n.get("api_base_url") == node["api_base_url"]
                           for n in snapshot["nodes"]):
                    raise recovery.Held("NODE_BINDING_CHANGED")
                await ComputeNodeClient(node["api_base_url"]).require_admission(node_id)
                return await self._submit_to_node(data, node)
        return await self._submit_to_node(data, node)

    async def _submit_to_node(self, data, node):
        task_type = data["task_type"]
        # QE 演进走单独路径
        if task_type == "qe_evolution":
            return await self._create_qe_task(data, node)

        if task_type in _CUSTOM_TASK_TYPES:
            return await self._create_custom_task(data, node)

        # RDAgent 任务
        return await self._create_rdagent_task(data, node)

    def _accept_submission(self, task, node, resp):
        node_id = node["node_id"]
        protected = recovery.target(node_id, node["api_base_url"])
        task_data = resp.get("task", resp)
        if protected:
            recovery.check_response(resp, identity=recovery.ledger.view(limit=0)["identity"])
            recovery.check_response(task_data, identity=recovery.ledger.view(limit=0)["identity"])
        remote_id = task_data.get("id")
        if not protected:
            remote_id = remote_id or task_data.get("name")
        if type(remote_id) not in (str, int) or not str(remote_id).strip():
            raise ValueError("节点未返回有效的任务标识")
        with recovery.ledger.fence(node_id, node["api_base_url"]):
            self._update_task_fields(
                task["task_id"], _submitted=(task, node), status="running",
                remote_task_id=str(remote_id), started_at=datetime.now(timezone.utc).isoformat(),
            )
        return str(remote_id)

    async def _create_rdagent_task(
        self,
        data: Dict[str, Any],
        node: Dict[str, Any],
    ) -> Dict[str, Any]:
        task_type = data["task_type"]
        rdagent_cmd = _TASK_TYPE_COMMANDS.get(task_type)
        if not rdagent_cmd:
            raise ValueError(f"不支持的任务类型: {task_type}")

        config = {
            "evolving_n": data.get("evolving_n", 10),
            "action_selection": data.get("action_selection", "llm"),
            "all_duration": data.get("all_duration"),
            "costeer_max_loop": data.get("costeer_max_loop", 5),
            "multi_proc_n": data.get("multi_proc_n", 1),
            "app_tpl": data.get("app_tpl", "../app_tpl/all/v4/rdagent"),
        }
        frozen_dataset_binding = _freeze_dispatch_dataset_binding(
            task_type=task_type,
            node_id=str(node["node_id"]),
        )
        if frozen_dataset_binding is not None:
            config["dataset_binding"] = frozen_dataset_binding
        env_overrides = build_rdagent_env_overrides(
            data=data,
            node=node,
            config=config,
            frozen_dataset_binding=frozen_dataset_binding,
        )

        # 写入 DB
        task = self._insert_task(
            {
                "task_name": data["task_name"],
                "task_type": task_type,
                "node_id": node["node_id"],
                "_node_url": node["api_base_url"],
                "config": config,
                "env_overrides": env_overrides,
                "total_loops": config["evolving_n"],
                "time_limit": config.get("all_duration"),
            }
        )
        task_id = task["task_id"]
        self._add_event(task_id, "created", {"config": config})
        self._append_local_log_line(
            task_id,
            (
                f"[dispatch] created local task type={task_type} node={node['node_id']} "
                f"app_tpl={config.get('app_tpl')} loop_n={config.get('evolving_n')}"
            ),
        )

        # 构造节点请求
        scheduler_payload = {
            "name": data["task_name"],
            "command": rdagent_cmd,
            "loop_n": config["evolving_n"],
            "all_duration": config.get("all_duration") or "99:00:00",
            "evolving_mode": config.get("action_selection", "llm"),
            "app_tpl": config.get("app_tpl"),
            "costeer_max_loop": config.get("costeer_max_loop"),
            "multi_proc_n": config.get("multi_proc_n"),
            "env_overrides": env_overrides,
        }

        # 提交到节点
        try:
            client = ComputeNodeClient(node["api_base_url"])
            self._append_local_log_line(
                task_id,
                (
                    f"[dispatch] submitting to {client.base_url}/scheduler/tasks "
                    f"payload={json.dumps(_redact_scheduler_payload_for_log(scheduler_payload), ensure_ascii=False)}"
                ),
            )
            recovery.require(node["node_id"], node["api_base_url"])
            resp = await client.create_task(scheduler_payload)
            remote_task_id = self._accept_submission(task, node, resp)
            self._add_event(
                task_id,
                "submitted",
                {
                    "remote_task_id": remote_task_id,
                    "scheduler_payload": _redact_scheduler_payload_for_log(scheduler_payload),
                },
            )
            self._append_local_log_line(task_id, f"[dispatch] submitted remote_task_id={remote_task_id}")
            task["status"] = "running"
            task["remote_task_id"] = remote_task_id
            # 启动后台日志采集（带去重追踪）
            self._start_collector(task_id, client, remote_task_id)
        except asyncio.CancelledError:
            if recovery.target(node["node_id"], node["api_base_url"]):
                recovery.ledger.observe(reason="SUBMISSION_UNCONFIRMED")
            raise
        except recovery.Held:
            raise
        except Exception as e:
            if recovery.target(node["node_id"], node["api_base_url"]):
                logger.warning("G12 UNKNOWN submission task=%s error_type=%s", task_id, type(e).__name__)
                recovery.hold("SUBMISSION_UNCONFIRMED")
            logger.error("提交任务到节点失败: %s", e)
            self._append_local_log_line(task_id, f"[dispatch] submit failed: {e}")
            self._update_task_fields(task_id, status="failed", error_message=str(e))
            self._add_event(task_id, "submit_failed", {"error": str(e)})
            task["status"] = "failed"
            task["error_message"] = str(e)

        return task

    async def _create_custom_task(
        self,
        data: Dict[str, Any],
        node: Dict[str, Any],
    ) -> Dict[str, Any]:
        task_type = data["task_type"]
        payload = data.get("payload") or {}
        if not isinstance(payload, dict):
            raise ValueError("custom task payload 必须为对象")

        from .quantevolver.wsl_custom_compute import CONTRACT

        payload = dict(payload, compute_isolation=CONTRACT)
        payload.pop("zero_base", None)
        payload.pop("resume_attempt_id", None)

        if task_type == "correlation_compute":
            from .quantevolver.correlation_chunks import device_route
            payload = {**payload, **device_route(data, preserve_constraints=True)}
        if (task_type == "official_evaluation" and payload.get("monthly_binding")
                and "official_factor_full_compute" in (payload.get("task_type"), payload.get("handler_task_type"))):
            task_type = "official_factor_full_compute"
        original = None
        verified_ancestors = None
        retry_id = payload.get("resumed_from_task_id")
        if task_type == "official_factor_full_compute" and payload.get("monthly_binding"):
            # Persist the worker's attempt key before submission, even for jobless callers.
            payload["task_id"] = str(payload.get("task_id") or "").strip() or str(uuid.uuid4())
        if retry_id and payload.get("monthly_binding"):
            original = self.get_task(str(retry_id)) or {}
            stored = original.get("config") or {}
            if isinstance(stored, str):
                stored = json.loads(stored)
            prior = stored.get("payload", {})
            if (original.get("status") != "failed" or original.get("task_type") != task_type
                    or prior.get("monthly_binding") != payload["monthly_binding"]
                    or prior.get("definitions") != payload.get("definitions")
                    or not set(payload.get("factor_names") or ()) <= set(prior.get("factor_names") or ())
                    or stored.get("dataset_binding") != data.get("dataset_binding")):
                raise ValueError("resume requires the original failed dispatch binding")
            if task_type == "official_factor_full_compute":
                attempt_id = str(prior.get("task_id") or "").strip()
                if not attempt_id or attempt_id == payload["task_id"]:
                    raise ValueError("resume requires a distinct persisted worker attempt key")
                payload["resume_attempt_id"] = attempt_id
                if (str(original.get("node_id")) != str(node["node_id"]) or not original.get("remote_task_id")
                        or str(original.get("task_id")) != str(retry_id)):
                    raise ValueError("failed dispatch has no native worker identity")
                from .quantevolver.factor_zero_base import verify_retry

                try:
                    verified_ancestors = await verify_retry(
                        ComputeNodeClient(node["api_base_url"]), original, prior, payload, get_dispatch=self.get_task)
                except Exception as exc:
                    raise ValueError(f"unverified native failure for dispatch {retry_id}, "
                                     f"remote {original['remote_task_id']} ({type(exc).__name__})") from exc
            frozen_dataset_binding = require_frozen_dataset_task_binding(
                stored["dataset_binding"], consumer_id="factor_research", node_id=str(node["node_id"]))
        else:
            frozen_dataset_binding = _freeze_dispatch_dataset_binding(
                task_type=task_type,
                node_id=str(node["node_id"]),
                explicit_profile_path=str(data.get("dataset_profile_path") or "").strip() or None,
                frozen_binding=data.get("dataset_binding"),
            )
        if payload.get("monthly_binding") and payload["monthly_binding"]["dataset_binding"] != frozen_dataset_binding:
            raise ValueError("monthly input differs from dispatch envelope")
        config = {
            "task_type": task_type,
            "payload": payload,
        }
        if frozen_dataset_binding is not None:
            config["dataset_binding"] = frozen_dataset_binding
        env_overrides = _normalize_env_overrides(data.get("custom_env"))
        if frozen_dataset_binding is not None:
            dataset_env = frozen_dataset_environment(frozen_dataset_binding)
            _require_active_dispatch_payload(payload, dataset_env)
            _merge_dataset_environment(env_overrides, dataset_env)
        task = self._insert_task(
            {
                "task_name": data["task_name"],
                "task_type": task_type,
                "node_id": node["node_id"],
                "_node_url": node["api_base_url"],
                "config": config,
                "retry_source": original,
                "verified_ancestors": verified_ancestors,
                "_insert_metrics_job": data.get("_insert_metrics_job"),
                "env_overrides": env_overrides,
                "total_loops": 1,
                "time_limit": data.get("all_duration"),
            }
        )
        task_id = task["task_id"]
        self._add_event(task_id, "created", {"config": config})

        scheduler_task_type = task_type
        scheduler_payload_payload = payload
        if task_type == "official_factor_full_compute":
            # Older WSL scheduler workers only know the official_evaluation
            # custom handler. Keep AIstock's local task typed as the new
            # full-compute task, but route the remote worker through the
            # compatibility runner and preserve the authoritative handler in
            # the payload.
            scheduler_task_type = "official_evaluation"
            scheduler_payload_payload = dict(payload)
            scheduler_payload_payload.setdefault("task_type", task_type)
            scheduler_payload_payload.setdefault("handler_task_type", task_type)

        scheduler_payload = {
            "name": data["task_name"],
            "task_type": scheduler_task_type,
            "payload": scheduler_payload_payload,
            "loop_n": 1,
            "all_duration": data.get("all_duration") or "24:00:00",
            "env_overrides": env_overrides,
        }

        try:
            client = ComputeNodeClient(node["api_base_url"])
            recovery.require(node["node_id"], node["api_base_url"])
            resp = await client.create_task(scheduler_payload)
            remote_task_id = self._accept_submission(task, node, resp)
            self._add_event(task_id, "submitted", {"remote_task_id": remote_task_id})
            task["status"] = "running"
            task["remote_task_id"] = remote_task_id
            self._start_collector(task_id, client, remote_task_id)
        except asyncio.CancelledError:
            if recovery.target(node["node_id"], node["api_base_url"]):
                recovery.ledger.observe(reason="SUBMISSION_UNCONFIRMED")
            raise
        except recovery.Held:
            raise
        except Exception as e:
            if recovery.target(node["node_id"], node["api_base_url"]):
                logger.warning("G12 UNKNOWN submission task=%s error_type=%s", task_id, type(e).__name__)
                recovery.hold("SUBMISSION_UNCONFIRMED")
            logger.error("提交自定义任务到节点失败: %s", e)
            self._update_task_fields(task_id, status="failed", error_message=str(e))
            self._add_event(task_id, "submit_failed", {"error": str(e)})
            task["status"] = "failed"
            task["error_message"] = str(e)

        return task

    async def _create_qe_task(
        self,
        data: Dict[str, Any],
        node: Dict[str, Any],
    ) -> Dict[str, Any]:
        """创建 QE 演进任务，关联 qe_evolution_tasks。"""
        qe_config = data.get("qe_config", {})
        config = {
            "target_desc": qe_config.get("target_desc", ""),
            "max_loops": qe_config.get("max_loops", 10),
            "source_type": qe_config.get("source_type", "qe_experiment"),
            "source_task_id": qe_config.get("source_task_id"),
            "evolution_mode": qe_config.get("evolution_mode", "auto"),
            "selected_model_id": qe_config.get("selected_model_id"),
            "selected_factor_keys": qe_config.get("selected_factor_keys"),
            "label_horizon": qe_config.get("label_horizon"),
            "random_seed": qe_config.get("random_seed"),
        }

        task = self._insert_task(
            {
                "task_name": data["task_name"],
                "task_type": "qe_evolution",
                "node_id": node["node_id"],
                "_node_url": node["api_base_url"],
                "config": config,
                "env_overrides": data.get("custom_env", {}),
                "total_loops": config["max_loops"],
            }
        )
        task_id = task["task_id"]
        self._add_event(task_id, "created", {"config": config})

        # 调用 qe_evolution_service 创建演进任务
        from .quantevolver.qe_evolution_service import AutoEvolutionScheduler

        qe_svc = AutoEvolutionScheduler()
        source_task_id = config.get("source_task_id")
        if not source_task_id:
            self._update_task_fields(task_id, status="failed", error_message="QE 演进任务必须指定 source_task_id")
            self._add_event(task_id, "submit_failed", {"error": "missing source_task_id"})
            task["status"] = "failed"
            task["error_message"] = "QE 演进任务必须指定 source_task_id"
            return task

        source_type = config.get("source_type", "qe_experiment")
        allow_created = source_type == "rdagent_task_sota"
        start_from_loop_zero = source_type == "rdagent_task_sota"

        try:
            qe_task_id = await qe_svc.create_task(
                task_name=data["task_name"],
                target_desc=config.get("target_desc", ""),
                max_loops=config.get("max_loops", 10),
                base_experiment_id=source_task_id,
                allow_created=allow_created,
                start_from_loop_zero=start_from_loop_zero,
                node_id=node["node_id"],
                label_horizon=config.get("label_horizon"),
                random_seed=config.get("random_seed"),
            )
        except Exception as e:
            recovery.require(node["node_id"], node["api_base_url"])
            self._update_task_fields(task_id, status="failed", error_message=str(e))
            self._add_event(task_id, "submit_failed", {"error": str(e)})
            task["status"] = "failed"
            task["error_message"] = str(e)
            return task

        self._update_task_fields(task_id, status="queued", qe_task_id=qe_task_id)
        task["status"] = "queued"
        task["qe_task_id"] = qe_task_id
        self._add_event(task_id, "qe_task_created", {"qe_task_id": qe_task_id})
        return task

    # ── 任务控制 ──

    async def pause_task(self, task_id: str) -> Dict[str, Any]:
        return await self._control_task(task_id, "pause", ("running",), "paused", "paused")

    async def resume_task(self, task_id: str) -> Dict[str, Any]:
        return await self._control_task(task_id, "resume", ("paused",), "resumed", "running")

    async def cancel_task(self, task_id: str) -> Dict[str, Any]:
        return await self._control_task(task_id, "cancel", ("running", "paused", "queued"), "canceled", "canceled")

    async def _control_task(self, task_id, command, allowed, action, status):
        task = self.get_task(task_id)
        if not task or task["status"] not in allowed:
            raise ValueError(f"任务不存在或状态不允许 {command}: {task_id}")
        node_id = task["node_id"]
        client = self.get_node_client(node_id)
        url = client.base_url
        protected = recovery.target(node_id, url)
        remote = task.get("remote_task_id")
        if not remote and protected:
            recovery.hold("MISSING_REMOTE_ID")
        if not remote and command != "cancel":
            raise ValueError(f"任务无远程关联: {task_id}")
        if remote:
            await client.require_admission(node_id)
            try:
                reply = await getattr(client, command + "_task")(remote)
                await client.require_admission(node_id)
                if protected:
                    recovery.check_response(reply, remote_id=remote, identity=recovery.ledger.view(limit=0)["identity"])
                    if reply.get("ok") is not True or not reply.get("task_id") or reply.get("action") != action:
                        recovery.hold("CONTROL_CONFLICT")
            except Exception:
                if protected:
                    recovery.hold("CONTROL_UNCONFIRMED")
                raise
            if reply.get("error"):
                raise RuntimeError(f"节点 {command} 失败: {reply['error']}")
        fields = {"status": status}
        if command == "cancel":
            fields["finished_at"] = datetime.now(timezone.utc).isoformat()
        if protected:
            with recovery.ledger.fence(node_id, url):
                row = self._update_observed_task_fields(dict(task, _node_url=url, _control=action), **fields)
                if not row:
                    recovery.hold("STALE_CONTROL")
        else:
            self._update_task_fields(task_id, **fields)
            self._add_event(task_id, action)
            if command == "cancel":
                with get_conn() as conn:
                    with conn.cursor() as cur:
                        cur.execute("UPDATE infra.compute_nodes SET current_task_id = NULL WHERE current_task_id = %s",
                                    (task_id,))
        return {"task_id": task_id, "status": status}

    async def delete_task(self, task_id: str) -> Dict[str, Any]:
        task = self.get_task(task_id)
        if not task:
            raise ValueError(f"任务不存在: {task_id}")
        node_id = task.get("node_id")
        node = self.get_node(node_id) if node_id else None
        url = (node or {}).get("api_base_url")
        protected = recovery.target(node_id, url)
        if node_id and not url:
            raise recovery.Held("MISSING_NODE_BINDING")
        if protected:
            if node.get("status") == "offline" or node.get("admission_held"):
                recovery.hold("NODE_OFFLINE")
            await ComputeNodeClient(url).require_admission(node_id)
        if task["status"] in ("running", "paused", "queued"):
            try:
                await self.cancel_task(task_id)
            except Exception as exc:
                if protected or isinstance(exc, recovery.Held):
                    raise
                logger.warning("取消任务失败 (task=%s): %s", task_id, exc)
            if protected:
                current = self.get_task(task_id)
                if (not current or current["status"] != "canceled" or current["node_id"] != node_id
                        or current["remote_task_id"] != task["remote_task_id"]):
                    raise recovery.Held("STALE_DELETE")
                task = current
        remote_id = task.get("remote_task_id")
        if remote_id and node and node["status"] != "offline":
            try:
                recovery.require(node_id, url)
                client = ComputeNodeClient(url)
                client.node_id = node_id
                if not await client.delete_workspace(remote_id) and protected:
                    recovery.hold("DELETE_UNCONFIRMED")
            except Exception as exc:
                if protected or isinstance(exc, recovery.Held):
                    raise
                logger.warning("删除 workspace 失败 (node=%s): %s", node_id, exc)
        if protected:
            await ComputeNodeClient(url).require_admission(node_id)
        with recovery.ledger.fence(node_id, url):
            with get_conn() as conn:
                with conn.cursor() as cur:
                    if protected:
                        cur.execute("""DELETE FROM infra.dispatch_tasks WHERE task_id = %s AND node_id = %s
                                       AND remote_task_id IS NOT DISTINCT FROM %s AND status = %s
                                       AND updated_at = %s AND EXISTS (SELECT 1 FROM infra.compute_nodes
                                           WHERE node_id = %s AND api_base_url = %s)""",
                                    (task_id, node_id, remote_id, task["status"], task["updated_at"], node_id, url))
                        if cur.rowcount != 1:
                            raise recovery.Held("STALE_DELETE")
                    else:
                        cur.execute("DELETE FROM infra.dispatch_tasks WHERE task_id = %s", (task_id,))
            self.forget_task_observation(task_id)
            recovery.require(node_id, url)
            log_dir = DISPATCH_LOGS_DIR / task_id
            if log_dir.exists():
                shutil.rmtree(log_dir, ignore_errors=not protected)
        return {"task_id": task_id, "deleted": True}

    async def batch_delete_tasks(self, task_ids: List[str]) -> Dict[str, Any]:
        results = {}
        for tid in task_ids:
            try:
                await self.delete_task(tid)
                results[tid] = "deleted"
            except Exception as e:
                results[tid] = f"error: {e}"
        return results

    async def cleanup_old_tasks(self, days: int = 30) -> Dict[str, Any]:
        """清理 N 天前已完成的任务：本地日志 + DB 记录（events 级联删除）。"""
        with get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT task_id FROM infra.dispatch_tasks
                    WHERE status IN ('success', 'failed', 'canceled')
                      AND finished_at < NOW() - %s * INTERVAL '1 day'
                """,
                    (days,),
                )
                old_tasks = [r["task_id"] for r in cur.fetchall()]

        cleaned_logs = 0
        for tid in old_tasks:
            log_dir = DISPATCH_LOGS_DIR / tid
            if log_dir.exists():
                shutil.rmtree(log_dir, ignore_errors=True)
                cleaned_logs += 1

        # 删除 DB 记录（dispatch_task_events 通过 ON DELETE CASCADE 自动级联删除）
        deleted_db = 0
        if old_tasks:
            with get_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "DELETE FROM infra.dispatch_tasks WHERE task_id = ANY(%s)",
                        (old_tasks,),
                    )
                    deleted_db = cur.rowcount
            for task_id in old_tasks:
                self.forget_task_observation(task_id)

        return {"cleaned_logs": cleaned_logs, "deleted_db_records": deleted_db, "total_old_tasks": len(old_tasks)}

    # ── 任务结果 ──

    async def get_task_results(self, task_id: str) -> Dict[str, Any]:
        task = self.get_task(task_id)
        if not task:
            raise ValueError(f"任务不存在: {task_id}")

        node_results: List[Dict[str, Any]] = []
        node_url = None
        if task.get("remote_task_id") and task.get("node_id"):
            try:
                client = self.get_node_client(task["node_id"])
                node_url = client.base_url
                await client.require_admission(task["node_id"])
                body = await client.get_scheduler_results(task["remote_task_id"])
                await client.require_admission(task["node_id"])
                if recovery.target(task["node_id"], node_url):
                    node_results = recovery.check_results(body, task)
                else:
                    node_results = body.get("items", [])
            except recovery.Held:
                raise
            except Exception as e:
                if recovery.target(task["node_id"], node_url):
                    recovery.hold("RESULT_UNAVAILABLE")
                logger.warning("读取节点任务结果失败 (task=%s): %s", task_id, e)

        latest_result = node_results[-1] if node_results else None
        return {
            "task_id": task_id,
            "status": task["status"],
            "best_ic": task.get("best_ic"),
            "best_sharpe": task.get("best_sharpe"),
            "best_ann_return": task.get("best_ann_return"),
            "best_max_dd": task.get("best_max_dd"),
            "sota_factors": task.get("sota_factors", 0),
            "sota_models": task.get("sota_models", 0),
            "node_results": node_results,
            "node_id": task.get("node_id"),
            "remote_task_id": task.get("remote_task_id"),
            "updated_at": task.get("updated_at"),
            "_node_url": node_url,
            "latest_result": latest_result,
        }

    # ── 日志 ──

    def get_task_logs_full(self, task_id: str, offset: int = 0, limit: int = 1000) -> Dict[str, Any]:
        log_file = DISPATCH_LOGS_DIR / task_id / "output.log"
        if not log_file.exists():
            task = self.get_task(task_id)
            tail = (task or {}).get("log_tail") or ""
            lines = tail.splitlines() if tail else []
            return {
                "task_id": task_id,
                "lines": lines[offset : offset + limit],
                "total": len(lines),
                "offset": offset,
                "source": "db_log_tail" if lines else "missing",
            }
        with open(log_file, "r", encoding="utf-8", errors="replace") as f:
            all_lines = f.readlines()
        if not all_lines:
            task = self.get_task(task_id)
            tail = (task or {}).get("log_tail") or ""
            if tail:
                all_lines = [line + "\n" for line in tail.splitlines()]
        total = len(all_lines)
        return {
            "task_id": task_id,
            "lines": [line.rstrip("\n") for line in all_lines[offset : offset + limit]],
            "total": total,
            "offset": offset,
        }

    def get_log_file_path(self, task_id: str) -> Optional[Path]:
        log_file = DISPATCH_LOGS_DIR / task_id / "output.log"
        return log_file if log_file.exists() else None

    async def _validate_remote_rdagent_success(
        self,
        *,
        task: Dict[str, Any],
        client: ComputeNodeClient,
        progress: Dict[str, Any],
    ) -> tuple[bool, Optional[str], Dict[str, Any]]:
        """Verify that a remote RD-Agent success has at least one usable loop result."""
        if task.get("task_type") not in _TASK_TYPE_COMMANDS:
            return True, None, {}

        meta: Dict[str, Any] = {
            "remote_task_id": task.get("remote_task_id"),
            "node_status": progress.get("status"),
            "current_loop": progress.get("current_loop"),
            "total_loops": progress.get("total_loops"),
        }

        try:
            scheduler_resp = await client.get_scheduler_task(str(task["remote_task_id"]))
            scheduler_task = scheduler_resp.get("task") or scheduler_resp
            if recovery.target(task.get("node_id"), task.get("_node_url")):
                for part in (scheduler_resp, scheduler_task):
                    recovery.check_response(part, remote_id=task["remote_task_id"],
                                            identity=recovery.ledger.view(limit=0)["identity"])
            if isinstance(scheduler_task, dict):
                meta["rdagent_log_dir"] = scheduler_task.get("rdagent_log_dir")
                meta["scheduler_status"] = scheduler_task.get("status")
        except Exception as exc:
            if recovery.target(task.get("node_id"), task.get("_node_url")):
                recovery.hold("VALIDATION_UNAVAILABLE")
            meta["scheduler_task_error"] = str(exc)

        log_dir = meta.get("rdagent_log_dir") or progress.get("rdagent_log_dir")
        if not log_dir:
            if recovery.target(task.get("node_id"), task.get("_node_url")):
                recovery.hold("MISSING_LOG_EVIDENCE")
            return False, "remote_success_without_rdagent_log_dir", meta

        try:
            loops_resp = await client.get_rdagent_loops(str(log_dir))
            loops = loops_resp.get("loops") or []
            if recovery.target(task.get("node_id"), task.get("_node_url")):
                for part in (loops_resp, *loops):
                    recovery.check_response(part, identity=recovery.ledger.view(limit=0)["identity"])
        except Exception as exc:
            if recovery.target(task.get("node_id"), task.get("_node_url")):
                recovery.hold("VALIDATION_UNAVAILABLE")
            meta["loops_error"] = str(exc)
            return False, "remote_success_loop_validation_error", meta

        meta["loop_count"] = len(loops)
        meta["metric_loop_count"] = sum(1 for loop in loops if isinstance(loop, dict) and _loop_has_metric(loop))
        meta["successful_loop_count"] = sum(
            1 for loop in loops if isinstance(loop, dict) and _loop_has_success_evidence(loop)
        )

        if not loops:
            if recovery.target(task.get("node_id"), task.get("_node_url")):
                recovery.hold("EMPTY_LOOP_EVIDENCE")
            return False, "remote_success_without_loops", meta
        if meta["successful_loop_count"] <= 0:
            return False, "remote_success_without_valid_loop_result", meta
        return True, None, meta

    # ── 状态同步（供调度器调用） ──

    async def sync_running_tasks(
        self,
        snapshot: Optional[Dict[str, List[Dict[str, Any]]]] = None,
    ) -> int:
        """Observe active remote tasks once and persist only real changes."""
        observer_snapshot = snapshot or await asyncio.to_thread(self.load_observer_snapshot)
        tasks = list(observer_snapshot.get("tasks") or [])
        node_by_id = {
            str(node["node_id"]): node for node in (observer_snapshot.get("nodes") or []) if node.get("node_id")
        }
        synced = 0
        skip_local = self._check_unconfirmed(observer_snapshot)
        for task in tasks:
            node = node_by_id.get(str(task.get("node_id")))
            url = (node or {}).get("api_base_url")
            protected = recovery.target(task.get("node_id"), url)
            if not task.get("task_id") or task.get("status") not in {"running", "queued", "paused"}:
                continue
            if not str(task.get("remote_task_id") or "").strip() or not task.get("node_id"):
                continue
            if protected:
                if skip_local or recovery.blocked(task["node_id"], url):
                    continue
                if not node or not task.get("updated_at") or node.get("admission_held"):
                    recovery.ledger.observe(reason="INCOMPLETE_SNAPSHOT")
                    continue
                task = dict(task, _node_url=url)
            else:
                self.publish_task_observation(task)
            try:
                if node is None:
                    raise RuntimeError(f"dispatch node missing from observer snapshot: {task['node_id']}")
                client = ComputeNodeClient(str(node["api_base_url"]))
                if protected:
                    client.node_id = task["node_id"]
                started = time.monotonic()
                progress = await client.get_task_progress(task["remote_task_id"])
                if protected:
                    recovery.check_response(progress, remote_id=task["remote_task_id"],
                                            identity=recovery.ledger.view(limit=0)["identity"])
                    if not progress.get("task_id") or not progress.get("status") or time.monotonic() - started > 30:
                        recovery.hold("STALE_PROGRESS")
                # 节点返回 200 但 body 含 error（如 "Task not found"）→ 视为任务已丢失
                if progress.get("error"):
                    raise RuntimeError(f"节点返回错误: {progress['error']}")
                updates: Dict[str, Any] = {}
                terminal_event: Optional[tuple[str, Dict[str, Any]]] = None
                clear_node_task = False
                if "current_loop" in progress:
                    updates["current_loop"] = progress["current_loop"]
                if "total_loops" in progress:
                    updates["total_loops"] = progress["total_loops"]
                if "progress_pct" in progress:
                    updates["progress_pct"] = progress["progress_pct"]
                if "status" in progress:
                    node_status = progress["status"]
                    if node_status == "running" and task.get("task_type") in _CUSTOM_TASK_TYPES:
                        # Custom children have no RD-Agent loop completion contract.
                        # A crash between record_result and status persistence can
                        # leave a durable exit receipt behind a running row.
                        from .quantevolver.wsl_custom_compute import failed_exit

                        try:
                            results = await client.get_scheduler_results(task["remote_task_id"])
                            if protected:
                                recovery.check_results(results, task)
                        except Exception as error:
                            if protected:
                                recovery.hold("RESULT_UNAVAILABLE")
                            # Progress is authoritative for reachability. An optional
                            # result probe must never consume the sync failure budget.
                            logger.warning("custom result read failed for %s: %s", task["task_id"], type(error).__name__)
                            results = {}
                        config = task.get("config") or {}
                        if isinstance(config, str):
                            config = json.loads(config)
                        worker = task.get("worker_task_id") or (config.get("payload") or {}).get("task_id")
                        if protected and worker is not None:
                            recovery.check_results(results, dict(task, worker_task_id=worker))
                        if failed_exit(results, task["remote_task_id"], worker):
                            receipt_worker = results["items"][0].get("worker_task_id")
                            if receipt_worker is not None and task["task_type"] == "official_factor_full_compute":
                                task = dict(task, _exit_worker_task_id=receipt_worker)
                            node_status = "failed"
                            progress["error_message"] = "custom_worker_nonzero_exit"
                    if node_status in ("success", "fail", "failed", "canceled"):
                        if node_status == "success":
                            ok, reason, meta = await self._validate_remote_rdagent_success(
                                task=task,
                                client=client,
                                progress=progress,
                            )
                            if ok:
                                updates["status"] = "success"
                            else:
                                updates["status"] = "failed"
                                updates["error_message"] = reason or "remote_success_validation_failed"
                                terminal_event = (
                                    "remote_success_rejected",
                                    {
                                        "reason": reason,
                                        "validation": meta,
                                    },
                                )
                        elif node_status in ("fail", "failed"):
                            updates["status"] = "failed"
                            if task.get("task_type") in _CUSTOM_TASK_TYPES:
                                updates["error_message"] = progress.get("error_message") or "custom_worker_exit"
                        else:
                            updates["status"] = node_status
                        updates["finished_at"] = datetime.now(timezone.utc).isoformat()
                        clear_node_task = True
                    elif node_status == "running" and task.get("task_type") not in _CUSTOM_TASK_TYPES:
                        cur_loop = progress.get("current_loop", 0)
                        tot_loop = progress.get("total_loops", 0)
                        if tot_loop > 0 and cur_loop >= tot_loop:
                            ok, reason, meta = await self._validate_remote_rdagent_success(
                                task=task,
                                client=client,
                                progress={**progress, "status": "success"},
                            )
                            if ok:
                                updates["status"] = "success"
                            else:
                                updates["status"] = "failed"
                                updates["error_message"] = reason or "remote_completion_validation_failed"
                                terminal_event = (
                                    "remote_success_rejected",
                                    {
                                        "reason": reason,
                                        "validation": meta,
                                    },
                                )
                            updates["finished_at"] = datetime.now(timezone.utc).isoformat()
                            logger.info(
                                "Task %s reached loop target on node (%d/%d); validated final status=%s",
                                task["task_id"],
                                cur_loop,
                                tot_loop,
                                updates["status"],
                            )
                            clear_node_task = True
                if "best_ic" in progress:
                    updates["best_ic"] = progress["best_ic"]
                if "best_sharpe" in progress:
                    updates["best_sharpe"] = progress["best_sharpe"]
                if "best_ann_return" in progress:
                    updates["best_ann_return"] = progress["best_ann_return"]
                if "best_max_dd" in progress:
                    updates["best_max_dd"] = progress["best_max_dd"]
                if "log_tail" in progress:
                    updates["log_tail"] = progress["log_tail"]

                changed_updates = {key: value for key, value in updates.items() if task.get(key) != value}
                if changed_updates:
                    if protected:
                        await client.require_admission(task["node_id"])
                        if time.monotonic() - started > 30:
                            recovery.hold("STALE_PROGRESS")
                    updated_task = await asyncio.to_thread(
                        self._update_observed_task_fields,
                        task,
                        **changed_updates,
                    )
                    if updated_task is not None:
                        synced += 1
                        if terminal_event is not None:
                            self._add_event(task["task_id"], terminal_event[0], terminal_event[1])
                        if clear_node_task and not protected:
                            with get_conn() as conn:
                                with conn.cursor() as cur:
                                    cur.execute(
                                        "UPDATE infra.compute_nodes SET current_task_id = NULL WHERE current_task_id = %s",
                                        (task["task_id"],),
                                    )
                # 同步成功，重置失败计数
                self._sync_fail_counts.pop(task["task_id"], None)
            except Exception as e:
                tid = task["task_id"]
                if protected:
                    reason = recovery.ledger.observe(reason="SYNC_UNCONFIRMED")
                    logger.warning("G12 UNKNOWN task=%s reason=%s error_type=%s", tid, reason, type(e).__name__)
                    continue
                self._sync_fail_counts[tid] = self._sync_fail_counts.get(tid, 0) + 1
                count = self._sync_fail_counts[tid]
                threshold = self._sync_fail_threshold_for_task(task)
                logger.warning(
                    "同步任务进度失败 (task=%s, 连续第%d/%d次): %s",
                    tid,
                    count,
                    threshold,
                    e,
                )
                if count >= threshold:
                    logger.error(
                        "任务 %s 连续 %d 次同步失败，自动标记为 failed",
                        tid,
                        count,
                    )
                    updated_task = await asyncio.to_thread(
                        self._update_observed_task_fields,
                        task,
                        status="failed",
                        error_message=f"节点不可达，连续 {count} 次同步失败: {e}",
                        finished_at=datetime.now(timezone.utc).isoformat(),
                    )
                    if updated_task is not None:
                        self._add_event(
                            tid,
                            "auto_failed",
                            {
                                "reason": "sync_unreachable",
                                "consecutive_failures": count,
                                "threshold": threshold,
                                "last_error": str(e),
                            },
                        )
                        with get_conn() as conn:
                            with conn.cursor() as cur:
                                cur.execute(
                                    "UPDATE infra.compute_nodes SET current_task_id = NULL WHERE current_task_id = %s",
                                    (tid,),
                                )
                    self._sync_fail_counts.pop(tid, None)
        return synced

    async def observe_dispatch_state(self) -> Dict[str, int]:
        """Run one bounded observer cycle from one aggregate database snapshot."""
        snapshot = await asyncio.to_thread(self.load_observer_snapshot)
        tasks = list(snapshot.get("tasks") or [])
        skip_local = self._check_unconfirmed(snapshot)
        busy_node_ids = {
            str(task["node_id"])
            for task in tasks
            if task.get("node_id") and str(task.get("status")) in {"running", "queued"}
        }
        # A failed progress or results probe invalidates node writes for the same cycle.
        task_changes = await self.sync_running_tasks(snapshot)
        node_changes = 0
        for node in snapshot.get("nodes") or []:
            protected = recovery.target(node.get("node_id"), node.get("api_base_url"))
            if protected and (skip_local or recovery.blocked(node["node_id"], node.get("api_base_url"))):
                continue
            try:
                changed = await self.observe_node_health(node, busy=str(node.get("node_id")) in busy_node_ids)
                node_changes += int(changed)
            except Exception as exc:
                if protected:
                    recovery.ledger.observe(reason="OBSERVATION_FAILED")
                logger.warning("dispatch node observation failed (node=%s): %s", node.get("node_id"), exc)
        return {
            "nodes_observed": len(snapshot.get("nodes") or []),
            "tasks_observed": len(tasks),
            "node_changes": node_changes,
            "task_changes": task_changes,
        }

    async def resume_log_collectors(self) -> int:
        """为所有活跃任务恢复缺失的日志采集器。后端重启后调用。"""
        snapshot = await asyncio.to_thread(self.load_observer_snapshot)
        skip_local = self._check_unconfirmed(snapshot)
        urls = {n["node_id"]: n.get("api_base_url") for n in snapshot["nodes"]}
        tasks = [t for t in snapshot["tasks"] if t["status"] in ("running", "paused")
                 and not (skip_local and recovery.target(t["node_id"], urls.get(t["node_id"])))]
        resumed = 0
        for task in tasks:
            task_id = task["task_id"]
            remote_task_id = task.get("remote_task_id")
            node_id = task.get("node_id")
            if not remote_task_id or not node_id:
                continue
            # 跳过已有活跃采集器的
            existing = self._active_collectors.get(task_id)
            if existing is not None and not existing.done():
                continue
            try:
                client = self.get_node_client(node_id)
                await client.require_admission(node_id)
                self._start_collector(task_id, client, remote_task_id)
                resumed += 1
                logger.info("恢复日志采集 (task=%s, remote=%s)", task_id, remote_task_id)
            except Exception as e:
                logger.warning("恢复日志采集失败 (task=%s): %s", task_id, e)
        return resumed

    # ── 手工任务发现 ──

    async def discover_manual_tasks(self) -> int:
        """从所有在线节点发现手工启动的任务，插入 dispatch_tasks。"""
        nodes = self.list_nodes()
        discovered = 0

        # 全局去重：跨所有节点，避免同一任务被多个节点重复注册
        all_existing = self.list_tasks(limit=5000)
        global_remote_ids = {t["remote_task_id"] for t in all_existing if t.get("remote_task_id")}
        global_task_names = {t["task_name"] for t in all_existing if t.get("task_name")}

        for node in nodes:
            if node["status"] == "offline":
                continue
            try:
                client = ComputeNodeClient(node["api_base_url"])
                await client.require_admission(node["node_id"])
                # 先触发节点本地扫描，让手工任务注册到节点 scheduler
                try:
                    await client.trigger_discover()
                except Exception as _de:
                    logger.debug("触发节点 discover 失败 (node=%s): %s", node["node_id"], _de)
                data = await client.list_scheduler_tasks()
                items = data.get("items", [])

                # 收集节点上 scheduler 创建的任务的 rdagent_log_dir
                # （用于排除被 discover 误标为 manual 的 scheduler 任务）
                scheduler_log_dirs: set[str] = set()
                for item in items:
                    if item.get("source") != "manual":
                        log_dir = item.get("rdagent_log_dir")
                        if log_dir:
                            scheduler_log_dirs.add(log_dir)

                for item in items:
                    # 只关注手工任务，排除已取消的
                    if item.get("source") != "manual":
                        continue
                    if item.get("status") == "canceled":
                        continue
                    task_name = item.get("rdagent_log_dir") or item.get("name", "")
                    if not task_name:
                        continue
                    # remote_task_id 用节点的数字 id（用于 /progress 查询）
                    # task_name（rdagent_log_dir）用于去重和展示
                    node_task_id = str(item.get("id", ""))
                    if not node_task_id:
                        continue
                    # 全局去重：remote_task_id 或 task_name 在任意节点已存在则跳过
                    if node_task_id in global_remote_ids or task_name in global_remote_ids:
                        continue
                    if task_name in global_task_names:
                        continue
                    # 排除被 discover 误标为 manual 的 scheduler 创建任务
                    if task_name in scheduler_log_dirs:
                        continue
                    # 手工任务无法确定类型，默认 fin_factor
                    task_type = "fin_factor"
                    # 根据节点报告的状态设置初始状态
                    node_status = item.get("status", "running")
                    local_status = (
                        "running"
                        if node_status == "running"
                        else (
                            "success"
                            if node_status == "success"
                            else ("failed" if node_status in ("fail", "failed") else "running")
                        )
                    )
                    # 插入 dispatch_tasks
                    task = self._insert_task(
                        {
                            "task_name": task_name,
                            "task_type": task_type,
                            "node_id": node["node_id"],
                            "config": {"source": "manual", "loop_n": item.get("loop_n", 0)},
                            "total_loops": item.get("loop_n") or None,
                        }
                    )
                    # 更新状态和 remote_task_id（使用节点数字 id）
                    update_fields: Dict[str, Any] = {
                        "status": local_status,
                        "remote_task_id": node_task_id,
                        "started_at": item.get("created_at"),
                    }
                    if local_status in ("success", "failed"):
                        update_fields["finished_at"] = datetime.now(timezone.utc).isoformat()
                    self._update_task_fields(task["task_id"], **update_fields)
                    self._add_event(
                        task["task_id"],
                        "discovered",
                        {
                            "source": "manual",
                            "node_scheduler_id": item.get("id"),
                        },
                    )
                    discovered += 1
                    # 新注册的也加入全局去重集合
                    global_remote_ids.add(task_name)
                    global_task_names.add(task_name)
                    logger.info("发现手工任务: %s (node=%s)", task_name, node["node_id"])
            except Exception as e:
                logger.warning("发现手工任务失败 (node=%s): %s", node["node_id"], e)
        return discovered

    # ── 仪表盘 ──

    def get_dashboard(self) -> Dict[str, Any]:
        with get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                # 节点统计
                cur.execute("SELECT status, COUNT(*) as cnt FROM infra.compute_nodes GROUP BY status")
                node_stats = {r["status"]: r["cnt"] for r in cur.fetchall()}

                # 任务统计
                cur.execute("SELECT status, COUNT(*) as cnt FROM infra.dispatch_tasks GROUP BY status")
                task_stats = {r["status"]: r["cnt"] for r in cur.fetchall()}

                # 活跃任务
                cur.execute("""
                    SELECT task_id, task_name, task_type, node_id, status,
                           current_loop, total_loops, progress_pct, started_at
                    FROM infra.dispatch_tasks
                    WHERE status IN ('running', 'queued', 'paused')
                    ORDER BY started_at DESC
                """)
                active_tasks = [dict(r) for r in cur.fetchall()]

                # 最近完成
                cur.execute("""
                    SELECT task_id, task_name, task_type, node_id, status,
                           best_ic, best_ann_return, best_max_dd,
                           started_at, finished_at
                    FROM infra.dispatch_tasks
                    WHERE status IN ('success', 'failed', 'canceled')
                    ORDER BY finished_at DESC
                    LIMIT 10
                """)
                recent_tasks = [dict(r) for r in cur.fetchall()]

        return {
            "node_stats": node_stats,
            "task_stats": task_stats,
            "active_tasks": active_tasks,
            "recent_tasks": recent_tasks,
        }
