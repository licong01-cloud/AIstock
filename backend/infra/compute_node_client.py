"""
ComputeNodeClient — 封装与 RDAgent 计算节点 Results API 的 HTTP 通信。

每个节点运行相同的 Results API，本客户端统一处理:
- 任务生命周期 (创建/暂停/恢复/取消)
- 进度查询
- SSE 日志流代理
- 系统指标获取
- 通用 HTTP 代理转发
"""

from __future__ import annotations

import logging
import re
import time
from datetime import datetime, timezone
from typing import Any, AsyncIterator, Dict, Optional
from urllib.parse import quote

import httpx

from . import g12_recovery as recovery

logger = logging.getLogger("aistock.compute_node_client")

# 默认超时
_DEFAULT_TIMEOUT = 30.0
_LONG_TIMEOUT = 300.0


class ComputeNodeClient:
    """与单个计算节点通信的 HTTP 客户端。"""

    # Node APIs are direct control-plane traffic. proxy=None alone still loads
    # HTTP_PROXY/ALL_PROXY; every client must also set trust_env=False.

    def __init__(self, api_base_url: str, timeout: float = _DEFAULT_TIMEOUT) -> None:
        self.base_url = api_base_url.rstrip("/")
        self.timeout = timeout
        self.node_id = None

    # ── 系统指标 ──

    async def get_system_metrics(self) -> Dict[str, Any]:
        async with httpx.AsyncClient(timeout=self.timeout, proxy=None, trust_env=False) as c:
            resp = await c.get(f"{self.base_url}/system/metrics")
            resp.raise_for_status()
            return resp.json()

    async def probe_health(self, *, node_id=None) -> Dict[str, Any]:
        """Reachability never clears an incident. Only a missing optional endpoint is legacy."""
        protected = recovery.target(node_id, self.base_url)
        t0 = time.monotonic()
        try:
            async with httpx.AsyncClient(timeout=2.0 if protected else 10.0, proxy=None, trust_env=False) as c:
                resp = await c.get(f"{self.base_url}/health")
                resp.raise_for_status()
                data = resp.json()
                if not protected:
                    return {"online": True, "latency_ms": round((time.monotonic() - t0) * 1000, 1), **data}
                if resp.status_code != 200 or not isinstance(data, dict) or data.get("status") != "ok":
                    raise ValueError("INVALID_HEALTH")
                parts = [data]
                if protected:
                    extra = await c.get(f"{self.base_url}/recovery/status")
                    if extra.status_code != 404:
                        extra.raise_for_status()
                        status = extra.json()
                        if (extra.status_code != 200 or not isinstance(status, dict)
                                or status.get("status") != "ok"
                                or not any(k in status for k in recovery.FLAGS + recovery.IDENTITY)):
                            raise ValueError("INVALID_RECOVERY_STATUS")
                        parts.append(status)
                identity = {}
                read_only = False
                for part in parts:
                    if part.get("error"):
                        raise ValueError("INVALID_HEALTH")
                    for key in recovery.IDENTITY:
                        if key in part:
                            value = part[key]
                            if (not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", value)
                                    or identity.get(key, value) != value):
                                raise ValueError("INVALID_INSTANCE")
                            identity[key] = value
                    for key in recovery.FLAGS:
                        if type(part.get(key, False)) is not bool:
                            raise ValueError("INVALID_RECOVERY_FLAG")
                        read_only |= part.get(key, False)
                    if "observed_at" in part:
                        when = datetime.fromisoformat(part["observed_at"].replace("Z", "+00:00"))
                        if not -2 <= (datetime.now(timezone.utc) - when).total_seconds() <= 10:
                            raise ValueError("STALE_HEALTH")
                if protected and not read_only and any(key in part for part in parts for key in recovery.FLAGS):
                    if not identity:
                        raise ValueError("INVALID_INSTANCE")
                latency = time.monotonic() - t0
                if protected and latency > 4:
                    raise TimeoutError("HEALTH_TIMEOUT")
                reason = "READ_ONLY" if read_only else None
                if protected:
                    capabilities = {key for part in parts for key in recovery.FLAGS if key in part}
                    if len(parts) > 1:
                        capabilities.add("recovery/status")
                    reason = recovery.ledger.observe(identity, reason, capabilities=capabilities)
                return {**data, **identity, "online": True, "latency_ms": round(latency * 1000, 1),
                        "recovery_read_only": read_only, "admission_held": bool(reason),
                        "observation": "RECOVERY_HELD" if reason else "HEALTHY", "reason": reason}
        except Exception as e:
            reason = "HEALTH_TIMEOUT" if isinstance(e, (TimeoutError, httpx.TimeoutException)) else "UNREACHABLE"
            if isinstance(e, ValueError) and str(e) in {"INVALID_HEALTH", "INVALID_RECOVERY_STATUS",
                                                       "INVALID_INSTANCE", "INVALID_RECOVERY_FLAG", "STALE_HEALTH"}:
                reason = str(e)
            if protected:
                reason = recovery.ledger.observe(reason=reason)
            return {
                "online": False,
                **({"admission_held": True, "observation": "UNKNOWN", "reason": reason} if protected else {}),
                "latency_ms": round((time.monotonic() - t0) * 1000, 1),
                "error": str(e) or type(e).__name__,
                "error_type": type(e).__name__,
                "http_status": e.response.status_code if isinstance(e, httpx.HTTPStatusError) else None,
            }

    async def require_admission(self, node_id=None):
        if recovery.target(node_id, self.base_url):
            recovery.require(node_id, self.base_url)
            result = await self.probe_health(node_id=node_id)
            if not result.get("online") or result.get("admission_held") or result.get("status") != "ok":
                recovery.hold(result.get("reason") or "UNREACHABLE")
            recovery.require(node_id, self.base_url)

    # ── 任务生命周期 (Scheduler API) ──

    async def create_task(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        await self.require_admission()
        async with httpx.AsyncClient(timeout=_LONG_TIMEOUT, proxy=None, trust_env=False) as c:
            resp = await c.post(f"{self.base_url}/scheduler/tasks", json=payload)
            resp.raise_for_status()
            await self.require_admission()
            return resp.json()

    async def get_task_progress(self, remote_task_id: str) -> Dict[str, Any]:
        # Legacy scheduler GET may repair a terminal row. All consumers need the same admission.
        await self.require_admission(self.node_id)
        async with httpx.AsyncClient(timeout=self.timeout, proxy=None, trust_env=False) as c:
            resp = await c.get(f"{self.base_url}/scheduler/tasks/{remote_task_id}/progress")
            resp.raise_for_status()
            body = resp.json()
        if recovery.target(self.node_id, self.base_url):
            await self.require_admission(self.node_id)
            recovery.check_response(body, remote_id=remote_task_id, identity=recovery.ledger.view(limit=0)["identity"])
            if not body.get("task_id") or not body.get("status"):
                recovery.hold("INCOMPLETE_PROGRESS")
        return body

    async def get_scheduler_task(self, remote_task_id: str) -> Dict[str, Any]:
        task_id = quote(str(remote_task_id), safe="")
        async with httpx.AsyncClient(timeout=self.timeout, proxy=None, trust_env=False) as c:
            resp = await c.get(f"{self.base_url}/scheduler/tasks/{task_id}")
            resp.raise_for_status()
            return resp.json()

    async def get_scheduler_results(self, remote_task_id: str) -> Dict[str, Any]:
        task_id = quote(str(remote_task_id), safe="")
        async with httpx.AsyncClient(timeout=self.timeout, proxy=None, trust_env=False) as c:
            resp = await c.get(f"{self.base_url}/scheduler/tasks/{task_id}/results")
            resp.raise_for_status()
            return resp.json()

    async def get_rdagent_loops(self, log_dir: str) -> Dict[str, Any]:
        task_key = quote(str(log_dir), safe="")
        async with httpx.AsyncClient(timeout=_LONG_TIMEOUT, proxy=None, trust_env=False) as c:
            resp = await c.get(f"{self.base_url}/tasks/{task_key}/loops")
            resp.raise_for_status()
            return resp.json()

    async def pause_task(self, remote_task_id: str) -> Dict[str, Any]:
        await self.require_admission()
        async with httpx.AsyncClient(timeout=self.timeout, proxy=None, trust_env=False) as c:
            resp = await c.post(f"{self.base_url}/scheduler/tasks/{remote_task_id}/pause")
            resp.raise_for_status()
            return resp.json()

    async def resume_task(self, remote_task_id: str) -> Dict[str, Any]:
        await self.require_admission()
        async with httpx.AsyncClient(timeout=self.timeout, proxy=None, trust_env=False) as c:
            resp = await c.post(f"{self.base_url}/scheduler/tasks/{remote_task_id}/resume")
            resp.raise_for_status()
            return resp.json()

    async def cancel_task(self, remote_task_id: str) -> Dict[str, Any]:
        await self.require_admission()
        async with httpx.AsyncClient(timeout=self.timeout, proxy=None, trust_env=False) as c:
            resp = await c.post(f"{self.base_url}/scheduler/tasks/{remote_task_id}/cancel")
            resp.raise_for_status()
            return resp.json()

    async def get_task_logs(self, remote_task_id: str) -> Dict[str, Any]:
        async with httpx.AsyncClient(timeout=self.timeout, proxy=None, trust_env=False) as c:
            resp = await c.get(f"{self.base_url}/scheduler/tasks/{remote_task_id}/logs")
            resp.raise_for_status()
            return resp.json()

    # ── SSE 日志流 ──

    async def stream_logs(self, remote_task_id: str) -> AsyncIterator[str]:
        """代理节点的 SSE 日志流，yield 每行文本。"""
        async with httpx.AsyncClient(timeout=httpx.Timeout(None, connect=10.0), proxy=None, trust_env=False) as c:
            async with c.stream(
                "GET",
                f"{self.base_url}/scheduler/tasks/{remote_task_id}/logs/stream",
            ) as resp:
                resp.raise_for_status()
                async for line in resp.aiter_lines():
                    yield line

    # ── 通用代理 ──

    async def proxy_request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Any] = None,
        timeout: Optional[float] = None,
    ) -> httpx.Response:
        """通用 HTTP 代理：转发请求到节点 API。"""
        if method.upper() != "GET" or path.rstrip("/").endswith("/progress"):
            await self.require_admission()
        url = f"{self.base_url}/{path.lstrip('/')}"
        async with httpx.AsyncClient(timeout=timeout or _LONG_TIMEOUT, proxy=None, trust_env=False) as c:
            resp = await c.request(method, url, params=params, json=json_body)
            return resp

    # ── Scheduler 任务列表 / 发现 ──

    async def list_scheduler_tasks(self) -> Dict[str, Any]:
        """获取节点 scheduler 的全量任务列表。"""
        async with httpx.AsyncClient(timeout=self.timeout, proxy=None, trust_env=False) as c:
            resp = await c.get(f"{self.base_url}/scheduler/tasks")
            resp.raise_for_status()
            return resp.json()

    async def trigger_discover(self) -> Dict[str, Any]:
        """触发节点扫描 log 目录发现手工任务。"""
        await self.require_admission()
        async with httpx.AsyncClient(timeout=self.timeout, proxy=None, trust_env=False) as c:
            resp = await c.post(f"{self.base_url}/scheduler/tasks/discover")
            resp.raise_for_status()
            return resp.json()

    # ── QE Workspace 操作 ──

    async def delete_workspace(self, task_id: str) -> bool:
        """删除节点上的 QE workspace。"""
        await self.require_admission()
        try:
            async with httpx.AsyncClient(timeout=self.timeout, proxy=None, trust_env=False) as c:
                resp = await c.delete(f"{self.base_url}/api/v1/qe_workspace/tasks/{task_id}")
                if recovery.target(self.node_id, self.base_url) and resp.content:
                    recovery.check_response(resp.json(), identity=recovery.ledger.view(limit=0)["identity"])
                return resp.status_code < 400
        except recovery.Held:
            raise
        except Exception as e:
            logger.warning("删除 workspace 失败 (node=%s, task=%s): %s", self.base_url, task_id, e)
            return False
