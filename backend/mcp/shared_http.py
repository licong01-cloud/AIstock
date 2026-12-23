"""An explicitly hosted, exact-scope Streamable HTTP gateway."""

from __future__ import annotations

import hashlib
import inspect
import json
import logging
import os
import platform
import re
import secrets
import sys
import time
from dataclasses import asdict, dataclass
from functools import wraps
from importlib.metadata import version
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

import anyio
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from starlette.responses import JSONResponse

from .common import GatewayRequestContext, assert_loopback_url, gateway_request_context
from .gateway import DEFAULT_BASE_URL, create_gateway
from .profiles import resolve_modules
from .tool_manifest import ToolManifestEntry, manifest_for_modules, validate_manifest

LOGGER = logging.getLogger(__name__)
TOKEN_ENV = "AISTOCK_MCP_SHARED_TOKEN"
FALLBACK_CONTEXT_ENV = "AISTOCK_MCP_STDIO_AUDIT_CONTEXT"
POOL_HEADER = "x-aistock-mcp-pool"
CALLER_FIELDS = ("client", "role", "window", "session")
CALLER_HEADERS = {field: f"x-aistock-mcp-{field}" for field in CALLER_FIELDS}
IDENTITY_PATTERN = re.compile(r"[A-Za-z0-9_.-]{1,128}")
TOKEN_PATTERN = re.compile(r"[A-Za-z0-9_-]{32,256}")
SAFE_RISKS = frozenset({"read_only", "catalog"})
MONITOR_MODULES = frozenset({"simulation_runtime_monitoring", "qmt_broker_monitoring"})
FORBIDDEN_PORTS = {8001, 3000, 19080, 8765}
REPO_ROOT = Path(__file__).resolve().parents[2]


def _digest(value: Any) -> str:
    data = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(data.encode("utf-8")).hexdigest()


def _runtime_digest() -> str:
    # The gateway's actual code, interpreter, library versions and behavior-affecting
    # configuration define the runtime. No credentials or raw environment are reported.
    sources = sorted((REPO_ROOT / "backend/mcp").rglob("*.py"))
    sources.append(REPO_ROOT / "scripts/aistock_mcp_gateway.py")
    source_hashes = [
        (path.relative_to(REPO_ROOT).as_posix(), hashlib.sha256(path.read_bytes()).hexdigest())
        for path in sources
    ]
    return _digest({
        "root": os.path.normcase(str(REPO_ROOT)),
        "exe": os.path.normcase(str(Path(sys.executable).resolve())),
        "python": platform.python_version(),
        "platform": platform.platform(),
        "dependencies": {name: version(name) for name in ("mcp", "httpx", "anyio", "pydantic", "starlette")},
        "source": source_hashes,
        "configuration": {
            name: os.environ.get(name)
            for name in ("AISTOCK_HTTP_TIMEOUT", "AISTOCK_MCP_MAX_RESPONSE_BYTES", "DATASET_RELEASE_OPERATOR_TOKEN_FILE")
        },
    })


@dataclass(frozen=True)
class PoolIdentity:
    profile: str | None
    modules: tuple[str, ...]
    base_url: str
    runtime_sha256: str
    manifest_sha256: str
    tools: tuple[ToolManifestEntry, ...]
    read_only: bool

    @property
    def key(self) -> str:
        return _digest({
            "profile": self.profile,
            "modules": self.modules,
            "base_url": self.base_url,
            "runtime": self.runtime_sha256,
            "manifest": self.manifest_sha256,
            "read_only": self.read_only,
        })

    @property
    def hosted_eligible(self) -> bool:
        # The legacy Validation adapter runs filesystem/GitHub helpers directly,
        # outside the loopback backend contract. Keep those tools on the original
        # stdio path until their request isolation is separately qualified.
        return "validation" not in self.modules

    def payload(self) -> dict[str, Any]:
        return {
            "pool_key": self.key,
            "profile": self.profile,
            "modules": list(self.modules),
            "base_url": self.base_url,
            "runtime_sha256": self.runtime_sha256,
            "manifest_sha256": self.manifest_sha256,
            "read_only": self.read_only,
            "hosted_eligible": self.hosted_eligible,
            "tool_count": len(self.tools),
        }


def pool_identity(
    *, profile: str | None = "lite", modules: str | list[str] | tuple[str, ...] | None = None,
    base_url: str | None = None,
) -> PoolIdentity:
    raw_base = base_url or os.environ.get("AISTOCK_MCP_BASE_URL", DEFAULT_BASE_URL)
    parts = urlsplit(raw_base)
    if parts.username is not None or parts.password is not None or parts.query or parts.fragment:
        raise ValueError("Shared MCP backend URL must not contain credentials, query, or fragment")
    base = assert_loopback_url(raw_base)
    selected = tuple(resolve_modules(profile=profile, modules=modules))
    if len(selected) != len(set(selected)):
        raise ValueError("Duplicate gateway modules are not allowed for shared HTTP")
    entries = manifest_for_modules(selected)
    errors = validate_manifest()
    if errors or not entries:
        raise ValueError("Shared MCP manifest validation failed")
    if any(entry.module in MONITOR_MODULES and (
        entry.risk_level != "read_only" or entry.requires_confirmation
    ) for entry in entries):
        raise ValueError("Monitor module manifest contains a non-read-only tool")
    read_only = all(entry.risk_level in SAFE_RISKS and not entry.requires_confirmation for entry in entries)
    return PoolIdentity(
        profile=(profile or "research") if modules is None else None,
        modules=selected,
        base_url=base,
        runtime_sha256=_runtime_digest(),
        manifest_sha256=_digest([asdict(entry) for entry in entries]),
        tools=entries,
        read_only=read_only,
    )


def validate_token(token: str | None) -> str:
    if not isinstance(token, str) or not TOKEN_PATTERN.fullmatch(token):
        raise ValueError(f"{TOKEN_ENV} must be a 32-256 character URL-safe random token")
    return token


def validate_port(port: int) -> int:
    if not 1 <= port <= 65535 or port in FORBIDDEN_PORTS:
        raise ValueError("Shared MCP requires a dedicated non-production loopback port")
    return port


def caller_headers(caller: dict[str, str]) -> dict[str, str]:
    if set(caller) != set(CALLER_FIELDS) or any(
        not isinstance(caller[field], str) or not IDENTITY_PATTERN.fullmatch(caller[field])
        for field in CALLER_FIELDS
    ):
        raise ValueError("Shared MCP requires valid client, role, window and session identities")
    return {CALLER_HEADERS[field]: caller[field] for field in CALLER_FIELDS}


class _HostedFastMCP(FastMCP):
    def add_tool(self, fn, *args, **kwargs):
        # FastMCP invokes synchronous tool bodies on its event loop. Preserve their
        # schemas, but run the real synchronous API call in anyio's worker pool.
        if not inspect.iscoroutinefunction(fn):
            original = fn

            @wraps(original)
            async def offloaded(*call_args, **call_kwargs):
                return await anyio.to_thread.run_sync(lambda: original(*call_args, **call_kwargs))

            offloaded.__signature__ = inspect.signature(original, eval_str=True)
            fn = offloaded
        return super().add_tool(fn, *args, **kwargs)

    async def call_tool(self, name, arguments):
        context = gateway_request_context.get()
        if context is None:
            raise RuntimeError("Shared MCP request context is missing")
        status = "error"
        started = time.monotonic()
        registered = self._tool_manager.get_tool(name) is not None
        try:
            if not registered:
                raise ValueError("Tool is outside the shared pool")
            result = await super().call_tool(name, arguments)
            status = "completed"
            return result
        finally:
            LOGGER.info("shared_mcp_tool %s", json.dumps({
                **context.audit_fields(), "tool": name if registered else "unregistered_tool", "outcome": status,
                "elapsed_ms": round((time.monotonic() - started) * 1000, 2),
            }, sort_keys=True))


class _LoopbackGuard:
    def __init__(self, app, identity: PoolIdentity, token: str, port: int):
        self.app = app
        self.identity = identity
        self.token = token
        self.host = f"127.0.0.1:{port}"
        self.origin = f"http://{self.host}"
        self.active_requests = 0

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        headers: dict[str, list[str]] = {}
        for name, value in scope["headers"]:
            headers.setdefault(name.decode("ascii").lower(), []).append(value.decode("latin-1"))

        def one(name):
            values = headers.get(name, [])
            return values[0] if len(values) == 1 else None

        async def reject(status: int, code: str):
            await JSONResponse({"status": "error", "code": code}, status_code=status)(scope, receive, send)

        if not scope.get("client") or scope["client"][0] != "127.0.0.1" or one("host") != self.host:
            await reject(403, "LOOPBACK_OR_HOST_REQUIRED")
            return
        if ("origin" in headers and one("origin") != self.origin) or any(
            name == "forwarded" or name.startswith("x-forwarded-") for name in headers
        ):
            await reject(403, "ORIGIN_OR_FORWARDING_REJECTED")
            return
        auth = one("authorization") or ""
        if not auth.isascii() or not secrets.compare_digest(auth, "Bearer " + self.token):
            await reject(401, "SHARED_TOKEN_REQUIRED")
            return
        if one(POOL_HEADER) != self.identity.key:
            await reject(409, "POOL_IDENTITY_MISMATCH")
            return
        caller = {field: one(header) for field, header in CALLER_HEADERS.items()}
        try:
            caller_headers(caller)
            if any(self.token in value for value in caller.values()):
                raise ValueError("Caller identity contains bearer credential")
        except ValueError:
            await reject(403, "CALLER_IDENTITY_REQUIRED")
            return
        if "mcp-session-id" in headers or "last-event-id" in headers:
            await reject(400, "STATELESS_SESSION_ONLY")
            return
        if scope["path"] == "/health" and scope["method"] == "GET":
            await JSONResponse({
                "status": "pass", **self.identity.payload(), "active_requests": self.active_requests,
                "session_mode": "stateless",
            })(scope, receive, send)
            return
        if scope["path"] != "/mcp":
            await reject(404, "UNKNOWN_SHARED_ENDPOINT")
            return
        context = GatewayRequestContext(
            pool_key=self.identity.key, read_only=self.identity.read_only,
            caller=caller, request_id=uuid4().hex,
        )
        bound = gateway_request_context.set(context)
        self.active_requests += 1
        try:
            await self.app(scope, receive, send)
        finally:
            self.active_requests -= 1
            gateway_request_context.reset(bound)


def create_shared_app(identity: PoolIdentity, *, token: str, port: int):
    token = validate_token(token)
    port = validate_port(port)
    observed = pool_identity(profile=identity.profile, modules=identity.modules if identity.profile is None else None,
                             base_url=identity.base_url)
    if observed != identity:
        raise RuntimeError("Shared MCP pool identity drifted before host registration")
    if not identity.hosted_eligible:
        raise ValueError("Validation compatibility module uses direct filesystem/GitHub operations; use original stdio")
    host = f"127.0.0.1:{port}"
    mcp = _HostedFastMCP(
        "aistock-gateway", host="127.0.0.1", port=port,
        streamable_http_path="/mcp", stateless_http=True, json_response=True,
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=[host], allowed_origins=[f"http://{host}"],
        ),
    )
    # The same factory and registration code are used by both transports.
    create_gateway(
        profile=identity.profile, modules=identity.modules if identity.profile is None else None,
        base_url=identity.base_url, mcp_instance=mcp,
    )
    if MONITOR_MODULES.intersection(identity.modules):
        from .modules import qmt_broker_monitoring, simulation_runtime_monitoring

        for module, specs in (("simulation_runtime_monitoring", simulation_runtime_monitoring.SPECS),
                              ("qmt_broker_monitoring", qmt_broker_monitoring.SPECS)):
            if module in identity.modules and (
                any(spec.method != "GET" for spec in specs)
                or {spec.name for spec in specs} != {entry.tool_name for entry in identity.tools if entry.module == module}
            ):
                raise RuntimeError("Monitor tool implementation differs from its read-only manifest")
    registered = {tool.name for tool in mcp._tool_manager.list_tools()}
    if registered != {entry.tool_name for entry in identity.tools}:
        raise RuntimeError("Registered shared tools differ from the exact profile manifest")
    if identity.read_only and any(entry.risk_level not in SAFE_RISKS or entry.requires_confirmation for entry in identity.tools):
        raise RuntimeError("Read-only shared pool contains a non-read-only tool")
    return _LoopbackGuard(mcp.streamable_http_app(), identity, token, port)


def run_shared_gateway(identity: PoolIdentity, *, token: str, port: int) -> None:
    import uvicorn

    app = create_shared_app(identity, token=token, port=port)
    logging.basicConfig(level=logging.INFO)
    LOGGER.setLevel(logging.INFO)
    uvicorn.run(app, host="127.0.0.1", port=port, proxy_headers=False, access_log=False, log_level="warning")
