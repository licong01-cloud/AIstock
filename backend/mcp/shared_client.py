"""Opt-in client for the local JSON-response MCP host.

Native MCP clients may connect directly using the same endpoint and headers.
This helper adds an explicit, bounded recovery policy for the AIstock host.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
from uuid import uuid4

import httpx
from mcp import types
from mcp.client.session import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client
from mcp.shared.version import SUPPORTED_PROTOCOL_VERSIONS

from .shared_http import (
    FALLBACK_CONTEXT_ENV,
    POOL_HEADER,
    REPO_ROOT,
    SAFE_RISKS,
    PoolIdentity,
    caller_headers,
    validate_port,
    validate_token,
)

LOGGER = logging.getLogger(__name__)


class SharedGatewayError(RuntimeError):
    """An explicit protocol, security or delivery failure."""


class SharedDeliveryError(SharedGatewayError):
    def __init__(self, state: str, detail: str):
        self.state = state
        super().__init__(f"{state}: {detail}; automatic replay disabled")


class SharedGatewayClient:
    """Use one exact pool; only a pure read-only pool can retry or fall back."""

    def __init__(
        self, identity: PoolIdentity, *, port: int, token: str, caller: dict[str, str],
        timeout: float = 30.0, fallback_stdio: bool = False,
    ):
        if not identity.hosted_eligible:
            raise ValueError("This profile contains the validation compatibility module; use original stdio")
        self.identity = identity
        self.caller = dict(caller)
        self.tools = {entry.tool_name: entry for entry in identity.tools}
        if fallback_stdio and not identity.read_only:
            raise ValueError("stdio fallback is restricted to pure read-only pools")
        self.fallback_stdio = fallback_stdio
        self.last_transport: str | None = None
        self.last_recovery: str | None = None
        self._protocol_version: str | None = None
        self._initialize_lock = asyncio.Lock()
        self._client = httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{validate_port(port)}",
            headers={
                "Authorization": "Bearer " + validate_token(token),
                POOL_HEADER: identity.key,
                **caller_headers(caller),
                "Accept": "application/json, text/event-stream",
            },
            trust_env=False, follow_redirects=False, timeout=timeout,
            transport=httpx.AsyncHTTPTransport(retries=0, trust_env=False),
        )

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        await self._client.aclose()

    async def _check_health(self):
        response = await self._client.get("/health")
        if response.status_code != 200:
            raise SharedGatewayError(f"SHARED_HEALTH_HTTP_{response.status_code}")
        try:
            payload = response.json()
        except ValueError as exc:
            raise SharedGatewayError("SHARED_HEALTH_INVALID_JSON") from exc
        if (not isinstance(payload, dict) or payload.get("status") != "pass"
                or any(payload.get(key) != value for key, value in self.identity.payload().items())
                or payload.get("session_mode") != "stateless"):
            raise SharedGatewayError("SHARED_HEALTH_IDENTITY_MISMATCH")
        return payload

    async def health(self):
        try:
            return await self._check_health()
        except httpx.TransportError as exc:
            return {"status": "fail", "code": "SHARED_UNREACHABLE", "error_type": type(exc).__name__}
        except SharedGatewayError as exc:
            return {"status": "fail", "code": str(exc)}

    async def _rpc(self, method: str, params: dict | None = None, *, notification: bool = False):
        ident = uuid4().hex
        message = {"jsonrpc": "2.0", "method": method}
        if not notification:
            message["id"] = ident
        if params is not None:
            message["params"] = params
        headers = {"MCP-Protocol-Version": self._protocol_version} if self._protocol_version else {}
        response = await self._client.post("/mcp", json=message, headers=headers)
        if "mcp-session-id" in response.headers:
            raise SharedGatewayError("UNEXPECTED_STATEFUL_MCP_SESSION")
        if notification:
            if response.status_code != 202:
                raise SharedGatewayError(f"SHARED_NOTIFICATION_HTTP_{response.status_code}")
            return None
        if response.status_code != 200:
            raise SharedGatewayError(f"SHARED_RPC_HTTP_{response.status_code}")
        if not response.headers.get("content-type", "").lower().startswith("application/json"):
            raise SharedGatewayError("SHARED_HOST_JSON_RESPONSE_REQUIRED")
        try:
            payload = response.json()
        except ValueError as exc:
            raise SharedGatewayError("SHARED_RPC_INVALID_JSON") from exc
        if (not isinstance(payload, dict) or payload.get("jsonrpc") != "2.0" or payload.get("id") != ident
                or "result" not in payload or "error" in payload):
            raise SharedGatewayError("SHARED_RPC_ERROR_OR_RESPONSE_MISMATCH")
        return payload["result"]

    async def _initialize(self):
        async with self._initialize_lock:
            if self._protocol_version is not None:
                return
            await self._check_health()
            result = await self._rpc("initialize", {
                "protocolVersion": types.LATEST_PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": "aistock-shared-client", "version": "1"},
            })
            version = result.get("protocolVersion") if isinstance(result, dict) else None
            if version not in SUPPORTED_PROTOCOL_VERSIONS:
                raise SharedGatewayError("SHARED_MCP_PROTOCOL_UNSUPPORTED")
            self._protocol_version = version
            try:
                await self._rpc("notifications/initialized", notification=True)
            except (httpx.TransportError, SharedGatewayError):
                self._protocol_version = None
                raise

    async def list_tools(self) -> types.ListToolsResult:
        await self._initialize()
        result = types.ListToolsResult.model_validate(await self._rpc("tools/list"))
        if result.nextCursor or {tool.name for tool in result.tools} != set(self.tools):
            raise SharedGatewayError("SHARED_CLIENT_TOOLSET_MISMATCH")
        return result

    async def _call_stdio(self, name: str, arguments: dict) -> types.CallToolResult:
        # The original entry point runs in a new isolated process using the same
        # code, interpreter, profile/modules and backend. Only read-only pools
        # are eligible. Never transmit the shared host bearer token to the child.
        args = [str(REPO_ROOT / "scripts/aistock_mcp_gateway.py"), "--transport", "stdio",
                "--base-url", self.identity.base_url]
        if self.identity.profile is not None:
            args += ["--profile", self.identity.profile]
        else:
            args += ["--modules", ",".join(self.identity.modules)]
        env = {
            key: os.environ[key] for key in ("AISTOCK_HTTP_TIMEOUT", "AISTOCK_MCP_MAX_RESPONSE_BYTES", "DATASET_RELEASE_OPERATOR_TOKEN_FILE")
            if key in os.environ
        }
        env[FALLBACK_CONTEXT_ENV] = json.dumps({"caller": self.caller, "pool_key": self.identity.key})
        params = StdioServerParameters(command=sys.executable, args=args, cwd=REPO_ROOT, env=env)
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                listed = await session.list_tools()
                if listed.nextCursor or {tool.name for tool in listed.tools} != set(self.tools):
                    raise SharedGatewayError("STDIO_FALLBACK_TOOLSET_MISMATCH")
                return await session.call_tool(name, arguments)

    async def call_tool(self, name: str, arguments: dict | None = None) -> types.CallToolResult:
        entry = self.tools.get(name)
        if entry is None:
            raise SharedGatewayError("TOOL_NOT_IN_APPROVED_POOL")
        args = arguments or {}
        retry_safe = self.identity.read_only and entry.risk_level in SAFE_RISKS and not entry.requires_confirmation
        self.last_transport = None
        self.last_recovery = None
        for attempt in range(2 if retry_safe else 1):
            sent = False
            try:
                await self._initialize()
                sent = True
                result = await self._rpc("tools/call", {"name": name, "arguments": args})
                self.last_transport = "streamable-http"
                return types.CallToolResult.model_validate(result)
            except httpx.TransportError as exc:
                self._protocol_version = None
                if not retry_safe:
                    raise SharedDeliveryError("OUTCOME_UNKNOWN" if sent else "NOT_SENT", type(exc).__name__) from exc
                self.last_recovery = "reconnect"
                if attempt == 0:
                    LOGGER.warning("Shared read-only MCP transport unavailable; one reconnect allowed")
                    continue
                if not self.fallback_stdio:
                    raise SharedDeliveryError("READ_ONLY_TRANSPORT_UNAVAILABLE", type(exc).__name__) from exc
            except SharedGatewayError as exc:
                # Security failures, protocol errors, and tool errors must never
                # silently change transports. A request may already have run.
                if sent and not retry_safe:
                    raise SharedDeliveryError("OUTCOME_UNKNOWN", str(exc)) from exc
                raise
        LOGGER.warning("Shared read-only MCP transport unavailable; using configured identical stdio profile")
        self.last_recovery = "stdio-fallback"
        self.last_transport = "stdio"
        return await self._call_stdio(name, args)
