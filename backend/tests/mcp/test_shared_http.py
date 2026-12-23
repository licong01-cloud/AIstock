"""Real loopback Streamable HTTP, exact admission, and owned-process isolation."""

from __future__ import annotations

import asyncio
import json
import os
import secrets
import subprocess
import sys

import httpx
import pytest
import psutil

from backend.mcp.common import AIstockApiClient, GatewayRequestContext, gateway_request_context
from backend.mcp.modules import qmt_broker_monitoring, simulation_runtime_monitoring
from backend.mcp.shared_client import SharedDeliveryError, SharedGatewayClient, SharedGatewayError
from backend.mcp.shared_http import POOL_HEADER, TOKEN_ENV, create_shared_app, pool_identity
from backend.tests.mcp.shared_http_fixture import (
    GET_ACCOUNT, MONITOR, ROOT, BackendFixture, HostedFixture, caller, native_http, native_stdio,
    result_payload, wait_thread_event,
)


def test_pool_identity_is_exact_and_preserves_monitor_profile(monkeypatch):
    base = "http://127.0.0.1:8011/api/v1"
    monitor = pool_identity(profile=MONITOR, base_url=base)
    same = pool_identity(profile=MONITOR, base_url=base)
    stable = pool_identity(profile="simulation_stable", base_url=base)
    ops = pool_identity(profile="simulation_ops", base_url=base)
    assert monitor.key == same.key
    assert len({monitor.key, stable.key, ops.key}) == 3
    assert monitor.read_only and not stable.read_only
    assert len(monitor.tools) == 22 and len(stable.tools) == 108
    assert set(monitor.modules) == {"simulation_runtime_monitoring", "qmt_broker_monitoring"}
    assert {entry.tool_name for entry in monitor.tools} < {entry.tool_name for entry in stable.tools}
    assert all(spec.method == "GET" for spec in (*simulation_runtime_monitoring.SPECS, *qmt_broker_monitoring.SPECS))
    for profile in ("validation", "data", "factor", "simulation_ops"):
        other = pool_identity(profile=profile, base_url=base)
        assert not other.read_only and other.key != monitor.key
    validation = pool_identity(profile="validation", base_url=base)
    assert not validation.hosted_eligible
    with pytest.raises(ValueError, match="original stdio"):
        create_shared_app(validation, token=secrets.token_urlsafe(32), port=18111)
    assert pool_identity(profile=MONITOR, base_url=base.replace("8011", "8012")).key != monitor.key
    assert pool_identity(profile=None, modules=monitor.modules, base_url=base).key != monitor.key
    monkeypatch.setenv("AISTOCK_HTTP_TIMEOUT", "41")
    assert pool_identity(profile=MONITOR, base_url=base).key != monitor.key


def test_monitor_manifest_drift_rejected(monkeypatch):
    from dataclasses import replace
    from backend.mcp import tool_manifest

    original = tool_manifest.TOOL_MANIFEST
    drifted = tuple(replace(entry, risk_level="write_confirmed") if entry.tool_name == GET_ACCOUNT else entry
                    for entry in original)
    monkeypatch.setattr(tool_manifest, "TOOL_MANIFEST", drifted)
    with pytest.raises(ValueError, match="Monitor module manifest"):
        pool_identity(profile=MONITOR, base_url="http://127.0.0.1:8011/api/v1")


def test_read_only_bottom_layer_rejects_write_before_transport():
    def unexpected(request):
        pytest.fail("Read-only pool must block before backend transport")
    client = AIstockApiClient("http://127.0.0.1:8011", transport=httpx.MockTransport(unexpected))
    bound = gateway_request_context.set(GatewayRequestContext("pool", True, caller("mock"), "request"))
    try:
        with pytest.raises(RuntimeError, match="READ_ONLY_MCP_POOL"):
            client.post("/forbidden", {"write": True})
        with pytest.raises(RuntimeError, match="BACKEND_PATH_REJECTED"):
            client.get("/accounts/../other")
    finally:
        gateway_request_context.reset(bound)


def test_real_host_sources_token_pool_and_native_mcp(tmp_path):
    with BackendFixture() as backend, HostedFixture(backend, tmp_path) as host:
        with httpx.Client(trust_env=False) as client:
            assert client.get(host.url + "/health", headers=host.headers()).status_code == 200
            listeners = [item.laddr for item in psutil.Process(host.proc.pid).net_connections(kind="tcp")
                         if item.status == psutil.CONN_LISTEN]
            assert listeners == [("127.0.0.1", host.port)]
            for patch, code in (
                ({"Host": "untrusted.test"}, 403),
                ({"Origin": "http://untrusted.test"}, 403),
                ({"Origin": "null"}, 403),
                ({"X-Forwarded-For": "127.0.0.1"}, 403),
                ({"Authorization": "Bearer incorrect"}, 401),
                ({POOL_HEADER: pool_identity(profile="simulation_stable", base_url=backend.base_url).key}, 409),
                ({POOL_HEADER: pool_identity(profile=MONITOR, base_url=backend.base_url+"/other").key}, 409),
                ({"x-aistock-mcp-session": ""}, 403),
                ({"x-aistock-mcp-session": host.token}, 403),
                ({"Mcp-Session-Id": "other-session"}, 400),
                ({"Last-Event-ID": "other-stream"}, 400),
            ):
                response = client.get(host.url + "/health", headers={**host.headers(), **patch})
                assert response.status_code == code, response.text
            assert client.post(host.url + "/mcp", json={}, headers={"Host": f"127.0.0.1:{host.port}"}).status_code == 401

        async def exercise():
            async with native_http(host, "native") as client:
                listed = await client.list_tools()
                assert {tool.name for tool in listed.tools} == {entry.tool_name for entry in host.identity.tools}
                result = await client.call_tool(GET_ACCOUNT, {"payload": {"account_id": "A"}})
                assert result_payload(result)["caller"] == caller("native")
                denied = await client.call_tool("factor_library_register_confirmed", {"payload": {}, "confirm": "REGISTER_FACTOR"})
                assert denied.isError
        asyncio.run(exercise())
        assert all(row["method"] == "GET" for row in backend.rows)
        assert backend.rows[-1]["pool"] == host.identity.key
    log = host.log.read_text(encoding="utf-8", errors="replace")
    assert "shared_mcp_tool" in log and "window-native" in log
    assert host.token not in log


def test_shared_pool_key_and_health_cli(tmp_path):
    with BackendFixture() as backend, HostedFixture(backend, tmp_path) as host:
        base = [sys.executable, str(ROOT / "scripts/aistock_mcp_gateway.py"), "--profile", MONITOR,
                "--base-url", backend.base_url]
        env = {**os.environ, TOKEN_ENV: host.token, "PYTHONIOENCODING": "utf-8"}
        def invoke(*args):
            return subprocess.run([*base, *args], cwd=ROOT, env=env, stdin=subprocess.DEVNULL,
                                  capture_output=True, encoding="utf-8", timeout=15,
                                  creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        result = invoke("--pool-key")
        assert result.returncode == 0 and json.loads(result.stdout) == host.identity.payload()
        flags = ("--shared-health", "--port", str(host.port), "--client", "fixture", "--role", "PIPELINE",
                 "--window", "health-window", "--session", "health-session")
        health = invoke(*flags)
        assert health.returncode == 0 and json.loads(health.stdout)["status"] == "pass"
        assert host.token not in health.stdout + health.stderr
        host.stop(kill=True)
        offline = invoke(*flags)
        assert offline.returncode == 2 and json.loads(offline.stdout)["code"] == "SHARED_UNREACHABLE"


def test_parallel_slow_call_isolated_context_and_backend_identity(tmp_path):
    with BackendFixture() as backend, HostedFixture(backend, tmp_path) as host:
        async def exercise():
            async with (
                SharedGatewayClient(host.identity, port=host.port, token=host.token, caller=caller("slow")) as slow_client,
                SharedGatewayClient(host.identity, port=host.port, token=host.token, caller=caller("fast")) as fast_client,
            ):
                pending = asyncio.create_task(slow_client.call_tool(GET_ACCOUNT, {"payload": {"account_id": "slow"}}))
                try:
                    await wait_thread_event(backend.slow_entered)
                    fast = await asyncio.wait_for(fast_client.call_tool(GET_ACCOUNT, {"payload": {"account_id": "fast"}}), 3)
                    data = result_payload(fast)
                    assert not pending.done()
                    assert data["path"].endswith("/fast") and data["caller"] == caller("fast")
                finally:
                    backend.slow_release.set()
                slow = result_payload(await pending)
                assert slow["path"].endswith("/slow") and slow["caller"] == caller("slow")
                assert slow["request_id"] != data["request_id"]
                calls = [fast_client.call_tool(GET_ACCOUNT, {"payload": {"account_id": f"id{i}"}}) for i in range(8)]
                results = await asyncio.gather(*calls)
                for i, item in enumerate(results):
                    assert result_payload(item)["path"].endswith(f"/id{i}")
                assert (await fast_client.health())["active_requests"] == 0
        asyncio.run(exercise())


def test_client_killed_during_request_does_not_kill_shared_host(tmp_path):
    with BackendFixture() as backend, HostedFixture(backend, tmp_path) as host:
        code = """
import asyncio, os, sys
from backend.mcp.shared_http import pool_identity, TOKEN_ENV
from backend.mcp.shared_client import SharedGatewayClient
from backend.tests.mcp.shared_http_fixture import caller, GET_ACCOUNT, MONITOR
async def main():
    identity = pool_identity(profile=MONITOR, base_url=sys.argv[1])
    async with SharedGatewayClient(identity, port=int(sys.argv[2]), token=os.environ[TOKEN_ENV], caller=caller('gone')) as client:
        await client.call_tool(GET_ACCOUNT, {'payload': {'account_id': 'slow'}})
asyncio.run(main())
"""
        proc = subprocess.Popen(
            [sys.executable, "-c", code, backend.base_url, str(host.port)], cwd=ROOT,
            env={**os.environ, TOKEN_ENV: host.token}, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        try:
            assert backend.slow_entered.wait(12)
            proc.kill()
            proc.wait(5)
            async def remaining():
                async with SharedGatewayClient(host.identity, port=host.port, token=host.token, caller=caller("survives")) as client:
                    result = await asyncio.wait_for(client.call_tool(GET_ACCOUNT, {"payload": {"account_id": "survives"}}), 3)
                    assert result_payload(result)["caller"] == caller("survives")
                    backend.slow_release.set()
                    for _ in range(50):
                        if (await client.health())["active_requests"] == 0:
                            return
                        await asyncio.sleep(0.1)
                    pytest.fail("Disconnected request did not release its request slot")
            asyncio.run(remaining())
            assert host.proc.poll() is None
        finally:
            backend.slow_release.set()
            if proc.poll() is None:
                proc.kill()
                proc.wait(5)


def test_service_restart_and_configured_read_only_stdio_fallback(tmp_path):
    with BackendFixture() as backend, HostedFixture(backend, tmp_path) as host:
        async def exercise():
            async with SharedGatewayClient(
                host.identity, port=host.port, token=host.token, caller=caller("recovery"),
                timeout=2, fallback_stdio=True,
            ) as client:
                args = {"payload": {"account_id": "before"}}
                assert result_payload(await client.call_tool(GET_ACCOUNT, args))["path"].endswith("/before")
                host.stop(kill=True)
                assert (await client.health())["code"] == "SHARED_UNREACHABLE"
                assert result_payload(await client.call_tool(GET_ACCOUNT, {"payload": {"account_id": "fallback"}}))["path"].endswith("/fallback")
                assert client.last_transport == "stdio" and client.last_recovery == "stdio-fallback"
                assert backend.rows[-1]["caller"] == caller("recovery")
                host.start()
                assert result_payload(await client.call_tool(GET_ACCOUNT, {"payload": {"account_id": "after"}}))["path"].endswith("/after")
                assert client.last_transport == "streamable-http"
        asyncio.run(exercise())


def test_security_denial_never_falls_back_and_write_timeout_is_not_replayed(tmp_path):
    with BackendFixture() as backend, HostedFixture(backend, tmp_path, profile="factor_library") as host:
        async def exercise():
            with pytest.raises(ValueError, match="read-only"):
                SharedGatewayClient(host.identity, port=host.port, token=host.token, caller=caller("writer"), fallback_stdio=True)
            # Wrong identity for the host cannot fall back to a different profile.
            wrong = pool_identity(profile=MONITOR, base_url=backend.base_url)
            async with SharedGatewayClient(wrong, port=host.port, token=host.token, caller=caller("wrong"), fallback_stdio=True) as client:
                with pytest.raises(SharedGatewayError, match="409"):
                    await client.call_tool(GET_ACCOUNT, {"payload": {"account_id": "wrong"}})
                assert client.last_transport is None
            backend.write_release.clear()
            async with SharedGatewayClient(
                host.identity, port=host.port, token=host.token, caller=caller("writer"), timeout=0.7,
            ) as client:
                await client.list_tools()  # Ensure initialize completes before inducing timeout.
                try:
                    with pytest.raises(SharedDeliveryError, match="OUTCOME_UNKNOWN") as failure:
                        await client.call_tool("factor_library_register_confirmed", {"payload": {"name": "fixture"}, "confirm": "REGISTER_FACTOR"})
                    assert failure.value.state == "OUTCOME_UNKNOWN"
                    assert backend.write_entered.is_set()
                    assert len([row for row in backend.rows if row["method"] == "POST"]) == 1
                    host.stop(kill=True)
                    with pytest.raises(SharedDeliveryError, match="NOT_SENT|OUTCOME_UNKNOWN"):
                        await client.call_tool("factor_library_register_confirmed", {"payload": {"name": "fixture2"}, "confirm": "REGISTER_FACTOR"})
                    assert len([row for row in backend.rows if row["method"] == "POST"]) == 1
                finally:
                    backend.write_release.set()
        asyncio.run(exercise())


def test_write_host_disconnected_after_backend_acceptance_never_replays(tmp_path):
    with BackendFixture() as backend, HostedFixture(backend, tmp_path, profile="factor_library") as host:
        async def exercise():
            backend.write_release.clear()
            async with SharedGatewayClient(host.identity, port=host.port, token=host.token,
                                           caller=caller("write-disconnect"), timeout=4) as client:
                await client.list_tools()
                pending = asyncio.create_task(client.call_tool("factor_library_register_confirmed",
                    {"payload": {"name": "disconnected-fixture"}, "confirm": "REGISTER_FACTOR"}))
                try:
                    await wait_thread_event(backend.write_entered)
                    host.stop(kill=True)
                    with pytest.raises(SharedDeliveryError, match="OUTCOME_UNKNOWN"):
                        await pending
                    host.start()
                    assert len([row for row in backend.rows if row["method"] == "POST"]) == 1
                finally:
                    backend.write_release.set()
        asyncio.run(exercise())


@pytest.mark.parametrize("explicit", [False, True])
def test_real_stdio_profile_and_tools_unchanged(explicit):
    with BackendFixture() as backend:
        async def exercise():
            async with native_stdio(backend.base_url, explicit=explicit) as client:
                listing = await client.list_tools()
                assert len(listing.tools) == 22
                output = result_payload(await client.call_tool(GET_ACCOUNT, {"payload": {"account_id": "stdio"}}))
                assert output["path"].endswith("/stdio")
                assert all(value is None for value in output["caller"].values())
        asyncio.run(exercise())
