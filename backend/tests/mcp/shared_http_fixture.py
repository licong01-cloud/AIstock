"""Disposable loopback backend and owned gateway processes for shared MCP tests."""

from __future__ import annotations

import asyncio
import json
import os
import secrets
import socket
import subprocess
import sys
import threading
import time
from contextlib import asynccontextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import httpx
from mcp.client.session import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client
from mcp.client.streamable_http import streamablehttp_client

from backend.mcp.shared_http import CALLER_HEADERS, POOL_HEADER, TOKEN_ENV, caller_headers, pool_identity

ROOT = Path(__file__).resolve().parents[3]
MONITOR = "simulation_runtime_monitor"
GET_ACCOUNT = "simulation_runtime_monitoring_get_account"


def caller(label: str) -> dict[str, str]:
    return {"client": "fixture", "role": f"role-{label}", "window": f"window-{label}", "session": f"session-{label}"}


class BackendFixture:
    def __init__(self):
        self.rows = []
        self.lock = threading.Lock()
        self.slow_entered = threading.Event()
        self.slow_release = threading.Event()
        self.write_entered = threading.Event()
        self.write_release = threading.Event()
        self.write_release.set()
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                self.handle_rpc("GET")

            def do_POST(self):
                self.handle_rpc("POST")

            def handle_rpc(self, method):
                parts = urlsplit(self.path)
                body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0")))) if method == "POST" else None
                row = {
                    "path": parts.path,
                    "query": parse_qs(parts.query),
                    "method": method,
                    "body": body,
                    "caller": {field: self.headers.get(header) for field, header in CALLER_HEADERS.items()},
                    "pool": self.headers.get(POOL_HEADER),
                    "request_id": self.headers.get("X-AIstock-MCP-request-id"),
                }
                with fixture.lock:
                    fixture.rows.append(row)
                if parts.path.endswith("/slow"):
                    fixture.slow_entered.set()
                    fixture.slow_release.wait(8)
                if method == "POST":
                    fixture.write_entered.set()
                    fixture.write_release.wait(8)
                encoded = json.dumps(row).encode("utf-8")
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(encoded)))
                    self.end_headers()
                    self.wfile.write(encoded)
                except (BrokenPipeError, ConnectionResetError):
                    # A deliberately disconnected client cannot receive this reply.
                    pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.base_url = f"http://127.0.0.1:{self.server.server_port}/api/v1"

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.slow_release.set()
        self.write_release.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(5)
        assert not self.thread.is_alive()


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class HostedFixture:
    def __init__(self, backend: BackendFixture, tmp_path: Path, profile: str = MONITOR):
        self.identity = pool_identity(profile=profile, base_url=backend.base_url)
        self.port = free_port()
        self.token = secrets.token_urlsafe(32)
        self.log = tmp_path / f"host-{self.port}.log"
        self.proc = None

    def headers(self, label="probe"):
        return {"Authorization": "Bearer " + self.token, POOL_HEADER: self.identity.key, **caller_headers(caller(label))}

    @property
    def url(self):
        return f"http://127.0.0.1:{self.port}"

    def start(self):
        assert self.proc is None
        with self.log.open("ab") as stream:
            self.proc = subprocess.Popen(
                [sys.executable, str(ROOT / "scripts/aistock_mcp_gateway.py"), "--profile", self.identity.profile,
                 "--base-url", self.identity.base_url, "--transport", "streamable-http", "--port", str(self.port)],
                cwd=ROOT, env={**os.environ, TOKEN_ENV: self.token, "PYTHONIOENCODING": "utf-8"},
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=stream,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        with httpx.Client(trust_env=False, timeout=0.5) as client:
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if self.proc.poll() is not None:
                    raise RuntimeError(f"Owned host exited ({self.proc.returncode}); see {self.log}")
                try:
                    response = client.get(self.url + "/health", headers=self.headers())
                    if response.status_code == 200:
                        return self
                except httpx.TransportError:
                    pass
                time.sleep(0.1)
        self.stop()
        raise RuntimeError(f"Owned shared host failed to start; see {self.log}")

    def stop(self, *, kill=False):
        if self.proc is not None:
            if self.proc.poll() is None:
                self.proc.kill() if kill else self.proc.terminate()
                try:
                    self.proc.wait(8)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait(5)
            self.proc = None

    def __enter__(self):
        try:
            return self.start()
        except BaseException:
            self.stop()
            raise

    def __exit__(self, *exc):
        self.stop()


def strict_httpx(headers=None, timeout=None, auth=None):
    return httpx.AsyncClient(headers=headers, timeout=timeout, auth=auth, trust_env=False, follow_redirects=False)


@asynccontextmanager
async def native_http(host, label):
    async with streamablehttp_client(
        host.url + "/mcp", headers=host.headers(label), httpx_client_factory=strict_httpx, terminate_on_close=False,
    ) as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            yield session


@asynccontextmanager
async def native_stdio(base_url, profile=MONITOR, *, explicit=False, errlog=None):
    args = [str(ROOT / "scripts/aistock_mcp_gateway.py"), "--profile", profile, "--base-url", base_url]
    if explicit:
        args += ["--transport", "stdio"]
    params = StdioServerParameters(command=sys.executable, cwd=ROOT, args=args)
    async with stdio_client(params, errlog=errlog or sys.stderr) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            yield session


def result_payload(result):
    assert not result.isError, result.content
    structured = result.structuredContent
    if structured is not None:
        return structured.get("result", structured)
    return json.loads(result.content[0].text)


async def wait_thread_event(event, timeout=5):
    assert await asyncio.to_thread(event.wait, timeout), "Fixture event not observed"
