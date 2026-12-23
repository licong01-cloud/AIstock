"""Reproducible Windows MCP benchmark; creates only disposable loopback fixtures."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import statistics
import subprocess
import sys
import tempfile
import time
from contextlib import AsyncExitStack, nullcontext
from pathlib import Path
from types import SimpleNamespace

# This file is also an executable benchmark entry point.
ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import psutil  # noqa: E402

from backend.tests.mcp.shared_http_fixture import (  # noqa: E402
    GET_ACCOUNT, BackendFixture, HostedFixture, native_http, native_stdio, result_payload,
)


def sample_memory():
    owner = psutil.Process()
    processes = owner.children(recursive=True)
    private = working_set = 0
    identities = []
    mcp_processes = 0
    for proc in processes:
        try:
            mem = proc.memory_info()
            private += mem.private
            working_set += mem.wset
            identities.append((proc.pid, proc.create_time(), proc.name()))
            if proc.name().casefold().startswith("python") and any(
                Path(argument).name == "aistock_mcp_gateway.py" for argument in proc.cmdline()
            ):
                mcp_processes += 1
        except psutil.NoSuchProcess:
            continue
    own = owner.memory_info()
    return {
        "gateway_processes": len(identities),
        "mcp_processes": mcp_processes,
        "gateway_private_bytes": private,
        "gateway_working_set_bytes": working_set,
        "driver_private_bytes": own.private,
        "driver_working_set_bytes": own.wset,
        "total_private_bytes": private + own.private,
        "total_working_set_bytes": working_set + own.wset,
        "process_identities": identities,
    }


def percentile(values, fraction):
    return sorted(values)[max(0, math.ceil(len(values) * fraction) - 1)]


async def measure(mode, base_url, windows, calls, tmp_path):
    started = time.perf_counter()
    context = HostedFixture(SimpleNamespace(base_url=base_url), tmp_path) if mode == "http" else nullcontext(None)
    with context as host, (tmp_path / f"{mode}-stdio.log").open("w", encoding="utf-8") as log:
        async with AsyncExitStack() as stack:
            sessions = []
            for index in range(windows):
                connection = native_http(host, f"bench-{index}") if host else native_stdio(base_url, errlog=log)
                sessions.append(await stack.enter_async_context(connection))
            startup_ms = (time.perf_counter() - started) * 1000
            for index, session in enumerate(sessions):
                result = result_payload(await session.call_tool(GET_ACCOUNT, {"payload": {"account_id": f"warm-{index}"}}))
                assert result["path"].endswith(f"/warm-{index}")
            steady = sample_memory()
            samples = [steady]
            done = asyncio.Event()

            async def collect():
                while not done.is_set():
                    samples.append(await asyncio.to_thread(sample_memory))
                    await asyncio.sleep(0.05)

            async def run_window(index, session):
                times = []
                for iteration in range(calls):
                    account = f"bench-{index}-{iteration}"
                    begin = time.perf_counter()
                    result = result_payload(await session.call_tool(GET_ACCOUNT, {"payload": {"account_id": account}}))
                    times.append((time.perf_counter() - begin) * 1000)
                    assert result["path"].endswith("/" + account)
                    if host:
                        assert result["caller"]["window"] == f"window-bench-{index}"
                return times

            collector = asyncio.create_task(collect())
            begin = time.perf_counter()
            try:
                groups = await asyncio.gather(*(run_window(i, session) for i, session in enumerate(sessions)))
            finally:
                done.set()
                await collector
            elapsed = time.perf_counter() - begin
            times = [value for group in groups for value in group]
            assert len(times) == windows * calls
            peak = {field: max(sample[field] for sample in samples) for field in steady if field.endswith("_bytes")}
            identities = steady.pop("process_identities")
            result = {
                "mode": mode, "windows": windows, "calls_per_window": calls, "completed_calls": len(times),
                "startup_ms": round(startup_ms, 3),
                "wall_seconds": round(elapsed, 3),
                "latency_ms": {
                    "p50": round(statistics.median(times), 3), "p95": round(percentile(times, 0.95), 3),
                    "max": round(max(times), 3),
                },
                "steady": steady, "sampled_peak": peak, "memory_samples": len(samples),
                "pids": [pid for pid, _, _ in identities],
                "owned_identities": identities,
            }
    # Windows SDK Job Objects can retain a console helper until their owner
    # exits. The parent verifies every original identity after driver exit.
    remaining = []
    for pid, created, name in identities:
        try:
            if psutil.Process(pid).create_time() == created:
                remaining.append({"pid": pid, "name": name})
        except psutil.NoSuchProcess:
            pass
    result["remaining_before_driver_exit"] = remaining
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--worker", choices=["stdio", "http"])
    parser.add_argument("--base-url")
    parser.add_argument("--windows", type=int, default=6)
    parser.add_argument("--calls", type=int, default=30)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if os.name != "nt":
        raise SystemExit("Private Bytes/Working Set benchmark requires Windows")
    if args.windows < 2 or args.calls < 10:
        raise SystemExit("Use at least two clients and ten calls per client")
    if args.worker:
        with tempfile.TemporaryDirectory(prefix="mcp-bench-worker-") as tmp:
            print(json.dumps(asyncio.run(measure(args.worker, args.base_url, args.windows, args.calls, Path(tmp)))))
        return
    # Separate fresh processes make the common SDK driver memory comparable.
    with BackendFixture() as backend, tempfile.TemporaryDirectory(prefix="mcp-bench-parent-") as tmp:
        results = []
        for mode in ("stdio", "http"):
            with (Path(tmp) / f"{mode}.log").open("w", encoding="utf-8") as log:
                process = subprocess.run(
                    [sys.executable, str(Path(__file__).resolve()), "--worker", mode, "--base-url", backend.base_url,
                     "--windows", str(args.windows), "--calls", str(args.calls)],
                    cwd=ROOT, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=log,
                    encoding="utf-8", timeout=180, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                )
            if process.returncode:
                raise RuntimeError(f"Benchmark {mode} failed: {(Path(tmp) / f'{mode}.log').read_text(encoding='utf-8', errors='replace')[-4000:]}")
            measured = json.loads(process.stdout)
            deadline = time.monotonic() + 5
            owned = measured.pop("owned_identities")
            while True:
                remaining = []
                for pid, created, name in owned:
                    try:
                        if psutil.Process(pid).create_time() == created:
                            remaining.append((pid, created, name))
                    except psutil.NoSuchProcess:
                        pass
                owned = remaining
                if not owned:
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"Owned bench descendants remain after driver exit: {owned}")
                time.sleep(0.1)
            measured["owned_process_cleanup"] = "PASS"
            results.append(measured)
        expected = 2 * args.windows * (args.calls + 1)
        assert len(backend.rows) == expected, (len(backend.rows), expected)
    stdio, http = results
    receipt = {
        "schema": "aistock_mcp_shared_http_pilot_benchmark_v1",
        "mcp_version": __import__("importlib.metadata", fromlist=["version"]).version("mcp"),
        "python": sys.version.split()[0],
        "windows": args.windows, "calls_per_window": args.calls, "backend_requests": expected,
        "stdio": stdio, "http": http,
        "steady_net_savings": {
            field: stdio["steady"][field] - http["steady"][field]
            for field in ("gateway_processes", "mcp_processes", "gateway_private_bytes", "gateway_working_set_bytes",
                          "total_private_bytes", "total_working_set_bytes")
        },
    }
    encoded = json.dumps(receipt, indent=2)
    if args.output:
        args.output.write_text(encoded + "\n", encoding="utf-8")
    print(encoded)


if __name__ == "__main__":
    main()
