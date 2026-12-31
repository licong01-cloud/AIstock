"""Fixed isolated synthetic CPU component check. No production dispatch, input or service control."""
from __future__ import annotations

import base64
import hashlib
import io
import json
from pathlib import Path
import shlex
import sys
import tempfile
import uuid

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from backend.services.dataset_release.monthly_node_tools import _bundle  # noqa: E402
from backend.services.dataset_release.monthly_subprocess import run_headless  # noqa: E402
from backend.services.quantevolver.compute_generation_transfer import receive_generation  # noqa: E402
from backend.services.quantevolver.task_admission import _node1_ssh, node_runtime_settings  # noqa: E402

# Only import reviewable Python files from the committed archive. Never deploy to a service root.
SESSION = """
import base64, hashlib, io, json, os, pathlib, subprocess, sys, tarfile, tempfile
from pathlib import Path
spec=json.load(sys.stdin)
identity=spec['identity']
with tempfile.TemporaryDirectory(dir='/tmp', prefix='aistock-verify-') as d:
    stage=Path(d)
    generation=stage/identity['version']
    generation.mkdir()
    raw=base64.b64decode(spec['archive'], validate=True)
    if hashlib.sha256(raw).hexdigest() != identity['archive']:
        raise ValueError('sealed release mismatch')
    with tarfile.open(fileobj=io.BytesIO(raw),mode='r:') as archive:
        archive.extractall(stage,filter='data')
    test=base64.b64decode(spec['fixture'],validate=True)
    if hashlib.sha256(test).hexdigest() != identity['fixture']:
        raise ValueError('fixture mismatch')
    (stage/'fixture.py').write_bytes(test)
    env=dict(PATH='/usr/bin:/bin',HOME=d,TMPDIR=d,OPENBLAS_NUM_THREADS='1',OMP_NUM_THREADS='1',
             CUDA_VISIBLE_DEVICES='',PYTHONNOUSERSITE='1',PYTHONDONTWRITEBYTECODE='1',
             XDG_RUNTIME_DIR='/run/user/'+str(os.getuid()))
    cmd=['systemd-run','--user','--pipe','--wait','--quiet','--collect','--unit='+identity['task_id'],
         '--property=MemoryMax=4294967296','--property=MemorySwapMax=0','--property=OOMPolicy=kill',
         '--property=TasksMax=64','--property=RuntimeMaxSec=90','--property=CPUQuota=100%',
         '--property=IPAddressDeny=any','--working-directory='+d,
         *['--setenv='+k+'='+v for k,v in env.items() if k != 'XDG_RUNTIME_DIR'],
         '--setenv=MKL_NUM_THREADS=1','--setenv=NUMEXPR_NUM_THREADS=1','--',sys.executable,'-B',
         str(stage/'fixture.py'),str(generation),identity['task_id']]
    result=subprocess.run(cmd,env=env,capture_output=True,timeout=110)
    if result.returncode:
        print(result.stdout.decode(errors='replace')[-480:],file=sys.stderr)
        print(result.stderr.decode(errors='replace')[-900:],file=sys.stderr)
        raise SystemExit(result.returncode)
    (generation/'progress.jsonl').write_bytes(result.stdout)
    sys.path.insert(0,d)
    from backend.services.quantevolver.compute_generation_transfer import send_generation
    marker=send_generation(generation,identity,sys.stdout.buffer)
print(json.dumps(dict(sha256=marker,clean=not stage.exists())),file=sys.stderr)
"""


def main():
    import numpy as np
    import pandas as pd
    import subprocess
    from dotenv import load_dotenv

    load_dotenv(REPO / ".env")
    settings = node_runtime_settings()
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip()
    manifest, archive = _bundle(REPO, revision)
    fixture = subprocess.check_output(["git", "show", revision + ":tests/node1_isolated_compute_fixture.py"], cwd=REPO)
    version = uuid.uuid4().hex
    identity = dict(version=version, task_id="aistock-fixture-" + version, commit=revision,
                    archive=manifest["archive_sha256"], fixture=hashlib.sha256(fixture).hexdigest())
    command, env = _node1_ssh(settings.node1_host, "exec " + shlex.join(
        [settings.node1_python, "-B", "-I", "-c", SESSION]))
    body = json.dumps(dict(identity=identity, archive=archive, fixture=base64.b64encode(fixture).decode())).encode()
    response = run_headless(command, input=body, env=env, capture_output=True, timeout=135)
    if response.returncode:
        raise RuntimeError(f"validation_worker_exit_{response.returncode}")
    receipt = json.loads(response.stderr.splitlines()[-1])
    if receipt.get("clean") is not True:
        raise ValueError("fixture_cleanup_unverified")

    def check(folder):
        from backend.services.quantevolver.task_runtime_probe import CUSTOM, code_digest

        progress = [json.loads(line) for line in (folder / "progress.jsonl").read_bytes().splitlines()]
        if ([event["event"] for event in progress] != ["start", "isolation", "measured", "factors", "metric", "correlation"]
                or progress[0]["attempt"] != identity["task_id"] or identity["task_id"] not in progress[0]["cgroup"]
                or progress[2]["handlers"] != {name: code_digest(name) for name in CUSTOM}):
            raise ValueError("isolated_attempt_identity_mismatch")
        factors = pd.read_parquet(folder / "fixture.parquet")
        metric = json.loads((folder / "evaluation.json").read_bytes())
        matrix = np.load(folder / "correlation.npy", allow_pickle=False)
        from backend.services.quantevolver.correlation_engine import CorrelationEngine
        controller = CorrelationEngine(None, compute_device="cpu", hdf5_dir=str(folder))
        winsorized = controller._winsorize_cross_section(factors)
        downstream = controller._cross_sectional_spearman_gemm(winsorized)
        if (factors.shape != (40, 2) or not np.isclose(metric["ic"], factors.corr().iloc[0, 1])
                or not np.allclose(downstream, matrix)
                or matrix.shape != (2, 2) or not np.allclose(matrix, matrix.T)
                or not np.isfinite(matrix).all() or not np.allclose(np.diag(matrix), 1)):
            raise ValueError("controller_fixture_readback_failed")

    with tempfile.TemporaryDirectory(dir=REPO) as temp:
        root = Path(temp)
        published = root / "current.json"

        def publish(folder):
            staged = root / "receipt.tmp"
            staged.write_text(json.dumps(identity))
            staged.replace(published)

        record = receive_generation(io.BytesIO(response.stdout), receipt["sha256"], identity, root,
                                    max_bytes=8 * 1024**2, verify=check, publish=publish)
        values = root / json.loads(published.read_bytes())["version"]
        check(values)
        record.update(identity=identity, clean=receipt["clean"],
                      progress=[json.loads(line) for line in (values / "progress.jsonl").read_bytes().splitlines()],
                      files_sha256={p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in values.iterdir()})
        print(json.dumps(record, sort_keys=True))


if __name__ == "__main__":
    main()
