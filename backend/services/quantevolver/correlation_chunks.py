"""Frozen daily upper-triangle coverage, stored as symmetric float64 blocks."""
import hashlib
import json
import os
import tempfile
import zipfile
from pathlib import Path

import numpy as np


def device_route(options, *contracts):
    for nested in (*contracts, options.get("options"), options.get("resources"), options.get("budget")):
        if isinstance(nested, dict):
            for field in ("gpu", "GPU", "allow_gpu", "compute_device"):
                if field in nested:
                    if field in options and options[field] != nested[field]:
                        raise ValueError("conflicting correlation GPU policy")
                    options = {**options, field: nested[field]}
    device = options.get("compute_device")
    gpu = options.get("gpu", options.get("GPU"))
    allowed = options.get("allow_gpu")
    if "GPU" in options and options["GPU"] != gpu:
        raise ValueError("conflicting correlation GPU counts")
    if gpu is not None and str(gpu) not in ("0", "1", "True", "False"):
        raise ValueError("invalid correlation GPU count")
    if allowed is not None and type(allowed) is not bool:
        raise ValueError("invalid correlation GPU policy")
    if device is None:
        device = "cpu"
    if device in ("cuda", "gpu"):
        if allowed is False or gpu in (0, "0", "False"):
            raise ValueError("CUDA forbidden by correlation GPU budget")
        device = "cuda"
    elif device != "cpu":
        raise ValueError("unsupported correlation compute_device")
    routed = dict(compute_device=device, allow_gpu=device == "cuda", gpu=int(device == "cuda"))
    if "GPU" in options:
        routed["GPU"] = routed["gpu"]
    return routed


class DailyChunks:
    def __init__(self, root, binding, names, dates, engine):
        from .monthly_factor_plan import digest

        required = ("release_id", "manifest_sha256", "pit_version", "universe_key", "binding_digest",
                    "catalog_digest", "cache_generation", "backtest_end")
        if any(not binding.get(key) for key in required) or binding.get("compute_device") != engine.compute_device:
            raise ValueError("incomplete frozen correlation binding")
        self.identity = dict(schema=1, binding=binding, factors=names, dates=list(map(str, dates)),
                             method="spearman_ewma", window=engine._window, half_life=engine._half_life,
                             min_days=engine._min_days, min_stocks=engine._min_stocks,
                             quantile=engine._winsorize_q, device=engine.compute_device)
        self.key = digest(self.identity)
        self.folder = Path(root) / ".correlation-staging" / self.key
        self.folder.mkdir(parents=True, exist_ok=True)
        self.size = len(names)
        self.computed = 0

    def block(self, index, section, engine):
        path = self.folder / f"{index:06d}.npz"
        header = json.dumps(dict(identity=self.identity, index=index, date=self.identity["dates"][index],
                                 pair_range=[0, self.size * (self.size - 1) // 2], stocks=len(section)),
                            sort_keys=True, separators=(",", ":"))

        def checksum(matrix):
            return hashlib.sha256(header.encode() + matrix.tobytes()).hexdigest()

        if path.is_file():
            try:
                with np.load(path, allow_pickle=False) as saved:
                    matrix = saved["matrix"]
                    if (str(saved["header"]) == header and matrix.dtype == np.float64
                            and matrix.shape in ((0, 0), (self.size, self.size))
                            and str(saved["digest"]) == checksum(matrix)):
                        return matrix if matrix.size else None
            except (KeyError, ValueError, EOFError, zipfile.BadZipFile):
                pass
        matrix = engine._cross_sectional_spearman_gemm(engine._winsorize_cross_section(section))
        self.computed += 1
        if matrix is None:
            matrix = np.empty((0, 0))
        if matrix.shape not in ((0, 0), (self.size, self.size)) or np.isinf(matrix).any():
            raise ValueError("invalid daily correlation block")
        with tempfile.NamedTemporaryFile(dir=self.folder, delete=False) as stream:
            np.savez(stream, header=header, matrix=matrix, digest=checksum(matrix))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(stream.name, path)
        return matrix if matrix.size else None
