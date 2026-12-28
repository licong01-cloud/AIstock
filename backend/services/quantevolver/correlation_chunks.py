"""Frozen daily upper-triangle coverage, stored as symmetric float64 blocks."""
import hashlib
import json
import os
import tempfile
import zipfile
from pathlib import Path


def _device_constraints(value):
    """Read every policy in the JSON tree, including wrapped dispatch payloads."""
    if isinstance(value, dict):
        fields = {key: value[key] for key in ("compute_device", "gpu", "GPU", "allow_gpu")
                  if key in value}
        if fields:
            yield fields
        for child in value.values():
            yield from _device_constraints(child)
    elif isinstance(value, (list, tuple)):
        for child in value:
            yield from _device_constraints(child)


def device_route(options, *contracts, preserve_constraints=False):
    constraints = list(_device_constraints((options, *contracts)))
    device = None
    forbidden = False
    for policy in constraints:
        requested = policy.get("compute_device")
        if requested is not None:
            if requested == "gpu":
                requested = "cuda"
            if requested not in ("cpu", "cuda"):
                raise ValueError("unsupported correlation compute_device")
            if device is not None and device != requested:
                raise ValueError("conflicting correlation compute_device")
            device = requested
        if "gpu" in policy and "GPU" in policy and policy["gpu"] != policy["GPU"]:
            raise ValueError("conflicting correlation GPU counts")
        for key in ("gpu", "GPU"):
            count = policy.get(key)
            if count is None:
                continue
            if str(count) not in ("0", "1", "True", "False"):
                raise ValueError("invalid correlation GPU count")
            forbidden |= count in (0, "0", "False")
        allowed = policy.get("allow_gpu")
        if allowed is not None and type(allowed) is not bool:
            raise ValueError("invalid correlation GPU policy")
        forbidden |= allowed is False

    if device == "cuda" and forbidden:
        raise ValueError("CUDA forbidden by correlation GPU budget")
    cuda = device == "cuda"
    routed = dict(compute_device=device or "cpu", allow_gpu=cuda, gpu=int(cuda))
    if any("GPU" in policy for policy in constraints):
        routed["GPU"] = routed["gpu"]
    if preserve_constraints and constraints:
        routed["device_constraints"] = constraints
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
        # Keep device_route importable before the user scope and native thread limits.
        import numpy as np
        from .wsl_custom_compute import capacity

        capacity(1)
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
