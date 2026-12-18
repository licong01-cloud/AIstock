"""Known historical native checkpoint release, retained for read-only verification.

The 2026-12-17 worker committed an absolute-path/code digest. Reconstruct that
exact digest for COMPLETE portable checkpoints from the verified deployed
3c9c4002b release; the original plan, workspace assets, source proof, scores,
and per-day commit still have to match. Never use it for new score commits.
"""
import os
from pathlib import Path, PurePosixPath

# This is evidence from the original Windows checkout bytes read by WSL, not
# git blob hashes (the checkout uses CRLF). The original locator is part of
# the v1 digest. The deployed runtime checkout remains the default locator;
# a relocated verifier can explicitly supply the original WSL repository root.
LEGACY_ROOT_ENV = "AISTOCK_LEGACY_NATIVE_REPOSITORY_ROOT"
LEGACY_RELEASE = {
    "backend/data_service/frozen_dataset.py": "53e2fda49e5ff69575b100efb5a3dc75b9f0b8df5853d540623fb12a93d7effb",
    "backend/data_service/moneyflow_contract.py": "be334703f8f66c8392e27fb70d7e6be363c7d1bf977f8002bff137f94ee3dc53",
    "backend/data_service/preprocessor.py": "bc43a83803cf84bf2d568609d991e4f7f7f65df1180960cbbfb7ae4ee1d2118d",
    "backend/data_service/qe_data_service.py": "60c03b828231ad622c18d075604ed4ca9bf97d558f5be3433cd2d0aeba2b03a7",
    "backend/inference_engine.py": "5fcd3a62e21b3f20167ee2d0aa07897d640aea165853b16bf5df0090e0b38812",
    "backend/services/advisory_historical_range/alpha158_batch.py": "1b8a59eb076f69403fa9a947c0ad71896231c7be4ca1dc4414ff14bd6d99cf06",
    "backend/services/advisory_historical_range/factor_input_materialization.py": "a3daa2cc33879cdf33d5636cf27483a4f3a58fb031d14b962d5cb9f896004f33",
    "backend/services/advisory_historical_range/feature_panel_lifecycle.py": "f5f7a45f9f0de596f0d2eeb92c56c4f5378b762c07cdc0d361ee45731187e95a",
    "backend/services/advisory_historical_range/feature_panel_store.py": "a8c70ff20593b2afaf1fc2991dd9f376d85a8c043f6f07fcacb23016e212eb50",
    "backend/services/advisory_historical_range/frozen_prediction_prefix.py": "30faf70e3838e5923384bdbaa123f7ba3cbad7c2f165de2eadb9b7437cff8d18",
    "backend/services/advisory_historical_range/frozen_qlib_batch.py": "b322e93e250021cb3b286ae5f61f78cb7900a0529554db3f8563f36c8ac2c80e",
    "backend/services/advisory_historical_range/frozen_qlib_bridge.py": "53b4f5b89887f7cc61351d998892c0754ade782353761e11151be4d9d5069931",
    "backend/services/advisory_historical_range/historical_feature_batch.py": "7302f52d6f63e06d766eb9213016f43eb43d4afdac75b08b6d67e19a64cdac08",
    "backend/services/advisory_historical_range/inference_features.py": "06a6f2170315b28f3bc6472ba1f128bb91c9fb43c7e0c3052d57d8918ca92244",
    "backend/services/advisory_historical_range/inference_inputs.py": "659b9821cc99b88f1db7fe4784f35a146dded7d976396e68bafca7053fe0419a",
    "backend/services/advisory_historical_range/inference_session.py": "7d56556a24a3040943a498198327cfd5db644cd73a351d61d639accbbc9cfb24",
    "backend/services/advisory_historical_range/input_source_plan.py": "b507af63113f3a2d0e15c3f7e77e0705864cd720cf0d7396d773e54aa1591a0a",
    "backend/services/advisory_historical_range/quarterly_factor_history.py": "17cfafcf20a9b9d1a628796bb9a600b5e3f21723cc2cb603e93e1903ee03611a",
    "backend/services/advisory_historical_range/replay_factor_panel.py": "c14f1262d9e588f41bb53ea77a16589691000e87e05cbad569ac542240f834f4",
    "backend/services/advisory_historical_range/selection_signal_kernel.py": "c3f3524425c0824ab73b97d95b89c294a3f9386c9daa7005fd8e30844bb79686",
    "backend/services/advisory_historical_range/source_evidence.py": "9ead48aaeee8dd18527209f6ed3835119e712097df7e33efef2cbd65a52d8506",
    "backend/services/quantevolver/qe_custom_loaders.py": "5a256d9eb4f2dbcb447551037fba44a83bd2e9af3d501ba310f5a4438020e80b",
    "backend/services/strategy_package/live_inference.py": "ededbe010c23c3e62c0a810adc1d4928a95137faee8ab422b8726db0fba9c7f0",
    "backend/services/strategy_package/runtime_schema.py": "cb2d5c49f9c6b2b78f1904262dfeb532e73311fc862340056b7559e5867d5b5a",
    "scripts/strategy_package_live_inference.py": "8483d92c1f93846d00b5a72df2673d0c62ccc60084065a68110c448669484c1f",
}


def retained_code_binding(files, repository_root: Path) -> dict[str, str]:
    relative = [path.relative_to(repository_root).as_posix() for path in set(files)]
    if any(path not in LEGACY_RELEASE for path in relative):
        raise ValueError("legacy native checkpoint has an unsupported source closure")
    legacy_root = PurePosixPath(os.environ.get(LEGACY_ROOT_ENV) or repository_root.as_posix())
    if not legacy_root.is_absolute() or ".." in legacy_root.parts:
        raise ValueError("legacy native repository locator must be an absolute WSL path")
    return {str(legacy_root / path): LEGACY_RELEASE[path] for path in relative}
