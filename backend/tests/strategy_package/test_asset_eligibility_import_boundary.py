"""Advisory asset admission must work in the Python 3.10 inference worker."""

from pathlib import Path
import subprocess
import sys
import textwrap

import pytest


@pytest.mark.parametrize("case", ["admitted", "missing_admission", "retired", "changed_manifest", "artifact_reader"])
def test_advisory_admission_without_simulation_runtime(case):
    # A fresh interpreter prevents earlier test imports from masking the edge.
    code = textwrap.dedent("""
        import importlib.abc
        import sys

        forbidden = (
            'backend.services.simulation_execution',
            'backend.services.simulation_data',
            'backend.services.trading_core.models',
        )

        class NoSimulationRuntime(importlib.abc.MetaPathFinder):
            def find_spec(self, fullname, path=None, target=None):
                if any(fullname == name or fullname.startswith(name + '.') for name in forbidden):
                    raise AssertionError('asset admission loaded simulation runtime: ' + fullname)

        sys.meta_path.insert(0, NoSimulationRuntime())
        if sys.argv[1] == 'artifact_reader':
            from backend.services.strategy_package.selection_artifact import StrategyPackageSelectionArtifactRepository
            from backend.services.selection_center import models
            from datetime import datetime, timezone
            assert callable(StrategyPackageSelectionArtifactRepository.list)
            defaults = [model.model_fields['created_at'].get_default(call_default_factory=True)
                        for model in vars(models).values()
                        if isinstance(model, type) and hasattr(model, 'model_fields')
                        and 'created_at' in model.model_fields]
            assert len(defaults) == 3
            assert all(value.tzinfo is timezone.utc for value in defaults)
            assert all(abs((datetime.now(timezone.utc) - value).total_seconds()) < 10 for value in defaults)
            assert not any(name in sys.modules for name in forbidden)
            sys.exit(0)
        from backend.services.data_integrity.inputs import require_advisory_assets
        from backend.services.strategy_package.manifest import freeze_manifest
        from backend.services.trading_core.errors import PackageAssetInvalidError
        from backend.tests.strategy_package.test_manifest_v1 import make_manifest, admit_manifest_for_test

        case = sys.argv[1]
        manifest = (freeze_manifest(make_manifest()) if case == 'missing_admission'
                    else admit_manifest_for_test(make_manifest()))
        record = dict(manifest_sha256=manifest.manifest_sha256, package_status='BACKTEST_APPROVED')
        if case == 'retired':
            record['package_status'] = 'RETIRED'
        if case == 'changed_manifest':
            record['manifest_sha256'] = 'f' * 64
        expected = {'missing_admission': 'runtime_asset_admission', 'retired': 'package_lifecycle',
                    'changed_manifest': 'manifest_identity'}
        try:
            actual = require_advisory_assets(manifest.package_id, record, manifest=manifest)
        except PackageAssetInvalidError as exc:
            assert case != 'admitted', exc.context
            assert expected[case] in exc.context['blockers'], exc.context
        else:
            assert case == 'admitted'
            assert actual is manifest
        assert not any(name in sys.modules for name in forbidden)
        print('advisory-asset-admission: ' + case + ' PASS; python=' + sys.version.split()[0])
    """)
    result = subprocess.run(
        [sys.executable, "-B", "-c", code, case],
        cwd=Path(__file__).resolve().parents[3],
        capture_output=True, text=True, timeout=60, check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
