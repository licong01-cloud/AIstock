"""Frozen b2cb7c14 scheduler read contracts, including CI checkouts without history."""

import ast
import copy
import hashlib
import importlib.abc
import importlib.util
import inspect
import json
import logging
import os
import struct
import subprocess
import sys
import tempfile
import threading
from contextlib import ExitStack
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from pathlib import Path
from types import SimpleNamespace as Facts
from unittest.mock import patch

import pytest

ROOT = Path(__file__).resolve().parents[3]
PATH = "backend/services/simulation_runtime/scheduler.py"
MODULE = "backend.services.simulation_runtime.scheduler"
BASE = "b2cb7c14e4d6e68bfa4e7b349ee4edac5d0c9498"
SOURCE_SHA256 = "ffa17ef56cf9400a7af2f110449a80ec224e8cea0d206b46a680406a2a4db733"
CANONICAL_AST_SHA256 = "8eca017ab625729c1fee36cf6ef419036f6a9b39377d684c69a5f0be53e3ade7"
RUNNER_VERSION = 1
SUPPORTED_PYTHON_VERSIONS = {(3, 12), (3, 13)}
LOCK_SHA256 = "1d91f672cdca677f9bc73725517ebd9e1016b719c43ed5e1ef454f84fb316012"
# Original definition and corresponding origin-qualified implementation ASTs.
FROZEN = {
    ("ProductionSimulationRunContextProvider", "status"): (
        "88a1e30cdc1b12f98ada180e081a077286f90ddb7fdb258261e57b6e161e6a45",
        "36c615b60d06ff824530cb4568ff377124300602dfa304f097772e9fceae12f3",
    ),
    ("MiniQMTPreviewBatchSubmitResult", "to_dict"): (
        "f5320bf75074f64d3ba22f4028ba2e24d60dd74ab5191b8b969b91d8ae1fb093",
        "72e8181aeb46b95220ffbb68758ac853d48ee0836639b231f6124dfbbc9e7782",
    ),
    ("module", "_miniqmt_reconciliation_diagnostic_adjustment_symbols"): (
        "f910e808f8ef4843c1b6e258c95e4fb0fe908e3f98daf735e7e9b7c7804fe986",
        "70df19410b42d01479ddce7acc4855e6fc88d99ddd210121b0f17e89c37312df",
    ),
    ("module", "_context_provider_status"): (
        "fc0834d3f01c6658a29e821954273fbf5f06de7bc521d6c91f7fc7e602baccdc",
        "db9111a3a8667364a91d1a9f0d075b4ec0202597f25988251c170591d2dee283",
    ),
    ("SimulationSchedulerRunOnceResult", "submitted_count"): (
        "15ca5087ed2a0332fd3602283f357f5b29fb1f0173800f19bb9df76d6e115696",
        "0055ca03ceb2c36161a6519dbcd277e7de6d660068c9dfcb7cf7d7f4d5b4a93e",
    ),
    ("SimulationLifecycleScheduler", "status"): (
        "1365908ee42fb0298c2c1602011fce19fc1d8b6b82dfa79d9795b6c4c9fdfaf5",
        "0166c1fda7831e54e0ba33c156fd663782a606e01a22887b849066dc0262442a",
    ),
    ("SimulationLifecycleScheduler", "_bounded_kernel_product_failure_evidence"): (
        "636373c102bbbae199df3a4610d461efadabe1627ef2e042b1d69f49cba85392",
        "e0798bb81916780eb57c0846bcf3bfabc5f2542d0c375b514815ca50acbf7b23",
    ),
    ("SimulationLifecycleScheduler", "_selection_inference_status"): (
        "631b645135fedb215fb58f37911e39939c428fb1488c1be65a365a855bd36969",
        "fc78ac499bc0b446be56861cdbab079d80e928b7b5387d7cc2b639a1313f8435",
    ),
    ("SimulationLifecycleScheduler", "_recovery_backoff_diagnostic"): (
        "410b1465ed255099ef529aaaa56bace40c03bd089164357a000edff5ee59c6ae",
        "b986c80b0225ce8db3d5f2ba765f170fe276de734a0a37a6d2f72baf358f1fc7",
    ),
    ("SimulationLifecycleScheduler", "_recovery_failure_diagnostic"): (
        "4a663ef75f024f0f0477bb8026d4daf6c52f52830be45e293a0782e2f2cd7cdc",
        "cc0657a5808dfe05bb9e6752b3dcb943b443e1ca37c46f0992e4acc9bb1e9f76",
    ),
    ("SimulationLifecycleScheduler", "_binding_tick_status"): (
        "2131dad21e379079514a48f8f3ef91ee40d43e9b89d73ffc9dbcb766a2c80bbc",
        "b52e707e9b869e332da60f97b81a81d72a6db5e2c614e2be61dd414e9528a149",
    ),
    ("SimulationLifecycleScheduler", "_preplan_unknown_terminal_result"): (
        "5e897c8383db50c576f957cd03b8230956f6e22aaf32c851c12dc5b832153534",
        "19279a2d9dec735b71b986bad2530c63716495efbd9acf7cb0a136eedb7834a3",
    ),
    ("SimulationLifecycleScheduler", "_preplan_unknown_reconciliation_result"): (
        "2fd7b47a297adb83d732c2056590b83ef07dbc53e330980d32396e8fcf8448d3",
        "7618bf9868c6b246cdf1d77ec1620a17a35b3ba686ce9533419b6d8046ee0602",
    ),
    ("SimulationLifecycleScheduler", "_miniqmt_event_loop_pending_after_close"): (
        "dec15fa0b0ad632c5eb2e64780edd3d6c80bc3da1b6bbb9d0e5e54b572ed563a",
        "792541658f61a1a5dc954b91f3aa15e98f6d91defe91ab1fe4ff07c936f40c82",
    ),
    ("SimulationLifecycleScheduler", "_latest_miniqmt_payload_evidence"): (
        "09b675f7424f15226241c9186a2d0822fa89e36e8be6530efea489f02fcc401e",
        "d52eacd026fbd8ce86df349c37d3251bf3fca9ce02f503ae330a428aab5cf010",
    ),
    ("SimulationLifecycleScheduler", "_run_has_broker_side_effect_evidence"): (
        "2efc5dd77a61c92fe6ef9c9a53fdb15be549d26dc219db3640f6015ecd2f7bf2",
        "cb197ccb07bd3b6d05c0682627b081de9e255080e4bd4cb2790170357f26af10",
    ),
    ("SimulationLifecycleScheduler", "_roll_forward_validation_evidence"): (
        "bcc35aab1f1fed48de12ca07196b3d42eb35c39996f6c872b20f6e75199129e5",
        "03d8521c822fbfcc37ab7ba89f9ac8a55935da4bbcb2b5f86f3b1dbb034ab528",
    ),
    ("SimulationLifecycleScheduler", "_roll_forward_binding_metadata"): (
        "86edcec8255e2ef2cecd6c7eaf2bd392488f76cf5a5a5c7d8e3bc472d711ee36",
        "8496ccc03e51b6f2484b01bdcad089670322fc8ff8bbaf7eae665c90ec87fff3",
    ),
    ("SimulationLifecycleScheduler", "_selection_inference_pending_error"): (
        "89f0b99ae92fbe582958afc235139e9db0342503f0eb070277e44a88e9bcf2fa",
        "fd489a1ed1ae21e14a0f3d6907c31dfc53f0bd481ed7ef572357ce7579146baa",
    ),
    ("SimulationLifecycleScheduler", "_selection_inference_timeout_error"): (
        "6d6ade367c27da8d8c71b50f2e3230bf2a97f8d913f956e0d1afc67950210072",
        "5e005bb8ac41029e5a06566a04e8d6206a7e92395397f1377303dc96a34ed963",
    ),
    ("SimulationLifecycleScheduler", "_miniqmt_optional_nonnegative_counter"): (
        "01a0ed357536f4c86c2bfbfb711909a8e21ec126f93e61a541d8622650849e98",
        "845d3f7c21d51d4fc696ba7e646229615505e041e151c29ac319ce748f543b71",
    ),
    ("SimulationLifecycleScheduler", "_validated_miniqmt_tick_driver_result"): (
        "acbedd064170fc80e6c93b0a1f647e5d3435cc9f92eab6f9d4ad4e9668570b16",
        "839466ff13427cbaa0f9a75009dca8097cd266372bbbed344ae7e3693c0c055d",
    ),
    ("SimulationLifecycleScheduler", "_validated_miniqmt_tick_driver_batch_results"): (
        "88897cfc1899d8df1ce4311e1eb0bf3295414bd28119faf92b459d8d856f5eb4",
        "080c97de5700b2b97d729aeba7017e28ef540aad202344d9e90f475f0d470023",
    ),
    ("SimulationLifecycleScheduler", "_validated_miniqmt_tick_driver_batch_status"): (
        "0abd6e85377e0fb16f00e1ff303ae8ab5cd809cbfc944518ce27b0d16c7fef5c",
        "1e13cbbaa6f1f19da0afd6e75cc645f76fe73109665aed0db38f81bc15e4d113",
    ),
    ("SimulationLifecycleScheduler", "_validated_miniqmt_tick_driver_result_rows"): (
        "10103d19010721b39a970a4d3405a56906ec280eb7b85c640b1cd542f141295a",
        "58cea7438b9ee4e54e965d820e384468356db990b4b1bacd3445b07ce84ff8a4",
    ),
    ("SimulationLifecycleScheduler", "_validated_miniqmt_tick_driver_exact_counter"): (
        "f430cd86c77dd77d565fca3cc86de765d5c52e6b2ed34e35c4edd44d2ec60dbd",
        "bde54d3006dd7063cfac960d6b26620b4f3823a55c00b208dc8469153c98e07a",
    ),
    ("SimulationLifecycleScheduler", "_miniqmt_tick_driver_parent_outcome_counts"): (
        "3fd46ef3cb192b06b81030bd818e99a427e37cde56a4fb6cb95dd2076f969551",
        "7f5efcc652a16d615ac71257e3d8280d201decf2475a7309e12473183d539a30",
    ),
    ("SimulationLifecycleScheduler", "_mini_qmt_event_loop_has_submitted_children"): (
        "334917eb4e1549b73c7e53054f62ed2e2665989508c54d193b00713c181b7ce3",
        "d1ba53a1f08df1b532ab2e49b61b64caa44739e2a51914b0fcd0fce75bc10596",
    ),
    ("SimulationLifecycleScheduler", "_mini_qmt_batch_has_open_order_evidence"): (
        "289f767437aa989cdec6fed1194a1b0cb3ef109fa9ec6b474370f41b57584c54",
        "f39d82ad95dd876d7bb06b8f8a342f2b5a22983ca3d903ef8fb538a5b5d05ecf",
    ),
    ("SimulationLifecycleScheduler", "_mini_qmt_batch_has_deferred_dependent_buy"): (
        "2ed7b33b4b9355594fa9000974562453c1eac04829105b6a977ea5a4f9bf7a0f",
        "e9afe30572f183a091ecb7468a875390e8c914f9c424c9ae84893e06028ac4e7",
    ),
    ("SimulationLifecycleScheduler", "_mini_qmt_batch_has_retryable_buy_residual"): (
        "dfc8cee9943b69b7ac171776dfe6a05aeb165f9b6768830e8ce5403047d4674d",
        "ca2be7e920e37206de186b1da9d6d8bc41691c275f5392e699acebc8b4558bef",
    ),
    ("SimulationLifecycleScheduler", "_mini_qmt_batch_has_noncompensating_residual"): (
        "03aaf9eb73a8d1e0e25e90426e35ea69ed6928ea8af3693d9e17b7af799c2b14",
        "2844f97d616a4ab9b1601792ed2e81d96f069c8f8f282d09de94a7e0417cf6c8",
    ),
    ("SimulationLifecycleScheduler", "_mini_qmt_batch_has_broker_side_effect_evidence"): (
        "b5322d21e517600cc939af50f1893b63a44bca2a6d72177a937044028aba9428",
        "a4ca4e7e217af484048468f8333a2d21bd3031c15feb951066081d978def165f",
    ),
    ("SimulationLifecycleScheduler", "_mini_qmt_batch_has_duplicate_order_remark"): (
        "945a55c2b7ec515a2cd6f39810f1bbe48c7d287fa508df8884edd47beda6c6b9",
        "2671237007393728b01a1e234cf9eaeb6d7670422ed55cb6c18934bfca0c1466",
    ),
    ("SimulationLifecycleScheduler", "_mini_qmt_event_loop_has_pending_algos"): (
        "9753dcdccd151fe0b1faf4a49d9f2246b90432bd3dd249aa432c09d5a3b11d32",
        "39e5425eadc59014574f5a2f247c1ac5a16e851dcac9fbb94682bf05a5436b8e",
    ),
    ("SimulationLifecycleScheduler", "_miniqmt_capacity_residual_observability"): (
        "24fc646410fbaec87de2f936a88110ad1de9c9e75a2f3410285f7d7679bdfd5a",
        "0194237626f5d72739de295845f6d269a4c9872a0884baed761e400551ed2e7f",
    ),
    ("SimulationLifecycleScheduler", "_miniqmt_capacity_residual_payload_patch"): (
        "825781e22ada4f29947b4c658759c53f1c2b2460fddffa403b77e5e04f523e27",
        "99db45407028311a99c865253bc732e903bbc90c6cfbb532458e06ba88acf090",
    ),
    ("SimulationLifecycleScheduler", "_miniqmt_capacity_residual_result_fields"): (
        "a0a708b9834123150d6b8e90001b7c27bb9d76e52e984ed762ce0259c38d479b",
        "474b8db3221920e6753241f7ec05c5d693a844ce94af267a68425d1b4846f9ac",
    ),
    ("SimulationLifecycleScheduler", "_mini_qmt_batch_residual_summary"): (
        "a6d00e0b8d199ec0cdbd4031d2ca2b0d9058fdeac9ab7c05d62d7934c774fc47",
        "ac6b255c8732e6370a7ca218fe21b9533e9d1f361bea35c09f6a397afcfb7688",
    ),
    ("SimulationLifecycleScheduler", "_mini_qmt_batch_succeeded"): (
        "7afe46857ac4506798da108fd2133874cb681b2370d91e1fbf8b3eb25f349c76",
        "b8f03c6b4b825e529f4b71385d8a6f87296355217e067d4ea930299cc38c215e",
    ),
    ("SimulationLifecycleScheduler", "_miniqmt_pending_event_loop_evidence"): (
        "705664ddadbd38ec67b40f6353d12845006fae1ff5af9407720b9342395e5cdc",
        "3289977a6b3612cf8258fd05df8288e23f0349ba63008032ddec17f6b79960cf",
    ),
    ("SimulationLifecycleBackgroundScheduler", "status"): (
        "e2ee2149bc77ef48e8d8f204ae8b5c688a176c5199b9e4c47c3fa810c0366ada",
        "e5edaaf4eacbf6cafd358728fcaa68b3f1180393c44ab3d0c74d37b30456bf94",
    ),
    ("SimulationLifecycleBackgroundScheduler", "_scheduler_loop_health_locked"): (
        "ae0b04b258f6e1f1cb0316a2a0607020bb365d0595b3bd2e13716733b01edcb1",
        "08e7ea8167409d2c8a1d323077f88c7c79dc254f2f9f53f5d07d377b1d9db56d",
    ),
    ("SimulationLifecycleBackgroundScheduler", "_result_has_blocking_evidence"): (
        "92ad579555a51e315289721c1cfe28eaec8be1812a09f2c88c5529435471782d",
        "0907448182510a629983dd3749d5ae26ce1202c850ce302d6d5e9b2006207861",
    ),
}


def digest(data):
    return hashlib.sha256(data).hexdigest()


def baseline():
    raw = subprocess.check_output(["git", "show", f"{BASE}:{PATH}"], cwd=ROOT)
    assert digest(raw) == SOURCE_SHA256
    return raw


def definitions(tree):
    for node in tree.body:
        if isinstance(node, ast.ClassDef):
            for method in node.body:
                if isinstance(method, ast.FunctionDef):
                    yield (node.name, method.name), method
        elif isinstance(node, ast.FunctionDef):
            yield ("module", node.name), node


def implementation(owner, name):
    return f"_impl_{owner}__{name}"


class Unqualify(ast.NodeTransformer):
    def visit_Attribute(self, node):
        if isinstance(node.value, ast.Name) and node.value.id == "_origin":
            assert isinstance(node.ctx, ast.Load)
            return ast.Name(id=node.attr, ctx=ast.Load())
        return self.generic_visit(node)


def frozen_ast_digest(node):
    # The frozen hashes use Python 3.13's default ast.dump omission of empty
    # lists. Match that format on 3.12 without changing the tree under test.
    if sys.version_info[:2] == (3, 12):
        node = copy.deepcopy(node)
        for child in ast.walk(node):
            for field, value in ast.iter_fields(child):
                if isinstance(value, list) and not value:
                    delattr(child, field)
    return digest(ast.dump(node).encode())


def restore_projections(tree):
    leaf = ast.parse((ROOT / PATH).with_name("scheduler_projections.py").read_bytes())
    assert ast.get_docstring(leaf)
    assert ast.dump(leaf.body[1]) == ast.dump(ast.parse("from __future__ import annotations").body[0])
    assert all(isinstance(node, ast.FunctionDef) for node in leaf.body[2:])
    implementations = {node.name: node for node in leaf.body[2:]}
    assert len(implementations) == len(leaf.body[2:]) == len(FROZEN) == 44
    index = next(
        i
        for i, node in enumerate(tree.body)
        if isinstance(node, ast.ImportFrom) and node.names[0].asname == "_scheduler_domain"
    )
    approved = ast.parse("from . import scheduler_projections as _scheduler_projections").body[0]
    assert ast.dump(tree.body.pop(index + 1)) == ast.dump(approved)
    wrappers = dict(definitions(tree))
    delegated = {
        key
        for key, fn in wrappers.items()
        if any(isinstance(node, ast.Name) and node.id == "_scheduler_domain" for node in ast.walk(fn))
    }
    assert len(delegated) == 39 and delegated.isdisjoint(FROZEN)
    for key, (original_hash, leaf_hash) in FROZEN.items():
        fn = wrappers[key]
        target = implementation(*key)
        impl = implementations.pop(target)
        assert frozen_ast_digest(impl) == leaf_hash, key
        params = ["_sys.modules[__name__]", *(a.arg for a in fn.args.args)]
        params.extend(f"{a.arg}={a.arg}" for a in fn.args.kwonlyargs)
        expected = ast.parse(f"return _scheduler_projections.{target}({', '.join(params)})").body
        assert list(map(ast.dump, fn.body)) == list(map(ast.dump, expected)), key
        fn.body = [Unqualify().visit(stmt) for stmt in impl.body]
        assert frozen_ast_digest(fn) == original_hash, key
    assert not implementations
    assert frozen_ast_digest(tree) == CANONICAL_AST_SHA256
    return tree


def tagged(value):
    if isinstance(value, Enum):
        return ["enum", type(value).__qualname__, tagged(value.value)]
    if isinstance(value, float):
        return ["float", struct.pack(">d", value).hex()]
    if isinstance(value, Decimal):
        return ["decimal", str(value)]
    if isinstance(value, (date, datetime)):
        return [type(value).__name__, value.isoformat(), str(getattr(value, "tzinfo", None))]
    if isinstance(value, bytes):
        return ["bytes", value.hex()]
    if isinstance(value, BaseException):
        return [
            "error",
            type(value).__module__,
            type(value).__qualname__,
            tagged(value.args),
            str(value),
            value.__suppress_context__,
            tagged(vars(value)),
            tagged(value.__cause__),
            tagged(value.__context__),
        ]
    if isinstance(value, dict):
        return ["dict", [[tagged(k), tagged(v)] for k, v in value.items()]]
    if isinstance(value, (tuple, list, set, frozenset)):
        items = [tagged(x) for x in value]
        return [type(value).__name__, sorted(items) if isinstance(value, (set, frozenset)) else items]
    if isinstance(value, Facts) or hasattr(type(value), "__dataclass_fields__"):
        return [type(value).__qualname__, tagged(vars(value))]
    if value is None or type(value) in (str, int, bool):
        return [type(value).__name__, value]
    if isinstance(value, LockProbe):
        return ["lock"]
    if inspect.isfunction(value) and value.__name__ == "call":
        return ["spy", value.label]
    if hasattr(value, "model_dump"):
        return [type(value).__name__, tagged(value.model_dump(mode="python"))]
    if type(value).__name__ == "ProductionSimulationRunContextProvider":
        return [type(value).__name__, tagged(vars(value))]
    raise TypeError(type(value))


class LockProbe:
    """Marker for the deterministic lock double."""


def frame(record):
    raw = json.dumps(record, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode() + b"\n"
    return struct.pack(">I", len(raw)) + raw


def matrix(s, stream):
    events = []
    covered = set()
    lifecycle = s.SimulationLifecycleScheduler
    background = s.SimulationLifecycleBackgroundScheduler
    broker = s.SimulationBrokerBackend
    day = date(2026, 12, 31)

    def spy(label, result):
        def call(*args, **kwargs):
            events.append((label, args, kwargs))
            if isinstance(result, Exception):
                raise result
            return result

        call.label = label
        return call

    class Lock(LockProbe):
        def __enter__(self):
            events.append("enter")

        def __exit__(self, *args):
            events.append("exit")

    def case(label, target, *args, **kwargs):
        owner, _, name = target.__qualname__.rpartition(".")
        key = (owner or "module", name)
        assert key in FROZEN, key
        covered.add(key)
        events.clear()
        inputs = (args, kwargs)
        before = tagged(inputs)
        with ExitStack() as stack:
            if hasattr(s, "_scheduler_projections"):
                leaf = s._scheduler_projections
                attr = implementation(*key)
                delegate = stack.enter_context(patch.object(leaf, attr, wraps=getattr(leaf, attr)))
            try:
                result = target(*args, **kwargs)
            except s.RuntimeConfigInvalidError as exc:
                result = exc
            if hasattr(s, "_scheduler_projections"):
                assert delegate.call_count == 1, label
                assert delegate.call_args.args[0] is s
        stream.write(frame([label, key, before, tagged(result), tagged(inputs), tagged(events)]))
        return result

    provider = object.__new__(s.ProductionSimulationRunContextProvider)
    provider._pre_trade_tradability_provider = Facts()
    provider._enable_localsim_broker = False
    provider._local_broker_factory = None
    provider._enable_miniqmt_submit = True
    case("production", type(provider).status, provider)
    batch = s.MiniQMTPreviewBatchSubmitResult(True, 0, 0, 0, (), False)
    case("batch", type(batch).to_dict, batch)
    case("diagnostics", s._miniqmt_reconciliation_diagnostic_adjustment_symbols, {})
    broken = Facts(status=spy("provider", ValueError("offline")))
    case("healthy", s._context_provider_status, Facts(status=spy("provider", {"ready": True})))
    case("broken", s._context_provider_status, broken)
    once = s.SimulationSchedulerRunOnceResult(
        day, "fixed", False, 2, (Facts(status="SUBMITTED"), Facts(status="OTHER"))
    )
    assert case("count", type(once).submitted_count.fget, once) == 1
    state = Facts(
        context_provider=broken,
        _miniqmt_quote_context_health=spy("health", {}),
        _miniqmt_quote_ingress_activation_health=spy("activation", {}),
        _b0_quote_v2_controller_factory=None,
        _timeout_seconds_from_env=spy("timeout", 5),
        _binding_tick_status=spy("tick", {}),
        _selection_inference_status=spy("selection", {}),
        _selection_inference_timeout_seconds=5,
        _selection_inference_shutdown=False,
        _selection_inference_lock=Lock(),
        _binding_tick_lock=Lock(),
        _effective_market_data_source_for_binding=spy("source", "fixed"),
    )
    with patch.object(s, "_context_provider_status", wraps=s._context_provider_status) as lookup:
        case("scheduler", lifecycle.status, state)
        lookup.assert_called_once_with(broken)
    assert [e[0] for e in events] == ["provider", "health", "activation", *["timeout"] * 4, "tick", "selection"]
    with patch.object(s, "canonical_json_sha256", wraps=s.canonical_json_sha256) as hashed:
        for size in (0, 100, 101):
            case(
                f"hash-{size}",
                lifecycle._bounded_kernel_product_failure_evidence,
                tuple({"schema_version": "v1", "index": i} for i in range(size)),
            )
        assert hashed.call_count == 4
    with patch.object(s, "monotonic_time", Facts(monotonic=spy("clock", 10.0))):
        for elapsed in (4.999, 5.0, 5.001):
            timing = {"expired_budget": "total" if elapsed >= 5 else None}
            entry = Facts(
                context={"id": "fixed"},
                started_at="09:30",
                started_monotonic=10 - elapsed,
                progress=Facts(snapshot=spy("snapshot", timing)),
                future=Facts(done=spy("done", False)),
                key="a",
                thread=Facts(is_alive=spy("alive", True)),
                timeout_seconds=5,
                timed_out=elapsed >= 5,
                result_queue=Facts(empty=spy("empty", elapsed < 5)),
            )
            state._selection_inference_inflight = state._binding_tick_inflight = {"a": entry}
            case(f"selection-{elapsed}", lifecycle._selection_inference_status, state)
            assert events[1] == "enter" and events[-1] == "exit"
            case(f"binding-{elapsed}", lifecycle._binding_tick_status, state)
            assert events[1] == "enter" and events[-1] == "exit"
            for error in (lifecycle._selection_inference_pending_error, lifecycle._selection_inference_timeout_error):
                case(f"{error.__name__}-{elapsed}", error, state, entry, elapsed_seconds=elapsed, timing=timing)

    run = Facts(
        run_id="r",
        trade_date=day,
        strategy_id="s",
        broker_backend=broker.MINIQMT_SIM,
        run_payload_json={},
        execution_plan_id=None,
        status=s.SimulationDailyRunStatus.FAILED_TERMINAL,
    )
    binding = Facts(
        binding_id="b",
        strategy_id="s",
        broker_backend=broker.LOCAL_SIM,
        binding_config_json={"metadata": {"nested": []}},
    )
    case("backoff", lifecycle._recovery_backoff_diagnostic, stage="tick", run=run, reason="wait", retry_entry={"a": []})
    case("failure", lifecycle._recovery_failure_diagnostic, stage="tick", exc=ValueError("bad"))
    proof = {"reason_code": "rejected", "status": "RUNTIME_IDENTITY_INVALID_TERMINAL"}
    for index, plan in enumerate((None, "p")):
        run.execution_plan_id = plan
        run.run_payload_json = {"miniqmt_preplan_unknown_reconciliation": proof}
        terminal = case(
            f"terminal-{index}",
            lifecycle._preplan_unknown_terminal_result,
            state,
            binding=binding,
            run=run,
            data_source="fixed",
        )
        assert (terminal is None) == bool(plan)
        case(
            f"proof-{index}",
            lifecycle._preplan_unknown_reconciliation_result,
            state,
            binding=binding,
            run=run,
            data_source="fixed",
            proof=proof,
        )
    case("broker", lifecycle._run_has_broker_side_effect_evidence, run)
    release = Facts(
        validation_evidence={"nested": []},
        release_id="old",
        manifest_sha256="A",
        execution_policy_version_id="v1",
        execution_policy_sha256="hash",
    )
    for trade_date in (day, date(2027, 1, 1)):
        options = dict(
            source_release=release, source_binding=binding, trade_date=trade_date, authoritative_manifest_sha256="B"
        )
        evidence = case(f"validation-{trade_date}", lifecycle._roll_forward_validation_evidence, **options)
        metadata = case(
            f"metadata-{trade_date}",
            lifecycle._roll_forward_binding_metadata,
            new_release=Facts(release_id="new"),
            **options,
        )
        assert evidence["nested"] is not release.validation_evidence["nested"]
        assert metadata["nested"] is not binding.binding_config_json["metadata"]["nested"]

    with patch.object(lifecycle, "_roll_forward_created_by", return_value="sentinel") as creator:
        assert case("class-patch", lifecycle._roll_forward_validation_evidence, **options)["source"] == "sentinel"
        creator.assert_called_once_with(binding.broker_backend)
    assert case("restored", lifecycle._roll_forward_validation_evidence, **options)["source"] != "sentinel"

    class Derived(lifecycle):
        @classmethod
        def _miniqmt_optional_nonnegative_counter(cls, *args, **kwargs):
            events.append("subclass")
            return super()._miniqmt_optional_nonnegative_counter(*args, **kwargs)

    source = "simulation_runtime_event_loop_tick_driver"
    driver = dict(
        schema_version="miniqmt_event_loop_tick_driver_v1",
        runtime_id="r",
        source=source,
        runtime_evidence=dict(
            runtime_id="r",
            source=source,
            submitted_child_count=0,
            rejected_child_count=0,
            pending_algo_count=0,
            trade_event_count=0,
        ),
        submitted_child_count=0,
        rejected_child_count=0,
        pending_algo_count=0,
        batch_results={},
    )
    for idx, payload in enumerate(({}, driver, dict(driver, source="conflict"), dict(driver, pending_algo_count=True))):
        case(f"driver-{idx}", Derived._validated_miniqmt_tick_driver_result, payload)
        if idx == 1:
            assert events == ["subclass"] * 7
    case("batches", lifecycle._validated_miniqmt_tick_driver_batch_results, {"batch_results": {" ": {}}})
    case("status", lifecycle._validated_miniqmt_tick_driver_batch_status, "invalid", field_path="status")
    row = dict(success=True, broker_called=True, intent_id="x", qmt_order_id="order", preflight={})
    case("rows", lifecycle._validated_miniqmt_tick_driver_result_rows, [row], field_path="rows")
    case("duplicate", lifecycle._miniqmt_tick_driver_parent_outcome_counts, [row, row], field_path="rows")
    for index, value in enumerate((None, True, -1, 1.25, "3", 0, 2, Decimal("2.00"))):
        case(f"optional-{index}", lifecycle._miniqmt_optional_nonnegative_counter, {"x": value}, "x", field_path="x")
        case(f"exact-{index}", lifecycle._validated_miniqmt_tick_driver_exact_counter, value, field_path="x")

    residual = {
        "qmt_batch_status": "PARTIAL",
        "qmt_batch_result": {
            "results": [
                {
                    "success": False,
                    "broker_called": False,
                    "preflight": {"errors": [{"code": "SKIPPED_INSUFFICIENT_CAPITAL"}]},
                }
            ]
        },
        "sync_after_submit": {"submit_result_gate": {"status": "SUCCEEDED", "terminal_capacity_residual": True}},
    }
    pending = dict(
        qmt_batch_id="a",
        qmt_batch_status="SUBMITTING",
        pending_intents=1,
        failed_intents=0,
        qmt_batch_result=dict(
            batch_id="a",
            batch_status="SUBMITTING",
            pending=1,
            failed=0,
            pending_child_trigger_count=1,
            runtime_evidence=dict(
                runtime_id="r",
                source="simulation_runtime_event_loop_submit",
                rejected_child_count=0,
                active_algo_count=1,
                pending_algo_count=1,
            ),
        ),
    )
    for index, payload in enumerate(
        (
            {},
            residual,
            pending,
            {"qmt_batch_id": "a", "qmt_batch_result": {"batch_id": "b", "runtime_evidence": {"source": "other"}}},
        )
    ):
        case(f"latest-{index}", lifecycle._latest_miniqmt_payload_evidence, payload, "submit_result_gate")
        for fn in (
            "_miniqmt_event_loop_pending_after_close",
            "_mini_qmt_event_loop_has_submitted_children",
            "_mini_qmt_batch_has_open_order_evidence",
            "_mini_qmt_batch_has_deferred_dependent_buy",
            "_mini_qmt_batch_has_retryable_buy_residual",
            "_mini_qmt_batch_has_noncompensating_residual",
            "_mini_qmt_batch_has_broker_side_effect_evidence",
            "_mini_qmt_batch_has_duplicate_order_remark",
            "_mini_qmt_event_loop_has_pending_algos",
            "_mini_qmt_batch_residual_summary",
            "_mini_qmt_batch_succeeded",
            "_miniqmt_pending_event_loop_evidence",
        ):
            value = case(f"{fn}-{index}", getattr(lifecycle, fn), payload)
            if fn == "_miniqmt_pending_event_loop_evidence":
                assert value["eligible"] == (index == 2)
        obs = case(f"capacity-{index}", lifecycle._miniqmt_capacity_residual_observability, payload)
        if index == 1:
            assert obs["capacity_residual_count"] == 1
        case(f"patch-{index}", lifecycle._miniqmt_capacity_residual_payload_patch, obs)
        run.run_payload_json = payload
        case(f"fields-{index}", lifecycle._miniqmt_capacity_residual_result_fields, run)

    bg = Facts(
        _thread=Facts(is_alive=spy("alive", True)),
        _lock=Lock(),
        _stop_event=Facts(is_set=spy("stop", False)),
        lifecycle_scheduler=Facts(status=spy("lifecycle", {})),
        _last_run_at=None,
        _last_result={},
        _last_blocking_result=None,
        _scheduler_loop_health_locked=spy("health", {}),
        _interval_seconds=5,
        _default_submit=False,
        _data_source="fixed",
        _data_source_policy=spy("policy", {}),
        _miniqmt_enabled=True,
        _limit=1,
        _trading_calendar_policy=spy("calendar", {}),
        _localsim_replay_lifecycle_owner=None,
        _active_loop_failure=None,
        _last_loop_failure=None,
        _last_successful_loop_tick_at=None,
        _loop_consecutive_failure_count=0,
        _loop_total_failure_count=0,
        _loop_total_success_count=0,
    )
    case("background", background.status, bg)
    assert events[0][0] == "lifecycle" and events[1] == "enter" and events[5] == "exit"
    case("health", background._scheduler_loop_health_locked, bg)
    bg._active_loop_failure = {"reason": "offline"}
    case("failure-health", background._scheduler_loop_health_locked, bg)
    case("blocked", background._result_has_blocking_evidence, {"summary": {"failed_count": "bad"}})
    assert covered == FROZEN.keys(), FROZEN.keys() - covered


class BaselineLoader(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def find_spec(self, fullname, path, target=None):
        assert fullname != MODULE + "_projections"
        if fullname == MODULE:
            return importlib.util.spec_from_file_location(fullname, ROOT / PATH, loader=self)

    def create_module(self, spec):
        return None

    def exec_module(self, module):
        exec(compile(baseline(), str(ROOT / PATH), "exec"), vars(module))


def child(side, output):
    sys.path.insert(0, str(ROOT))
    if side == "base":
        sys.meta_path.insert(0, BaselineLoader())
    with patch.object(threading.Thread, "start", side_effect=AssertionError("worker startup during import")):
        s = importlib.import_module(MODULE)
    assert sys.modules[MODULE] is s and Path(s.__file__).resolve() == ROOT / PATH
    if side == "base":
        assert MODULE + "_projections" not in sys.modules
    else:
        assert sys.modules[MODULE + "_projections"] is s._scheduler_projections
        assert Path(s._scheduler_projections.__file__).resolve() == (ROOT / PATH).with_name("scheduler_projections.py")
    with open(output, "wb") as stream:

        def reject(*args, **kwargs):
            raise AssertionError("external I/O or worker startup")

        class BusinessLog(logging.Handler):
            def emit(self, record):
                assert record.levelno < logging.ERROR
                stream.write(frame(["log", record.levelno, record.msg, tagged(record.args)]))

        logging.getLogger(MODULE).addHandler(BusinessLog())
        with (
            patch.object(threading.Thread, "start", reject),
            patch("socket.socket.connect", reject),
            patch("subprocess.Popen", reject),
            patch("importlib.metadata.version", return_value="1.0.0"),
        ):
            matrix(s, stream)
    if os.getenv("BANNER_CONTROL"):
        print("library v9.99", file=sys.stderr)


def trace(side, banner=False):
    with tempfile.TemporaryDirectory() as folder:
        output = Path(folder) / "frames.bin"
        env = dict(
            os.environ,
            PYTHONHASHSEED="0",
            PYTHONUTF8="1",
            TZ="UTC",
            LC_ALL="C",
            OPENBLAS_NUM_THREADS="1",
            OMP_NUM_THREADS="1",
            BANNER_CONTROL="1" if banner else "",
        )
        # Pipes with communicate() start reader threads on Windows. Keep diagnostics
        # in files so the runner works under the same no-worker boundary as the matrix.
        with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
            proc = subprocess.run(
                [sys.executable, "-B", __file__, side, str(output)], cwd=ROOT, env=env, stdout=stdout, stderr=stderr
            )
            stdout.seek(0)
            stderr.seek(0)
            diagnostics = stdout.read() + stderr.read()
        if proc.returncode:
            sys.stderr.buffer.write(diagnostics)
            proc.check_returncode()
        if banner:
            assert b"library v9.99" in diagnostics
        return output.read_bytes()


def records(data):
    offset = 0
    seen = set()
    while offset < len(data):
        size = struct.unpack_from(">I", data, offset)[0]
        offset += 4
        raw = data[offset : offset + size]
        assert len(raw) == size and raw.endswith(b"\n")
        item = json.loads(raw)
        if item[0] != "log":
            assert item[0] not in seen
            seen.add(item[0])
        yield item
        offset += size
    assert seen


def compare(left, right):
    if left != right:
        offset = next((i for i, (a, b) in enumerate(zip(left, right)) if a != b), min(len(left), len(right)))
        for a, b in zip(records(left), records(right), strict=True):
            if a != b:
                field = next(i for i, (x, y) in enumerate(zip(a, b)) if x != y)
                raise AssertionError(f"case={a[0]} offset={offset} record[{field}]")
    assert left == right


EXPECTED_TRACE_SHA256 = "7ec73f07091b1ede4d0ec034383ba0aec3d4f3a2dd2d33371c5ebd19969b24a5"
FIXTURE_SHA256 = "767a975e3eeb0393d65f3c79532e4ccaecc1f3515851992ad939882e01ac7d9e"
COUNT = 127
BYTE_LENGTH = 303594


def test_projection_structure():
    tree = restore_projections(ast.parse((ROOT / PATH).read_bytes()))
    if has_baseline():
        assert ast.dump(tree) == ast.dump(ast.parse(baseline()))


def has_baseline():
    assert os.getenv("BASE", BASE) == BASE
    if subprocess.check_output(["git", "rev-parse", "--is-shallow-repository"], cwd=ROOT).strip() == b"false":
        return True
    return subprocess.run(["git", "cat-file", "-e", BASE], cwd=ROOT).returncode == 0


def test_scheduler_projections():
    assert sys.version_info[:2] in SUPPORTED_PYTHON_VERSIONS
    assert digest((ROOT / "requirements.lock.txt").read_bytes()) == LOCK_SHA256
    fixture = next(node for node in ast.parse(Path(__file__).read_bytes()).body if getattr(node, "name", "") == "matrix")
    assert frozen_ast_digest(fixture) == FIXTURE_SHA256
    full = has_baseline()
    expected = trace("base") if full else trace("candidate")
    if full:
        compare(expected, trace("base", banner=True))
        compare(expected, trace("candidate"))
    compare(expected, trace("candidate", banner=True))
    rows = list(records(expected))
    assert len(rows) == COUNT and len(expected) == BYTE_LENGTH
    assert digest(expected) == EXPECTED_TRACE_SHA256
    print(f"base={BASE if full else 'frozen'} runner={RUNNER_VERSION} cases={COUNT} bytes={BYTE_LENGTH} sha256={digest(expected)}")
    for row in rows:
        print(row[0], row[1], digest(frame(row[2])), row[3][0], "runs=4" if full else "runs=2", "diff=0")
    for label in ("count", "schema_version"):
        mutated = json.loads(json.dumps(rows))
        if label == "count":
            next(row for row in mutated if row[0] == "count")[3][1] = 0
        else:
            schema = next(row for row in mutated if row[0] == "health")[3][1][0]
            assert schema[0][1] == label
            schema[1][1] = "v999"
        with pytest.raises(AssertionError, match="offset="):
            compare(expected, b"".join(map(frame, mutated)))

if __name__ == "__main__":
    child(*sys.argv[1:])
