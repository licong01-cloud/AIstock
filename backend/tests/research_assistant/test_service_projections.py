"""Offline #7716 projections oracle. Only baseline bytes supply the reference trace."""

from __future__ import annotations

import ast
import dataclasses
import hashlib
import importlib.abc
import importlib.metadata
import inspect
import json
import locale
import logging
import os
import struct
import io
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from decimal import Decimal
from enum import Enum
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

ROOT = Path(__file__).resolve().parents[3]
PATH = "backend/services/research_assistant/service.py"
MODULE = "backend.services.research_assistant.service"
LEAF = MODULE + "_projections"
BASE = "b2cb7c14e4d6e68bfa4e7b349ee4edac5d0c9498"
SOURCE_SHA256 = "2ac13c9e41a42627c10e7e7818b3e0c97cd8fe0702f737bf71b102d4fd4c63c1"
LOCK_SHA256 = "1d91f672cdca677f9bc73725517ebd9e1016b719c43ed5e1ef454f84fb316012"
CANONICAL_AST_SHA256 = "f7611295d05f93997498c010674da95ba841cc821da662fcacc016788f25dac1"
RUNNER_VERSION = 1
BASELINE_PYTHON = (3, 13, 5)
COUNT = 117
# CPython 3.12 profiles extra generator resumes. Pin the full trace from BASE
# for each interpreter so both versions still check every recorded call.
FROZEN_TRACES = {
    (3, 12): (205551, "aa6b1f912c7236ea2fdface6930c66045018e0ed3bbc376d8254adc393cc30d8"),
    (3, 13): (205033, "1cd666353d4af3dfbbeee237f80087c4d5b8dc2c65d2b431bdd183ee8aa491ee"),
}
FIXTURE_SHA256 = "216dd8e0922f0ae259526ea1b275464a172a70c3a5242f21a2fb459db0fb477e"
# First physical line (including decorators), owner, symbol, original definition digest.
MANIFEST = {
    1509: ("module", "_litellm_message_content", "9933f3a9fd12faaac5fa05892cc31d2de540eea085c279d69402ad387b44b99d"),
    1517: (
        "module",
        "_litellm_compatible_messages",
        "307ad7eaa9c660cc501d860a087339d69cd95b2642c7c52023bb6fe7ae2261ca",
    ),
    1556: ("module", "_attr_or_key", "c51cd235899f47a41eb11538ccc16a983138ebd80f188482b2537909cece88c1"),
    1562: ("module", "_parse_tool_arguments", "69373987afd77f9b8f48281edaa03093666c122a6235471de375c1ffd99a0ae8"),
    1577: ("module", "_parse_json_object", "d40b93d34fe18b0277abad06010219739637b81853d8adce7ba7bf2eef57972c"),
    1608: ("module", "_extract_litellm_tool_calls", "d2edd0fa2652eae1e7eefabce49ff8f249e46c8c8fa81739aff85635e5b7b218"),
    1639: (
        "module",
        "_extract_litellm_skill_calls",
        "801d1fb7de84f7adb542289c3c2f3e6082be3328bd35d2aa7c3504902922e4fb",
    ),
    1668: ("module", "_safe_jsonable", "a8700da8dfddfa607d050c4024cfe1a23c8af0e60afee1e45ac017c010c0504c"),
    1706: ("module", "_usage_field", "2558291bdedc92bbcc40538dd5655f6988ee7c7b46992c44ff7ca5fa954b1e10"),
    1713: ("module", "_as_nonnegative_int", "bb819dbfd87b7531207d4180ca92f12cabf5b9f9c601c519e08292dab02d5653"),
    1723: ("module", "_usage_detail_value", "92262922f6c60249fc2c13b3b904384a800531502f3cf7e6ea55b973811cd646"),
    1739: ("module", "_build_request_meta", "ec82d3bac7790216453a03e5f7c0a808a4699ee4776ea1149cdb3a9f471cd47b"),
    1748: ("module", "_build_response_meta", "e4d9db899997e0115e2de6a399fe17aa2f4e534e0c0598e720b5b41bca6b0fa6"),
    2501: (
        "ResearchAssistantService",
        "_exception_reason_code",
        "120529b08aa598a46b1f26678b92ff5fb6b337df25b7b0e8a6b749b2a195bacd",
    ),
    2523: (
        "ResearchAssistantService",
        "_tool_error_payload",
        "9421d4e6819aae8ce4c01b9397f32570430c472774f5318e3f54a39220f4d487",
    ),
    2536: (
        "ResearchAssistantService",
        "_normalize_tool_error_payload",
        "bcbeb5b8aa5ecbd2ce1b3ea99b8c871bd2afd6437ebb9e40586a4b111dd8b205",
    ),
    2563: (
        "ResearchAssistantService",
        "_render_tool_error_reply",
        "ccc002c2522d2c0952f46903351c5297329e9082909f137a2ef297fe539d877d",
    ),
    2577: (
        "ResearchAssistantService",
        "_render_chat_turn_error_reply",
        "95ad2a33436b568e104623c378653896e0ee173e32be06919a16619f8ea56c6d",
    ),
    2587: (
        "ResearchAssistantService",
        "_render_runtime_config_error_reply",
        "e3c947846982994337c70bde5d4f691218602d2c9944d66dd87a43aa16b09f3e",
    ),
    2658: (
        "ResearchAssistantService",
        "_tool_error_from_cards",
        "9e9b02c4dec850faeaf9fd2a4412a9e6b69fa486f8b94f4c866d8284f9bc6ead",
    ),
    2688: (
        "ResearchAssistantService",
        "_chat_turn_unexpected_error_payload",
        "3c8a08a4e9a7dc21b761c57e16aa79349714c50bf3b60e6f7bb9b99da799b626",
    ),
    2703: (
        "ResearchAssistantService",
        "_runtime_config_operator_action",
        "0517b4a50b9260142dcaf2a4916755553efd209ef8f28821c88aa6d71fa232ac",
    ),
    2707: (
        "ResearchAssistantService",
        "_capability_registry_operator_action",
        "97ee8295942442ca296ff49bd60a589733a5243760c46bc53ba85102b37b4580",
    ),
    2711: (
        "ResearchAssistantService",
        "_runtime_config_activation_metadata",
        "2045130afa34a3ba830421315419eea53f5eae893a21b91ed4012ae47df66c0c",
    ),
    2720: (
        "ResearchAssistantService",
        "_payload_for_runtime_config_error",
        "3536edd789f4f67b9694de4a16e687d206ef599e654a5028c741cc61d185b83d",
    ),
    2759: (
        "ResearchAssistantService",
        "_payload_for_capability_registry_mcp_refs_error",
        "aea6c12d002487073d5937624794f5237307cfb3474b121c4d97c736bde352ee",
    ),
    2800: (
        "ResearchAssistantService",
        "_payload_for_capability_registry_repair_error",
        "7670a006b87f3ffea934174925b8f4225bdbaad2bd8e2d813011260f279190b2",
    ),
    2829: (
        "ResearchAssistantService",
        "_chat_turn_config_error_payload",
        "0be58935bcbf47d9574e29a665e833fbc8299f5892deeb31af2dd8c329798106",
    ),
    4903: (
        "ResearchAssistantService",
        "_llm_usage_bucket_from_events",
        "1c6825bee9ac34c9d9227a62977eb3aea0e109a55818a126fff1013ebb46e149",
    ),
    4925: (
        "ResearchAssistantService",
        "_llm_usage_model_row",
        "20fc88581c2782265c482e0c4697f03cab0f157267987e0e5743474c4647397c",
    ),
    4945: (
        "ResearchAssistantService",
        "_compact_llm_usage_model_rows",
        "2fcb90a75337a95ecd4ed1c738619f82fde8a49d2c4d7d1082311d368556fd2b",
    ),
    4976: (
        "ResearchAssistantService",
        "_compact_llm_usage_time_series",
        "12bff18f67d995b7505ed0346f36a124d42795eb82d3ae2206ef7ca9710f999c",
    ),
    5014: (
        "ResearchAssistantService",
        "_llm_usage_status_counts",
        "f792a67a46731bbf593526ed4dc8659478728ea7e0b224350e5ca8d7c445ede6",
    ),
    5022: (
        "ResearchAssistantService",
        "_llm_usage_status_breakdown_from_report",
        "0717eab7a68c13a1171c49aaa588572881c658a30f953288de60dbadabccc77e",
    ),
    5047: (
        "ResearchAssistantService",
        "_llm_usage_rollup_status",
        "146717fbdcef11e950fe7dd48290969ef26720c781e708527a4e62558f179a3f",
    ),
    5181: (
        "ResearchAssistantService",
        "_llm_usage_summary_from_events",
        "4c345ecd3e772987fc72de9233e944e6808d44d31909afd1b4a523aae7420316",
    ),
    6123: (
        "ResearchAssistantService",
        "_conversation_title",
        "3f1b02c70859b49cba0e5d134d40a715b5dcff6a5d30d35a5bb5744ca113c51b",
    ),
    6127: (
        "ResearchAssistantService",
        "_public_conversation",
        "4abb10dad5d5c0619a2ad3ee0d73e6ca5b210d82df09e61295efb8799298f169",
    ),
    6140: (
        "ResearchAssistantService",
        "_public_conversation_message",
        "fe5c289869338c4f8606ded75fbab0a57298a92c14985c07bccada8e5529d15f",
    ),
    6168: (
        "ResearchAssistantService",
        "_public_task",
        "4b203f6d009e01bc82131115d14cc3cc193f4ee263534a44d6744b092d7e5064",
    ),
    6184: (
        "ResearchAssistantService",
        "_public_task_events",
        "f38e8c7799d3d2e6901c0051730ea3e000feb35812455d5ba6edbe5b234abc96",
    ),
    6199: (
        "ResearchAssistantService",
        "_public_chat_cards",
        "10a5ed03b4dbd53877f75e85bef52552d17b45a7fed717f01258700e00422d5e",
    ),
    6259: (
        "ResearchAssistantService",
        "_compact_chat_mcp_summary_result",
        "64945cf62217c0f1e69aa0d7057a16493d80255ebe941b895123eb3d0b50d100",
    ),
    6269: (
        "ResearchAssistantService",
        "_public_prompt_bundle",
        "7a397f54fbe5853a2c77b5334793c50d780841be08bc6b5a774bb9c2ae54b717",
    ),
    6332: (
        "ResearchAssistantService",
        "_context_pack_evidence_manifest",
        "855af006be1c0c2149c10573c17a5c0c81cbc09c1061e4f289d6b00d5374ec7f",
    ),
    8388: (
        "ResearchAssistantService",
        "_graph_context_tool_result",
        "cf0923d1e8317d0ab76023b8e71dccae9cc203086f1dd506ea192c841ebffa06",
    ),
    8426: (
        "ResearchAssistantService",
        "_react_grounding_card",
        "72c50811eb0717dc66d2133dde005d5ba336b4958c6bbe1d58b2e9c18045c605",
    ),
    8517: (
        "ResearchAssistantService",
        "_is_business_synthesis_summary",
        "81fde05870e75e5e0ad9cafff1d4c0607d5481234d6747124446d005405565eb",
    ),
    8525: (
        "ResearchAssistantService",
        "_contains_agentic_template_marker",
        "9a132702d05fad7558f6e1ff036c0851cef3f34b07a12f3e5a8c70fa2c40f1f1",
    ),
    8530: (
        "ResearchAssistantService",
        "_business_synthesis_failure_text",
        "fda2a07dc0cd21a246f3077686cd7543eca07c859964e975039f2c8d603f919a",
    ),
    8536: (
        "ResearchAssistantService",
        "_react_has_grounded_business_tool_execution",
        "8dacbb8785e87bc1daf5661911abe6b1c554660c4a078fc44eeea4cc0d742cb7",
    ),
    8569: (
        "ResearchAssistantService",
        "_strip_mcp_business_forbidden_marker_tokens",
        "23c8a1e963b9311001b46a1daff0aa6fa145edfd432d1025204f4936a8dabb52",
    ),
    8577: (
        "ResearchAssistantService",
        "_mcp_business_text_signal_count",
        "b024ea5e13bdbb88f461e29359a890b2eee388181d480d3ec6aea8b2d26a7b41",
    ),
    8581: (
        "ResearchAssistantService",
        "_mcp_business_line_has_substantive_residue",
        "88eec9f0fc47c3492ba6ee8a192916a4440249643496df1f796fda9ada805778",
    ),
    8589: (
        "ResearchAssistantService",
        "_clean_mcp_business_forbidden_markers",
        "dcfc75c770fee868def45e08e426eda958882a1a9a0716e14c3471a0c010e7e5",
    ),
    8637: (
        "ResearchAssistantService",
        "_mcp_business_cleaned_text_has_substance",
        "66358f8339810c391b2c911d58c61a8a4d3f8eb6e3600561e28fc10e6b82c647",
    ),
    8648: (
        "ResearchAssistantService",
        "_mcp_result_source_refs",
        "2b093dd9eff82436ff6a27221768d1245a6ba141c552161f128737eba7ebf256",
    ),
    8812: (
        "ResearchAssistantService",
        "_compact_mcp_summary_for_cards",
        "07a098e649e49f7559bb84038ca8b2e3ef1cce3f274d1a11bc1daeddbdac27d3",
    ),
    8830: (
        "ResearchAssistantService",
        "_mcp_executed_status_rail",
        "596cb8ac853e4a254597e75b0f8edc0b089e7458b1785030557d60f6a71a2f39",
    ),
    8841: (
        "ResearchAssistantService",
        "_dialogue_card_template",
        "967f6ec15e0620ec758ee1649bab5b798a0626c03f0bef00c730bcf5412ece45",
    ),
    8849: (
        "ResearchAssistantService",
        "_capability_cards",
        "cbd3e3c16085c3f982b073ba7338de121015590f3e24d26d48cfa16c81a66c8d",
    ),
    8864: (
        "ResearchAssistantService",
        "_status_rail",
        "cee71b3282746035f8fcd2060ae23e6c1002db2297874f2b42ef5e2c80a94953",
    ),
    8985: (
        "ResearchAssistantService",
        "_render_mcp_execution_reply",
        "4af42f0a2c20dd867d94131d601bb80f8ea6792f8a9ac5604203dc3a4815df36",
    ),
    8989: (
        "ResearchAssistantService",
        "_render_semantic_clarification_reply",
        "1b42a7a3de2981255f46c3e2378672dc3b0650d7d9753d17bc1763280122ba48",
    ),
    9007: (
        "ResearchAssistantService",
        "_humanize_business_identifier",
        "657a15f9ed2946f2a6d3c0aca279f17acb2ef116b47745fd9f998f268dbbf99f",
    ),
    9017: (
        "ResearchAssistantService",
        "_business_label_for_domain",
        "f52f8051210e54c5e4e7a847f3ef52096027176ada44cccfd44711fa9f71ba24",
    ),
    9023: (
        "ResearchAssistantService",
        "_friendly_field_label",
        "85e289ffb22128392f9081f8479df4e0daf0f80475da5814c82d2549ffc86357",
    ),
    9042: (
        "ResearchAssistantService",
        "_render_generic_business_item",
        "4b9817461fe857661b1bfd73e92cdcf6708b4b0099b50664aaff6eb8be5a7c5d",
    ),
    9121: (
        "ResearchAssistantService",
        "_render_generic_mcp_business_reply",
        "7ea7cccbcbf790e63c58f964403cf9c82b1c5f7489be2300efd544cbda0826dd",
    ),
    9147: (
        "ResearchAssistantService",
        "_is_insufficient_evidence_text",
        "9d938a2900904fe8124d1cb8f84444b335a97ed60f4377f3fab143118ba7ce15",
    ),
    9152: (
        "ResearchAssistantService",
        "_contains_mcp_business_forbidden_marker",
        "01e80a6d999a8a5b1f7144f178a457191883444ef9c211d108a384f423de0aed",
    ),
    9157: (
        "ResearchAssistantService",
        "_route_needs_concrete_target_hint",
        "034f6a52372f8fbe2845a10bb5dc07f56dcd5a9a56bd8fe400a1026052e277bb",
    ),
    9169: (
        "ResearchAssistantService",
        "_render_mcp_safe_preflight_reply",
        "aa4163e680a214b9f8790f71120320a094593820b2007399dededb9d5034555c",
    ),
    9204: (
        "ResearchAssistantService",
        "_render_skill_reuse_preflight_reply",
        "5b9a47f0f74137eda288a58d9650abb8704ac9156650e9f4dd11ea38b6b9be13",
    ),
    9221: (
        "ResearchAssistantService",
        "_render_qe_draft_safe_reply",
        "6c6622cdcb8ce53bfeef9f2770111e28c0f4fdde9729463fc56b364290e23c3e",
    ),
    9248: (
        "ResearchAssistantService",
        "_render_react_execution_fallback_reply",
        "8d6fffda67619a710a000f0eedddcd112f0e3f04cced8abdaac6fae594a572d1",
    ),
    9252: (
        "ResearchAssistantService",
        "_strip_assistant_tool_choice_markup",
        "cf613b904853413cce1936a8e84f5d9d771451059887ea55c6d19b732e8cf00b",
    ),
    9257: (
        "ResearchAssistantService",
        "_should_render_mcp_route_reply",
        "ef0159534749e31033954521d700babe5f45a31edc4a015374ecfb2f1ef5eb52",
    ),
    9278: (
        "ResearchAssistantService",
        "_render_mcp_route_reply",
        "ebbc114f3a85baf08ffef0c597e12d5182c80a76c8e1f89a4f7784f4b4bc1de9",
    ),
    9298: (
        "ResearchAssistantService",
        "_render_mcp_tool_catalog_reply",
        "a6d82312d600909a78cbdc078f11057ec1a63e5334a5fc771c25c970152572bb",
    ),
}


def structural_digest(node):
    # ast.dump changed empty-list formatting in 3.13. Retain every field, excluding source locations.
    def canonical(value):
        if isinstance(value, ast.AST):
            return [type(value).__name__, [(key, canonical(item)) for key, item in ast.iter_fields(value)]]
        if isinstance(value, list):
            return [canonical(item) for item in value]
        return repr(value)

    return hashlib.sha256(json.dumps(canonical(node), separators=(",", ":")).encode()).hexdigest()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def baseline():
    shallow = subprocess.check_output(["git", "rev-parse", "--is-shallow-repository"], cwd=ROOT).strip()
    if shallow == b"true" and subprocess.run(["git", "cat-file", "-e", BASE], cwd=ROOT, capture_output=True).returncode:
        return None
    data = subprocess.check_output(["git", "show", f"{BASE}:{PATH}"], cwd=ROOT)
    assert sha(data) == SOURCE_SHA256
    return data


class BaselineLoader(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def find_spec(self, fullname, path, target=None):
        if fullname == LEAF:
            raise AssertionError("baseline imported candidate projections")
        if fullname == MODULE:
            return importlib.util.spec_from_file_location(fullname, ROOT / PATH, loader=self)

    def exec_module(self, module):
        source = self.data
        assert source
        exec(compile(source, module.__file__, "exec"), vars(module))


def encode(value):
    if isinstance(value, Enum):
        return ["enum", type(value).__name__, encode(value.value)]
    if value is None or isinstance(value, (str, bool, int)):
        return [type(value).__name__, value]
    if isinstance(value, float):
        return ["float", struct.pack(">d", value).hex()]
    if isinstance(value, bytes):
        return ["bytes", value.hex()]
    if isinstance(value, Decimal):
        return ["Decimal", str(value)]
    if isinstance(value, date):
        return [type(value).__name__, value.isoformat(), str(getattr(value, "tzinfo", None))]
    if isinstance(value, BaseException):
        return [
            "error",
            type(value).__name__,
            encode(value.args),
            encode(value.__context__),
            encode(value.__cause__),
            encode(vars(value)),
        ]
    if isinstance(value, dict):
        return ["dict", [[encode(k), encode(v)] for k, v in value.items()]]
    if isinstance(value, (list, tuple, set)):
        items = [encode(v) for v in value]
        return [type(value).__name__, sorted(items, key=json_bytes) if isinstance(value, set) else items]
    if isinstance(value, (SimpleNamespace, Probe)) or dataclasses.is_dataclass(value):
        return [type(value).__name__, encode(vars(value))]
    raise TypeError(type(value).__name__)


def json_bytes(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode() + b"\n"


class Probe:
    def __init__(self, protocol):
        self.protocol = protocol

    def model_dump(self):
        if self.protocol == "model":
            return {"model": 3}
        raise ValueError("no model")

    def dict(self):
        if self.protocol == "dict":
            return {"dict": 5}
        raise ValueError("no dict")

    def isoformat(self):
        if self.protocol == "iso":
            return "2026-12-31"
        raise ValueError("no iso")

    def __repr__(self):
        return "Probe(unsupported)"


def fixtures(s):
    call = s.McpToolCall("local", "read", {"code": "\u4e2d\u6587"}, "id1")
    skill = s.SkillFunctionCall("s", "skill", {}, "id2", "learn")
    registry = {"query": {"server_key": "local", "tool_name": "read"}, "learn": {"kind": "skill", "skill_id": "s"}}
    message = {
        "role": "tool",
        "content": "\u6570\u636e\n\u03b2",
        "content_json": {"schema_version": "v3"},
        "tool_calls": [
            {"function": {"name": "query", "arguments": '{"x":1}'}},
            SimpleNamespace(function=SimpleNamespace(name="learn", arguments={"v": 2})),
            {"function": {"name": "missing"}},
        ],
    }
    route = {"server_key": "local", "tool_name": "read", "domain": "research", "status": "succeeded"}
    failure = s.McpToolResult(
        "local",
        "read",
        "failed",
        error_json={"reason_code": "tool_execution_error", "recoverable_catalog_rejection": True},
    )
    success = s.McpToolResult("local", "read", "ok", executed=True)
    react = SimpleNamespace(
        tool_calls=[call, call],
        tool_results=[failure, success],
        iterations=2,
        stopped_reason="done",
        evidence_guard=SimpleNamespace(allowed=True, reason="ok", source_count=1, as_of_count=1),
    )
    events = [
        {
            "model": m,
            "prompt_tokens": 2,
            "completion_tokens": n,
            "total_tokens": n + 2,
            "usage_status": "recorded",
            "cost_status": "unavailable",
            "total_cost_usd": 0.02,
        }
        for m, n in zip(["A", "B", "C"], [0, 2, 2], strict=True)
    ]
    stamp = datetime(2026, 12, 31, 23, tzinfo=timezone.utc)
    error = {"reason_code": "unavailable", "message": "\u5931\u8d25\nerror", "error": {"code": "bad"}}
    cards = {
        "schema_version": "v7",
        "intent_type": "qa",
        "secret": "hidden",
        "tool_error": error,
        "safety": {"allowed": False},
        "status_rail": ["\u68c0\u67e5", "\u5b8c\u6210"],
    }
    text = "\u7814\u7a76 A\u80a1\n<assistant_tool_choice>\u9009\u62e9</assistant_tool_choice>\n\u4e8b\u5b9e 3.0\n"
    values = dict(
        value={"usage": [1, None]},
        messages=[message, {"role": "user", "content": "\u4f60\u597d"}],
        key="unknown_key",
        arguments='{"\u80a1\u7968":"A"}',
        text=text,
        message=message,
        registry=registry,
        usage={"prompt_tokens": 0, "details": {"n": -1}},
        detail_key="details",
        tools=[{}],
        content=text,
        tool_calls=[call],
        skill_calls=[skill],
        exc=ValueError("invalid"),
        call=call,
        server_key="local",
        tool_name="read",
        stage="execution",
        error=error,
        cards=cards,
        activation={"source_id": "run-01"},
        capability_key="cap",
        capability_id="id",
        actual_type="int",
        detail="bad",
        source="fixture",
        bucket_start=stamp,
        granularity="hour",
        model="A",
        items=events,
        rows=events,
        limit_models=2,
        time_series=[{"bucket_start": stamp.isoformat(), **event} for event in events],
        kept_models={"B"},
        events=events,
        field="usage_status",
        counts={"recorded": 1},
        conversation={"title": "test", "secret": "hidden"},
        task={"task_id": "task"},
        bundle={"prompt_bundle_id": "p", "phase": "chat", "checksum": "a1"},
        context_pack={"source_refs": ["r"]},
        graph_context={"relation_refs": ["r"]},
        react_result=react,
        summary={"response_mode": "summary", "result": {"value": 3}},
        react_active=True,
        react_card={"executed_tools": [route]},
        react_guard={"allowed": True, "reason": "ok"},
        line=text,
        summary_result={"source_refs": ["r"]},
        tool_event=route,
        dialogue_intent=s.DialogueIntent.STATUS_QUERY,
        intent_config={},
        capabilities=[{"capability_key": "cap"}],
        capability_keys={"cap"},
        mode="analysis",
        execution=route,
        route=route,
        item={"price": 2, "unknown_key": 3},
        domain="research",
        route_or_execution=route,
        preflight={},
        skill_reuse={},
        raw_text=text,
        mode_decision=s.ModeDecision(
            s.DialogueMode.ANALYSIS, s.DialogueIntent.STATUS_QUERY, 0.9, "test", True, "read_only", False, False, True
        ),
        catalog={"tools_by_server": {"local": [route]}},
    )
    overrides = {
        24: {
            "exc": s.RuntimeConfigCapabilityValidationError(
                index=0, capability_key="cap", field="tools", actual_type="int", detail="bad"
            )
        },
        27: {"exc": s.ResearchAssistantRuntimeConfigInvalidError(error)},
        36: {"message": text},
        64: {"value": "local_data_list"},
        65: {"route": "local/read"},
        66: {"key": "unmapped_field"},
    }
    cls = s.ResearchAssistantService
    for index, (owner, name, _) in enumerate(MANIFEST.values()):
        function = getattr(s if owner == "module" else cls, name)
        params = inspect.signature(function).parameters.values()
        inputs = values | overrides.get(index, {})
        args, kwargs = [], {}
        for param in params:
            if param.default is not inspect.Parameter.empty:
                continue
            if param.kind == param.VAR_POSITIONAL:
                args.extend(["n", "prompt_tokens"])
            elif param.kind == param.KEYWORD_ONLY:
                kwargs[param.name] = inputs[param.name]
            else:
                args.append(inputs[param.name])
        yield name, function, args, kwargs
    yield "diagnostics", cls._public_chat_cards, (cards,), {"developer_diagnostics": True}
    yield "denied", cls._react_grounding_card, (SimpleNamespace(**(vars(react) | {"tool_results": [failure]})),), {}
    yield "marker", cls._clean_mcp_business_forbidden_markers, ("Evidence: source=test\n\u6570\u636e 3.5\n\u4e8b\u5b9e",), {}
    for index, samples in {
        1: [([],)],
        2: [(SimpleNamespace(x=None), "x", 4), ({}, "x", 4)],
        3: [("",), ("{invalid",), ({"x": []},), ("[2]",), (None,)],
        4: [('prefix ```json\n{"\u7248\u672c":"v2"}\n```',), ("{bad",), (None,)],
        7: [(Probe("model"),), (Probe("dict"),), (Probe("iso"),), (Probe("fallback"),), (stamp,), ({"a": (1, 2)},)],
        9: [(-4,), (None,), (0,), ("oops",)],
        13: [(KeyError("approved capability not found for tool"),)],
        27: [(s.ResearchAssistantRuntimeConfigInvalidError({"reason_code": "nested", "error": error}),)],
        28: [([], stamp, "day")],
        30: [([{"model": "A"}, {"model": "B"}, {"model": "C"}], 2)],
        35: [([],)],
        37: [(None,)],
        41: [({},)],
        45: [({},)],
        43: [({},)],
        31: [([{}], set(), "day")],
        48: [("\u5b9e\u6d4b\u7ed3\u679c\nAction: query",)],
        54: [("\u4e2d\u6587\nEnglish\n\n" + "server_key=local",)],
        67: [(None,)],
    }.items():
        owner, name, _ = list(MANIFEST.values())[index]
        for args in samples:
            yield name, getattr(s if owner == "module" else cls, name), args, {"model": "B"} if index == 28 else {}


def run_case(name, function, args, kwargs):
    inputs = (args, kwargs)
    before = encode(inputs)
    calls = []
    logs = []

    # Facade entries already trace each dispatch. Attribute nested comprehensions
    # and closures to their original owner even after the implementation moves.
    def profile(frame, event, arg):
        if event != "call":
            return
        module = frame.f_globals["__name__"]
        qualified = frame.f_code.co_qualname
        if module == MODULE:
            calls.append(qualified)
        elif module == LEAF and ".<locals>." in qualified:
            outer, suffix = qualified.split(".<locals>.", 1)
            owner, symbol = outer.removeprefix("_impl_").split("__", 1)
            original = symbol if owner == "module" else owner + "." + symbol
            calls.append(original + ".<locals>." + suffix)

    def record(log):
        logs.append((log.levelno, log.msg, log.args))

    handler = logging.Handler()
    handler.emit = record
    logger = logging.getLogger(MODULE)
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    try:
        sys.setprofile(profile)
        try:
            result = function(*args, **kwargs)
        except (ValueError, TypeError, AttributeError, KeyError) as error:
            result = error
        finally:
            sys.setprofile(None)
    finally:
        logger.removeHandler(handler)
    assert before == encode(inputs), name
    assert calls, name
    assert all(level < logging.ERROR for level, _, _ in logs)
    return [name, before, encode(result), encode(inputs), encode(calls), encode(logs)]


def runner(side):
    # Duplicate the binary channel before redirecting even native initialization banners.
    output = os.fdopen(os.dup(1), "wb")
    os.dup2(2, 1)
    locale.setlocale(locale.LC_ALL, "C")
    sys.path.insert(0, str(ROOT))
    if side == "base":
        loader = BaselineLoader()
        loader.data = baseline()
        sys.meta_path.insert(0, loader)
    else:
        assert side == "head"

    def offline(event, args):
        if event == "socket.connect" and sys._getframe(1).f_code.co_name == "_fallback_socketpair":
            return
        if event in {"socket.connect", "socket.getaddrinfo", "sqlite3.connect", "subprocess.Popen"}:
            raise AssertionError(event)

    sys.addaudithook(offline)
    with (
        patch.object(importlib.metadata, "version", return_value="1.0.0"),
        patch("subprocess.run", side_effect=git_output),
    ):
        from backend.services.research_assistant import service as s

    s.SERVICE_LOADED_SOURCE_SHA256 = SOURCE_SHA256
    s.SERVICE_LOADED_AT = "2026-12-31T00:00:00+00:00"
    assert s is sys.modules[MODULE] and Path(s.__file__).resolve() == ROOT / PATH
    if side == "head":
        assert Path(sys.modules[LEAF].__file__).resolve() == (ROOT / PATH).with_name("service_projections.py")
    else:
        assert LEAF not in sys.modules
    for index, case in enumerate(fixtures(s)):
        body = json_bytes([index, *run_case(*case)])
        output.write(struct.pack(">I", len(body)) + body)
    output.close()


def git_output(command, **options):
    if command[0] != "git":
        raise AssertionError(command[0])
    return subprocess.CompletedProcess(command, 0, BASE, "")


def capture(side, banner=False):
    env = {key: os.environ[key] for key in ("PATH", "SystemRoot", "TEMP", "TMP", "WINDIR") if key in os.environ}
    env.update(PYTHONHASHSEED="0", PYTHONUTF8="1", TZ="UTC", LC_ALL="C", LANG="C")
    proc = subprocess.run(
        [sys.executable, "-B", __file__, side, str(int(banner))],
        cwd=ROOT,
        env=env,
        capture_output=True,
        timeout=120,
    )
    assert proc.returncode == 0 and b"ERROR:" not in proc.stderr, proc.stderr.decode(errors="replace")[-1500:]
    assert (b"version banner 99" in proc.stderr) == banner
    assert b"Traceback (most recent call last)" not in proc.stderr, proc.stderr[-500:]
    assert proc.stdout
    return proc.stdout


if __name__ == "__main__":
    if sys.argv[2] == "1":
        print("version banner 99", file=sys.stderr)
    runner(sys.argv[1])


def frames(data):
    stream = io.BytesIO(data)
    records = {}
    while size := stream.read(4):
        (length,) = struct.unpack(">I", size)
        raw = stream.read(length)
        assert raw.endswith(b"\n") and len(raw) == length
        case = json.loads(raw)
        assert case[0] == len(records) and case[0] not in records
        assert json_bytes(case) == raw
        records[case[0]] = case
    assert len(records) == COUNT
    assert [row[1] for row in list(records.values())[:80]] == [row[1] for row in MANIFEST.values()]
    return records


def fixture_hash(data):
    return sha(json_bytes([record[:3] for record in frames(data).values()]))


def verify_frozen(data):
    assert fixture_hash(data) == FIXTURE_SHA256
    assert (len(data), sha(data)) == FROZEN_TRACES[sys.version_info[:2]]


def first_difference(a, b):
    for index, (left, right) in enumerate(zip(a, b)):
        if left != right:
            return index
    return min(len(a), len(b))


def compare(left, right):
    if left == right:
        return
    expected, actual = frames(left), frames(right)
    index = next(i for i in expected if expected[i] != actual[i])
    path = []
    a, b = expected[index], actual[index]
    while isinstance(a, list) and isinstance(b, list) and a != b:
        slot = first_difference(a, b)
        path.append(slot)
        if slot == min(len(a), len(b)):
            break
        a, b = a[slot], b[slot]
    raise AssertionError(f"case={index}/{expected[index][1]} offset={first_difference(left, right)} path={path}")


def test_parity():
    assert RUNNER_VERSION == 1 and BASELINE_PYTHON == (3, 13, 5)
    assert sys.version_info[:2] in FROZEN_TRACES
    lock = (ROOT / "requirements.lock.txt").read_bytes().replace(b"\r\n", b"\n")
    assert sha(lock) == LOCK_SHA256
    reference = None
    if baseline() is not None:
        reference = capture("base")
        compare(reference, capture("base", True))
        verify_frozen(reference)
    head = capture("head")
    compare(head, capture("head", True))
    if reference is not None:
        compare(reference, head)
    verify_frozen(head)
    print(
        f"baseline={'full' if reference else 'shallow-frozen'} python={sys.version.split()[0]} "
        f"cases={COUNT} bytes={len(head)} sha256={sha(head)} diff=none"
    )
    for old, new in [
        (b"research_assistant_react_grounding_v1", b"research_assistant_react_grounding_v2"),
        (b"tool_execution_error", b"tool_execution_other"),
    ]:
        changed = head.replace(old, new, 1)
        with pytest.raises(AssertionError, match="case="):
            compare(head, changed)
        with pytest.raises(AssertionError):
            verify_frozen(changed)


class RestoreNames(ast.NodeTransformer):
    def visit_Attribute(self, node):
        if isinstance(node.value, ast.Name) and node.value.id == "_origin":
            assert isinstance(node.ctx, ast.Load)
            return ast.Name(id=node.attr, ctx=node.ctx)
        return self.generic_visit(node)

    def visit_Name(self, node):
        assert node.id != "_origin"
        return node


def definitions(tree):
    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            yield ("module", node.name), node
        if isinstance(node, ast.ClassDef):
            for member in node.body:
                if isinstance(member, ast.FunctionDef):
                    yield (node.name, member.name), member


def test_reconstructed_module():
    tree = ast.parse((ROOT / PATH).read_bytes())
    leaf = ast.parse((ROOT / PATH).with_name("service_projections.py").read_bytes())
    assert ast.get_docstring(leaf)
    assert all(isinstance(n, ast.FunctionDef) for n in leaf.body[1:])
    assert len(leaf.body) == 81 and len(MANIFEST) == 80
    for statement in ["import sys as _sys", "from . import service_projections as _projections"]:
        matches = [n for n in tree.body if ast.dump(n) == ast.dump(ast.parse(statement).body[0])]
        assert len(matches) == 1
        tree.body.remove(matches[0])
    # timedelta is still part of the original import surface, now an explicit re-export.
    imports = [
        a
        for n in tree.body
        if isinstance(n, ast.ImportFrom) and n.module == "datetime"
        for a in n.names
        if a.name == "timedelta"
    ]
    assert len(imports) == 1 and imports[0].asname == "timedelta"
    imports[0].asname = None
    exported = dict(definitions(tree))
    original = baseline()
    if original:
        original_defs = dict(definitions(ast.parse(original)))
    for (line, (owner, name, expected)), impl in zip(MANIFEST.items(), leaf.body[1:], strict=True):
        facade = exported[owner, name]
        if original:
            base = original_defs[owner, name]
            assert (base.decorator_list or [base])[0].lineno == line
            assert structural_digest(base) == expected
        assert impl.name == f"_impl_{owner}__{name}"
        assert not impl.decorator_list and not impl.returns and not ast.get_docstring(impl)
        arguments = facade.args
        regular = [a.arg for a in arguments.args]
        if arguments.vararg:
            regular.append("*" + arguments.vararg.arg)
        named = [a.arg for a in arguments.kwonlyargs]
        signature = ["_origin", "/", *regular]
        if named and not arguments.vararg:
            signature.append("*")
        signature.extend(named)
        expected_args = ast.parse(f"def f({', '.join(signature)}): pass").body[0].args
        assert ast.dump(impl.args) == ast.dump(expected_args)
        forwarded = ["_sys.modules[__name__]", *regular, *(f"{key}={key}" for key in named)]
        expected_return = ast.parse(f"return _projections.{impl.name}({', '.join(forwarded)})").body[0]
        start = int(bool(ast.get_docstring(facade)))
        assert len(facade.body) == start + 1
        assert ast.dump(facade.body[-1]) == ast.dump(expected_return)
        facade.body[start:] = [RestoreNames().visit(n) for n in impl.body]
        assert structural_digest(facade) == expected, name
    assert structural_digest(tree) == CANONICAL_AST_SHA256
    if original:
        assert ast.dump(tree) == ast.dump(ast.parse(original))


def test_legacy_entry_points_and_signatures():
    from backend.services.research_assistant import ResearchAssistantService, service
    from backend.services.research_assistant import service_projections as projections

    assert ResearchAssistantService is service.ResearchAssistantService
    for (owner, name, _), case in zip(MANIFEST.values(), list(fixtures(service))[:80], strict=True):
        target = service if owner == "module" else ResearchAssistantService
        descriptor = vars(target)[name]
        function = descriptor if owner == "module" else descriptor.__func__
        expected_name = name if owner == "module" else owner + "." + name
        assert (function.__module__, function.__qualname__) == (MODULE, expected_name)
        assert inspect.signature(function).return_annotation == function.__annotations__["return"]
        symbol = f"_impl_{owner}__{name}"
        delegate = getattr(projections, symbol)
        _, invoke, args, kwargs = case
        with patch.object(projections, symbol, wraps=delegate) as spy:
            invoke(*args, **kwargs)
            # Recursive calls are separate facade invocations.
            assert spy.call_count == (4 if name == "_safe_jsonable" else 1)
            assert spy.call_args.args[0] is service


def test_original_lookups_and_restoration():
    from backend.services.research_assistant import service as s

    cls = s.ResearchAssistantService
    message = {"tool_calls": [{"function": {"name": "query", "arguments": "{}"}}]}
    registry = {"query": {"server_key": "local", "tool_name": "read"}}
    for key in ("_attr_or_key", "_parse_tool_arguments"):
        original = getattr(s, key)
        with patch.object(s, key, wraps=original) as spy:
            assert s._extract_litellm_tool_calls(message, registry)
            assert spy.call_count == (5 if key == "_attr_or_key" else 1)
        assert getattr(s, key) is original
        assert s._extract_litellm_tool_calls(message, registry)[0].payload_json == {}
    recursive = s._safe_jsonable
    with patch.object(s, "_safe_jsonable", wraps=recursive) as spy:
        assert recursive({"x": [1, 2]}) == {"x": [1, 2]}
        assert spy.call_count == 3
    assert recursive is s._safe_jsonable
    with patch.object(cls, "_friendly_field_label", return_value="patched") as label:
        assert "patched" in cls._render_generic_business_item({"title": "\u4e2d\u6587"})
        label.assert_called_once_with("title")
    assert "patched" not in cls._render_generic_business_item({"title": "\u4e2d\u6587"})

    class Child(cls):
        pass

    call = s.McpToolCall("local", "read")
    error = ValueError("bad")
    with patch.object(Child, "_exception_reason_code", return_value="custom") as reason:
        assert Child._tool_error_payload(call, error, stage="test")["reason_code"] == "custom"
        reason.assert_called_once_with(error, server_key="local", tool_name="read")
    assert Child._tool_error_payload(call, error, stage="test")["reason_code"] == "tool_execution_error"


def test_interleaved_reads_and_aliases():
    from backend.services.research_assistant import service as s

    cls = s.ResearchAssistantService
    cases = list(fixtures(s))[:80]
    before = [encode((args, kwargs)) for _, _, args, kwargs in cases]

    def replay(case):
        _, func, args, kwargs = case
        return encode(func(*args, **kwargs))

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(replay, case) for case in cases * 2]
        results = [f.result() for f in futures]
    assert results[:80] == results[80:]
    assert [encode((args, kwargs)) for _, _, args, kwargs in cases] == before
    payload = {"x": []}
    copied = s._parse_tool_arguments(payload)
    assert copied is not payload and copied["x"] is payload["x"]
    result = cases[46][2][0]
    card = cls._react_grounding_card(result)
    assert card["tool_errors"][0] is not result.tool_results[0].error_json
    assert card["tool_errors"][0]["diagnostic_only"] is True
    assert cls._chat_turn_config_error_payload(cases[27][2][0]) is not cases[27][2][0].error_payload
