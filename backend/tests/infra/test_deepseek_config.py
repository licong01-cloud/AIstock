from __future__ import annotations

import contextlib
import asyncio
import importlib
import sys
from types import SimpleNamespace

import pytest

from backend.infra import deepseek_config
from backend.infra.deepseek_config import (
    DEFAULT_DEEPSEEK_MODEL,
    DeepSeekConfigError,
    redact_secret_text,
    resolve_deepseek_config,
    enforce_deepseek_model_policy,
)


def test_env_credentials_take_priority(monkeypatch):
    monkeypatch.setenv("DEEPSEEK_API_KEY", "sk-env-secret-123456")
    monkeypatch.setenv("DEEPSEEK_BASE_URL", "https://env.deepseek.test")
    monkeypatch.setattr(
        deepseek_config,
        "_read_aistock_env",
        lambda: {
            "DEEPSEEK_API_KEY": "sk-config-secret-123456",
            "DEEPSEEK_BASE_URL": "https://config.deepseek.test",
        },
    )

    resolved = resolve_deepseek_config()

    assert resolved.model == DEFAULT_DEEPSEEK_MODEL
    assert resolved.api_key == "sk-env-secret-123456"
    assert resolved.base_url == "https://env.deepseek.test"
    assert resolved.as_safe_dict() == {
        "model": DEFAULT_DEEPSEEK_MODEL,
        "base_url": "https://env.deepseek.test",
        "credential_source": "env:DEEPSEEK_API_KEY",
        "api_base_source": "env:DEEPSEEK_BASE_URL",
        "has_api_key": True,
    }


def test_aistock_env_fallback(monkeypatch):
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    monkeypatch.delenv("DEEPSEEK_BASE_URL", raising=False)
    monkeypatch.setattr(
        deepseek_config,
        "_read_aistock_env",
        lambda: {
            "DEEPSEEK_API_KEY": "sk-config-secret-123456",
            "DEEPSEEK_BASE_URL": "https://config.deepseek.test",
        },
    )

    resolved = resolve_deepseek_config()

    assert resolved.api_key == "sk-config-secret-123456"
    assert resolved.base_url == "https://config.deepseek.test"
    assert resolved.credential_source == "aistock_config:backend.config_manager_compat"


def test_db_config_fallback(monkeypatch):
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    monkeypatch.delenv("DEEPSEEK_BASE_URL", raising=False)
    monkeypatch.setattr(deepseek_config, "_read_aistock_env", lambda: {})

    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def execute(self, *_args, **_kwargs):
            return None

        def fetchone(self):
            return (
                "https://db.deepseek.test",
                "sk-db-secret-123456",
                "DEEPSEEK_API_BASE",
                "DEEPSEEK_API_KEY",
                "https://provider.deepseek.test",
            )

    class FakeConn:
        def cursor(self):
            return FakeCursor()

    @contextlib.contextmanager
    def fake_get_conn():
        yield FakeConn()

    resolved = resolve_deepseek_config(get_conn_fn=fake_get_conn)

    assert resolved.api_key == "sk-db-secret-123456"
    assert resolved.base_url == "https://db.deepseek.test"
    assert resolved.credential_source == "aistock_config:aistock_llm_api_configs"


def test_missing_key_fails_closed(monkeypatch):
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    monkeypatch.delenv("DEEPSEEK_BASE_URL", raising=False)
    monkeypatch.setattr(deepseek_config, "_read_aistock_env", lambda: {})

    @contextlib.contextmanager
    def fake_get_conn():
        class FakeConn:
            def cursor(self):
                raise AssertionError("DB should not be reached in this fixture")

        yield FakeConn()

    with pytest.raises(DeepSeekConfigError):
        resolve_deepseek_config(get_conn_fn=fake_get_conn)


def test_safe_summary_and_redaction_do_not_leak_secrets():
    text = (
        "Authorization: Bearer sk-secret-1234567890 "
        "DEEPSEEK_API_KEY=sk-another-secret-123456 "
        "postgresql://user:pass@localhost:5432/aistock "
        "GITHUB_TOKEN=ghp_abcdefghijklmnopqrstuvwxyz"
    )

    redacted = redact_secret_text(text)

    assert "sk-secret" not in redacted
    assert "sk-another" not in redacted
    assert "user:pass" not in redacted
    assert "ghp_" not in redacted
    assert "<redacted" in redacted


@pytest.mark.parametrize("selected,expected", [
    ("deepseek-v4-pro", "deepseek-v4-flash"),
    (" 'DeepSeek-V4-Pro' ", "deepseek-v4-flash"),
    ("deepseek-pro", "deepseek-v4-flash"),
    ("deepseek-v5-pro-20270101", "deepseek-v4-flash"),
    ("deepseek/deepseek-v4-pro", "deepseek/deepseek-v4-flash"),
    ("openrouter/deepseek/deepseek-v4-pro:online", "openrouter/deepseek/deepseek-v4-flash"),
    ("deepseek-v4-flash", "deepseek-v4-flash"),
    ("deepseek/deepseek-chat", "deepseek/deepseek-chat"),
    ("deepseek-reasoner", "deepseek-reasoner"),
    ("openai/o3-pro", "openai/o3-pro"),
    ("siliconflow/Qwen/Qwen3-Embedding-8B", "siliconflow/Qwen/Qwen3-Embedding-8B"),
])
def test_model_policy_is_precise_and_idempotent(selected, expected):
    assert enforce_deepseek_model_policy(selected) == expected
    assert enforce_deepseek_model_policy(expected) == expected


def test_default_and_explicit_override_resolve_to_flash(monkeypatch):
    monkeypatch.setenv("DEEPSEEK_API_KEY", "dummy-test-key")
    monkeypatch.setattr(deepseek_config, "_read_aistock_env", lambda: pytest.fail("credential file read"))
    assert DEFAULT_DEEPSEEK_MODEL == "deepseek-v4-flash"
    assert deepseek_config.DEFAULT_DEEPSEEK_LITELLM_MODEL == "deepseek/deepseek-v4-flash"
    assert resolve_deepseek_config(model="deepseek-v4-pro").model == DEFAULT_DEEPSEEK_MODEL


@pytest.mark.parametrize("module", ["backend.infra.deepseek_client", "deepseek_client"])
@pytest.mark.parametrize("override", [None, "deepseek-v4-pro"])
def test_sdk_wire_never_uses_pro(monkeypatch, module, override):
    monkeypatch.setitem(sys.modules, "config", SimpleNamespace())
    client_module = importlib.import_module(module)
    calls = []
    def create(**kwargs):
        calls.append(kwargs)
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content="ok"))])
    client = client_module.DeepSeekClient.__new__(client_module.DeepSeekClient)
    client.model = "deepseek-v4-pro"  # Emulate an instance holding old cached configuration.
    client.client = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(create=create)))
    assert client.call_api([{"role": "user", "content": "test"}], model=override) == "ok"
    assert calls[0]["model"] == "deepseek-v4-flash"


@pytest.mark.parametrize("rows,expected", [
    ([None], "deepseek/deepseek-v4-flash"),
    ([("deepseek/deepseek-v4-pro",)], "deepseek/deepseek-v4-flash"),
    ([("12",), ("deepseek/deepseek-v4-pro", 1, "chat", 1, "https://example.invalid", "dummy")],
     "deepseek/deepseek-v4-flash"),
])
def test_qe_numeric_legacy_and_default_selections(monkeypatch, rows, expected):
    from backend.services.quantevolver import llm_client
    values = iter(rows)
    class Cursor:
        def execute(self, *args):
            pass
        def fetchone(self):
            return next(values)
    with contextlib.ExitStack() as stack:
        cursor = stack.enter_context(contextlib.nullcontext(Cursor()))
        conn = SimpleNamespace(cursor=lambda: contextlib.nullcontext(cursor))
        monkeypatch.setattr(llm_client, "get_conn", lambda: contextlib.nullcontext(conn))
        result = llm_client.get_llm_kwargs("test", default_model="deepseek/deepseek-v4-pro")
    assert result["model"] == expected


def test_rdagent_outgoing_config_and_verify_payloads(monkeypatch):
    from backend.services.rdagent_llm_config_client import RDAgentLLMConfigClient
    payloads = []
    async def post(url, *, json):
        payloads.append(json)
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: {"ok": True})
    client = RDAgentLLMConfigClient.__new__(RDAgentLLMConfigClient)
    client.base_url = "http://example.invalid"
    client.client = SimpleNamespace(post=post)
    async def run():
        await client.update_config([{"stage_name": "direct_exp_gen", "full_model_id": "deepseek/deepseek-v4-pro"}])
        await client.verify_model("deepseek/deepseek-v4-pro")
    asyncio.run(run())
    assert payloads[0]["stage_mappings"][0]["model_id"] == "deepseek/deepseek-v4-flash"
    assert payloads[1]["model_id"] == "deepseek/deepseek-v4-flash"


@pytest.mark.parametrize("selected", ["deepseek/deepseek-v4-pro", "deepseek/deepseek-v4-flash"])
def test_verification_endpoint_never_verifies_pro_using_flash_response(monkeypatch, selected):
    from backend.routers.rdagent_llm_config_endpoints import comprehensive_model_verification
    calls = []
    async def complete(**kwargs):
        calls.append(kwargs)
        return SimpleNamespace(model=kwargs["model"])
    monkeypatch.setitem(sys.modules, "litellm", SimpleNamespace(acompletion=complete))
    result = asyncio.run(comprehensive_model_verification(
        "deepseek", selected.split("/")[-1], selected, "dummy",
        run_health_check=False,
    ))
    if selected.endswith("-pro"):
        assert calls == []
        assert result["overall_success"] is False
        assert result["effective_model_id"] == "deepseek/deepseek-v4-flash"
    else:
        assert calls[0]["model"] == "deepseek/deepseek-v4-flash"
        assert result["litellm_test"]["success"] is True


@pytest.mark.parametrize("provider", ["deepseek", "openai"])
def test_assistant_final_wire_and_usage_record_effective_model(monkeypatch, provider):
    from backend.services.research_assistant import service
    monkeypatch.setenv("OPENAI_API_KEY", "dummy")
    monkeypatch.setattr(service, "resolve_deepseek_config", lambda **kw: SimpleNamespace(
        model=enforce_deepseek_model_policy(kw["model"]), api_key="dummy", base_url="https://example.invalid"))
    calls = []
    def complete(**kwargs):
        calls.append(kwargs)
        return SimpleNamespace(choices=[SimpleNamespace(
            message=SimpleNamespace(content="ok", tool_calls=None), finish_reason="stop")],
            usage=SimpleNamespace(prompt_tokens=1, completion_tokens=1, total_tokens=2))
    monkeypatch.setitem(sys.modules, "litellm", SimpleNamespace(completion=complete))
    result = service.ResearchAssistantLlmClient().complete(
        messages=[{"role": "user", "content": "test"}],
        model_profile={"provider": provider, "model_name": "deepseek/deepseek-v4-pro"},
        temperature=0.7, max_tokens=10,
    )
    assert calls[0]["model"] == "deepseek/deepseek-v4-flash"
    assert result.model == result.usage_event["model"] == "deepseek/deepseek-v4-flash"


@pytest.mark.parametrize("models,expected", [([], "ready"), ([("deepseek-v4-pro",)], "blocked")])
def test_policy_endpoint_has_config_semantics_and_no_model_call(monkeypatch, models, expected):
    from backend.routers import llm_config
    from scripts.aistock_runtime_semantics import _validate_deepseek_flash_policy
    cursor = SimpleNamespace(execute=lambda *args: None, fetchall=lambda: models)
    conn = SimpleNamespace(cursor=lambda: contextlib.nullcontext(cursor))
    monkeypatch.setattr(llm_config, "get_conn", lambda: contextlib.nullcontext(conn))
    payload = llm_config.deepseek_policy_status()
    assert payload["status"] == expected
    verdict, _, _ = _validate_deepseek_flash_policy(payload)
    assert verdict == ("passed" if expected == "ready" else "failed")
    for field in tuple(payload):
        broken = dict(payload)
        del broken[field]
        assert _validate_deepseek_flash_policy(broken)[0] == "failed"
    assert _validate_deepseek_flash_policy({"status": "ok"})[0] == "failed"


def test_resolve_llm_model_override_enforces_policy_and_provider_boundary():
    from backend.services.quantevolver.llm_client import (
        LLMModelPolicyError,
        resolve_llm_model_override,
    )

    base = {
        "model": "deepseek/deepseek-v4-flash",
        "api_key": "sk-dummy",
        "api_base": "https://api.deepseek.com",
    }
    # Remaps DeepSeek Pro override to Flash without mutating base
    remapped = resolve_llm_model_override(base, "deepseek/deepseek-v4-pro")
    assert remapped["model"] == "deepseek/deepseek-v4-flash"
    assert base["model"] == "deepseek/deepseek-v4-flash"

    # Enforces DeepSeek Flash-only & route-shape contract across every path segment on both base and override
    for disallowed_ds in (
        "deepseek/deepseek-chat",
        "deepseek/deepseek-reasoner",
        "deepseek/deepseek-unknown-v9",
        "deepseek-chat",
        "deepseek-reasoner",
        "deepseek/chat",
        "deepseek/other/deepseek-v4-flash",
        "deepseek/other/deepseek-v4-pro",
        "deepseek/deepseek/deepseek-v4-flash",
        "DeepSeek/Other/DeepSeek-V4-Flash",
        "openrouter/deepseek/chat",
        "OpenRouter/DeepSeek/Chat",
        "openrouter/deepseek/deepseek-chat",
        "openrouter/deepseek-ai/chat",
        "openrouter/deepseek-ai/deepseek-v4-flash",
        "openrouter/foo/deepseek/deepseek-v4-flash",
        "siliconflow/deepseek/reasoner",
        "unknown/deepseek-v4-flash",
        "unknown/deepseek/deepseek-v4-flash",
    ):
        with pytest.raises(LLMModelPolicyError, match="llm_model_not_allowed"):
            resolve_llm_model_override(base, disallowed_ds)
        with pytest.raises(LLMModelPolicyError, match="llm_model_not_allowed"):
            resolve_llm_model_override({"model": disallowed_ds}, None)

    # Allows valid aggregator-routed DeepSeek Flash and remaps Pro to Flash within the same controlled aggregator
    assert (
        resolve_llm_model_override(
            {"model": "openrouter/deepseek/deepseek-v4-flash"},
            "openrouter/deepseek/deepseek-v4-pro:online",
        )["model"]
        == "openrouter/deepseek/deepseek-v4-flash"
    )
    with pytest.raises(LLMModelPolicyError, match="llm_model_override_provider_mismatch"):
        resolve_llm_model_override(base, "openrouter/deepseek/deepseek-v4-flash")

    # Remaps unguarded Pro in base kwargs even when override is None
    guarded_base = resolve_llm_model_override({"model": "deepseek/deepseek-v4-pro"}, None)
    assert guarded_base["model"] == "deepseek/deepseek-v4-flash"

    # Controlled provider allowlist & explicit bare model registry:
    # same-provider allowed for registered controlled models; unknown slash prefixes & forged broad prefixes rejected
    assert resolve_llm_model_override({"model": "gpt-4o"}, "openai/gpt-4.1")["model"] == "openai/gpt-4.1"
    assert resolve_llm_model_override({"model": "gpt-4o"}, "gpt-4.1-mini")["model"] == "gpt-4.1-mini"
    assert (
        resolve_llm_model_override({"model": "claude-3-5-sonnet"}, "anthropic/claude-3-5-haiku")["model"]
        == "anthropic/claude-3-5-haiku"
    )
    assert (
        resolve_llm_model_override({"model": "gemini-2.5-pro"}, "gemini/gemini-2.5-flash")["model"]
        == "gemini/gemini-2.5-flash"
    )
    assert (
        resolve_llm_model_override({"model": "qwen-plus"}, "qwen/qwen-turbo")["model"]
        == "qwen/qwen-turbo"
    )
    for base_candidate, override_candidate in (
        ("gpt-4o", "anthropic/claude-3-5-sonnet"),
        ("custom-untyped-model", "openai/gpt-4o"),
        ("unknown/foo", "unknown/bar"),
        ("unknown/foo", "openai/gpt-4o"),
        ("openai/gpt-4o", "unknown/bar"),
        ("gpt-unknown-zz", "openai/gpt-4o"),
        ("openai/gpt-4o", "gpt-unknown-zz"),
        ("gpt-unknown-zz", "gpt-unknown-yy"),
        ("claude-unknown-zz", "anthropic/claude-3-5-sonnet"),
        ("gemini-unknown-zz", "gemini/gemini-2.5-pro"),
        ("qwen-unknown-zz", "qwen/qwen-plus"),
        ("o1-unknown", "openai/o1"),
        ("chatgpt-unknown", "openai/gpt-4o"),
        ("text-embedding-unknown", "openai/text-embedding-3-small"),
        ("deepseek/deepseek-v4-flash", "openai/gpt-4o"),
        ("deepseek/deepseek-v4-flash", "anthropic/claude-3-5-sonnet"),
    ):
        with pytest.raises(LLMModelPolicyError, match="llm_model_override_provider_mismatch"):
            resolve_llm_model_override({"model": base_candidate}, override_candidate)
    with pytest.raises(LLMModelPolicyError, match="llm_model_override_provider_mismatch"):
        resolve_llm_model_override({"api_key": "sk-dummy"}, "openai/gpt-4o")

    # Rejects malformed overrides AND base models BEFORE any strip()
    # (leading/trailing whitespace, tabs/newlines/CR, DEL, control chars, Unicode Cf, quotes, empty segments)
    for bad in (
        "",
        "   ",
        "deepseek/",
        "/deepseek-v4-flash",
        "deepseek//deepseek-v4-flash",
        "deepseek/deepseek-v4-flash\n",
        "\tdeepseek/deepseek-v4-flash",
        "deepseek/deepseek-v4-flash ",
        "deepseek/deepseek-v4-flash\x7f",
        "deepseek/a\x00b",
        "deepseek/foo bar",
        "deepseek/a\nb",
        "'deepseek/deepseek-v4-flash'",
        "openai/gpt-4o\n",
        "openai/gpt-4o\r",
        "\topenai/gpt-4o",
        " openai/gpt-4o",
        "openai/gpt-4o ",
        "openai/gpt-4o\x7f",
        "openai/gpt-4o\u200b",
        123,
    ):
        with pytest.raises(LLMModelPolicyError, match="llm_model_override_invalid"):
            resolve_llm_model_override(base, bad)  # type: ignore[arg-type]
        with pytest.raises(LLMModelPolicyError, match="llm_model_override_invalid"):
            resolve_llm_model_override({"model": bad}, None)  # type: ignore[arg-type]
        with pytest.raises(LLMModelPolicyError, match="llm_model_override_invalid"):
            resolve_llm_model_override({"model": bad}, "openai/gpt-4.1")  # type: ignore[arg-type]


def test_get_llm_kwargs_rejects_malformed_and_disallowed_base_models_without_strip(monkeypatch):
    from backend.services.quantevolver import llm_client
    from backend.services.quantevolver.llm_client import LLMModelPolicyError

    def _run(rows, default_model="deepseek/deepseek-v4-flash"):
        values = iter(rows)

        class Cursor:
            def execute(self, *args):
                pass

            def fetchone(self):
                return next(values)

        with contextlib.ExitStack() as stack:
            cursor = stack.enter_context(contextlib.nullcontext(Cursor()))
            conn = SimpleNamespace(cursor=lambda: contextlib.nullcontext(cursor))
            monkeypatch.setattr(llm_client, "get_conn", lambda: contextlib.nullcontext(conn))
            return llm_client.get_llm_kwargs("test", default_model=default_model)

    for bad_ws in (
        "openai/gpt-4o\n",
        "openai/gpt-4o\r",
        "\topenai/gpt-4o",
        " openai/gpt-4o",
        "openai/gpt-4o\x7f",
        "   ",
        "",
    ):
        with pytest.raises(LLMModelPolicyError, match="llm_model_override_invalid"):
            _run([None], default_model=bad_ws)
        with pytest.raises(LLMModelPolicyError, match="llm_model_override_invalid"):
            _run([(bad_ws,)])
        with pytest.raises(LLMModelPolicyError, match="llm_model_override_invalid"):
            _run([("12",), (bad_ws, 1, "chat", 1, "https://example.invalid", "dummy")])

    for bad_ds in ("deepseek/other/deepseek-v4-flash", "openrouter/deepseek/chat"):
        with pytest.raises(LLMModelPolicyError, match="llm_model_not_allowed"):
            _run([None], default_model=bad_ds)
        with pytest.raises(LLMModelPolicyError, match="llm_model_not_allowed"):
            _run([(bad_ds,)])


def test_factor_analyst_blocks_direct_llm_model_routing_bypass(monkeypatch):
    from backend.services.quantevolver import factor_analyst, llm_client, prompt_manager
    from backend.services.quantevolver.llm_client import LLMModelPolicyError

    calls = []

    def completion(**kwargs):
        calls.append(kwargs)
        return SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content='{"category":"MOM"}'))]
        )

    monkeypatch.setattr(factor_analyst, "_get_llm_client", lambda: SimpleNamespace(completion=completion))
    monkeypatch.setattr(
        llm_client,
        "get_llm_kwargs",
        lambda _: {
            "model": "deepseek/deepseek-v4-flash",
            "api_key": "sk-dummy",
            "api_base": "https://api.deepseek.com",
        },
    )
    monkeypatch.setattr(prompt_manager.PromptManager, "get_active_prompt_text", lambda *args: None)

    result = factor_analyst._analyze_factor_v2(
        "mom_factor", "manual", None, "x=1", {}, None, llm_model="deepseek/deepseek-v4-pro"
    )
    assert result["category"] == "MOM"
    assert calls[0]["model"] == "deepseek/deepseek-v4-flash"

    calls.clear()
    for rejected in (
        "openai/gpt-4o",
        "deepseek/deepseek-chat",
        "deepseek/deepseek-reasoner",
        "deepseek/deepseek-unknown",
        "deepseek/other/deepseek-v4-flash",
        "openrouter/deepseek/chat",
        "unknown/bar",
        "gpt-unknown-zz",
        "   ",
        "\tdeepseek/deepseek-v4-flash",
        "deepseek/deepseek-v4-flash\n",
        "deepseek/deepseek-v4-flash\r",
        "deepseek/deepseek-v4-flash\x7f",
        "deepseek/a\x07b",
    ):
        with pytest.raises(LLMModelPolicyError):
            factor_analyst._analyze_factor_v2(
                "mom_factor", "manual", None, "x=1", {}, None, llm_model=rejected
            )
    assert calls == []

    # Model-only bare base route: same-provider succeeds, cross-provider rejected with zero calls
    monkeypatch.setattr(llm_client, "get_llm_kwargs", lambda _: {"model": "gpt-4o"})
    with pytest.raises(LLMModelPolicyError, match="llm_model_override_provider_mismatch"):
        factor_analyst._analyze_factor_v2(
            "mom_factor", "manual", None, "x=1", {}, None, llm_model="anthropic/claude-3-5-sonnet"
        )
    assert calls == []
    ok = factor_analyst._analyze_factor_v2(
        "mom_factor", "manual", None, "x=1", {}, None, llm_model="openai/gpt-4.1"
    )
    assert ok["category"] == "MOM"
    assert calls[0]["model"] == "openai/gpt-4.1"


def test_factor_transformation_blocks_direct_model_id_routing_bypass(monkeypatch):
    from backend.services.quantevolver import factor_transformation_service as fts
    from backend.services.quantevolver import llm_client
    from backend.services.quantevolver.llm_client import LLMModelPolicyError

    calls = []

    def completion(**kwargs):
        calls.append(kwargs)
        return SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content="transformed"))]
        )

    monkeypatch.setitem(sys.modules, "litellm", SimpleNamespace(completion=completion))
    monkeypatch.setattr(fts, "_get_agent_config", lambda _: (None, None))
    monkeypatch.setattr(
        llm_client,
        "get_llm_kwargs",
        lambda _: {
            "model": "deepseek/deepseek-v4-flash",
            "api_key": "sk-dummy",
            "api_base": "https://api.deepseek.com",
        },
    )

    out = fts._call_llm("sys", "usr", model_id="deepseek/deepseek-v4-pro", max_retries=2)
    assert out == "transformed"
    assert calls[0]["model"] == "deepseek/deepseek-v4-flash"

    calls.clear()
    for rejected in (
        "openai/gpt-4o",
        "deepseek/deepseek-chat",
        "deepseek/deepseek-reasoner",
        "deepseek/deepseek-unknown",
        "deepseek/other/deepseek-v4-flash",
        "openrouter/deepseek/chat",
        "unknown/bar",
        "gpt-unknown-zz",
        "   ",
        "\tdeepseek/deepseek-v4-flash",
        "deepseek/deepseek-v4-flash\n",
        "deepseek/deepseek-v4-flash\r",
        "deepseek/deepseek-v4-flash\x7f",
        "deepseek/a\x00b",
    ):
        with pytest.raises(LLMModelPolicyError):
            fts._call_llm("sys", "usr", model_id=rejected, max_retries=2)
    assert calls == []


@pytest.mark.parametrize(
    "selected,model_type,should_allow",
    [
        ("deepseek/deepseek-v4-flash", "chat", True),
        ("openai/gpt-4o", "chat", True),
        ("siliconflow/Qwen/Qwen3-Embedding-8B", "embedding", True),
        ("deepseek/deepseek-v4-pro", "chat", False),
        ("deepseek/deepseek-chat", "chat", False),
        ("deepseek/deepseek-reasoner", "chat", False),
        ("deepseek/deepseek-unknown", "chat", False),
        ("deepseek/other/deepseek-v4-flash", "chat", False),
        ("openrouter/deepseek/chat", "chat", False),
        ("unknown/foo", "chat", False),
        ("gpt-unknown-zz", "chat", False),
        ("deepseek/", "chat", False),
        ("deepseek/", "embedding", False),
        ("", "chat", False),
        ("   ", "chat", False),
        ("deepseek/deepseek-v4-flash\n", "chat", False),
        ("openai/gpt-4o\n", "chat", False),
        ("openai/gpt-4o\r", "chat", False),
        ("\topenai/gpt-4o", "chat", False),
        ("deepseek/deepseek-v4-flash\x7f", "chat", False),
    ],
)
def test_legacy_rdagent_llm_config_verification_enforces_deepseek_policy(
    monkeypatch, selected, model_type, should_allow
):
    from backend.routers import rdagent_llm_config

    calls = []

    async def complete(**kwargs):
        calls.append(("chat", kwargs))
        return SimpleNamespace(model=kwargs["model"])

    async def embed(**kwargs):
        calls.append(("embedding", kwargs))
        return SimpleNamespace(model=kwargs["model"])

    monkeypatch.setitem(
        sys.modules, "litellm", SimpleNamespace(acompletion=complete, aembedding=embed)
    )

    res_api = asyncio.run(
        rdagent_llm_config.verify_model_api(selected, "dummy", model_type=model_type)
    )
    res_comp = asyncio.run(
        rdagent_llm_config.comprehensive_model_verification(
            "deepseek", "m", selected, "dummy", run_health_check=False
        )
    )
    if should_allow:
        assert res_api["success"] is True
        assert res_comp["litellm_test"]["success"] is True
        assert calls[0][0] == model_type
        assert calls[0][1]["model"] == selected
        assert calls[1][1]["model"] == selected
    else:
        assert calls == []
        assert res_api["success"] is False
        assert res_comp["overall_success"] is False
        assert res_comp["litellm_test"] is None


def test_create_model_rejects_empty_full_model_id_before_prefixing_and_verification(monkeypatch):
    from fastapi import HTTPException
    from backend.routers import rdagent_llm_config

    litellm_calls = []

    async def complete(**kwargs):
        litellm_calls.append(kwargs)
        return SimpleNamespace(model=kwargs["model"])

    monkeypatch.setitem(
        sys.modules, "litellm", SimpleNamespace(acompletion=complete, aembedding=complete)
    )

    class FakeCursor:
        def execute(self, sql, params=None):
            self._last_sql = sql

        def fetchone(self):
            if "FROM aistock_llm_providers WHERE id" in self._last_sql and "litellm_prefix" in self._last_sql:
                return ("deepseek",)
            if "FROM aistock_llm_providers WHERE id" in self._last_sql:
                return (1,)
            if "FROM aistock_llm_models" in self._last_sql:
                return None
            return None

        def close(self):
            pass

    class FakeConn:
        def cursor(self):
            return FakeCursor()

        def commit(self):
            pass

    monkeypatch.setattr(rdagent_llm_config, "get_conn", lambda: contextlib.nullcontext(FakeConn()))
    monkeypatch.setattr(
        rdagent_llm_config,
        "_find_provider_api_config",
        lambda *args, **kwargs: {"api_key": "sk-dummy", "api_base": "https://api.deepseek.com"},
    )

    for bad_id in (
        "",
        "   ",
        "deepseek/",
        "deepseek-chat",
        "deepseek-v4-pro",
        "deepseek/other/deepseek-v4-flash",
        "openrouter/deepseek/chat",
        "unknown/foo",
        "gpt-unknown-zz",
        "openai/gpt-4o\n",
        "openai/gpt-4o\r",
        "\topenai/gpt-4o",
        "openai/gpt-4o\x7f",
    ):
        req = rdagent_llm_config.ModelCreate(
            provider_id=1,
            model_name="m",
            display_name="M",
            full_model_id=bad_id,
            model_type="chat",
            verify_on_add=True,
        )
        with pytest.raises(HTTPException) as exc_info:
            asyncio.run(rdagent_llm_config.create_model(req))
        assert exc_info.value.status_code == 400
    assert litellm_calls == []
