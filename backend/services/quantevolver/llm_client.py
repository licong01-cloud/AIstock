import logging
import re
import unicodedata
from typing import Any, Dict, Optional

from backend.db.pg_pool import get_conn
from backend.infra.deepseek_config import (
    DEFAULT_DEEPSEEK_LITELLM_MODEL,
    DEFAULT_DEEPSEEK_MODEL,
    enforce_deepseek_model_policy,
)

logger = logging.getLogger(__name__)

APPROVED_DEEPSEEK_FLASH_MODELS: frozenset[str] = frozenset({DEFAULT_DEEPSEEK_MODEL})

CONTROLLED_LLM_PROVIDERS: frozenset[str] = frozenset(
    {
        "deepseek",
        "openai",
        "anthropic",
        "gemini",
        "vertex_ai",
        "azure",
        "dashscope",
        "qwen",
        "siliconflow",
        "openrouter",
        "ollama",
        "zhipu",
        "moonshot",
        "volcengine",
        "ark",
        "minimax",
        "litellm_proxy",
    }
)

CONTROLLED_DEEPSEEK_AGGREGATOR_PROVIDERS: frozenset[str] = frozenset(
    {
        "openrouter",
        "siliconflow",
        "litellm_proxy",
        "openai",
        "dashscope",
        "azure",
        "vertex_ai",
        "volcengine",
        "ark",
    }
)

_CONTROLLED_BARE_MODEL_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "openai",
        re.compile(
            r"^(?:"
            r"gpt-3\.5-turbo(?:-(?:16k|instruct|[0-9]{4}))?"
            r"|gpt-4(?:-(?:32k|turbo(?:-preview)?|vision-preview|[0-9]{4}(?:-[0-9]{2}-[0-9]{2})?))?"
            r"|gpt-4o(?:-mini)?(?:-[0-9]{4}-[0-9]{2}-[0-9]{2})?"
            r"|gpt-4\.[15](?:-(?:mini|nano|preview))?(?:-[0-9]{4}-[0-9]{2}-[0-9]{2})?"
            r"|gpt-5(?:\.[0-9]+)?(?:-(?:mini|nano|pro|chat-latest))?(?:-[0-9]{4}-[0-9]{2}-[0-9]{2})?"
            r"|o[134](?:-(?:mini|pro|preview))?(?:-[0-9]{4}-[0-9]{2}-[0-9]{2})?"
            r"|chatgpt-4o-latest"
            r"|text-embedding-(?:3-(?:small|large)|ada-002)"
            r")$"
        ),
    ),
    (
        "anthropic",
        re.compile(
            r"^(?:"
            r"claude-3(?:-[57])?-(?:opus|sonnet|haiku)(?:-(?:latest|[0-9]{8}))?"
            r"|claude-(?:opus|sonnet|haiku)-4(?:-[0-9]+)?(?:-(?:latest|[0-9]{8}))?"
            r")$"
        ),
    ),
    (
        "gemini",
        re.compile(
            r"^gemini-(?:1\.5|2\.0|2\.5|3(?:\.[0-9]+)?)-(?:pro|flash|flash-lite)(?:-(?:latest|preview|exp|[0-9]{3,4}|[0-9]{2}-[0-9]{2}))?$"
        ),
    ),
    (
        "qwen",
        re.compile(
            r"^(?:"
            r"qwen-(?:turbo|plus|max|max-longcontext|long|vl-plus|vl-max|audio-turbo|coder-plus|coder-turbo)(?:-(?:latest|[0-9]{4}-[0-9]{2}-[0-9]{2}))?"
            r"|qwen(?:1\.5|2|2\.5|3)-[0-9]+(?:\.[0-9]+)?b(?:-(?:chat|instruct|coder|thinking))?"
            r")$"
        ),
    ),
)


class LLMModelPolicyError(ValueError):
    """Raised when an explicit LLM model override violates routing or provider policy."""


def effective_provider(model: str) -> str:
    prefix, sep, _ = model.partition("/")
    if sep:
        candidate = prefix.lower()
        return candidate if candidate in CONTROLLED_LLM_PROVIDERS else ""
    lowered = model.lower()
    if lowered in APPROVED_DEEPSEEK_FLASH_MODELS:
        return "deepseek"
    for provider, pattern in _CONTROLLED_BARE_MODEL_PATTERNS:
        if pattern.fullmatch(lowered):
            return provider
    return ""


def _effective_provider(model: str) -> str:
    return effective_provider(model)


def is_deepseek_model(model: str) -> bool:
    return any("deepseek" in segment.lower() for segment in model.split("/"))


def _is_deepseek_model(model: str) -> bool:
    return is_deepseek_model(model)


def is_valid_deepseek_flash_route(model: str) -> bool:
    segments = [segment.lower() for segment in model.split("/")]
    if not segments or segments[-1] not in APPROVED_DEEPSEEK_FLASH_MODELS:
        return False
    if len(segments) == 1:
        return True
    if len(segments) == 2:
        return segments[0] in CONTROLLED_LLM_PROVIDERS
    if len(segments) == 3:
        return (
            segments[0] in CONTROLLED_DEEPSEEK_AGGREGATOR_PROVIDERS
            and segments[1] == "deepseek"
        )
    return False


def _enforce_deepseek_flash_only(model: str) -> str:
    enforced = enforce_deepseek_model_policy(model)
    if not is_deepseek_model(enforced):
        return enforced
    if not is_valid_deepseek_flash_route(enforced):
        raise LLMModelPolicyError(
            "llm_model_not_allowed: only approved DeepSeek Flash models are permitted on DeepSeek routes"
        )
    return enforced


def validate_model_identifier(model: Any) -> str:
    if not isinstance(model, str):
        raise LLMModelPolicyError("llm_model_override_invalid: model identifier must be a string")
    if not model:
        raise LLMModelPolicyError("llm_model_override_invalid: model identifier cannot be empty")
    if any(
        ch.isspace() or ord(ch) < 32 or ord(ch) == 127 or unicodedata.category(ch).startswith("C")
        for ch in model
    ):
        raise LLMModelPolicyError(
            "llm_model_override_invalid: model identifier cannot contain whitespace or control characters"
        )
    if any(ch in {"'", '"'} for ch in model):
        raise LLMModelPolicyError(
            "llm_model_override_invalid: model identifier cannot contain quote characters"
        )
    if any(not segment for segment in model.split("/")):
        raise LLMModelPolicyError("llm_model_override_invalid: model identifier contains empty path segment")
    return model


def _validate_model_identifier(model: Any) -> str:
    return validate_model_identifier(model)


def _enforce_controlled_model_route(model: Any) -> str:
    validated = validate_model_identifier(model)
    enforced = _enforce_deepseek_flash_only(validated)
    if not effective_provider(enforced):
        raise LLMModelPolicyError(
            "llm_model_provider_not_allowed: "
            f"unsupported or uncontrolled LLM provider route '{enforced}'"
        )
    return enforced


def resolve_llm_model_override(
    kwargs: Dict[str, Any],
    model_override: Optional[str] = None,
) -> Dict[str, Any]:
    """Return a copy of LiteLLM kwargs with unified DeepSeek Flash-only & provider policy enforced.

    - Never mutates the caller-supplied kwargs dictionary.
    - Enforces DeepSeek Flash-only, route-shape, and controlled provider allowlist policy on
      both the base model (including when model_override is None) and any override.
    - Rejects missing/None/malformed base or override identifiers (including leading/trailing
      whitespace, tabs/newlines/CR, DEL, control characters, quotes, or empty path segments)
      before any strip().
    - Requires resolvable, matching controlled provider identity between configured route and override.
    """
    resolved = dict(kwargs)
    if "model" not in resolved:
        if model_override is None:
            raise LLMModelPolicyError(
                "llm_model_override_invalid: missing base model identifier"
            )
        enforced_override = _enforce_controlled_model_route(model_override)
        override_provider = effective_provider(enforced_override)
        raise LLMModelPolicyError(
            "llm_model_override_provider_mismatch: "
            f"override provider '{override_provider or 'unknown'}' does not match configured route provider 'unknown'"
        )

    base_model = _enforce_controlled_model_route(resolved["model"])
    resolved["model"] = base_model

    if model_override is None:
        return resolved

    enforced = _enforce_controlled_model_route(model_override)
    base_provider = effective_provider(base_model)
    override_provider = effective_provider(enforced)
    if not base_provider or not override_provider or override_provider != base_provider:
        raise LLMModelPolicyError(
            "llm_model_override_provider_mismatch: "
            f"override provider '{override_provider or 'unknown'}' does not match configured route provider '{base_provider or 'unknown'}'"
        )
    resolved["model"] = enforced
    return resolved

def _find_provider_api_config(
    cursor: Any, provider_id: int, model_type: Optional[str] = None
) -> Optional[Dict[str, Any]]:
    """按用途优先级查找服务商可用API配置"""
    purposes = []
    if model_type in {"chat", "reasoner", "embedding"}:
        purposes.append(model_type)
    for credential_purpose in ("chat", "default"):
        if credential_purpose not in purposes:
            purposes.append(credential_purpose)

    for purpose in purposes:
        cursor.execute(
            """
            SELECT id, api_base, api_key, env_api_base_name, env_api_key_name
            FROM aistock_llm_api_configs
            WHERE provider_id = %s
              AND config_purpose = %s
              AND is_active = true
            """,
            (provider_id, purpose),
        )
        row = cursor.fetchone()
        if row:
            return {
                "id": row[0],
                "api_base": row[1],
                "api_key": row[2],
                "env_api_base_name": row[3],
                "env_api_key_name": row[4],
            }
    return None

def get_llm_kwargs(agent_type: str, default_model: str = DEFAULT_DEEPSEEK_LITELLM_MODEL) -> Dict[str, Any]:
    """
    获取传递给 litellm.completion 的 kwargs (model, api_key, api_base等)。
    通过查询 QE的agent配置 -> aistock_llm_models -> 对应的API凭证。
    """
    try:
        with get_conn() as conn:
            with conn.cursor() as cur:
                # 1. 获取 agent 绑定的 model_id
                cur.execute(
                    "SELECT model_id FROM qe_agent_model_config WHERE agent_type = %s",
                    (agent_type,),
                )
                row = cur.fetchone()
                model_id_db = row[0] if row else None

                is_numeric_id = not isinstance(model_id_db, bool) and (
                    isinstance(model_id_db, int)
                    or (isinstance(model_id_db, str) and model_id_db.isdigit())
                )
                if is_numeric_id:
                    # 2. 查询 aistock_llm_models
                    cur.execute(
                        """
                        SELECT m.full_model_id, m.provider_id, m.model_type, m.api_config_id,
                               ac.api_base, ac.api_key
                        FROM aistock_llm_models m
                        LEFT JOIN aistock_llm_api_configs ac ON m.api_config_id = ac.id
                        WHERE m.id = %s AND m.is_active = true
                        """,
                        (int(model_id_db),),
                    )
                    m_row = cur.fetchone()
                    if m_row:
                        full_model_id, provider_id, model_type, api_config_id, api_base, api_key = m_row

                        # 如果模型自身没有绑定API配置，尝试使用服务商级别的API配置
                        if not api_key or not api_base:
                            if provider_id:
                                p_api = _find_provider_api_config(cur, provider_id, model_type)
                                if p_api:
                                    api_base = api_base or p_api.get("api_base")
                                    api_key = api_key or p_api.get("api_key")

                        kwargs = {"model": _enforce_controlled_model_route(full_model_id)}
                        if api_base:
                            kwargs["api_base"] = api_base
                        if api_key:
                            kwargs["api_key"] = api_key
                        return kwargs
                elif model_id_db is not None:
                    # Legacy str format (e.g. direct full_model_id like "deepseek/deepseek-v4-flash")
                    return {"model": _enforce_controlled_model_route(model_id_db)}

    except LLMModelPolicyError:
        raise
    except Exception as e:
        raise RuntimeError(f"获取Agent '{agent_type}' 的LLM配置失败: {e}") from e

    # 未找到任何配置 → 使用默认模型
    return {"model": _enforce_controlled_model_route(default_model)}
