import logging
from typing import Any, Dict, Optional

from backend.db.pg_pool import get_conn
from backend.infra.deepseek_config import (
    DEFAULT_DEEPSEEK_LITELLM_MODEL,
    DEFAULT_DEEPSEEK_MODEL,
    enforce_deepseek_model_policy,
)

logger = logging.getLogger(__name__)

APPROVED_DEEPSEEK_FLASH_MODELS: frozenset[str] = frozenset({DEFAULT_DEEPSEEK_MODEL})


class LLMModelPolicyError(ValueError):
    """Raised when an explicit LLM model override violates routing or provider policy."""


def _effective_provider(model: str) -> str:
    prefix, sep, _ = model.partition("/")
    if sep:
        return prefix.strip().lower()
    lowered = model.lower()
    if lowered == "deepseek" or lowered.startswith(("deepseek-", "deepseek_", "deepseek.")):
        return "deepseek"
    if lowered.startswith(("gpt-", "o1-", "o3-", "o4-", "chatgpt-", "text-embedding-")) or lowered in {
        "o1",
        "o3",
        "o4",
    }:
        return "openai"
    if lowered.startswith("claude-"):
        return "anthropic"
    if lowered.startswith("gemini-"):
        return "gemini"
    if lowered.startswith("qwen"):
        return "qwen"
    return ""


def _is_deepseek_model(model: str) -> bool:
    if _effective_provider(model) == "deepseek":
        return True
    _, _, leaf = model.rpartition("/")
    lowered = leaf.lower()
    return lowered == "deepseek" or lowered.startswith(("deepseek-", "deepseek_", "deepseek."))


def _enforce_deepseek_flash_only(model: str) -> str:
    enforced = enforce_deepseek_model_policy(model)
    if not _is_deepseek_model(enforced):
        return enforced
    _, _, leaf = enforced.rpartition("/")
    if leaf.lower() not in APPROVED_DEEPSEEK_FLASH_MODELS:
        raise LLMModelPolicyError(
            "llm_model_not_allowed: only approved DeepSeek Flash models are permitted on DeepSeek routes"
        )
    return enforced


def _validate_model_identifier(model: str) -> str:
    if not isinstance(model, str):
        raise LLMModelPolicyError("llm_model_override_invalid: model override must be a string")
    if not model:
        raise LLMModelPolicyError("llm_model_override_invalid: model override cannot be empty")
    if any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in model):
        raise LLMModelPolicyError(
            "llm_model_override_invalid: model override cannot contain whitespace or control characters"
        )
    if any(ch in {"'", '"'} for ch in model):
        raise LLMModelPolicyError(
            "llm_model_override_invalid: model override cannot contain quote characters"
        )
    if any(not segment for segment in model.split("/")):
        raise LLMModelPolicyError("llm_model_override_invalid: model override contains empty path segment")
    return model


def resolve_llm_model_override(
    kwargs: Dict[str, Any],
    model_override: Optional[str] = None,
) -> Dict[str, Any]:
    """Return a copy of LiteLLM kwargs with unified DeepSeek Flash-only & provider policy enforced.

    - Never mutates the caller-supplied kwargs dictionary.
    - Enforces DeepSeek Flash-only policy on both the base model and any override.
    - Rejects malformed overrides (including leading/trailing whitespace, tabs/newlines,
      DEL, control characters, quotes, or empty path segments) before normalization.
    - Requires resolvable, matching provider identity between configured route and override.
    """
    resolved = dict(kwargs)
    base_raw = resolved.get("model")
    base_model = ""
    if base_raw is not None and str(base_raw).strip():
        base_cleaned = _validate_model_identifier(str(base_raw).strip().strip("\"'"))
        base_model = _enforce_deepseek_flash_only(base_cleaned)
        resolved["model"] = base_model

    if model_override is None:
        return resolved

    validated = _validate_model_identifier(model_override)
    enforced = _enforce_deepseek_flash_only(validated)
    base_provider = _effective_provider(base_model) if base_model else ""
    override_provider = _effective_provider(enforced)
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

                if model_id_db and str(model_id_db).isdigit():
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

                        kwargs = {"model": _enforce_deepseek_flash_only(
                            _validate_model_identifier(str(full_model_id).strip().strip("\"'"))
                        )}
                        if api_base:
                            kwargs["api_base"] = api_base
                        if api_key:
                            kwargs["api_key"] = api_key
                        return kwargs
                elif model_id_db and isinstance(model_id_db, str) and model_id_db.strip():
                    # Legacy str format (e.g. direct full_model_id like "deepseek/deepseek-v4-flash")
                    return {"model": _enforce_deepseek_flash_only(
                        _validate_model_identifier(model_id_db.strip().strip("\"'"))
                    )}

    except LLMModelPolicyError:
        raise
    except Exception as e:
        raise RuntimeError(f"获取Agent '{agent_type}' 的LLM配置失败: {e}") from e

    # 未找到任何配置 → 使用默认模型
    return {"model": _enforce_deepseek_flash_only(
        _validate_model_identifier(str(default_model).strip().strip("\"'"))
    )}
