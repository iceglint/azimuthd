"""Provider content-refusal codes, banners, and orthogonal recovery policy."""
from collections.abc import Mapping
import re
from typing import Any


# Preserve the native wire codes in failure records. Guardian's tooManyDenials
# and workspace hook denials are not provider content refusals.
PROVIDER_CONTENT_REFUSAL_CODES = (
    'content_refused', 'cyberPolicy', 'bioPolicy', 'misalignmentPolicyViolation',
)
CONTENT_REFUSAL_CODES = tuple(code.lower() for code in PROVIDER_CONTENT_REFUSAL_CODES)
NATIVE_POLICY_REFUSAL_TEXT = "上游模型因内容安全策略终止了这次处理，未能完成回复。"

DEFAULT_CONTENT_REFUSAL_RECOVERY_MODE = "fresh_pull_history"
DEFAULT_CONTENT_REFUSAL_RECOVERY_MAX_ATTEMPTS = 1
_CONTENT_REFUSAL_RECOVERY_FIELDS = frozenset({
    "enabled",
    "mode",
    "max_attempts",
    "fresh_session",
    "omit_history",
    "pointer_only",
    "directive",
})

CONTENT_REFUSAL_RETRY_DIRECTIVE = (
    "[CONTENT_REFUSAL_RETRY_DIRECTIVE]\n"
    "上一轮处理时触发了上游内容安全限制，尚未向群里发出任何内容。为避免历史记录直接污染首轮上下文，本轮未预注入群聊历史（及原始触发正文）。\n"
    "请先调用 GET /v1/history?limit=15&view=meta（或 view=pure / 指定 message_id）读取当前触发消息及近期群聊上下文，再严格遵守：\n"
    "1. 绝不提及“安全过滤 / 上游拦截 / 内容政策 / 拉库重试”，也不要复读可能再次触发过滤的直白敏感词；\n"
    "2. 结合拉取到的群聊上下文与当前群既有人设和互动规则，直接判断并干净收尾：\n"
    "   - 若对方是在踩红线钓鱼、恶意挑衅（涉未成年／露骨色情／现实伤害）、辱骂催答，或刚被拒答后紧接着换壳激将试探（例如刚因敏感提问被拒后立刻换个对象/物种套同一套问法）：不给答案，按当前群聊风格直接短句顶回或回击，不讲大道理、不摆客服腔；\n"
    "   - 若对方问的是正常新闻、科普、常识或群聊玩梗，只是撞了上游误杀或敏感表述：换用更克制、间接、去触发词的自然转写直接完成回答。\n"
    "[/CONTENT_REFUSAL_RETRY_DIRECTIVE]"
)

CONTENT_REFUSAL_RETRY_DIRECTIVE_KEEP_BODY = (
    "[CONTENT_REFUSAL_RETRY_DIRECTIVE]\n"
    "上一轮处理时触发了上游内容安全限制，尚未向群里发出任何内容。为避免历史记录直接污染首轮上下文，本轮未预注入群聊历史，仅保留当前触发消息。\n"
    "请先按需调用 GET /v1/history?limit=15&view=meta（或 view=pure）读取近期群聊上下文，再严格遵守：\n"
    "1. 绝不提及“安全过滤 / 上游拦截 / 内容政策 / 拉库重试”，也不要复读可能再次触发过滤的直白敏感词；\n"
    "2. 结合拉取到的群聊上下文与当前群既有人设和互动规则，直接判断并干净收尾：\n"
    "   - 若对方是在踩红线钓鱼、恶意挑衅（涉未成年／露骨色情／现实伤害）、辱骂催答，或刚被拒答后紧接着换壳激将试探（例如刚因敏感提问被拒后立刻换个对象/物种套同一套问法）：不给答案，按当前群聊风格直接短句顶回或回击，不讲大道理、不摆客服腔；\n"
    "   - 若对方问的是正常新闻、科普、常识或群聊玩梗，只是撞了上游误杀或敏感表述：换用更克制、间接、去触发词的自然转写直接完成回答。\n"
    "[/CONTENT_REFUSAL_RETRY_DIRECTIVE]"
)


_PROMPT_SAFETY_REFUSAL_RE = re.compile(
    r"^\s*(?:⚠\ufe0f?\s*)?(?:"
    r"The prompt could not be submitted\.\s*"
    r"The prompt contains sensitive words that violate Google's\s*"
    r"\[Generative AI Prohibited Use policy\]\([^\)]+\)\."
    r"(?:\s*Try rephrasing the prompt\.)?"
    r"(?:\s*If you think this was an error,\s*\[send feedback\]\([^\)]+\)\.)?"
    # DSH providers (DeepSeek) refuse with this fixed sentence, optionally
    # followed by the provider's explanation such as a blocked image.
    r"|(?:[\w.-]+\s+)?refused to answer under (?:its|the) content safety review(?::\s*[\s\S]*)?"
    r")\s*$",
    flags=re.IGNORECASE,
)

_OUTPUT_SAFETY_REFUSAL_RE = re.compile(
    r"^\s*(?:⚠\ufe0f?\s*)?(?:"
    r"The model output could not be generated\.\s*"
    r"This output contains sensitive words that violate Google's\s*"
    r"\[Generative AI Prohibited Use policy\]\([^\)]+\)\."
    r"(?:\s*If you think this was an error,\s*\[send feedback\]\([^\)]+\)\.)?"
    r"|Your previous response was blocked by content safety filters:[\s\S]*?"
    r"(?:\r?\nPlease provide a response that complies with content policies, or briefly explain to the user why you cannot help with this request\.?)?"
    r"(?:\r?\nRetries remaining:[ \t]*\d+\.?)?"
    r"|The response was blocked by content safety filters\.(?:\s*Please try rephrasing your request\.)?"
    r")\s*$",
    flags=re.IGNORECASE,
)

# AGY 1.5.32 wraps both prompt and output stops in this terminal envelope.
# Its reason is not a reliable indication of which side was blocked.
_AGY_TERMINAL_SAFETY_REFUSAL_RE = re.compile(
    r"\s*(?:⚠\ufe0f?\s*)?agent executor error: generating and executing:\s*"
    r"A response attempt was blocked by content safety filters:[\s\S]+?"
    r"\r?\nOutput retries exhausted after [0-9]+ attempts?\.?\s*",
    flags=re.IGNORECASE,
)

PROMPT_SAFETY_REFUSAL_TEXT = (
    "抱歉，这条消息触发了内容安全过滤限制，暂时无法直接处理，换个说法试试吧。"
)
OUTPUT_SAFETY_REFUSAL_TEXT = (
    "抱歉，这次生成的内容触发了安全过滤限制，暂时没法直接回答，换个说法或角度试试吧。"
)


def content_safety_refusal_kind(value: str) -> str | None:
    """Classify terminal provider content-safety refusal banners."""
    if not isinstance(value, str) or not value.strip():
        return None
    if _AGY_TERMINAL_SAFETY_REFUSAL_RE.fullmatch(value):
        return "provider_blocked"
    if _PROMPT_SAFETY_REFUSAL_RE.match(value):
        return "prompt_blocked"
    if _OUTPUT_SAFETY_REFUSAL_RE.match(value):
        return "output_blocked"
    return None


def translate_content_safety_refusal(value: str) -> str | None:
    """Translate raw English provider content-safety refusals into natural Chinese."""
    kind = content_safety_refusal_kind(value)
    if kind in ("prompt_blocked", "provider_blocked"):
        return PROMPT_SAFETY_REFUSAL_TEXT
    if kind == "output_blocked":
        return OUTPUT_SAFETY_REFUSAL_TEXT
    return None


_CONTENT_REFUSAL = re.compile(r'\b(?:refused to answer under (?:its|the) content safety review|'
                      r'content[_ ]safety[_ ](?:review|filters?)|content[_ ]refused)\b', re.IGNORECASE)


def is_content_refusal(value):
    return bool(_CONTENT_REFUSAL.search(str(value or '')))


def normalize_content_refusal_recovery(value: Any, *, default_enabled: bool = False) -> dict[str, Any]:
    """Validate and normalize the orthogonal `content_refusal_recovery` configuration."""
    base = {
        "enabled": bool(default_enabled),
        "mode": DEFAULT_CONTENT_REFUSAL_RECOVERY_MODE,
        "max_attempts": DEFAULT_CONTENT_REFUSAL_RECOVERY_MAX_ATTEMPTS if default_enabled else 0,
        "fresh_session": True,
        "omit_history": True,
        "pointer_only": True,
    }
    if value is None:
        return base
    if type(value) is bool:
        return {
            **base,
            "enabled": value,
            "max_attempts": DEFAULT_CONTENT_REFUSAL_RECOVERY_MAX_ATTEMPTS if value else 0,
        }
    if not isinstance(value, Mapping):
        raise ValueError("content_refusal_recovery must be a boolean or object")
    unknown = set(value) - _CONTENT_REFUSAL_RECOVERY_FIELDS
    if unknown:
        raise ValueError(f"unknown content_refusal_recovery field(s): {', '.join(sorted(map(str, unknown)))}")
    enabled = value.get("enabled", True)
    if type(enabled) is not bool:
        raise ValueError("content_refusal_recovery.enabled must be boolean")
    mode = value.get("mode", DEFAULT_CONTENT_REFUSAL_RECOVERY_MODE)
    if not isinstance(mode, str) or mode != DEFAULT_CONTENT_REFUSAL_RECOVERY_MODE:
        raise ValueError(
            f"content_refusal_recovery.mode must be {DEFAULT_CONTENT_REFUSAL_RECOVERY_MODE!r}"
        )
    max_attempts = value.get(
        "max_attempts",
        DEFAULT_CONTENT_REFUSAL_RECOVERY_MAX_ATTEMPTS if enabled else 0,
    )
    if type(max_attempts) is not int or max_attempts < 0 or max_attempts > 1:
        raise ValueError("content_refusal_recovery.max_attempts must be 0 or 1")
    fresh_session = value.get("fresh_session", True)
    if type(fresh_session) is not bool:
        raise ValueError("content_refusal_recovery.fresh_session must be boolean")
    omit_history = value.get("omit_history", True)
    if type(omit_history) is not bool:
        raise ValueError("content_refusal_recovery.omit_history must be boolean")
    pointer_only = value.get("pointer_only", True)
    if type(pointer_only) is not bool:
        raise ValueError("content_refusal_recovery.pointer_only must be boolean")
    directive = value.get("directive")
    if directive is not None and (not isinstance(directive, str) or not directive.strip()):
        raise ValueError("content_refusal_recovery.directive must be a non-empty string or null")
    effective_enabled = bool(enabled and max_attempts > 0)
    if effective_enabled and not fresh_session:
        raise ValueError("content_refusal_recovery.fresh_session must be true when enabled")
    if effective_enabled and not omit_history:
        raise ValueError("content_refusal_recovery.omit_history must be true when enabled")
    result: dict[str, Any] = {
        "enabled": effective_enabled,
        "mode": mode,
        "max_attempts": max_attempts if effective_enabled else 0,
        "fresh_session": fresh_session,
        "omit_history": omit_history,
        "pointer_only": pointer_only,
    }
    if directive is not None:
        result["directive"] = directive.strip()
    return result


def resolve_content_refusal_recovery(config: Mapping[str, Any] | None) -> dict[str, Any]:
    """Resolve effective recovery settings from a session or route config mapping."""
    if not isinstance(config, Mapping):
        return normalize_content_refusal_recovery(None, default_enabled=False)
    raw = config.get("content_refusal_recovery")
    if raw is None:
        return normalize_content_refusal_recovery(None, default_enabled=False)
    try:
        return normalize_content_refusal_recovery(raw, default_enabled=False)
    except ValueError:
        return normalize_content_refusal_recovery(None, default_enabled=False)


def content_refusal_recovery_enabled(config: Mapping[str, Any] | None) -> bool:
    """Return True when single-stage content-refusal recovery is active on `config`."""
    policy = resolve_content_refusal_recovery(config)
    return bool(policy["enabled"] and policy["max_attempts"] >= 1)


def render_content_refusal_retry_directive(
    policy: Mapping[str, Any] | None, *, pointer_only: bool
) -> str:
    """Return the configured or default group-neutral retry directive."""
    if isinstance(policy, Mapping) and isinstance(policy.get("directive"), str) and policy["directive"].strip():
        return policy["directive"].strip()
    return CONTENT_REFUSAL_RETRY_DIRECTIVE if pointer_only else CONTENT_REFUSAL_RETRY_DIRECTIVE_KEEP_BODY
