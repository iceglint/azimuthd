"""Provider content-refusal codes and banners shared by execution and reconciliation."""
import re


# Preserve the native wire codes in failure records. Guardian's tooManyDenials
# and workspace hook denials are not provider content refusals.
PROVIDER_CONTENT_REFUSAL_CODES = (
    'content_refused', 'cyberPolicy', 'bioPolicy', 'misalignmentPolicyViolation',
)
CONTENT_REFUSAL_CODES = tuple(code.lower() for code in PROVIDER_CONTENT_REFUSAL_CODES)
NATIVE_POLICY_REFUSAL_TEXT = "上游模型因内容安全策略终止了这次处理，未能完成回复。"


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
    if _PROMPT_SAFETY_REFUSAL_RE.match(value):
        return "prompt_blocked"
    if _OUTPUT_SAFETY_REFUSAL_RE.match(value):
        return "output_blocked"
    return None


def translate_content_safety_refusal(value: str) -> str | None:
    """Translate raw English provider content-safety refusals into natural Chinese."""
    kind = content_safety_refusal_kind(value)
    if kind == "prompt_blocked":
        return PROMPT_SAFETY_REFUSAL_TEXT
    if kind == "output_blocked":
        return OUTPUT_SAFETY_REFUSAL_TEXT
    return None


_CONTENT_REFUSAL = re.compile(r'\b(?:refused to answer under (?:its|the) content safety review|'
                      r'content[_ ]safety[_ ](?:review|filters?)|content[_ ]refused)\b', re.IGNORECASE)

def is_content_refusal(value):
    return bool(_CONTENT_REFUSAL.search(str(value or '')))
