"""Provider failure presentation shared with Surface hooks."""
import re

from azimuthd.core.edge.ports.harness_registry import turn_policy
from azimuthd.core.edge.ports.provider_refusal import CONTENT_REFUSAL_CODES, NATIVE_POLICY_REFUSAL_TEXT, PROMPT_SAFETY_REFUSAL_TEXT, is_content_refusal, translate_content_safety_refusal

NO_AUDIO = '当前模型或通道不能直听语音，且没有可用转写。请换支持语音的模型、配置语音转写，或补发文字。'

_ERROR_URL_RE = re.compile(r'\[([^\]]+)\]\(https?://[^\)]+\)|https?://\S+')


def format_channel_error_notice(session, error: dict, *, audience: str | None = None) -> str:
    """Translate raw internal failure codes/details into clean user-facing notices."""
    code = str(error.get('code') or 'turn_failed')
    raw_detail = str(error.get('detail') or '').strip()
    detail = turn_policy().strip_retry_banners(raw_detail).strip()
    safety_text = translate_content_safety_refusal(detail)
    if code == 'VoiceUnavailable' and detail in {'voice_transcription_unavailable', 'voice_login_unavailable'}:
        return NO_AUDIO
    if code == 'VoiceUnavailable' and detail == 'voice_provider_capacity':
        return '抱歉，当前语音识别服务的额度或容量已耗尽，这条语音暂时无法转写。请稍后重试或改发文字。'
    if error.get('content_refusal_recovery_exhausted') and (
        code.lower() == 'content_refused' or audience == 'public'
    ):
        return PROMPT_SAFETY_REFUSAL_TEXT
    if code.lower() in CONTENT_REFUSAL_CODES and code.lower() != 'content_refused':
        return NATIVE_POLICY_REFUSAL_TEXT
    if is_content_refusal(code):
        return safety_text or PROMPT_SAFETY_REFUSAL_TEXT
    if safety_text:
        return safety_text
    if code == 'model_unavailable':
        return '当前模型不受供应方支持。请在模型菜单中选择其他可用模型，再重试这条请求。'
    if notice := turn_policy().quota_notice(code, detail):
        return notice
    if (turn_policy().missing_native_final(code)
            or (code == 'invalid_request' and error.get('uncertain'))):
        return '这次模型没生成最终回复，之前的进度消息不代表任务已完成。'
    from azimuthd.core.edge.ports.platform_registry import behavior
    summary = behavior(session.target.platform, 'turn_error_summary', error)
    if summary:
        return summary
    surface_notice = behavior(session.target.platform, 'error_notice', code)
    if surface_notice:
        return surface_notice
    cleaned_detail = re.sub(r'^\s*⚠\ufe0f?\s*', '', detail)
    cleaned_detail = _ERROR_URL_RE.sub(lambda m: m.group(1) or '', cleaned_detail).strip()
    if cleaned_detail:
        return f'Cortex task failed: {code}. {cleaned_detail}'
    return f'Cortex task failed: {code}.'
