"""Native execution and presentation decisions behind the Harness runtime port."""
from dataclasses import replace
from types import SimpleNamespace

from azimuthd.harnesses.agy.agy_acp import is_agy_system_banner as is_system_banner, strip_agy_retry_banners as strip_retry_banners
from azimuthd.harnesses.common.capacity import quota_outlasts_retry
from azimuthd.harnesses.common.errors import GOOGLE_AI_ULTRA_MONTHLY_QUOTA_DETAIL, agy_envelope_diagnostic, classify_harness_error
from azimuthd.harnesses.common.common import item_text
from azimuthd.harnesses.dsh.dsh_provider import DEFAULT_DEEPSEEK_API_KEY_FILE as default_deepseek_key_file
from azimuthd.harnesses.common.availability import availability_domain


async def _maybe_midturn_nudge(harness_root, workspace, *, announce_in_reply: bool = True):
    """Best-effort zero-extra-turn mid-turn nudge for Codex/DSH without touching Consumption.pending."""
    from azimuthd.core.runtime.turns.tool_reuse_guard import build_midturn_nudge
    active = getattr(harness_root, 'active', harness_root)
    backend = getattr(harness_root, 'active_backend', None)
    if backend == 'agy' or active is None or getattr(active, 'terminal', False):
        return
    nudge = build_midturn_nudge(workspace, announce_in_reply=announce_in_reply)
    try:
        if (backend == 'codex' or hasattr(active, 'server')) and getattr(active, 'server', None) and getattr(active, 'thread_id', None):
            await active.server.request(
                'thread/inject_items',
                {
                    'threadId': active.thread_id,
                    'items': [
                        {
                            'type': 'message',
                            'role': 'developer',
                            'content': [{'type': 'input_text', 'text': nudge}],
                        }
                    ],
                },
                timeout=3,
            )
        elif enqueue := getattr(active, 'enqueue_nudge', None):
            enqueue(nudge)
    except Exception:
        return


def quota_outage(error, items):
    detail = str(error.get('detail') or '')
    # OpenCode confirms the monthly refusal without publishing a reset time.
    if (error.get('code') == 'quota_exhausted' and error.get('retryable') is False
            and detail == GOOGLE_AI_ULTRA_MONTHLY_QUOTA_DETAIL
            and any(kind in {'c2c', 'automatic'} for kind, _ in items)):
        return True
    probe = SimpleNamespace(code=error.get('code'), uncertain=False, detail=detail)
    return quota_outlasts_retry(probe)


def quota_notice(code, detail):
    if code == 'quota_exhausted':
        if detail == GOOGLE_AI_ULTRA_MONTHLY_QUOTA_DETAIL:
            return '当前账号本月的 Google AI Ultra 第三方应用额度已用尽。请切换到其他可用模型，或等待额度重置后再试。'
    return None


def preserve_reapplied_account(before_choice, session):
    if (before_choice.harness == session.harness == 'agy'
            and before_choice.config.get('agy_account_id')
            and before_choice.config.get('provider') == session.config.get('provider')
            and session.config.get('fallback_harnesses') != []):
        # Reapplying the preferred model is not an account switch. Route
        # selection below must compare to the *last actual* native account.
        session = replace(session, native_session_id=before_choice.native_session_id,
            config={**session.config, 'agy_account_id': before_choice.config['agy_account_id']})
    return session


def observe_review_capacity(attempt_route):
    return attempt_route.harness == 'codex'


def defer_workspace_audit(current_route):
    return current_route.harness == 'agy'


def reuse_nudge_allowed(harness):
    return harness != 'agy'


def missing_native_final(code):
    return code in {'agy_empty_terminal_response', 'empty_response_after_thinking'}


def _verify_consumption_silence(original, native: str, *, note_native_final: bool = False) -> dict:
    from azimuthd.harnesses.common.common import Consumption, NO_REPLY
    accounting = Consumption()
    accounting.reset((original,), None)
    if note_native_final:
        accounting.note_reply(NO_REPLY, 'native-final', covered={original.item_id})
    accounting.consumed = {original.item_id}
    verified = accounting.result(NO_REPLY, native)
    if verified.disposition != 'no_reply' or verified.parts:
        raise ValueError('current harness does not accept the proven silent result')
    return {'parts': [], 'disposition': verified.disposition, 'native_session_id': native}


def native_goal_available(session):
    return session.config.get('preferred_harness', session.harness) == 'codex'


def observer_available(harness):
    return harness in {'codex', 'dsh', 'agy', 'claude'}
