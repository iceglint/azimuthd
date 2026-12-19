"""Core-owned calibration control. Drafts are scoped to an IM and speaker."""
import asyncio
import json
import logging

from azimuthd.core.authority.grant import session_grant
from azimuthd.core.edge.ports.contracts import ControlResult
from azimuthd.plugins.preferences.context import calibration_key, registry_config
from azimuthd.core.policy.models.model_selection import default_choice
from azimuthd.core.runtime.sessions.store_queries import calibration_draft, pending_control, put_calibration_draft
from azimuthd.plugins.preferences import profiles

from azimuthd.plugins.calibration.engine import CANCEL, CONFIRM, Dialogue
from azimuthd.plugins.calibration.persistence import change, describe
from azimuthd.plugins.calibration.runner import build_runner

LOG = logging.getLogger(__name__)


def _target_key(target):
    # Retain existing Slack keys, but use a distinct QQ group namespace.
    return (f'qq:{target.channel}', '') if target.platform == 'qq' else (target.channel, target.thread or '')


def calibration_allowed(cfg, target, actor, *, grant=None):
    return bool(grant and actor and grant.prompt_profile.actor == f'{target.platform}:{actor}'
                and grant.prompt_profile.calibration
                and grant.allows('calibration', f'{target.platform}:{target.channel}')
                and (target.platform == 'qq' or (target.platform == 'slack' and target.thread))
                and registry_config(cfg).get('profile_preferences_file'))


def _row(store, target, actor):
    return calibration_draft(store, *_target_key(target), actor)


def _has_saved_dialogue(row):
    return bool(row and row["state"] and json.loads(row["state"]).get("dialogue") is not None)


def has_draft(store, target, actor):
    if _has_saved_dialogue(_row(store, target, actor)):
        return True
    # Intake can run ahead of the control worker. Do not route a fast reply
    # to the ordinary model while its opt-in start control is pending.
    return pending_control(store, target, actor, operation='calibrate', action='start',
                           channel_scope=target.platform == 'qq')


def is_cancel(action, text=''):
    return action == "cancel" or (action == "reply" and text.strip().lower() in CANCEL)


def retire_draft(store, target, actor, *, audience=None, source_key='', response='', ok=False):
    row = _row(store, target, actor)
    if not _has_saved_dialogue(row):
        return False
    saved = json.loads(row["state"])
    put_calibration_draft(
        store, *_target_key(target), actor,
        json.dumps({
            'audience': saved.get('audience') if audience is None else str(audience),
            'dialogue': None,
            'ok': bool(ok),
        }, ensure_ascii=False),
        source_key or row["source_key"],
        response if response else row["response"],
    )
    return True


def _result(text, *, ok=True):
    return ControlResult(ok, "adapter_reply", {"text": text})


async def control(store, session, request, context):
    cfg, target = session.config, request.target
    actor = context.actor if context else None
    if not actor or target.platform not in {'slack', 'qq'} or (target.platform == 'slack' and not target.thread):
        return _result("请用自己的账号在当前对话中发起校准。", ok=False)
    action = request.action
    if action not in {"start", "reply", "status", "reset", "cancel"} or (action == 'reply' and not request.text.strip()):
        return _result("用法：`!calibrate`、`!calibrate status`、`!calibrate reset`、`!calibrate cancel`。", ok=False)
    grant = session_grant(session)
    cfg = registry_config(cfg)
    reply = request.text.strip()
    scope = '本群' if target.platform == 'qq' else '本线程'

    row = _row(store, target, actor)
    saved = json.loads(row["state"]) if row and row["state"] else {}
    has_saved = saved.get("dialogue") is not None
    audience = str(grant.audience) if grant else saved.get("audience")
    if saved and saved.get("audience") == audience and row["source_key"] == context.source_key:
        return _result(row["response"], ok=bool(saved.get("ok", True)))

    if has_saved and is_cancel(action, reply):
        text = f"已放弃{scope}的校准草稿；已保存偏好不变。"
        put_calibration_draft(store, *_target_key(target), actor,
                              json.dumps({'audience': audience, 'dialogue': None, 'ok': True},
                                         ensure_ascii=False),
                              context.source_key, text)
        return _result(text)

    if not calibration_allowed(cfg, target, actor, grant=grant):
        text = "本轮没有当前对话的校准权限，或未启用偏好存储。"
        if has_saved:
            retire_draft(store, target, actor, audience=audience,
                         source_key=context.source_key, response=text, ok=False)
        return _result(text, ok=False)
    subject = calibration_key(target, actor, grant)

    # A draft can contain original answers. Never replay it when the route
    # changes audience, even though the native user and channel are unchanged.
    if saved.get("audience") != str(grant.audience):
        if has_saved:
            no_draft = f"{scope}没有你的校准草稿；用 `!calibrate` 开始。"
            retire_draft(store, target, actor, audience=grant.audience,
                         source_key=context.source_key if action == "reply" else '',
                         response=no_draft if action == "reply" else '',
                         ok=False)
        saved = {}
    state = Dialogue(**saved["dialogue"]) if saved.get("dialogue") is not None else None
    try:
        if action == "status":
            return _result(await asyncio.to_thread(describe, cfg, subject))
        if action == "reset":
            await asyncio.to_thread(change, cfg, subject)
            state, text = None, f"已清空你的校准偏好和{scope}草稿。"
        elif is_cancel(action, reply):
            state, text = None, f"已放弃{scope}的校准草稿；已保存偏好不变。"
        elif action == "reply" and state is None:
            return _result(f"{scope}没有你的校准草稿；用 `!calibrate` 开始。", ok=False)
        elif action == "reply" and reply.lower() in CONFIRM:
            if not state.draft:
                return _result("还没有可保存的确认卡，请先回答这个问题。")
            await asyncio.to_thread(change, cfg, subject, entry=state.draft)
            state, text = None, "已保存你的表达偏好。"
        elif action == "start" and state:
            return _result(state.render())
        else:
            await asyncio.to_thread(profiles.load, cfg["profile_preferences_file"], cfg)
            choice = cfg.get("session_choice") or default_choice(store, session, target) or {}
            run = build_runner(cfg, harness=choice.get("backend"), model=choice.get("model"))
            state = await (state or Dialogue()).advance(run, reply if action == "reply" else None)
            text = state.render()
    except Exception as exc:
        # Do not post provider error payloads or configuration into IM.
        LOG.warning("Calibration failed: %s", type(exc).__name__)
        return _result("本轮校准未完成，已有草稿不变。请重试，或用 `!calibrate cancel` 放弃。", ok=False)
    put_calibration_draft(store, *_target_key(target), actor,
                          json.dumps({'audience': str(grant.audience), 'dialogue': state.serialize() if state else None,
                                      'ok': True}, ensure_ascii=False),
                          context.source_key, text)
    return _result(text)
