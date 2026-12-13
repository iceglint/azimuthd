"""Core-owned calibration control. Drafts are scoped to an IM and speaker."""
import asyncio
import json
import logging

from cortex.contracts import ControlResult
from cortex.model_selection import default_choice
from cortex_plugins.preferences import profiles

from .engine import CANCEL, CONFIRM, Dialogue
from .persistence import change, describe
from .runner import build_runner

LOG = logging.getLogger(__name__)


def _target_key(target):
    # Retain existing Slack keys, but use a distinct QQ group namespace.
    return (f'qq:{target.channel}', '') if target.platform == 'qq' else (target.channel, target.thread or '')


def calibration_allowed(cfg, target, actor):
    return bool(actor and (target.platform == 'qq' or (target.platform == 'slack' and target.thread))
                and cfg.get('profile_preferences_file')
                and (not cfg.get('public') or cfg.get('allow_member_calibration') is True))


def _row(store, target, actor):
    return store.db.execute(
        "SELECT state, source_key, response FROM calibration_drafts WHERE channel=? AND thread=? AND actor=?",
        (*_target_key(target), actor)).fetchone()


def has_draft(store, target, actor):
    row = _row(store, target, actor)
    if row and row["state"] is not None:
        return True
    # Intake can run ahead of the control worker. Do not route a fast reply
    # to the ordinary model while its opt-in start control is pending.
    return bool(store.db.execute(
        """SELECT 1 FROM inbox
           WHERE actor=? AND state='queued' AND json_extract(control,'$.operation')='calibrate'
           AND json_extract(control,'$.action')='start'
           AND json_extract(target,'$.platform')=? AND json_extract(target,'$.channel')=?
           AND (?='qq' OR json_extract(target,'$.thread')=?) LIMIT 1""",
        (actor, target.platform, target.channel, target.platform, target.thread)).fetchone())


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
    if cfg.get("public") and cfg.get("allow_member_calibration") is not True:
        return _result("这个开放频道没有启用成员校准。", ok=False)
    if not cfg.get("profile_preferences_file"):
        return _result("部署没有配置偏好存储，请联系管理员。", ok=False)

    row = _row(store, target, actor)
    if row and row["source_key"] == context.source_key:
        return _result(row["response"])
    state = Dialogue(**json.loads(row["state"])) if row and row["state"] is not None else None
    reply = request.text.strip()
    scope = '本群' if target.platform == 'qq' else '本线程'
    try:
        if action == "status":
            return _result(await asyncio.to_thread(describe, cfg, actor))
        if action == "reset":
            await asyncio.to_thread(change, cfg, actor)
            state, text = None, f"已清空你的校准偏好和{scope}草稿。"
        elif action == "cancel" or (action == "reply" and reply.lower() in CANCEL):
            state, text = None, f"已放弃{scope}的校准草稿；已保存偏好不变。"
        elif action == "reply" and state is None:
            return _result(f"{scope}没有你的校准草稿；用 `!calibrate` 开始。", ok=False)
        elif action == "reply" and reply.lower() in CONFIRM:
            if not state.draft:
                return _result("还没有可保存的确认卡，请先回答这个问题。")
            await asyncio.to_thread(change, cfg, actor, entry=state.draft)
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
    with store.tx():
        store.db.execute(
            """INSERT INTO calibration_drafts(channel,thread,actor,state,source_key,response) VALUES(?,?,?,?,?,?)
               ON CONFLICT(channel,thread,actor) DO UPDATE
               SET state=excluded.state, source_key=excluded.source_key,response=excluded.response""",
            (*_target_key(target), actor, json.dumps(state.serialize(), ensure_ascii=False) if state else None,
             context.source_key, text))
    return _result(text)
