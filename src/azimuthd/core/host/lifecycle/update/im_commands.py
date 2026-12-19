"""Deterministic IM policy; no task-API or model-write surface."""
from azimuthd.tools.process.environment import env_value
import asyncio
from pathlib import Path
import re
import sqlite3

from azimuthd.core.authority.field_policy import field_key
from azimuthd.core.authority.grant import TurnGrant
from azimuthd.core.edge.ports.contracts import ControlResult
from azimuthd.core.host.lifecycle.update.cli import MODES
from azimuthd.core.host.lifecycle.update.config import Context, change, no_check, no_install
from azimuthd.core.host.lifecycle.update.engine import check, view
from azimuthd.core.host.lifecycle.update.install import detect_install_method, SUPPORTED

PREFIX = re.compile(r'^[!！/]update(?:\s+(.*))?$', re.I | re.S)
USAGE = ('更新命令：!update status / check / on / off / notify / every 6h / '
         'scope stable|minor|patch / restart idle|manual / dsh on|off / now')


def parse(text):
    m = PREFIX.fullmatch(text)
    return (m[1] or '').strip() if m else None


def edits(action, arg):
    if not arg and action in ('on', 'off', 'notify'):
        return MODES[{'on': 'enable', 'off': 'disable', 'notify': 'notify'}[action]]
    if action == 'every':
        m = re.fullmatch(r'([0-9]{1,3})([hd])', arg)
        if not m:
            raise ValueError('用 1h..168h 或 1d..7d，例如 !update every 3d。')
        hours = int(m[1]) * (24 if m[2] == 'd' else 1)
        if not 1 <= hours <= 168:
            raise ValueError('更新检查周期必须在 1h..168h。')
        return {'check_interval_hours': hours}
    if action == 'interval' and re.fullmatch(r'[0-9]{1,3}(?:\.[0-9]+)?', arg) and 1 <= float(arg) <= 168:
        return {'check_interval_hours': float(arg)}
    if action == 'scope' and arg in ('stable', 'minor', 'patch'):
        return {'scope': arg}
    if action == 'restart' and arg in ('idle', 'manual'):
        return {'restart_policy': arg}
    if action == 'dsh' and arg in ('on', 'off'):
        return {'sync_dsh_plugin': arg == 'on'}
    raise ValueError(USAGE)


def describe(data):
    mode = {'auto': '自动安装', 'notify': '仅提醒', 'off': '关闭'}[data['mode']]
    text = [
        f"Azimuthd {data['current']}；PyPI 最新稳定版 {data['latest_pypi'] or '未知'}；"
        f"npm 最新稳定版 {data['latest_npm'] or '未知'}。",
        f"更新模式：{mode}；每 {data['check_interval_hours']:g} 小时；范围 {data['scope']}；"
        f"重启 {data['restart_policy']}；DSH 联动{'开' if data['sync_dsh_plugin'] else '关'}。",
        f"最近检查：{data['check_status']}；最近更新：{data['last_result'] or '无'}。",
    ]
    if data.get('last_request'):
        request_state = {'awaiting_receipt': '等待受理回执送达', 'receipt_expired': '回执超时，未安装，请重新发 !update now',
                         'receipt_failed': '回执未送达，未安装', 'executing': '正在执行'}
        text.append('最近立即更新请求：' + request_state.get(data['last_request'], data['last_request']) + '。')
    if data.get('installation_disabled'):
        text.append('环境变量已禁用安装。')
    if data.get('install_method'):
        text.append('安装方式：' + data['install_method'] + ('。' + data['guidance'] if data.get('guidance') else '。'))
    if data.get('restart_state') == 'pending_manual_restart':
        text.append('新版本已安装；重启服务后生效。')
    return '\n'.join(text)


def permitted(grant: TurnGrant, field, argument):
    action = (argument.strip() or 'status').lower().split(None, 1)[0]
    return (grant.allows('control.update', field)
            or (action in ('status', 'check') and grant.allows('control.update.read', field)))


async def control(store, session, request, context, *, grant=None):
    def reply(text):
        return ControlResult(True, 'adapter_reply', {'text': text})

    if grant is None:
        return ControlResult(False, 'control_forbidden')
    if not permitted(grant, field_key(session.target), request.argument):
        return ControlResult(False, 'control_forbidden')
    scope = grant.audience
    words = (request.argument.strip() or 'status').lower().split(None, 1)
    action, arg = words[0], words[1].strip() if len(words) > 1 else ''
    if action in ('status', 'check', 'now') and arg:
        return reply(USAGE)
    try:
        ctx = await asyncio.to_thread(Context.load, request.config_path)
        if action == 'now':
            if no_check() or no_install():
                return reply('环境变量已禁止更新。')
            install = await asyncio.to_thread(detect_install_method, ctx.raw)
            if install.method not in SUPPORTED:
                return reply('当前安装方式不支持自助更新。')
            if context is None:
                return reply('无法确认更新请求的回执，未执行。')
            row = store.db.execute('SELECT item_id FROM inbox WHERE session_id=? AND source_key=?',
                                   (session.session_id, context.source_key)).fetchone()
            if not row or ctx.db.resolve() != Path(store.path).resolve():
                return reply('无法确认回执与更新数据库使用同一配置，未执行。')
            from azimuthd.core.host.lifecycle.update.requests import finish, register
            from azimuthd.core.host.lifecycle.update.scheduler import launch
            if not await asyncio.to_thread(register, ctx, row[0]):
                return reply('已有立即更新请求在等回执或执行，请先查看 !update status。')
            try:
                await asyncio.to_thread(launch, ctx, receipt=(session.session_id, row[0]))
            except OSError:
                await asyncio.to_thread(finish, ctx, row[0], 'launch_failed')
                raise
            return reply('已受理。回执送达后才会后台检查并在空闲时尝试升级；可发 !update status 查看结果。')
        if action == 'check':
            data = await asyncio.to_thread(check, ctx, force=True, privacy=scope)
        else:
            if action != 'status':
                try:
                    changes = edits(action, arg)
                except ValueError as exc:
                    return reply(str(exc))
                ctx = await asyncio.to_thread(change, ctx.path, changes)
            data = await asyncio.to_thread(view, ctx, scope)
        return reply(describe(data))
    except (OSError, ValueError, TypeError, sqlite3.Error):
        return reply('无法读取或更新 Azimuthd 配置，请在宿主机运行 azimuthctl doctor 检查。')


def host_config(store, explicit):
    import os
    if explicit:
        return str(explicit)
    if env_value('AZIMUTH_CONFIG'):
        return env_value('AZIMUTH_CONFIG')
    if store.path not in ('', ':memory:'):
        return str(Path(store.path).resolve().parent / 'config.json')
    return None
