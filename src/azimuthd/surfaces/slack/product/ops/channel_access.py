"""Verified Slack channel-member configuration and durable failure intake."""
import asyncio
import hashlib
import json
from pathlib import Path
import time

from azimuthd.tools.process.atomic_config import write_json
from azimuthd.tools.process.config_guard import config_lock
from azimuthd.surfaces.slack.product.ops.incident_config_guard import configuration_health
from azimuthd.surfaces.slack.product.ops.reply_modes import DEFAULT_PATH, load_modes, set_mode
from azimuthd.surfaces.slack.product.runtime_paths import RUNTIME_ROOT
import azimuthd.surfaces.slack.product.commands as slack_commands

VERSION = '2026-12-08-channel-members-v2'


def configure(root=RUNTIME_ROOT, enabled=None, *, include_private=False):
    path = Path(root) / 'config.json'
    if enabled is not None:
        if type(enabled) is not bool:
            raise ValueError('enabled must be boolean')
        with config_lock(path):
            cfg = json.loads(path.read_text())
            configuration_health(cfg, root)
            if enabled and include_private and not cfg.get('owner_user_id'):
                raise ValueError('channel member access requires a configured Slack owner')
            cfg['public_channel_members_enabled'] = enabled
            if include_private or not enabled:
                cfg['channel_members_enabled'] = enabled
            write_json(path, cfg)
    cfg = json.loads(path.read_text())
    if enabled is not None and cfg.get('public_channel_members_enabled') is not enabled:
        raise RuntimeError('public access readback mismatch')
    members = cfg.get('channel_members_enabled') is True
    if enabled is not None and (include_private or not enabled) and members != enabled:
        raise RuntimeError('channel member access readback mismatch')
    return {'ok': True, 'public_channel_members_enabled': members or cfg.get('public_channel_members_enabled') is True,
            'channel_members_enabled': members, 'private_channels': 'verified_members' if members else 'owner_only',
            'reply_mode_scope': 'channel',
            'saved': enabled is not None, 'version': VERSION}


def flush_reports(root=RUNTIME_ROOT, audit=None, *, config=None):
    from azimuthd.surfaces.slack.product.ops.incident_config_guard import flush_pending_service_incidents
    path = Path(root) / 'config.json'
    if config is None:
        config = json.loads(path.read_text()) if path.is_file() else {}
    return flush_pending_service_incidents(
        Path(root) / 'public-access-pending', config=config,
        on_error=(
            (lambda path, exc: audit('public_access.incident_intake_failed', {'error': type(exc).__name__, 'pending': path.name}))
            if audit else None
        ),
    )


def report_failure(ledger, cfg, event, event_id, stage):
    from azimuthd.surfaces.slack.product.ops.incident_config_guard import emit_durable_service_incident
    key = hashlib.sha256((event_id + ':' + stage).encode()).hexdigest()
    data = {'name': 'slack-public-access',
            'source': ':'.join((cfg['team_id'], event['channel'], event['ts'])),
            'observation': 'public-access:' + key, 'error': 'public_access_failed',
            'observed_at': time.time(), 'stage': stage, 'component_version': VERSION,
            'outcome': 'failed', 'impact': 'unavailable'}
    emit_durable_service_incident(
        ledger, RUNTIME_ROOT / 'public-access-pending', key + '.json', data,
        runtime_root=RUNTIME_ROOT, write_fn=write_json, config=cfg,
        flush_fn=lambda: flush_reports(audit=ledger.audit, config=cfg),
    )


async def retry_reports(stop, audit):
    while not stop.is_set():
        errors = await asyncio.to_thread(flush_reports)
        for error in errors:
            audit('public_access.incident_intake_failed', error)
        try:
            await asyncio.wait_for(stop.wait(), 10)
        except asyncio.TimeoutError:
            pass


def reply_mode_command(model, task):
    command = slack_commands.parse(task['body'])
    if command is None or command.name != 'reply-mode':
        return None
    if command.body not in ('', 'all', 'mentions'):
        return '用法：`!reply-mode` 查看；`!reply-mode all` 所有消息触发；`!reply-mode mentions` 仅 @ 触发。设置对整个频道生效。'
    path = model.cfg.get('reply_modes_file', DEFAULT_PATH)
    try:
        if command.body:
            set_mode(task['channel'], command.body, path)
        data = load_modes(path)
        mode = data['channels'].get(task['channel'], data['default'])
        if command.body and mode != command.body:
            raise RuntimeError('reply mode readback mismatch')
        model.ledger.audit('public_access.reply_mode', {'event_id': task['event_id'],
            'channel': task['channel'], 'sender': task['sender'], 'mode': mode,
            'saved': bool(command.body)})
    except Exception as exc:
        model.ledger.audit('public_access.reply_mode_failed', {'event_id': task['event_id'], 'error': type(exc).__name__})
        report_failure(model.ledger, model.cfg, {'channel': task['channel'], 'ts': task['message_ts']},
                       task['event_id'], 'reply_mode')
        raise
    label = '所有消息触发' if mode == 'all' else '仅 @ 触发'
    return ('已将本频道统一设为' if command.body else '本频道当前统一设置为') + label + '。' + (
        '切回所有消息触发时，请 @ 我并发送 `!reply-mode all`。' if mode == 'mentions' else '')
