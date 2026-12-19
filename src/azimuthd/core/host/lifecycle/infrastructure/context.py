"""One catalog and status projection for every IM/harness.

Only adapters know channel/group identities. Reading this module never probes a
service, starts a process, writes a snapshot, or imports an IM implementation.
"""
from __future__ import annotations
from azimuthd.tools.process.environment import env_value
from azimuthd.core.edge.ports import paths

from contextlib import closing
from datetime import datetime, timezone
import json
import logging
import math
import os
from pathlib import Path
import sqlite3
import subprocess
import time

DEFAULT_CATALOG = paths.service_tools() / 'infrastructure-context/catalog.json'
DEFAULT_STATE = Path(paths.setting('CORTEX_INFRASTRUCTURE_STATE', paths.resolve_state_dir() / 'infrastructure/state.sqlite3'))
HEADER = '[SERVER-INFRASTRUCTURE-CONTEXT]'
VERSION = '1'
log = logging.getLogger(__name__)


def instructions(*, deployment_context: bool = True) -> str:
    from azimuthd.core.cognition.projection.context import admitted_text
    return admitted_text('azimuthd.core.host.lifecycle.infrastructure', 'context.md', deployment_context=deployment_context)


def stamp(value: float) -> str:
    return datetime.fromtimestamp(value, timezone.utc).isoformat(timespec='seconds')


def _timestamp(value) -> bool:
    return type(value) in (int, float) and math.isfinite(value) and value > 0


def validate_catalog(data: dict) -> dict:
    if not isinstance(data, dict) or data.get('schema_version') != 1:
        raise ValueError('catalog_schema')
    if not isinstance(data.get('revision'), str) or not data['revision'].strip():
        raise ValueError('catalog_revision')
    if not isinstance(data.get('services'), list) or not data['services']:
        raise ValueError('catalog_services')
    seen = set()
    for item in data['services']:
        if not isinstance(item, dict):
            raise ValueError('catalog_entry')
        for key in ('id', 'name', 'purpose', 'entry', 'guide', 'evidence'):
            if not isinstance(item.get(key), str) or not item[key].strip():
                raise ValueError('catalog_field')
        if item['id'] in seen:
            raise ValueError('catalog_duplicate')
        seen.add(item['id'])
        if item.get('audience') not in ('public', 'private'):
            raise ValueError('catalog_audience')
        if item.get('deployment') not in ('deployed', 'candidate'):
            raise ValueError('catalog_deployment')
        age = item.get('max_age_seconds', 300)
        if type(age) not in (float, int) or not math.isfinite(age) or age <= 0:
            raise ValueError('catalog_max_age')
        if 'monitor' in item and not isinstance(item['monitor'], str):
            raise ValueError('catalog_monitor')
        if 'required_skill' in item and (not isinstance(item['required_skill'], str)
                or not item['required_skill'] or '/' in item['required_skill']
                or item['required_skill'] in ('.', '..')):
            raise ValueError('catalog_required_skill')
    return data


def read_status(path: Path, names: list[str]) -> dict:
    """Read just the existing monitor rows; no Ledger/schema initialization."""
    if not names:
        return {}
    with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=.2)) as db:
        rows = db.execute('SELECT name,state,checked_at,checks FROM service_health WHERE name IN ('
                          + ','.join('?' for _ in names) + ')', names).fetchall()
    result = {}
    for name, state, checked_at, checks in rows:
        try:
            decoded = json.loads(checks)
            if not isinstance(decoded, dict):
                raise ValueError('checks_shape')
            result[name] = {'state': state, 'checked_at': checked_at, 'checks': decoded}
        except (TypeError, ValueError):
            result[name] = {'error': 'invalid_status_record'}
    return result


def observation(item: dict, record: dict | None, now: float) -> dict:
    if item['deployment'] == 'candidate':
        return {'state': 'candidate'}
    if not record:
        return {'state': 'unknown', 'reason': 'no_observation'}
    if record.get('error'):
        return {'state': 'unknown', 'reason': record['error']}
    checked = record.get('checked_at')
    if not _timestamp(checked) or checked > now + 5:
        return {'state': 'unknown', 'reason': 'invalid_observation_time'}
    state = record.get('state')
    checks = record.get('checks', {})
    result = {'state': 'unknown', 'checked_at': checked, 'observed_state': state,
              'scope': checks.get('verification_scope', 'unspecified')}
    if now - checked > item.get('max_age_seconds', 300):
        result.update(state='stale', reason='observation_expired')
        return result
    if checks.get('ok') is True and state in ('failed', 'unhealthy', 'degraded'):
        result['state'] = 'recovery_pending'
        return result
    if state in ('failed', 'unhealthy', 'degraded') or checks.get('ok') is False:
        result['state'] = 'unavailable' if state != 'degraded' else 'degraded'
        return result
    if state != 'healthy' or checks.get('ok') is not True:
        return result
    result['state'] = 'ready'
    # A current readiness observation is not a functional check. Retain a
    # separately dated success only while its definition and freshness match.
    last = checks.get('last_functional_success') or {}
    if not isinstance(last, dict):
        last = {}
    at = last.get('at')
    if (isinstance(last, dict) and _timestamp(at) and -5 <= now - at <= item.get('max_age_seconds', 300)
            and last.get('definition_sha256') == checks.get('definition_sha256')
            and last.get('definition_sha256')):
        result['functional_at'] = at
    elif checks.get('functional_verified') is True or (
            checks.get('functional') is True and isinstance(checks.get('render'), dict)
            and checks['render'].get('ok') is True):
        result['functional_at'] = checked
    return result


def snapshot(*, audience: str, skill_roots=(), catalog_path=None, state_path=None, now=None, status_reader=read_status) -> dict:
    """Project the Controller scope, not the IM channel's privacy setting.

    Workspace consumers discover privately installed capabilities from their
    existing Skill installation. Discovery never authorizes an operation.
    """
    if audience not in ('public', 'private', 'workspace', 'unknown'):
        raise ValueError('invalid Controller capability scope')
    now = time.time() if now is None else now
    catalog = Path(catalog_path or os.environ.get('CONTROLLER_INFRASTRUCTURE_CATALOG', DEFAULT_CATALOG))
    state = Path(state_path or os.environ.get('CONTROLLER_INFRASTRUCTURE_STATE_DB', DEFAULT_STATE))
    result = {'schema_version': 1, 'sampled_at': now, 'audience': audience, 'catalog': str(catalog),
              'services': [], 'issues': [], 'revision': 'unavailable'}
    try:
        data = validate_catalog(json.loads(catalog.read_text()))
    except (OSError, ValueError, UnicodeError) as exc:
        result['issues'].append('catalog_unavailable:' + type(exc).__name__)
        return result
    result['revision'] = data['revision']
    def included(item):
        if item['audience'] == 'public' or audience == 'private':
            return True
        skill = item.get('required_skill')
        return audience == 'workspace' and bool(skill) and any(
            (Path(root) / skill / 'SKILL.md').is_file() for root in skill_roots)
    selected = [s for s in data['services'] if included(s)]
    names = list(dict.fromkeys(s['monitor'] for s in selected if s.get('monitor') and s['deployment'] == 'deployed'))
    try:
        states = status_reader(state, names)
    except (OSError, ValueError, sqlite3.Error):
        states = {}
        result['issues'].append('status_source_unavailable')
    for item in selected:
        value = observation(item, states.get(item.get('monitor')), now)
        if value.get('reason') in ('invalid_status_record', 'invalid_observation_time'):
            result['issues'].append('status_record_invalid:' + item['id'])
        result['services'].append({**item, 'observation': value})
    return result


def render(pack: dict) -> str:
    rows = pack['services']
    counts = {name: sum(r['observation']['state'] == name for r in rows)
              for name in ('ready', 'unavailable', 'degraded', 'recovery_pending', 'unknown', 'stale', 'candidate')}
    lines = [HEADER, instructions(deployment_context=pack['audience'] == 'private'),
             f"目录版本 {pack['revision']}；快照 {stamp(pack['sampled_at'])}；Controller 能力范围 {pack['audience']}。",
             f"本目录适用 {len(rows)} 项：最近就绪 {counts['ready']}，检查异常/降级 {counts['unavailable'] + counts['degraded']}，"
             f"恢复待核验 {counts['recovery_pending']}，"
             f"未知/过期 {counts['unknown'] + counts['stale']}，候选未部署 {counts['candidate']}。"]
    if pack['audience'] == 'unknown':
        lines.append('当前会话受众尚未核实；此处列出公共入口，私有能力范围待核实。')
    labels = {'ready': '就绪', 'unavailable': '检查异常', 'degraded': '降级', 'unknown': '未核验',
              'recovery_pending': '就绪检查通过，历史事故恢复待核验',
              'stale': '观测过期', 'candidate': '候选，未部署'}
    for row in rows:
        obs = row['observation']
        status = labels[obs['state']]
        if obs.get('checked_at'):
            status += '@' + stamp(obs['checked_at'])
        if obs.get('scope'):
            status += '；核验范围=' + str(obs['scope'])
        if obs.get('functional_at'):
            status += '；功能验证@' + stamp(obs['functional_at'])
        elif obs['state'] == 'ready':
            status += '；仅就绪检查'
        elif obs['state'] == 'stale':
            status += '；此前=' + str(obs.get('observed_state'))
        lines.append(f"- {row['name']}：{row['purpose']}｜{row['entry']}｜说明 {row['guide']}｜{status}")
    if pack['issues']:
        lines.append('上下文降级：' + '，'.join(pack['issues']) + '。请查本实例的服务目录。')
    lines.append('[/SERVER-INFRASTRUCTURE-CONTEXT]')
    return '\n'.join(lines)


_report_after = 0.0


def report_failure(pack: dict) -> dict:
    """Bounded intake into the existing durable incident pipeline, not a sender.

    Activation registers infrastructure-context first. Errors remain visible to
    the caller; intake failures are retried on later calls, at most once/minute
    per worker. Once accepted the existing outbox owns durable delivery/retry.
    """
    global _report_after
    if not pack['issues']:
        return {'status': 'not_needed'}
    now = time.monotonic()
    if now < _report_after:
        return {'status': 'throttled'}
    _report_after = now + 60
    from azimuthd.tools.inspection.incident_cli import service_report_argv
    command = service_report_argv(paths.setting, override='CONTROLLER_INFRASTRUCTURE_INCIDENT_CLI',
        arguments=['--service', 'infrastructure-context',
            '--source', env_value('AZIMUTH_INFRASTRUCTURE_SOURCE', 'infrastructure-context'),
            '--aggregate', '--error', 'context_unavailable',
            '--observed-at', str(time.time()), '--outcome', 'degraded', '--stage', 'context_projection',
            '--component-version', VERSION, '--impact', 'verification_failed'])
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=5, check=False)
        body = json.loads(result.stdout) if result.returncode == 0 else {}
        if result.returncode != 0 or not isinstance(body, dict) or body.get('ok') is not True:
            raise ValueError('intake_unconfirmed')
        return {'status': 'recorded'}
    except (OSError, ValueError, subprocess.TimeoutExpired):
        log.warning('infrastructure_context incident intake unconfirmed')
        return {'status': 'unconfirmed'}


_DEFAULT_REPORTER = object()


def append_context(prompt: str, *, audience: str, reporter=_DEFAULT_REPORTER, **kwargs) -> str:
    if reporter is _DEFAULT_REPORTER:
        reporter = report_failure
    pack = snapshot(audience=audience, **kwargs)
    try:
        content = render(pack)
    except (OSError, ValueError):
        pack['issues'].append('instruction_admission_failed')
        content = HEADER + '\n基础设施上下文无法加载；请查本实例的服务目录。\n[/SERVER-INFRASTRUCTURE-CONTEXT]'
    if pack['issues'] and reporter is not None:
        report = reporter(pack)
        if report.get('status') == 'unconfirmed':
            content += '\n基础设施上下文故障的公共 incident 入口尚未确认接收。'
    return prompt + '\n\n' + content


def verify_projection() -> dict:
    """Functional probe for the existing incident daemon; no service probing.

    Verifies the complete catalog, state reader and rendered capability index.
    It does not claim that every consumer has loaded the code or prove the
    underlying business services healthy.
    """
    pack = snapshot(audience='private')
    try:
        rendered = render(pack)
        complete = all(row['entry'] in rendered and row['guide'] in rendered for row in pack['services'])
        ok = not pack['issues'] and complete
    except (OSError, ValueError):
        ok = False
        pack['issues'].append('instruction_admission_failed')
    return {'ok': ok, 'revision': pack['revision'], 'services': len(pack['services']),
            'checked_at': pack['sampled_at'],
            'issues': pack['issues'], 'scope': 'catalog-status-render-projection'}
