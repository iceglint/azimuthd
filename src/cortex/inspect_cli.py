"""Read-only saved, predicted and last-used facts. Never opens a mutable Store."""
from dataclasses import asdict
import json
from pathlib import Path
import sqlite3
import time

from .contracts import Target
from .document_consumption import generation_name, expected_consumers
from .hot_document import read_receipts
from .harness_registry import assess_capabilities, names, access_level, get
from .live_policy import LivePolicy
from .platform_registry import activate, behavior
from .route_cli import settings, target
from .routes import RouteTable


def _json_file(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError, TypeError):
        return None


def _rows(db, query, parameters=()):
    if db is None:
        return []
    try:
        return [dict(row) for row in db.execute(query, parameters)]
    except sqlite3.Error:
        return []


def _database(root):
    path = Path(root.get('db_path') or root.get('db') or Path(root['state_dir'])/'core.sqlite3').absolute()
    if not path.is_file():
        return None
    db = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)
    db.row_factory = sqlite3.Row
    db.execute('PRAGMA query_only=ON')
    return db


def _sessions(db, platform, channel):
    worker_columns = {row['name'] for row in _rows(db, 'PRAGMA table_info(workers)')}
    worker_fields = ', '.join(f'w.{key}' if key in worker_columns else f'NULL AS {key}'
                              for key in ('generation', 'pid', 'birth', 'host_generation', 'pipeline_generation'))
    worker_join = 'LEFT JOIN workers w ON w.session_id=s.session_id' if worker_columns else ''
    worker_active = "OR w.state='running'" if 'state' in worker_columns else ''
    return _rows(db, f"""SELECT s.session_id, json_extract(s.data,'$.harness') harness,
        json_extract(s.data,'$.config.model') model, json_extract(s.data,'$.config.provider') provider,
        json_extract(s.data,'$.config.effort') effort, t.turn_id, t.state, {worker_fields}
        FROM sessions s LEFT JOIN turns t ON t.session_id=s.session_id AND t.state IN ('running','presenting')
        {worker_join}
        WHERE json_extract(s.data,'$.target.platform')=? AND json_extract(s.data,'$.target.channel')=?
          AND (t.turn_id IS NOT NULL {worker_active})""", (platform, channel))


def _process_alive(instance_id):
    try:
        pid, birth = instance_id.partition(':')[0].split('-', 1)
        actual = Path('/proc')/str(int(pid))/'stat'
        return actual.read_text().rsplit(')', 1)[1].split()[19] == birth
    except (OSError, ValueError, IndexError):
        return False


def actual_receipts(receipts, *, expected_digest=None, generations=(), process_generations=None,
                    expected=None, max_age=300, now=None):
    now = time.time() if now is None else now
    result = []
    active_expected = {row['instance_id']: row for row in expected or () if _process_alive(row['instance_id'])}
    for receipt in receipts:
        reason = None
        if not _process_alive(receipt.instance_id):
            reason = 'instance_gone'
        elif now - receipt.last_attempt_at > max_age:
            reason = 'receipt_expired'
        elif (receipt.code_generation == 'unknown' or generations and receipt.code_generation not in generations
              or receipt.instance_id in active_expected
              and active_expected[receipt.instance_id].get('generation', receipt.code_generation) != receipt.code_generation
              or process_generations is not None and receipt.instance_id.partition(':')[0] in process_generations
              and receipt.code_generation not in process_generations[receipt.instance_id.partition(':')[0]]):
            reason = 'generation_unverified'
        row = asdict(receipt)
        row['state'] = 'unknown' if reason else receipt.status
        row['unknown_reason'] = reason
        row['matches_saved'] = receipt.applied_digest == expected_digest if expected_digest else None
        row['active'] = _process_alive(receipt.instance_id) and (expected is None or receipt.instance_id in active_expected)
        result.append(row)
    current = [row for row in result if row['active']]
    missing = sorted(set(active_expected) - {row['instance_id'] for row in current})
    return {'state': 'unknown' if not current or missing or any(row['state'] == 'unknown' for row in current)
            else 'mixed' if any(row['state'] != 'applied' or row['matches_saved'] is False for row in current)
            else 'applied', 'consumers': result, 'missing_consumers': missing,
            'meaning': 'last-used per current consumer boundary; retired instances retained as history'}


def _process_generations(root, sessions):
    result = {}
    for path in Path(root['state_dir']).glob('*-health.json'):
        health = _json_file(path)
        if not isinstance(health, dict) or time.time() - health.get('heartbeat', 0) > 60:
            continue
        try:
            pid = int(health['pid'])
            birth = (Path('/proc')/str(pid)/'stat').read_text().rsplit(')', 1)[1].split()[19]
        except (OSError, KeyError, ValueError, IndexError):
            continue
        if health.get('birth') and health['birth'].rsplit(':', 1)[-1] != birth:
            continue
        result[f'{pid}-{birth}'] = {generation_name(health.get('loaded_generation'))} - {'unknown'}
    for session in sessions:
        if session.get('pid') and session.get('birth'):
            identity = f"{session['pid']}-{session['birth'].rsplit(':', 1)[-1]}"
            result[identity] = {session.get(key) for key in ('generation', 'host_generation', 'pipeline_generation')} - {None}
    return result


def _availability_facts(data):
    if not isinstance(data, dict) or not isinstance(data.get('providers'), dict):
        return None
    allowed = ('failed_at', 'until', 'probe_until', 'code', 'kind', 'source', 'family')
    return {'providers': {key: {field: row[field] for field in allowed if field in row}
                          for key, row in data['providers'].items() if isinstance(row, dict)}}


def target_facts(root, filename, platform, channel):
    # Binding a Store here would emit routes incident/resolved writes.
    table = RouteTable(filename, root=root)
    entry = table.entries(platform, enabled_only=False).get(channel) or {}
    model, source, role = table.model(platform, channel)
    db = _database(root)
    try:
        sessions = _sessions(db, platform, channel)
        defaults = _rows(db, 'SELECT choice FROM model_defaults WHERE platform=? AND channel=?', (platform, channel))
        incidents = _rows(db, """SELECT DISTINCT i.incident_key,i.code,i.first_seen,i.last_seen,i.resolved
            FROM incidents i JOIN sessions s ON
                (i.incident_key IN ('session:'||s.session_id, 'worker:'||s.session_id)
                 OR EXISTS(SELECT 1 FROM turns t WHERE t.session_id=s.session_id AND i.incident_key='turn:'||t.turn_id)
                 OR EXISTS(SELECT 1 FROM deliveries d WHERE d.source_session=s.session_id AND i.incident_key='delivery:'||d.delivery_id))
            WHERE json_extract(s.data,'$.target.platform')=? AND json_extract(s.data,'$.target.channel')=?
            ORDER BY i.last_seen DESC LIMIT 20""", (platform, channel))
        notices = _rows(db, """SELECT n.notice_id,n.projection,n.created FROM notices n JOIN sessions s
            ON n.session_id=s.session_id WHERE json_extract(s.data,'$.target.platform')=?
            AND json_extract(s.data,'$.target.channel')=? ORDER BY n.created DESC LIMIT 20""", (platform, channel))
        spec = capability_spec(root, table, model, platform, channel)
    finally:
        if db is not None:
            db.close()
    policy_path = root.get('live_policy_file')
    policy = LivePolicy(policy_path, platforms=root.get('live_policy_platforms', ())) if policy_path else None
    policy_state = policy.explain(Target(platform, channel), bypass_cache=True) if policy else None
    if policy_state:
        for key in ('capabilities', 'observe'):
            policy_state['values'].pop(key, None)
            policy_state['sources'].pop(key, None)
    saved_policy = None
    if policy:
        snapshot, current, _ = policy.document.read_state(bypass_cache=True)
        data = snapshot.value if snapshot and current else {}
        allowed = policy.declarations.get(platform, {})
        applicable = lambda block: {key: value for key, value in block.items()
                                    if key not in ('capabilities', 'observe') and
                                    (not key.partition('.')[1] or key in allowed)}
        projected = {'groups': {f'{platform}:{channel}': applicable(data.get('groups', {}).get(f'{platform}:{channel}', {}))},
                     'defaults': applicable(data.get('defaults', {})),
                     'platforms': {platform: applicable(data.get('platforms', {}).get(platform, {}))}}
        saved_policy = {'document': projected if current else None,
                        'version': snapshot.version if snapshot and current else None,
                        'digest': snapshot.digest if snapshot and current else None, 'current': current}
    from cortex_harness.availability import state_path_for
    availability = _availability_facts(_json_file(state_path_for(root)))
    fallback = fallback_facts(root, table, model, platform, channel, runtime_spec=spec)
    adapter = activate(platform)
    from .route_view import freeze
    facts = freeze({'platform': platform, 'channel': channel, 'sessions': sessions,
                    'policy': policy_state, 'model': model, 'source': source})
    surface = adapter.inspect_target(facts) if adapter and adapter.inspect_target else None
    if surface is not None:
        allowed = {'platform', 'channel', 'active_sessions', 'activity_boundary', 'scheduled_model_sources', 'state'}
        surface = {key: value for key, value in surface.items() if key in allowed}
    receipts = read_receipts(Path(root['state_dir'])/'document-receipts',
                             document=f'{Path(policy_path).absolute()}:{platform}:{channel}') if policy_path else []
    return {'target': f'{platform}:{channel}',
            'saved': {'route': {key: entry[key] for key in ('enabled','access','model','name') if key in entry},
                      'model_layers': {'target': entry.get('model'),
                                       'platform': (table.defaults.get(platform) or {}).get('model'),
                                       'global': table.data.get('model_roles', {}).get('default')},
                      'model_defaults': defaults, 'policy': saved_policy},
            'predicted': {'model': model, 'source': source, 'role': role,
                          'capabilities': asdict(assess_capabilities(spec, access_level(spec), spec.get('required_features', ()))),
                          'policy': policy_state, 'provider_availability': availability, 'fallback': fallback},
            'actual': actual_receipts(receipts, expected_digest=policy_state['digest'] if policy_state else None,
                                      process_generations=_process_generations(root, sessions),
                                      expected=expected_consumers(Path(root['state_dir'])/'document-receipts',
                                                                  policy_path, Target(platform, channel)) if policy_path else [],
                                      max_age=root.get('inspect_receipt_max_age_seconds', 300)),
            'active_sessions': sessions, 'surface': surface, 'incidents': incidents, 'notices': notices}


def fallback_facts(root, table, model, platform, channel, *, runtime_spec=None):
    """Use the execution planner without acquiring probes or creating a Store."""
    from .contracts import Session
    from cortex_harness import FallbackHarness
    from cortex_harness.availability import (ProviderAvailability, availability_domain, candidate_config,
                                             gateway_auth_domain, state_path_for, _route_scope)
    entry = table.route(platform, channel) or table.entries(platform, enabled_only=False).get(channel) or {}
    config = {**{k: v for k, v in root.items() if k not in ('fallbacks', 'model_fallbacks', 'no_fallback')},
              **{k: v for k, v in entry.items() if k not in ('fallbacks', 'model_fallbacks', 'no_fallback')},
              **{k: v for k, v in (runtime_spec or {}).items()
                 if k in ('codex_home', 'codex_executable', 'codex_prefix', 'codex_overrides')},
              **{k: v for k, v in model.items() if k != 'harness'},
              **{key: table.data[key] for key in ('model_roles', 'default_fallbacks', 'fallback_rules')
                 if key in table.data}}
    if 'fallbacks' in model:
        config['model_fallbacks'] = model['fallbacks']
    if model.get('executable') and model['harness'] == 'codex':
        config['codex_executable'] = model['executable']
        config.pop('codex_prefix', None)
    session = Session('inspect', Target(platform, channel), entry.get('workspace') or '.',
                      model['harness'], config=config)
    runner = FallbackHarness(session)
    plan = runner.fallback_plan(session)
    state = ProviderAvailability(state_path_for(root))
    rows = []
    for index, spec in enumerate((plan['primary'], *plan['fallbacks'])):
        accounts = [('primary', None)]
        if spec['harness'] == 'agy':
            _, steps = runner.agy_routes(session, spec['model'], spec.get('provider'),
                                         allow_routes=spec.get('provider') != 'gemini-api')
            accounts = [(account['id'] if account else 'primary', account) for _, _, account in steps]
        for account_id, account in accounts:
            backend, provider = spec['harness'], spec.get('provider')
            effective = runner.backend_session(session, backend).config
            if index:
                effective = candidate_config(effective, backend, spec)
            domain = availability_domain(backend, spec['model'], provider,
                                         account=account_id if account else None, cfg=effective)
            auth_domain = gateway_auth_domain(backend, provider, effective)
            quota, auth, _, family = _route_scope(backend, domain, auth_domain)
            cooling = state.cooldown(backend, domain=domain, auth_domain=auth_domain)
            until = max(cooling.get('until', 0), cooling.get('probe_until', 0)) if cooling else 0
            rows.append({'model': spec, 'account': account_id if backend == 'agy' else None,
                         'quota_domain': quota, 'auth_domain': auth, 'quota_family': family,
                         'cooldown': {'state': 'cooling' if cooling else 'ready',
                                      'code': cooling.get('code') if cooling else None,
                                      'reason': cooling.get('reason') if cooling else None,
                                      'remaining_seconds': max(0, round(until - time.time(), 3)) if cooling else 0}})
    return {'source': plan['source'], 'isolated': plan['isolated'], 'candidates': rows}


def capability_spec(root, table, model, platform, channel):
    """Predict from current Surface binding, without consulting historical sessions."""
    entry = table.entries(platform, enabled_only=False).get(channel) or {}
    selected = behavior(platform, 'capability_config', root, table, channel, model, default={})
    backend = (root.get('harnesses') or {}).get(model.get('harness'), {})
    result = {**backend, **selected, **model}
    if 'access' in entry:
        result.update(public=entry['access'] == 'public', semi_public=entry['access'] == 'semi_public')
    return result


def run(args):
    if args.action == 'capabilities':
        rows = []
        for name in names():
            spec = {'harness': name}
            declaration = getattr(get(name), 'capabilities', None)
            evidence = declaration(spec, 'private') if callable(declaration) else declaration
            rows.append({'harness': name, 'declared': evidence,
                         'access': {access: asdict(assess_capabilities(spec, access))
                                    for access in ('private', 'semi_public', 'public')}})
        note = ('Access decisions use a bare harness spec. Public access requires host-provided '
                'hard sandbox and secret isolation; configured support depends on the actual session spec.')
        if args.json:
            return {'harnesses': rows, 'meaning': note}
        lines = [note]
        for row in rows:
            decisions = ', '.join(f"{level}={item['status']} ({item['reason']})"
                                  for level, item in row['access'].items())
            lines.append(f"{row['harness']}: {decisions}")
        return '\n'.join(lines)
    _, root, filename = settings(args)
    platform, channel = target(args.target)
    result = target_facts(root, filename, platform, channel)
    if args.json:
        return result
    predicted, actual = result['predicted'], result['actual']
    policy = result['saved']['policy']
    fallback = predicted['fallback']
    chain = [f"Fallback policy {fallback['source']} (isolated={fallback['isolated']})"]
    for index, candidate in enumerate(fallback['candidates'], 1):
        model = candidate['model']
        cooling = candidate['cooldown']
        chain.append(f"  {index}. {model['harness']}/{model['model']} provider={model.get('provider') or 'default'} "
                     f"account={candidate['account'] or 'default'} {cooling['state']} "
                     f"quota={candidate['quota_domain']} auth={candidate['auth_domain']} "
                     f"code={cooling['code'] or '-'} remaining={cooling['remaining_seconds']}s "
                     f"reason={cooling['reason'] or '-'}")
    return '\n'.join((f"Target {result['target']}",
                       f"Saved policy version {policy['version'] if policy else 'unconfigured'}",
                       f"Predicted model {json.dumps(predicted['model'], ensure_ascii=False)} ({predicted['source']})",
                       f"Capabilities {predicted['capabilities']['status']} ({predicted['capabilities']['reason']})",
                       f"Actual {actual['state']} ({len(actual['consumers'])} consumer receipts)",
                       f"Active sessions {len(result['active_sessions'])}", *chain))


def register(sub):
    parser = sub.add_parser('inspect', help='Read saved, predicted and consumer facts without mutations')
    actions = parser.add_subparsers(dest='action', required=True)
    for name in ('target', 'capabilities'):
        command = actions.add_parser(name)
        command.add_argument('--config', type=Path)
        command.add_argument('--json', action='store_true')
        command.set_defaults(handler=run)
        if name == 'target':
            command.add_argument('target')
