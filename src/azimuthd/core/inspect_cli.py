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


def _sessions(db, platform, channel, *, ident=None):
    worker_columns = {row['name'] for row in _rows(db, 'PRAGMA table_info(workers)')}
    worker_fields = ', '.join(f'w.{key}' if key in worker_columns else f'NULL AS {key}'
                              for key in ('generation', 'pid', 'birth', 'host_generation', 'pipeline_generation'))
    worker_join = 'LEFT JOIN workers w ON w.session_id=s.session_id' if worker_columns else ''
    worker_active = "OR w.state='running'" if 'state' in worker_columns else ''
    columns = {row['name'] for row in _rows(db, 'PRAGMA table_info(turns)')}
    context = 't.context_decision' if 'context_decision' in columns else 'NULL'
    condition = 's.session_id=?' if ident is not None else (
        "json_extract(s.data,'$.target.platform')=? AND json_extract(s.data,'$.target.channel')=?"
        f" AND (t.turn_id IS NOT NULL {worker_active})")
    sessions = _rows(db, f"""SELECT s.session_id, s.data session_data, {context} context_decision,
        t.turn_id, t.state, {worker_fields}
        FROM sessions s LEFT JOIN turns t ON t.session_id=s.session_id AND t.state IN ('running','presenting')
        {worker_join}
        WHERE {condition}""", (ident,) if ident is not None else (platform, channel))
    from .inspect_models import project_session
    from .spin_guard import projection
    for session in sessions:
        session.update(project_session(json.loads(session.pop('session_data'))))
        spin = projection(session)
        session.pop('context_decision')
        if spin:
            session['worker_spin_guard'] = spin
    return sessions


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
        for key in ('capabilities', 'observe', 'domains', 'constraints'):
            policy_state['values'].pop(key, None)
            policy_state['sources'].pop(key, None)
    saved_policy = None
    if policy:
        snapshot, current, _ = policy.document.read_state(bypass_cache=True)
        data = snapshot.value if snapshot and current else {}
        allowed = policy.declarations.get(platform, {})
        applicable = lambda block: {key: value for key, value in block.items()
                                    if key not in ('capabilities', 'observe', 'domains', 'constraints') and
                                    (not key.partition('.')[1] or key in allowed)}
        projected = {'groups': {f'{platform}:{channel}': applicable(data.get('groups', {}).get(f'{platform}:{channel}', {}))},
                     'defaults': applicable(data.get('defaults', {})),
                     'platforms': {platform: applicable(data.get('platforms', {}).get(platform, {}))}}
        saved_policy = {'document': projected if current else None,
                        'version': snapshot.version if snapshot and current else None,
                        'digest': snapshot.digest if snapshot and current else None, 'current': current}
    from .harness_registry import host_policy
    availability = _availability_facts(_json_file(host_policy().state_path_for(root)))
    fallback = fallback_facts(root, table, model, platform, channel, runtime_spec=spec)
    from .inspect_models import target_roles
    role_views = target_roles(root, table, platform, channel)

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
            'predicted': {'model': model, 'source': source, 'role': role, 'roles': role_views,
                          'capabilities': asdict(assess_capabilities(spec, access_level(spec), spec.get('required_features', ()))),
                          'policy': policy_state, 'provider_availability': availability, 'fallback': fallback},
            'actual': actual_receipts(receipts, expected_digest=policy_state['digest'] if policy_state else None,
                                      process_generations=_process_generations(root, sessions),
                                      expected=expected_consumers(Path(root['state_dir'])/'document-receipts',
                                                                  policy_path, Target(platform, channel)) if policy_path else [],
                                      max_age=root.get('inspect_receipt_max_age_seconds', 300)),
            'active_sessions': sessions, 'surface': surface, 'incidents': incidents, 'notices': notices}


def fallback_facts(root, table, model, platform, channel, *, runtime_spec=None):
    from .harness_registry import host_policy
    return host_policy().fallback_facts(root, table, model, platform, channel, runtime_spec=runtime_spec)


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
    if args.action == 'session':
        if task_bound():
            return {'state': 'unavailable'}
        db = _database(root)
        try:
            saved = _rows(db, 'SELECT data FROM sessions WHERE session_id=?', (args.session,))
            if not saved or prompt_binding(root, filename, json.loads(saved[0]['data'])) is None:
                return {'state': 'unavailable'}
            rows = _sessions(db, None, None, ident=args.session)
        finally:
            if db is not None:
                db.close()
        if not rows:
            raise ValueError('unknown session')
        from .inspect_models import session_facts
        result = session_facts(root, RouteTable(filename, root=root), rows[0])
        result['prompt'] = inspect_prompt(args)
        return result if args.json else json.dumps(result, ensure_ascii=False, indent=2)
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
    for session in result['active_sessions']:
        if session.get('worker_spin_guard'):
            chain.append(f"Spin {session['turn_id']} {json.dumps(session['worker_spin_guard'])}")
    return '\n'.join((f"Target {result['target']}",
                       f"Saved policy version {policy['version'] if policy else 'unconfigured'}",
                       f"Predicted model {json.dumps(predicted['model'], ensure_ascii=False)} ({predicted['source']})",
                       f"Capabilities {predicted['capabilities']['status']} ({predicted['capabilities']['reason']})",
                       f"Actual {actual['state']} ({len(actual['consumers'])} consumer receipts)",
                       f"Active sessions {len(result['active_sessions'])}", *chain))


def register(sub):
    parser = sub.add_parser('inspect', help='Read saved, predicted and consumer facts without mutations')
    actions = parser.add_subparsers(dest='action', required=True)
    for name in ('target', 'session', 'capabilities'):
        command = actions.add_parser(name)
        command.add_argument('--config', type=Path)
        command.add_argument('--json', action='store_true')
        command.set_defaults(handler=run)
        if name == 'target':
            command.add_argument('target')
        elif name == 'session':
            command.add_argument('session')

    command = actions.add_parser('prompt', help='Inspect additive prompt assembly for a saved session (host only)')
    command.add_argument('session')
    command.add_argument('--config', type=Path)
    command.add_argument('--json', action='store_true')
    command.set_defaults(handler=inspect_prompt)


def task_bound():
    from azimuthd.tools.environment import env_value
    return any(env_value(name) for name in ('AZIMUTH_SESSION_ID', 'AZIMUTH_TASK_TOKEN',
                                            'AZIMUTH_PLUGIN_WORKSPACE', 'AZIMUTH_PUBLIC_SESSION'))


def prompt_binding(root, filename, raw):
    """Authorize saved and live binding metadata before hydrating a prompt."""
    from .managed_actions import private_prompt_unavailable, prompt_route_configs

    target = Target(**raw['target'])
    table = RouteTable(filename, root=root)
    components = root.get('components', {}).get(target.platform, {})
    saved = raw.get('config', {})
    routes = prompt_route_configs(table, target)
    if private_prompt_unavailable(components, saved, *routes):
        return None
    return target, table, components, routes[-1]


def inspect_prompt(args):
    import asyncio
    from contextlib import closing
    from .contracts import Session
    from .instruction_sources import refresh_base
    from .instructions.policy_packs import activate_shared_groups
    from .prompts import build_plan_async, is_isolated_review
    from .prompt_receipts import seen_blocks
    from .session_instructions import SessionInstructions

    unavailable = {'state': 'unavailable'}
    if task_bound():
        return unavailable
    try:
        _, root, filename = settings(args)
        db = _database(root)
        if db is None:
            return unavailable
        with closing(db):
            row = db.execute('SELECT data,session_role,mission_id,execution_phase FROM sessions WHERE session_id=?',
                             (args.session,)).fetchone()
            if row is None:
                return unavailable
            # Check the route before hydrating an externalized base or running any provider.
            raw = json.loads(row['data'])
            binding = prompt_binding(root, filename, raw)
            if binding is None:
                return unavailable
            t, table, components, context_policy = binding
            raw = SessionInstructions(db).decode(raw)
            saved = {**components, **raw['config'], **context_policy}
            capabilities = {**saved.get('prompt_capabilities', {}),
                            'public-groups': activate_shared_groups(table)}
            session = Session(raw['session_id'], t, raw['workspace'], raw.get('harness', 'codex'),
                              raw.get('native_session_id'), {**saved,
                                                             'prompt_capabilities': capabilities},
                              row['session_role'], row['mission_id'], row['execution_phase'])
            review = is_isolated_review(session)
            if not review:
                session = refresh_base(session)
            plan = asyncio.run(build_plan_async(session))
            block = plan.get('policy_packs')
            if block is None:
                predicted = {'packs': [], 'reason': 'minimal context'}
                confirmed = 'unknown'
            else:
                receipt = block.receipt('shell')
                confirmed = 'confirmed' if receipt and seen_blocks(db, session, {receipt[0]}).get(receipt[0]) == receipt[1] else 'unknown'
                predicted = {
                    'packs': block.metadata['pack_ids'], 'locale': block.metadata['locale'],
                    'role': block.metadata['session_role'], 'capabilities': block.metadata['capabilities'],
                    'source': 'built-in distribution', 'slot': 'user-prefix', 'reason': block.reason,
                    'first_bytes': len(block.text.encode()),
                    'continuation_bytes': len(block.variants.get('continuation', '').encode()),
                    'deprecated_selection': block.metadata['deprecated_selection'],
                }
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error):
        return unavailable
    return {'state': 'available', 'audience': 'isolated' if review or saved.get('isolated_context') else 'private',
            'generation': plan.generation,
            'configured': {'selection': saved.get('policy_packs', 'auto'),
                           'locale': saved.get('policy_pack_locale', 'auto')},
            'predicted': predicted, 'driver_sent': confirmed, 'consumed': confirmed}
