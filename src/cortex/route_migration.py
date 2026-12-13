"""Offline adapters for retired routing sources. No runtime reader imports these."""
# Retire in v0.8.0 when the legacy routes.json schemas are no longer supported.
from contextlib import closing
from copy import deepcopy
import json
from pathlib import Path
import sqlite3

from .model_roles import choice_spec, normalize_spec, resolve_effective_model
from .routes import canonical_document, validate_routes_payload


def read(path, default=None):
    path = Path(path)
    if not path.exists() and default is not None:
        return default
    return json.loads(path.read_text(encoding='utf-8'))


def core_choices(path):
    if not path or not Path(path).is_file():
        return {}
    # Do not open Store here: its initialization performs schema writes.
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True)) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='model_defaults' AND type='table'").fetchone():
            return {}
        return {(platform, cid): json.loads(choice) if choice is not None else None
                for platform, cid, choice in db.execute('SELECT platform, channel, choice FROM model_defaults')}


def slack_config(root, base):
    spec = root.get('providers', {}).get('slack') or {}
    path = spec.get('config_file') or spec.get('legacy_config')
    if path:
        path = Path(base) / path
        return read(path), path.parent
    return {}, Path(base)


def _complete(model, **fields):
    return {k: v for k, v in {**fields, 'model': model or 'default'}.items() if v is not None}


def _slack_cells(cfg, entry, cid, workspace, defaults, thread, m_choice, team):
    # The shipping Slack binding applied channel_models to runtime first,
    # the DB (even NULL) before a workspace model, and only then workspace.
    route_model = entry.get('model')
    if isinstance(route_model, dict):
        route_model = route_model.get('model')
    selected = _complete(cfg.get('channel_models', {}).get(cid) or route_model or
                         (defaults.get('model') or {}).get('model') or cfg.get('model'),
                         harness='codex', effort=entry.get('effort') or
                         (defaults.get('model') or {}).get('effort') or cfg.get('effort'))
    source = 'channel_models' if cid in (cfg.get('channel_models') or {}) else (
        'routes' if route_model else 'slack configuration default')
    policy = thread.get('channels', {}).get(team + ':' + cid)
    choice = m_choice.get(('slack', cid), policy)
    corrected = choice_spec(choice) if choice else selected
    corrected_source = ('model_defaults' if ('slack', cid) in m_choice else 'thread-model-policy') if choice else source

    file = (Path(workspace) / '.slack-harness.json') if workspace else None
    workspace_route = (read(file, {}) if file else {}).get('channels', {}).get(cid) or {}
    inherited = selected
    if workspace_route and not workspace_route.get('model'):
        # A harness-only workspace choice sets the default harness/catalog
        # base before the Core choice is applied.
        inherited = {**selected, 'harness': workspace_route['backend']}
        if inherited['harness'] == 'agy':
            inherited['model'] = cfg.get('default_agy_model') or 'default'
    before = choice_spec(choice) if choice else inherited
    if workspace_route.get('model'):
        before = choice_spec(workspace_route)
        if not choice:
            corrected, corrected_source = before, '.slack-harness.json'
        return before, '.slack-harness.json', corrected, corrected_source
    if not choice and workspace_route:
        corrected, corrected_source = inherited, '.slack-harness.json (harness only)'
    return before, corrected_source, corrected, corrected_source


def migrate(raw, root, base):
    """Return a canonical candidate plus a row for each declared/known route."""
    if raw.get('schema_version') == 3:
        validated = validate_routes_payload(raw, root=root)
        rows = []
        for platform, key in (('slack','channels'), ('qq','groups')):
            for cid, entry in sorted(validated[platform][key].items()):
                planned = _effective(validated, platform, cid, entry)
                rows.append(_row(platform, cid, entry, planned, 'routes v3', planned, 'routes v3'))
        return canonical_document(raw, root=root), rows

    original = deepcopy(raw)
    legacy = validate_routes_payload(original, root=root)
    cfg, slack_dir = slack_config(root, base)
    workspace_routes = read(cfg['workspace_routes_file'], {}).get('channels', {}) if cfg.get('workspace_routes_file') else {}
    thread = read(slack_dir / 'thread-model-policy.json', {})
    slack_policies = read(cfg.get('session_policies_file') or slack_dir/'session-policies.json', {})
    reply_modes = read(cfg.get('reply_modes_file') or slack_dir/'reply-modes-v2.json', {})
    db_path = root.get('db_path') or root.get('db')
    choice = core_choices(Path(base)/db_path if db_path else None)
    defaults = legacy['defaults'].get('slack') or {}
    team = cfg.get('team_id', '')
    channels = (set(legacy['slack']['channels']) | set(workspace_routes)
                | set(cfg.get('channel_models', {})) | {cid for p, cid in choice if p == 'slack'}
                | {v.split(':', 1)[1] for v in thread.get('channels', {}) if v.startswith(team + ':')})
    if cfg.get('channel_id'):
        channels.add(cfg['channel_id'])

    for platform in ('slack', 'qq'):
        if platform not in original:
            original.setdefault('platforms', {}).setdefault(platform, {})
    def platform(name):
        return original.get('platforms', {}).get(name, original.get(name, {}))
    slack_entries = platform('slack').setdefault('channels', {})
    qq_entries = platform('qq').setdefault('groups', {})
    rows, proposed, before_sources, path_changes = [], {}, {}, {}

    for cid in sorted(channels):
        profile = workspace_routes.get(cid) or {k: cfg[k] for k in ('workspace','codex_home','name') if k in cfg}
        entry = slack_entries.setdefault(cid, profile.copy())
        policy = slack_policies.get('channels', {}).get(cid, slack_policies.get('defaults', {}))
        for key, alias in (('scope', 'session_scope'), ('rotation', 'rotation'), ('timezone', 'timezone')):
            if key in policy:
                entry[alias] = policy[key]
        modes = reply_modes.get('modes') or reply_modes.get('channels') or {}
        reply = modes.get(cid, reply_modes.get('default'))
        if isinstance(reply, str):
            entry['reply_mode'] = reply
        before, why, planned, planned_why = _slack_cells(cfg, entry, cid, entry.get('workspace'), defaults, thread, choice, team)
        before_sources[('slack', cid)] = (before, why, planned_why)
        proposed[('slack', cid)] = planned

    for gid, entry in sorted(qq_entries.items()):
        if entry.get('archive_only'):
            before_sources[('qq', gid)] = (None, 'archive-only', 'archive-only')
            continue
        path = entry.get('configuration_source') or entry.get('legacy_config_path')
        embedded = entry.get('configuration')
        external = read(Path(base)/path, {}) if path else {}
        if not embedded:
            if not external:
                raise ValueError(f'QQ group {gid} has no embedded configuration and its source is unavailable')
            embedded = deepcopy(external)
            embedded['bindings'] = {gid: embedded['bindings'][gid]}
            entry['configuration'] = embedded
        group = (embedded.get('bindings') or {}).get(gid, {})
        agent = entry.get('agent') or group.get('agent') or 'codex'
        route = embedded.get(agent) or {}
        baseline = _complete(route.get('model'), harness=agent, effort=route.get('effort'),
                             provider=route.get('model_provider'))
        selected = choice.get(('qq', gid))
        before = choice_spec(selected) if selected else baseline
        before_sources[('qq', gid)] = (before, 'model_defaults' if selected else 'embedded QQ config',
                                       'imported existing group default')
        proposed[('qq', gid)] = before
        if external:
            other = external.get(agent) or {}
            if any(other.get(key) != route.get(key) for key in ('model', 'effort', 'model_provider')):
                path_changes.setdefault(gid, []).append('external QQ model settings differ; retained live embedded settings')
        # V3 forbids sharing public writable roots. Keep explicitly isolated
        # roots if already safe; slot defaults for paths that collide.
        if entry.get('scope') == 'public':
            if embedded.get('agy', {}).get('home'):
                entry.setdefault('agy_home', embedded['agy']['home'])

    document = canonical_document(original, root=root)
    if cfg.get('workspace'):
        fallback = document['defaults'].setdefault('slack', {})
        for key in ('workspace', 'codex_home'):
            if cfg.get(key):
                fallback.setdefault(key, cfg[key])
        if not fallback.get('model'):
            fallback['model'] = _complete(cfg.get('model'), harness='codex', effort=cfg.get('effort'))
        if not raw.get('model_roles'):
            document['model_roles']['default'] = fallback['model']
        if reply_modes.get('default'):
            fallback.setdefault('reply_mode', reply_modes['default'])
    # Public group paths are normalized against the complete route set.
    # Resolve collisions through the standard per-group layout, not exclusions.
    _isolate_public(document, root, path_changes)
    for (platform_name, cid), spec in proposed.items():
        entries = document['platforms'][platform_name]['channels' if platform_name == 'slack' else 'groups']
        entries[cid]['model'] = spec
    validated = validate_routes_payload(document, root=root)
    # Exercise the same binding configuration as the native host without
    # opening receivers, workspaces or controllers.
    from .platform_registry import activate
    checker = activate('qq').check_route
    for gid, group in validated['qq']['groups'].items():
        if group.get('enabled', True) and not group.get('archive_only'):
            try:
                checker(group, root)
            except (ValueError, OSError, TypeError) as exc:
                path_changes.setdefault(gid, []).append('native settings check failed: '+str(exc))
    for platform_name, key in (('slack','channels'), ('qq','groups')):
        for cid, entry in sorted(validated[platform_name][key].items()):
            before, source, rationale = before_sources[(platform_name, cid)]
            rows.append(_row(platform_name, cid, entry, before, source, _effective(validated, platform_name, cid, entry),
                             rationale, path_changes.get(cid, [])))
    return document, rows


def _isolate_public(doc, root, changes):
    groups = doc['platforms'].get('qq', {}).get('groups', {})
    from .platform_registry import activate
    normalize_route = activate('qq').normalize_route
    fields = ('workspace','codex_home','agy_home')
    if not any(g.get('access') == 'public' for g in groups.values()):
        return
    data = Path(root.get('data_dir') or root['state_dir']).resolve()
    def collect(entry):
        return [Path(entry[k]).resolve() for k in fields if entry.get(k)]
    busy = {Path.home().joinpath('.codex').resolve(), Path.home().joinpath('.config').resolve()}
    slack = doc['platforms'].get('slack', {})
    for entry in (*slack.get('channels', {}).values(), slack.get('default_workspace') or {},
                  doc['defaults'], doc['defaults'].get('slack') or {}, doc['defaults'].get('qq') or {},
                  *(e for e in groups.values() if e.get('access') != 'public')):
        busy.update(collect(entry))
    public = {gid: e for gid,e in groups.items() if e.get('access') == 'public'}
    shared = []
    for entry in public.values():
        shared.extend(collect(entry))
    for gid, entry in sorted(public.items()):
        altered = False
        for field in fields:
            if not entry.get(field):
                continue
            path = Path(entry[field])
            resolved = path.resolve()
            if (path != resolved or not path.is_absolute() or data.is_relative_to(resolved)
                or (resolved.is_relative_to(data) and not resolved.is_relative_to(data/'public'/gid))
                or shared.count(resolved) > 1 or any(resolved.is_relative_to(p) or p.is_relative_to(resolved) for p in busy)):
                changes.setdefault(gid, []).append(f'{field}: {path} → group-isolated default')
                entry.pop(field)
                altered = True
        embedded = entry.get('configuration') or {}
        binding = (embedded.get('bindings') or {}).get(gid) or {}
        normalized = normalize_route(gid, entry, doc['defaults'], root, strict=True)
        if altered:
            binding.update(workspace=normalized['workspace'], codex_home=normalized['codex_home'],
                           env_path=str(Path(normalized['workspace'])/'.venv'))
            if embedded.get('agy'):
                embedded['agy']['home'] = normalized['agy_home']
        busy.update(collect(normalized))


def _effective(document, platform, cid, entry):
    if entry.get('archive_only'):
        return None
    return resolve_effective_model(document, platform, cid)[0]


def _row(platform, cid, entry, before, source, after, reason, changes=()):
    return {'platform':platform, 'id':cid, 'name':entry.get('name') or cid,
            'enabled':entry.get('enabled', True), 'before':before, 'before_source':source,
            'after':after, 'after_source':('archive-only' if entry.get('archive_only') else f'route:{platform}:{cid}'),
            'migration_reason':reason, 'model_changed':before != after, 'notes':list(changes)}


def markdown(rows):
    def label(spec):
        if not spec:
            return '—'
        return '/'.join([spec['harness'], spec['model']]) + ''.join(
            f' · {spec[k]}' for k in ('effort','provider') if spec.get(k))
    def safe(text):
        return str(text).replace('|', '\\|').replace('\n', ' ')
    lines = ['# Azimuthd legacy route comparison', '',
        'Fresh-thread/group-default resolution; existing Core threads retain their binding.',
        'Archive-only routes have no inference model. Disabled entries show declared, not admitting, defaults.', '']
    for platform in ('slack','qq'):
        entries = [r for r in rows if r['platform'] == platform]
        lines.extend([f'## {platform}: {len(entries)} entries; {sum(r["model_changed"] for r in entries)} model differences', '',
                       '| Route | Admission | Before / source | Candidate / source | Notes |',
                       '|---|---|---|---|---|'])
        for row in entries:
            notes = (['**MODEL CHANGE**: '+row['migration_reason']] if row['model_changed'] else []) + row['notes']
            lines.append('| ' + ' | '.join(map(safe, (f'{row["name"]} ({row["id"]})',
                'enabled' if row['enabled'] else 'disabled / archive-only',
                label(row['before'])+' / '+row['before_source'], label(row['after'])+' / '+row['after_source'],
                '; '.join(notes))))+' |')
        lines.append('')
    return '\n'.join(lines)


def migrate_command(args, cfg_path, root, filename):
    from .atomic_config import write_json
    from .onboarding import _read
    from .routes import edit_routes
    from .route_migration import markdown, migrate, slack_config
    inputs = [cfg_path, filename]
    raw = _read(filename)
    db = root.get('db_path') or root.get('db')
    if db:
        inputs.append(Path(cfg_path.parent)/db)
    slack, directory = slack_config(root, cfg_path.parent)
    provider = root.get('providers', {}).get('slack') or {}
    if provider.get('config_file') or provider.get('legacy_config'):
        inputs.append(cfg_path.parent/(provider.get('config_file') or provider['legacy_config']))
    inputs.append(directory/'thread-model-policy.json')
    if slack.get('workspace_routes_file'):
        workspaces_file = cfg_path.parent / slack['workspace_routes_file']
        inputs.append(workspaces_file)
        if workspaces_file.is_file():
            inputs.extend(Path(entry['workspace'])/'.slack-harness.json'
                          for entry in _read(workspaces_file).get('channels', {}).values() if entry.get('workspace'))
    if slack.get('workspace'):
        inputs.append(Path(slack['workspace'])/'.slack-harness.json')
    for key, basename in (('session_policies_file', 'session-policies.json'), ('reply_modes_file','reply-modes-v2.json')):
        inputs.append(Path(slack[key]) if slack.get(key) else directory/basename)
    for name, key in (('slack', 'channels'), ('qq', 'groups')):
        for entry in (raw.get('platforms', {}).get(name) or raw.get(name, {})).get(key, {}).values():
            if name == 'slack' and entry.get('workspace'):
                inputs.append(Path(entry['workspace'])/'.slack-harness.json')
            for field in ('configuration_source', 'legacy_config_path'):
                if entry.get(field):
                    inputs.append(cfg_path.parent/entry[field])
    outputs = [args.output, args.audit_report] + ([args.markdown] if args.markdown else [])
    if len({o.resolve() for o in outputs}) != len(outputs):
        raise ValueError('migration outputs must be distinct')
    for output in outputs:
        if output.is_symlink() or any(p.resolve() == output.resolve()
                or (p.is_file() and output.is_file() and p.samefile(output)) for p in inputs):
            raise ValueError('migration output must not replace an input')
        if output.name in {'.slack-harness.json','thread-model-policy.json','core.sqlite3'}:
            raise ValueError('use a distinct candidate or report filename')
    from .config_guard import check_file, require_service_user
    for output in outputs:
        uid = require_service_user(output.parent)
        if output.exists():
            check_file(output, uid)
    if args.apply:
        captured = {}
        def update(current):
            candidate, rows = migrate(current, root, cfg_path.parent)
            captured.update(rows=rows)
            return candidate
        candidate = edit_routes(filename, root, update)
        rows = captured['rows']
    else:
        candidate, rows = migrate(raw, root, cfg_path.parent)
    write_json(args.output, candidate, mode=0o600)
    write_json(args.audit_report, {'applied': args.apply, 'routes': rows}, mode=0o600)
    if args.markdown:
        from .config_guard import require_service_user
        import os
        import tempfile
        require_service_user(args.markdown.parent)
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=args.markdown.parent, delete=False) as file:
            file.write(markdown(rows))
        os.replace(file.name, args.markdown)
    return {'applied':args.apply, 'candidate':str(args.output), 'audit_report':str(args.audit_report),
            'slack':sum(r['platform']=='slack' for r in rows), 'qq':sum(r['platform']=='qq' for r in rows),
            'model_differences':sum(r['model_changed'] for r in rows)}


def legacy_warnings(root, data, path):
    warnings = []
    try:
        slack, directory = slack_config(root, path.parent)
        workspaces = {slack.get('workspace'), (data.get('defaults', {}).get('slack') or {}).get('workspace')}
        workspaces |= {entry.get('workspace') for entry in data.get('slack', {}).get('channels', {}).values()}
        retired = [directory/'thread-model-policy.json'] if slack else []
        retired.extend(Path(w)/'.slack-harness.json' for w in workspaces if w)
        if any(f.is_file() for f in retired) or slack.get('channel_models'):
            warnings.append('retired Slack model sources present; run azimuthctl route migrate-legacy')
        db = root.get('db_path') or root.get('db')
        if db and any(choice is not None for choice in core_choices(path.parent/db).values()):
            warnings.append('retired model_defaults rows present; run azimuthctl route migrate-legacy')
    except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
        warnings.append(f'legacy inputs could not be inspected ({type(exc).__name__})')
    return warnings
