"""Local-only onboarding state and orchestration; no daemon registration."""
from contextlib import closing
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile

from azimuthd.tools.history import history_path, ro
from azimuthd.tools.history.onboard_sources.archives import stable
from azimuthd.tools.process.atomic_config import write_json
from azimuthd.tools.process.config_guard import config_lock


def read(path):
    return json.loads(path.read_text(encoding='utf-8'))


def command(*args, env=None):
    # The same CLI as the installed entrypoint, isolated from the parent's
    # request parser and stdout. Never invoke a command suggested by an export.
    result = subprocess.run(
        [sys.executable, '-B', '-c', 'from azimuthd.core.host.lifecycle.cli import main; main()', *map(str,args)],
        capture_output=True, text=True, timeout=45, check=False, env=env)
    if result.returncode:
        raise ValueError(f'local {args[0]} did not finish (exit {result.returncode}); check the selected local setup')
    return json.loads(result.stdout)


def probe(state, agy_root, archives):
    from azimuthd.tools.history.onboard_sources import agy
    from azimuthd.tools.history.onboard_sources.common import managed_ids, selected_path
    # Existing auth CLI contract keeps account-line runtime-port changes
    # orthogonal. A missing, explicitly scoped configuration uses local
    # login/environment discovery without reading a deployment's settings.
    env = {key: value for key, value in os.environ.items() if not key.startswith(('AZIMUTH_', 'CORTEX_'))}
    env.update(AZIMUTH_CONFIG=str(state/'.onboard-probe'/'unconfigured.json'),
               AZIMUTH_DATA_DIR=str(state), AZIMUTH_STATE_DIR=str(state))
    report = command('auth','discover','--json',env=env)
    home = Path.home()
    checks = {kind: [(home / p).exists() for p in choices] for kind, choices in {
        'CLAUDE.md': ('CLAUDE.md', '.claude/CLAUDE.md'),
        'AGENTS.md': ('AGENTS.md', '.codex/AGENTS.md'),
        'USER.md': ('USER.md',), 'MEMORY.md': ('MEMORY.md',),
        'GEMINI.md': ('GEMINI.md', '.gemini/GEMINI.md'),
        'knowledge': ('.gemini/antigravity/knowledge',),
        'codex': ('.codex/sessions',), 'claude': ('.claude/projects',),
        'opencode': ('.local/share/opencode/opencode.db',)}.items()}
    root = agy_root or home / '.gemini/antigravity-cli'
    agy_report = {'status': 'not_found'}
    import sqlite3
    try:
        if selected_path(root / 'conversation_summaries.db').is_file():
            managed = managed_ids(history_path(state), state/'core.sqlite3',
                                  connect=lambda path: agy.connection(path,snapshot=True))
            agy_report = {'status': 'ok', **agy.probe(root, managed)}
    except (ValueError, OSError, sqlite3.Error):
        agy_report = {'status':'unavailable_consistent_read'}

    def present_archive(path):
        try:
            candidate = selected_path(path)
            return candidate.is_file() or candidate.is_dir()
        except (ValueError, OSError):
            return False

    return {
        'os': platform.system(), 'wsl': 'microsoft' in platform.release().casefold(),
        'systemd': Path('/run/systemd/system').is_dir(), 'bwrap': bool(shutil.which('bwrap')),
        'harnesses': [{k: row[k] for k in ('harness','installed','native_login_file','key_env')}
                      for row in report['harnesses']],
        'base_url_env': report['base_url_env'], 'sources': {k: any(v) or (k.endswith('.md') and (Path.cwd()/k).is_file()) for k,v in checks.items()},
        'selected_archives': sum(present_archive(p) for p in archives),
        'agy': agy_report,
    }


def ensure_private(directory):
    if directory.is_symlink():
        raise ValueError('onboarding directories must not be symlinks')
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    if directory.stat().st_mode & 0o077:
        raise ValueError('onboarding requires a private installation directory (0700)')


def reserve(state):
    if state.exists() and not (state/'onboard'/'installation.json').is_file():
        if any(state.iterdir()):
            raise ValueError('existing state directory: choose a new installation target')
    ensure_private(state)
    root = state / 'onboard'
    ensure_private(root)
    return root


def installation(state, *, begin=False):
    root = state/'onboard'
    marker = root/'installation.json'
    if begin and not marker.is_file():
        reserve(state)
        write_json(marker, {'schema_version': 1, 'target': str(state)}, mode=0o600)
    if not marker.is_file() or read(marker) != {'schema_version':1,'target':str(state)}:
        raise ValueError('not an onboarding installation')
    ensure_private(root)
    return root


def check_evidence(state, obj):
    requested = [(item, ref) for item in obj['pref_candidates'] for ref in item.get('evidence', [])]
    if requested:
        with closing(ro(history_path(state))) as db:
            for item, ref in requested:
                if not db.execute("""SELECT 1 FROM qa_events e JOIN conversations c USING(conv_id)
                                WHERE event_id=? AND e.conv_id=? AND kind='user' AND is_owner=1
                                AND actor_role='owner' AND c.origin='imported_harness'
                                AND c.trust_scope='owner_private'""",
                                  (ref['event_id'], ref['conv_id'])).fetchone():
                    raise ValueError('the preference references a missing Owner event')
    for item in obj['pref_candidates']:
        if item['bucket'] in ('GLOBAL_PREF', 'DOMAIN_PREF') and not item.get('evidence') and not item.get('claimed') and not item.get('review'):
            item['review'] = 'connector_unclaimed'


def checked_config(state):
    from azimuthd.tools.process.config_guard import check_file, require_service_user
    for name in ('config.json', 'routes.json', 'admin.token', 'profile-preferences.json'):
        path = state/name
        check_file(path, require_service_user(state))
        if path.stat().st_mode & 0o077:
            raise ValueError('installation files must be private')
    cfg = read(state/'config.json')
    for key, expected in (('state_dir', state), ('routes_path', state/'routes.json'),
                          ('profile_preferences_file', state/'profile-preferences.json'),
                          ('admin_token_file', state/'admin.token')):
        if Path(cfg.get(key, '')).absolute() != expected:
            raise ValueError('installation configuration no longer points to the confirmed local state')
    if cfg.get('auto_update'):
        raise ValueError('onboarding does not enable automatic updates')
    return cfg


def plan(state, obj):
    from azimuthd.plugins.onboard.manifest import compile_plan, install_spec
    from azimuthd.plugins.onboard.preferences_bridge import ledger
    check_evidence(state, obj)
    root = installation(state, begin=True)
    with config_lock(root/'workflow'):
        active = root/'active.json'
        old = read(active) if active.is_file() else {}
        phase = old.get('phase')
        reuse = phase in ('rolled_back','binding','preferences') or (phase == 'planned' and old.get('reuse'))
        if phase == 'initializing' and old.get('staged'):
            raise ValueError('initialization is already publishing this plan; use resume')
        if phase not in (None, 'planned', 'initializing', 'rolled_back', 'binding', 'preferences'):
            raise ValueError('this local installation already has a batch; use verify or rollback')
        cfg = checked_config(state) if reuse else None
        hot, _, _, audit = ledger(cfg).read() if cfg else ({'revision':1}, None, None, [])
        revision = hot['revision']
        if phase in ('binding','preferences') and any(
                r.get('action') == 'onboarding_apply' and r.get('batch_id') == old['batch_id'] for r in audit):
            raise ValueError('preferences already committed; resume to settle the receipt')
        if obj['target'].get('expected_pref_revision', revision) != revision:
            raise ValueError('preferences revision changed; revise the plan against the current revision')
        if cfg and any(r.get('batch_id') == obj['draft_id'] and r.get('origin') == 'installer_onboarding'
                       for r in audit):
            raise ValueError('a revised batch gets a fresh draft ID')
        same_input = (phase == 'planned' and old.get('digest') == stable(obj)
                      and old.get('expected_revision') == revision)
        spec = old['model_spec'] if same_input else install_spec(obj, state, cfg)
        compiled = compile_plan(obj, spec, revision=revision,
                                compiled_at=old.get('compiled_at') if same_input else None)
        unchanged = same_input and old.get('compiled_digest') == stable(compiled['entry'])
        if not unchanged:
            write_json(active, {'digest':stable(obj),'batch_id':obj['draft_id'],'phase':'planned',
                                'expected_revision':revision,'reuse':bool(reuse),'model_spec':spec,
                                'compiled_at':compiled['entry']['updated_at'],
                                'compiled_digest':stable(compiled['entry']),
                                'account_ref':obj['install'].get('account_ref')}, mode=0o600)
    return {'status':'planned', 'batch_id':obj['draft_id'], 'confirmation_card':compiled['card'],
            'confirmation_details':compiled['details']}


def initialize(state, spec):
    args = ['init','--platform','cli','--data-dir',state,'--harness',spec['harness'],'--json']
    if spec['model'] != 'default':
        args += ['--model', spec['model']]
    command(*args)


INSTALL_FILES = ('admin.token','profile-preferences.json','routes.json','config.json')


def present(path):
    return path.exists() or path.is_symlink()


def rebase(value, source, target):
    if isinstance(value, dict):
        return {k: rebase(v, source, target) for k, v in value.items()}
    if isinstance(value, list):
        return [rebase(v, source, target) for v in value]
    if isinstance(value, str) and (value == source or value.startswith(source + os.sep)):
        return target + value[len(source):]
    return value


def publish_file(source, dest):
    if present(dest):
        if not dest.is_symlink() and dest.samefile(source):
            return
        raise ValueError('installation target contains a file not owned by this initialization')
    os.link(source, dest)


def finish_initialization(state, root, path, record):
    if 'staged' not in record:
        if any(present(state/name) for name in (*INSTALL_FILES, 'workspace')):
            raise ValueError('installation target was populated after planning')
        # Interrupted attempts never touched installation destinations. Each
        # keeps its own private artifacts; retries never overwrite a backup.
        staged = Path(tempfile.mkdtemp(prefix='init-', dir=root))
        initialize(staged, record['model_spec'])
        for name in ('routes.json', 'config.json'):
            file = staged/name
            write_json(file, rebase(read(file), str(staged), str(state)))
        record['staged'] = staged.name
        write_json(path, record)
    staged = root/record['staged']
    # Preflight before moving anything; an interrupted exclusive publish
    # recognizes original files by inode, not merely by name or content.
    files = [*INSTALL_FILES[:-1], *(p.relative_to(staged) for p in
             sorted((staged/'workspace').rglob('*')) if p.is_file()), INSTALL_FILES[-1]]
    for name in files:
        dest, source = state/name, staged/name
        if present(dest) and (dest.is_symlink() or not dest.samefile(source)):
            raise ValueError('installation target contains a file not owned by this initialization')
    for name in files:
        dest = state/name
        if not dest.parent.is_relative_to(state):
            raise ValueError('invalid initialization artifact')
        for parent in dest.parents:
            if parent == state:
                break
            if parent.is_symlink():
                raise ValueError('installation workspace contains a symlink')
        dest.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        publish_file(staged/name, dest)
    (state/'workspace').mkdir(mode=0o700, exist_ok=True)
    from azimuthd.core.capabilities.plugins.plugins.projection import directory
    cards = directory(staged/'workspace')
    if cards.is_dir() and cards.stat().st_mode & 0o777 == 0o555:
        published = directory(state/'workspace')
        if published.is_dir():
            published.chmod(0o555)
    # Last artifact is the configuration; now the initialized paths can be
    # used independently of the per-attempt scratch tree.
    for parent in {state, *((state/name).parent for name in files)}:
        fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def retire_initialization(root, path, record):
    name = record.get('staged')
    if not name:
        return
    if Path(name).name != name or not name.startswith('init-'):
        raise ValueError('invalid initialization scratch tree')
    staged = root/name
    if present(staged):
        if staged.is_symlink() or (staged/'workspace').is_symlink():
            raise ValueError('initialization scratch tree cannot be a symlink')
        from azimuthd.core.capabilities.plugins.plugins.projection import directory
        if (staged/'workspace').is_dir():
            projection = directory(staged/'workspace')
            if projection.is_dir() and projection.stat().st_mode & 0o777 == 0o555:
                # Only unlock the scratch directory. Cards are hardlinked to
                # publication and must not have their mode changed here.
                projection.chmod(0o700)
        shutil.rmtree(staged)
    record.pop('staged')
    write_json(path, record)


def apply(state, obj, *, confirm=False, resuming=False):
    from azimuthd.plugins.onboard.manifest import compile_plan
    from azimuthd.plugins.onboard.preferences_bridge import ledger
    root = installation(state)
    path = root/'active.json'
    check_evidence(state, obj)
    with config_lock(root/'workflow'):
        if not path.is_file():
            raise ValueError('run onboard plan before apply')
        record = read(path)
        if (record.get('digest'), record.get('batch_id')) != (stable(obj),obj['draft_id']):
            raise ValueError('manifest changed since the plan; render the revised card first')
        if record['phase'] == 'rolled_back':
            raise ValueError('batch was rolled back')
        if record['phase'] == 'applied':
            checked_config(state)
            retire_initialization(root, path, record)
            return {'status':'applied','batch_id':record['batch_id'],'revision':record['revision']}
        if record['phase'] == 'planned':
            if not confirm or resuming:
                return {'status':'awaiting_confirmation', 'batch_id':record['batch_id']}
            if record['reuse']:
                cfg = checked_config(state)
                if ledger(cfg).read()[0]['revision'] != record['expected_revision']:
                    raise ValueError('preferences revision changed; render the revised card first')
            record['phase'] = 'binding' if record['reuse'] else 'initializing'
            write_json(path,record)
        if record['phase'] == 'initializing':
            finish_initialization(state, root, path, record)
            checked_config(state)
            record['phase'] = 'binding'
            write_json(path,record)
        cfg = checked_config(state)
        compiled = compile_plan(obj, record['model_spec'], revision=record['expected_revision'],
                                compiled_at=record['compiled_at'])
        if stable(compiled['entry']) != record['compiled_digest']:
            raise ValueError('compiler changed since confirmation; render the revised card first')
        if record['phase'] == 'binding':
            from azimuthd.core.policy.routes.routes import edit_routes, set_route_model
            config = state/'config.json'
            if account := record.get('account_ref'):
                command('auth','bind',account,'--target','cli:local','--config',config,'--json')

            def configure(routes):
                routes = set_route_model(routes, 'cli','local',compiled['model_spec'],root=cfg)
                local = routes['platforms']['cli']['routes']['local']
                local['workspace'] = obj['workspace_choices'][0] if obj['workspace_choices'] else str(state/'workspace')
                if not account:
                    local.pop('account', None)
                    local.pop('account_pool', None)
                return routes

            edit_routes(Path(cfg['routes_path']),cfg,configure)
            write_json(root/'workspaces.json',{'choices':obj['workspace_choices']})
            record['phase'] = 'preferences'
            write_json(path,record)
        if record['phase'] == 'preferences':
            row = ledger(cfg).onboarding_batch(obj['draft_id'], cfg['owner_user_id'],
                                              entry=compiled['entry'], cfg=cfg,
                                              expected_revision=compiled['revision'])
            record.update(phase='applied', revision=row['revision'])
            write_json(path,record)
            retire_initialization(root, path, record)
        return {'status':record['phase'], 'batch_id':record['batch_id'], 'revision':record['revision']}


def rollback(state, batch=None):
    from azimuthd.plugins.onboard.preferences_bridge import ledger
    root = installation(state)
    with config_lock(root/'workflow'):
        path = root/'active.json'
        record = read(path)
        cfg = checked_config(state)
        batch = batch or record['batch_id']
        row = ledger(cfg).onboarding_batch(batch, cfg['owner_user_id'], cfg=cfg)
        if record['batch_id'] == batch:
            write_json(path,dict(record, phase='rolled_back',revision=row['revision']))
    return {'status':'rolled_back','revision':row['revision'], 'skipped':row['skipped'], 'history_retained':True}


def batch_projection(hot, audit, batch_id, owner, rolled_back):
    applied = next((r for r in reversed(audit) if r.get('batch_id') == batch_id
                    and r.get('action') == 'onboarding_apply'), None)
    reversed_row = next((r for r in reversed(audit) if r.get('batch_id') == batch_id
                         and r.get('action') == 'onboarding_rollback'), None)
    if applied is None or (rolled_back and reversed_row is None):
        return {}, {}, False
    user = hot.get('users', {}).get(owner, {})
    actual = {b['id']: b for b in user.get('blocks', [])}
    expected = applied.get('expected_projection', {})
    targets = {b['id']: b for b in expected.get('blocks', [])}
    if not expected:
        targets = {c['key']: c['applied'] for c in applied['changes'] if c['kind'] == 'block'}
    projection, texts = {}, {}
    changes = {(c['kind'],c['key']): c['applied'] for c in applied['changes']}
    skipped = set(reversed_row['skipped']) if reversed_row else set()
    restored = {('block', key) for key in targets if ('block',key) in changes} if rolled_back else set()
    for key, block in targets.items():
        current = actual.get(key)
        if ('block', key) in restored and key not in skipped:
            projection[key] = 'not_reverted' if current == block else 'rolled_back'
        elif current is None:
            projection[key] = 'rolled_back' if rolled_back else 'not_projected'
        else:
            projection[key] = 'effective' if current == block else 'later_edited'
            texts[key] = current['text']
    overlay = expected.get('audience_overlay', changes.get(('field','audience_overlay')))
    current_overlay = user.get('audience_overlay')
    if overlay is not None:
        if rolled_back and ('field','audience_overlay') in changes and 'audience_overlay' not in skipped:
            projection['audience_overlay'] = 'not_reverted' if current_overlay == overlay else 'rolled_back'
        else:
            projection['audience_overlay'] = ('effective' if current_overlay == overlay else
                                               'later_edited' if current_overlay else 'not_projected')
    return projection, texts, True


def local_projection(state, root, texts):
    from azimuthd.core.edge.ports.platform_registry import behavior

    observed = {}
    def observe(plan):
        context = plan.render_context()
        observed.update({key: text in context for key, text in texts.items()})
    # Do not replace the real CLI session's effective model/native binding.
    # The installed route and preferences are real; the Mock receipt uses a
    # disposable local store and never calls the chosen model.
    with tempfile.TemporaryDirectory(dir=root, prefix='verify-') as scratch:
        turn = behavior('cli', 'verify_projection', state/'config.json', Path(scratch)/'core.sqlite3', observe)
    if turn is None:
        raise ValueError('the local CLI cannot verify a Mock projection')
    return {'ok':turn['ok'], 'harness':turn['harness'], 'receipts':len(turn['receipts']),
            'projected':observed}


def verify(state, *, smoke=True):
    from azimuthd.core.edge.ports.contracts import Target
    from azimuthd.core.edge.ports.harness_registry import runtime_credentials
    from azimuthd.core.policy.routes.routes import RouteTable
    from azimuthd.plugins.onboard.preferences_bridge import ledger
    from azimuthd.plugins.preferences.profiles import for_channel

    root = installation(state)
    record = read(root/'active.json')
    if record['phase'] not in ('applied','rolled_back'):
        return {'status':'not_ready','phase':record['phase']}
    result = dict(status='failed', config_private=False, local_accounts=0,
                  model_connectivity='not_tested', batch_id=record['batch_id'], phase=record['phase'],
                  history_events=0, history_conversations=0, unverified_final_steps=0)
    try:
        cfg = checked_config(state)
        result['config_private'] = True
        hot, _, _, audit = ledger(cfg).read()
        owner = cfg['owner_user_id']
        projection, texts, recorded = batch_projection(hot, audit, record['batch_id'], owner,
                                                        record['phase'] == 'rolled_back')
        table = RouteTable(Path(cfg['routes_path']), root=cfg)
        route = table.route('cli','local')
        chosen = table.model('cli','local')[0]
        route_cfg = {**cfg, **table.defaults, **(route or {}), **chosen}
        credentials = runtime_credentials().check_route(route_cfg, chosen['harness'], Target('cli','local'))
        account = record.get('account_ref')
        credential_ok = bool(route and credentials.get('ok') and
                             (not account or credentials.get('account') == account))
        selection = record.get('model_spec', {})
        binding_ok = all(chosen.get(key) == selection.get(key) for key in ('harness','model','provider'))
        result.update(profile_revision=hot['revision'], preference_projection=projection,
                      local_accounts=int(bool(credentials.get('account'))), credential_readable=credential_ok,
                      selected_model_matches=binding_ok,
                      announce_tool_reuse=for_channel(cfg,'local',data=hot,actor=owner)['announce_tool_reuse'])
        projected = True
        if smoke and credential_ok and binding_ok:
            result['local_turn'] = local_projection(state, root, texts)
            for key, found in result['local_turn']['projected'].items():
                if not found:
                    projection[key] = 'not_projected'
            projected = (result['local_turn']['ok'] and result['local_turn']['harness'] == 'mock'
                         and bool(result['local_turn']['receipts']))
        if recorded and credential_ok and binding_ok and projected and not (
                {'not_projected','not_reverted'} & set(projection.values())):
            result['status'] = 'verified' if smoke else 'local_checks_only'
    except (OSError, ValueError, KeyError, RuntimeError):
        result['detail'] = 'Local configuration, preference ledger or Mock turn could not be verified.'
    qa = history_path(state)
    if qa.is_file():
        with closing(ro(qa)) as db:
            result['history_events'] = db.execute('SELECT count(*) FROM qa_events').fetchone()[0]
            result['history_conversations'] = db.execute('SELECT count(*) FROM conversations').fetchone()[0]
            result['unverified_final_steps'] = db.execute(
                "SELECT coalesce(sum(json_extract(cursor_json,'$.unverified_final_steps')),0) FROM import_cursors"
            ).fetchone()[0]
    if result['status'] == 'verified':
        message = ('The preference batch was undone; imported history remains private.'
                   if record['phase'] == 'rolled_back' else 'The local Mock turn and preference projection are verified.')
        result['warm_handoff'] = (message + ' Use azimuthctl chat --config <your-state>/config.json '
                                  'for a local turn. The selected remote model was not contacted.')
    else:
        result['warm_handoff'] = ('The local Mock turn was skipped.' if result['status'] == 'local_checks_only'
                                  else 'Not ready. Review the failed local check before handing off.')
    return result
