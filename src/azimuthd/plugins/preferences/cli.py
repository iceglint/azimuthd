"""Local, operator-facing preference inspection and edits."""
import argparse
from dataclasses import asdict
import json
import os
from pathlib import Path
import pwd

from azimuthd.core.cognition.state.memory_domain import Address, Edit, Plan, PreferenceTransaction
from azimuthd.core.edge.ports.paths import resolve_state_dir
from azimuthd.core.authority.identity.write_provenance import SOURCES, SOURCE_LABELS, audit_fields, read_source
from azimuthd.core.cognition.state.profile_storage import config_lock


def register(sub):
    parser = sub.add_parser('pref', help='Inspect, edit or roll back local preferences')
    actions = parser.add_subparsers(dest='action', required=True)

    def common(p, *, nested=False):
        default = argparse.SUPPRESS if nested else None
        p.add_argument('--root', type=Path, default=default, help='State directory, domain directory or legacy JSON file')
        p.add_argument('--format', choices=('auto', 'domain', 'legacy'), default=default, help='Default: auto')
        if nested:
            p.add_argument('--scopes', nargs='+', action='extend', default=None, metavar='SCOPE',
                           help='Limit domain scopes (one or more names)')
        p.add_argument('--json', action='store_true', default=argparse.SUPPRESS if nested else False)

    common(parser)
    for action, help_text in (
        ('list', 'List active entries and their source'),
        ('show', 'Find an entry by ID or keyword, including cold records'),
        ('history', 'Show recent changes, newest first'),
        ('set', 'Create or replace one preference'),
        ('remove', 'Remove one preference'),
        ('rollback', 'Restore a whole store or a single entry'),
    ):
        p = actions.add_parser(action, aliases=['status'] if action == 'list' else [], help=help_text)
        common(p, nested=True)
        p.add_argument('--scope', help='Exact scope; legacy: global, tag:NAME or channel:ID')
        p.set_defaults(handler=_command, action=action)
        if action == 'show':
            p.add_argument('query', metavar='ID_OR_QUERY')
        if action == 'history':
            p.add_argument('--limit', type=int, default=10)
        if action == 'list':
            p.add_argument('--source', choices=tuple(SOURCE_LABELS))
        if action in ('set', 'remove', 'rollback'):
            p.add_argument('--source', choices=SOURCES, default='backend')
            p.add_argument('--actor', help='Operator identifier (default: local account name)')
            p.add_argument('--why', help='Audit reason')
            p.add_argument('--key', required=action != 'rollback')
            p.add_argument('--layer', choices=('global', 'tag', 'channel'))
            p.add_argument('--target', help='Existing tag or channel ID/profile name')
        if action in ('set', 'remove'):
            p.add_argument('--summary', help='同次写入用一两句说明具体改动，例如：汇总由每天改为每周一')
            p.add_argument('--evidence', help='证据摘要，省略沿用 --why；原话坐标留在来源记录')
        if action == 'set':
            values = p.add_mutually_exclusive_group(required=True)
            values.add_argument('--text', help='Preference body (can contain newlines)')
            values.add_argument('--value-json', help='Domain only: a typed JSON value')
            p.add_argument('--projection-json', help='Profile registry only: replace the rule projection metadata')
        if action == 'rollback':
            p.add_argument('--to', type=int, required=True, metavar='REVISION')


def _store(args):
    root = (args.root or resolve_state_dir()).resolve()
    legacy = root if root.is_file() else root / 'profile-preferences.json'

    def has_domain(path):
        return (path / 'current.json').is_file() or (path / 'journal.json').is_file()

    domains = [root] if has_domain(root) else [
        root / name for name in ('memory', 'member-preferences') if has_domain(root / name)
    ]
    found = [('domain', path) for path in domains] + [('legacy', legacy)] * legacy.is_file()
    found = [(fmt, path) for fmt, path in found if args.format in (None, 'auto', fmt)]
    if len(found) == 1:
        return found[0]
    if not found and args.format == 'domain' and args.root and (args.scopes or args.scope) and (
        root.is_dir() or (args.action == 'set' and not root.exists())
    ):
        return 'domain', root
    if len(found) > 1:
        raise ValueError('multiple preference stores; select --format or --root: ' + ', '.join(str(p) for _, p in found))
    raise ValueError(f'no preference store found at {root}; pass --root and, if needed, --format')


def _record(value):
    return value if isinstance(value, dict) else {}


def _items(value):
    if isinstance(value, str):
        return [value]
    return value if isinstance(value, (list, tuple)) else []


def _refs(value):
    return ([value['source_ref']] if value.get('source_ref') else []) + list(_items(value.get('sources')))


def _row(entry, meta, *, audit=None, active=True):
    card = _record(entry)
    fields = {**(audit or {}), **meta, **card}
    refs = _refs(card) or _refs(meta)
    facts = fields.get('facts') or []
    source = read_source(card, meta, audit or {}, refs=refs, facts=_items(facts))
    status = fields.get('status', 'active' if active else 'revoked')
    if not active and status in ('active', 'confirmed', 'provisional'):
        status = 'revoked'
    premise = fields.get('premise')
    if 'text' in card:
        text = card['text']
    elif isinstance(entry, str):
        text = entry
    elif active:
        text = json.dumps(card.get('value', entry), ensure_ascii=False)
    else:
        text = ''
    return {'text': text, 'value': entry, 'source': source, 'source_label': SOURCE_LABELS[source],
            'actor': fields.get('actor') or fields.get('updated_by') or fields.get('subject'),
            'source_ref': fields.get('source_ref'), 'updated_at': fields.get('updated_at'),
            'why': fields.get('why'), 'premise': premise, 'sources': card.get('sources', []),
            'facts': facts, 'status': status, 'active': active and status not in ('removed', 'revoked', 'retired_completed', 'subsumed'),
            'provisional': status == 'provisional' or _record(premise).get('kind') == 'provisional'
            or '[暂定' in str(text), 'cold_history': meta.get('history', [])}


def _audit(row):
    # Legacy feeds may use timestamp/updated_by and not use address objects.
    public_row = {k: v for k, v in row.items() if k not in ('legacy_hot', 'legacy_cold', 'legacy_audit', 'review')}
    if 'review' in row:
        public_row['review_count'] = len(row['review'])
    return {**public_row, 'source': read_source(row, refs=_refs(row), facts=_items(row.get('facts'))),
            'actor': row.get('actor') or row.get('updated_by'),
            'updated_at': row.get('updated_at') or row.get('timestamp') or row.get('at')}


def _domain_images(root, args):
    # Existing domain records are arbitrary JSON; selection never rewrites them.
    tx = PreferenceTransaction(root, scopes=args.scopes or (args.scope or 'global',))
    with config_lock(tx.pointer):
        revision = tx._recover()
        image = tx._snapshot(revision)
        audits = {i: tx._load(tx._stage(i) / 'audit.json') for i in range(1, revision + 1)}
    known = set(image['hot']) | set(image['cold'])
    known.update(a['scope'] for audit in audits.values() for a in audit.get('addresses', ()))
    scopes = set(args.scopes) if args.scopes else known | ({args.scope} if args.scope else set())
    if args.scope and args.scope not in scopes:
        raise ValueError('--scope is not in --scopes')
    tx.scopes = frozenset(scopes)
    return tx, revision, image, audits


def _origin(audits, address, revision):
    target = asdict(address)
    last = None
    while revision > 0:
        row = audits[revision]
        addresses = row.get('addresses', ())
        if 'to_revision' in row and (row.get('whole_domain', not addresses) or target in addresses):
            revision = row['to_revision']
            continue
        if target in addresses:
            return row
        # Historical imports did not always list addresses; never assign
        # an unrelated normal write as the content's origin.
        if not addresses and (row.get('event_key') or '').startswith('legacy:'):
            last = last or row
        revision -= 1
    return last or {}


def _tuple(raw, size):
    try:
        value = json.loads(raw)
    except ValueError:
        return None
    return value if isinstance(value, list) and len(value) == size else None


def _choose_domain_address(args, tx, image):
    scopes = {args.scope} if args.scope else tx.scopes
    if args.layer or args.target:
        if not args.layer or (args.layer == 'global') == bool(args.target):
            raise ValueError('provide --layer global or --layer tag/channel with --target')
        if not args.scope and len(scopes) != 1:
            raise ValueError('specify --scope when editing a domain layer')
        key = json.dumps([args.layer, args.target, args.key], ensure_ascii=False, separators=(',', ':'))
    else:
        key = args.key
    matches = []
    for scope in scopes:
        keys = image['hot'].get(scope, {}).keys() | image['cold'].get(scope, {}).keys()
        if key in keys:
            matches.append(Address(scope, key))
        elif not args.layer:
            matches.extend(Address(scope, candidate) for candidate in keys
                           if (layer := _tuple(candidate, 3)) and layer[-1] == key)
    if len(matches) == 1:
        return matches[0]
    if matches or len(scopes) != 1:
        raise ValueError('choose an unambiguous --scope and entry key (or --layer/--target)')
    return Address(next(iter(scopes)), key)


def _domain_value(args, address, prior):
    if _tuple(address.scope, 3) and _tuple(address.key, 2):
        # The built-in member store uses (platform, scope, subject) and
        # (axis, situation) addresses and a typed value/status envelope.
        value = json.loads(args.value_json) if args.value_json is not None else args.text
        return {'status': 'confirmed', 'value': value}
    if args.value_json is not None:
        return json.loads(args.value_json)
    if isinstance(prior, str):
        return args.text
    # Preserve adapter-owned structural fields, but don't reattribute old
    # provenance to the new body. The revision audit holds the new provenance.
    card = {k: v for k, v in _record(prior).items() if k not in (
        'source', 'source_ref', 'actor', 'updated_at', 'updated_by', 'why', 'sources',
        'facts', 'subject', 'cold_metadata', 'premise',
    )}
    if (layer := _tuple(address.key, 3)) and layer[0] in ('global', 'tag', 'channel'):
        card.update(legacy_layer=layer[0], legacy_target=layer[1], id=layer[2])
    return {**card, 'status': 'active', 'text': args.text}


def _domain(args, root, provenance):
    if getattr(args, 'projection_json', None) is not None:
        raise ValueError('--projection-json is for the profile registry')
    tx, revision, image, audits = _domain_images(root, args)
    scopes = {args.scope} if args.scope else tx.scopes
    hot, cold = image['hot'], image['cold']
    if provenance:
        address = _choose_domain_address(args, tx, image) if args.key is not None else None
        fields = {k: v for k, v in provenance.items() if k != 'updated_at'}
        if args.action == 'rollback':
            if not 0 <= args.to < revision:
                raise ValueError('choose an earlier domain revision')
            if address is None and args.scopes:
                raise ValueError('omit --scopes for whole-domain rollback, or specify --scope and --key')
            new = tx.rollback(args.to, expected_revision=revision, address=address, **fields)
        else:
            previous = hot.get(address.scope, {})
            if args.action == 'remove' and address.key not in previous:
                raise ValueError('preference entry not found')
            value = _domain_value(args, address, previous.get(address.key)) if args.action == 'set' else None
            edit = Edit(address, value, remove=args.action == 'remove')
            new = tx.commit((Plan((edit,)),), expected_revision=revision, reason=args.action, **fields)
        tx.export_audit()
        return new, [], [_audit(tx._load(tx._stage(new) / 'audit.json'))]

    entries = []
    for scope in sorted(scopes):
        live, past = hot.get(scope, {}), cold.get(scope, {})
        keys = live.keys() | past.keys() if args.action == 'show' else live.keys()
        for key in sorted(keys):
            address = Address(scope, key)
            value = live.get(key, past.get(key, [{}])[-1].get('value') if past.get(key) else None)
            metadata = _record(_record(value).get('cold_metadata'))
            history = past.get(key, [])
            entry = _row(value, {**metadata, 'history': history},
                         audit=_origin(audits, address, revision), active=key in live)
            ident = _record(value).get('id')
            entries.append({**entry, **asdict(address), 'id': ident if isinstance(ident, str) and ident else key})
    log = []
    for row in audits.values():
        if args.scope or args.scopes:
            visible = [a for a in row.get('addresses', ()) if a['scope'] in scopes]
            if row.get('addresses') and not visible:
                continue
            row = {k: v for k, v in row.items() if k != 'review'}
            row['addresses'] = visible
        log.append(_audit(row))
    return revision, entries, log


def _legacy_origin(rows, address, revision):
    address_data = asdict(address)
    for row in reversed(rows):
        number = row.get('revision')
        if type(number) is int and number > revision:
            continue
        matches = address_data in (row.get('addresses') or []) or (
            row.get('scope') == address.scope and row.get('key', row.get('id')) == address.key
        )
        if row.get('action') == 'rollback':
            if matches or row.get('whole_store', not row.get('addresses') and not row.get('key')):
                if type(row.get('to_revision')) is not int:
                    break
                revision = row['to_revision']
        elif matches:
            return row
    return {}


def _legacy(args, path, provenance):
    from azimuthd.plugins.preferences.cold_ledger import ProfileLedger, _select_layer

    if args.scopes:
        raise ValueError('--scopes is for domain stores; use --scope for legacy layers')
    store = ProfileLedger(path)
    if provenance:
        row = _audit(store.change(args, provenance))
        return row['revision'], [], [row]
    hot, cold, _, raw = store.read()
    scope = args.scope
    guard = getattr(args, 'preference_guard', None)
    if guard:
        guard(*(_select_layer(hot, scope) if scope else (None, None)))
    if scope:
        layer, target = _select_layer(hot, scope)
        scope = layer if target is None else f'{layer}:{target}'
    log = [_audit(row) for row in raw]
    entries = []
    for address, value, metadata in store.entries(hot, cold, include_cold=args.action == 'show'):
        if scope and address.scope != scope:
            continue
        evidence = _legacy_origin(raw, address, hot['revision'])
        entries.append({**_row(value, metadata, audit=evidence, active=bool(value)),
                        **asdict(address), 'id': address.key})
    if scope:
        log = [row for row in log if any(a.get('scope') == scope for a in row.get('addresses', ()))
               or row.get('scope') == scope]
    if guard and scope:
        log = [{k: v for k, v in row.items() if k not in {'profile_summaries', 'source_ref', 'addresses'}}
               | {'addresses': [a for a in row.get('addresses', ()) if a.get('scope') == scope]}
               for row in log]
    return hot['revision'], entries, log


def _command(args):
    if args.action == 'rollback' and args.key is None and (args.scope or args.layer or args.target):
        raise ValueError('a scoped rollback needs --key')
    if args.action == 'history' and args.limit < 0:
        raise ValueError('--limit cannot be negative')
    write = args.action in ('set', 'remove', 'rollback')
    if write and args.key is not None and not args.key.strip():
        raise ValueError('--key cannot be blank')
    if args.action == 'set' and args.text is not None and not args.text.strip():
        raise ValueError('--text cannot be blank')
    provenance = None
    if write:
        actor = args.actor or pwd.getpwuid(os.geteuid()).pw_name
        # The actor stays complete in audit; keep the legacy reference within
        # the established hot-source string size limit.
        source_ref = f'{args.source}:cli:{actor}'[:200]
        provenance = audit_fields(args.source, actor, why=args.why, source_ref=source_ref)
        if args.action != 'rollback':
            for field, value in [('change_summary', args.summary), ('evidence_summary', args.evidence or args.why)]:
                if value and value.strip():
                    provenance[field] = value.strip()
    fmt, root = _store(args)
    revision, entries, log = (_domain if fmt == 'domain' else _legacy)(args, root, provenance)
    if args.action == 'list':
        entries = [item for item in entries if item['active'] and (not args.source or item['source'] == args.source)]
    elif args.action == 'show':
        query = args.query.casefold()
        entries = [item for item in entries if query in (item['id'].casefold(), item['key'].casefold())] or [
            item for item in entries if query in (' '.join(str(item[k]) for k in ('id', 'text', 'why', 'facts'))).casefold()
        ]
    elif args.action == 'history':
        log = list(reversed(log))[:args.limit]
    result = {'format': fmt, 'revision': revision, 'action': args.action}
    if write:
        result['change'] = log[-1]
    elif args.action == 'history':
        result['history'] = log
    else:
        result['entries'] = entries
    return result if args.json else _render(result)


def _audit_line(row):
    addresses = ', '.join(f"{a['scope']}/{a['key']}" for a in row.get('addresses', ()))
    if not addresses:
        addresses = row.get('key') or row.get('id') or row.get('scope') or ''
    to = f" → r{row['to_revision']}" if 'to_revision' in row else ''
    return ' · '.join(str(value) for value in (
        f"r{row.get('revision', '?')}{to} [{SOURCE_LABELS[row['source']]}]",
        row.get('updated_at'), row.get('actor'), row.get('action') or row.get('reason'), addresses,
        row.get('change_summary'), row.get('why'),
    ) if value)


def _render(result):
    title = f"{result['format']} · r{result['revision']}"
    if 'change' in result:
        return title + '\n' + _audit_line(result['change'])
    if 'history' in result:
        return '\n'.join([title, *(_audit_line(row) for row in result['history'])]) if result['history'] else title + '\n(no changes)'
    lines = [title]
    for entry in result['entries']:
        label = f"{entry['scope']}/{entry['id']} [{entry['source_label']}] {entry['status']}"
        if entry['provisional']:
            label += ' [暂定]'
        if result['action'] == 'list':
            text = ' '.join(str(entry['text']).split())
            lines.append(f"{label} — {text[:100]}{'…' if len(text) > 100 else ''}")
        else:
            lines.extend([label, str(entry['text'])])
            for key in ('actor', 'updated_at', 'why', 'premise', 'source_ref', 'sources', 'facts', 'cold_history'):
                if entry[key] not in (None, '', []):
                    lines.append(f"{key}: " + (entry[key] if isinstance(entry[key], str) else json.dumps(entry[key], ensure_ascii=False)))
    return '\n'.join(lines) if result['entries'] else title + '\n(no matching preferences)'


def read_main(argv=None):
    """Print only the complete selected rule; keep transport errors off stdout."""
    import sys
    from azimuthd.core.host.lifecycle.task_cli import get_result, Parser, TaskError

    parser = Parser(prog='pref-read', description='Read the complete rule from the current task projection.')
    parser.add_argument('key', help='scope/ID, or an unambiguous ID from the current projection')
    parser.add_argument('--revision', required=True, type=int)
    parser.add_argument('--json', action='store_true', help='Return key, revision, text and completion flag')
    parser.add_argument('--token', help=argparse.SUPPRESS)
    try:
        args = parser.parse_args(argv)
        result = get_result('/v1/preferences/read', method='POST', token=args.token,
                            base=os.environ.get('AZIMUTH_TASK_API_URL') or 'http://127.0.0.1:18184',
                            body={'key': args.key, 'revision': args.revision})
        if not isinstance(result, dict) or result.get('complete') is not True or not isinstance(result.get('text'), str):
            raise ValueError('Invalid preference read response')
    except TaskError as exc:
        detail = exc.data.get('detail')
        if isinstance(detail, dict):
            detail = detail.get('detail', detail)
        print(f"pref-read: {detail.get('code', exc.data['error']) if isinstance(detail, dict) else exc.data['error']}",
              file=sys.stderr)
        return exc.code
    except (OSError, ValueError) as exc:
        print(f'pref-read: {exc}', file=sys.stderr)
        return 2
    if args.json:
        print(json.dumps(result, ensure_ascii=False))
    else:
        sys.stdout.write(result['text'])
    return 0
