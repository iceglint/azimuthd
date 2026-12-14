"""Trusted local history projection, import, search and incremental export."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys

from .. import local_config
from ..environment import env_value
from . import copy_snapshot, fill_voice, history_path, ro
from .project import project
from .read import events, resolve, search


def emit(value):
    print(json.dumps(value, ensure_ascii=False))


def main(argv=None):
    if (env_value('AZIMUTH_PUBLIC_SESSION') == '1'
            or env_value('AZIMUTH_SEMI_PUBLIC_SESSION') == '1'
            or env_value('AZIMUTH_PLUGIN_WORKSPACE')):
        print('Operation unavailable', file=sys.stderr)
        return 1
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--db', type=Path)
    p.add_argument('--core', type=Path)
    commands = p.add_subparsers(dest='command', required=True)
    run = commands.add_parser('project')
    run.add_argument('--backfill', action='store_true')
    for action in ('backup','restore'):
        commands.add_parser(action).add_argument('snapshot', type=Path)
    ingest = commands.add_parser('import')
    ingest.add_argument('--source', default='all', choices=('all','codex','claude','agy','dsh','opencode'))
    ingest.add_argument('--path', action='append', type=Path)
    ingest.add_argument('--dry-run', action='store_true')
    ingest.add_argument('--include-subagents', action='store_true')
    ingest.add_argument('--json', action='store_true')
    for verb in ('query', 'threads', 'show', 'export'):
        read = commands.add_parser(verb)
        read.add_argument('--scope', choices=('owner_private','restricted'))
        read.add_argument('--human-only', action='store_true')
        read.add_argument('--limit', type=int, default=500 if verb == 'export' else 10)
        if verb == 'export':
            read.add_argument('--since-seq', type=int, default=0)
            read.add_argument('--since-text-revision', type=int)
            read.add_argument('--format', choices=('jsonl',), default='jsonl')
        elif verb == 'show':
            read.add_argument('id')
            read.add_argument('--since')
            read.add_argument('--until')
        else:
            read.add_argument('query', nargs='?', default='')
            for flag in ('channel','workspace','origin','source','since','until'):
                read.add_argument('--' + flag)
    voice = commands.add_parser('fill-voice')
    voice.add_argument('item_id')
    voice.add_argument('part_index', type=int)
    voice.add_argument('--source', default='asr', choices=('asr','platform','model_note'))
    voice.add_argument('--status', default='ok', choices=('ok','failed','no_speech'))
    a = p.parse_args(argv)
    core = a.core or local_config.core_db()
    db_path = a.db or history_path(core.parent if a.core else None)
    try:
        if a.command == 'project':
            emit({'projected_events': project(core, db_path, backfill=a.backfill)})
        elif a.command == 'backup':
            copy_snapshot(db_path,a.snapshot)
            emit({'snapshot':str(a.snapshot)})
        elif a.command == 'restore':
            copy_snapshot(a.snapshot,db_path)
            emit({'restored':str(db_path)})
        elif a.command == 'import':
            from .importers import import_all
            emit(import_all(db_path, core, a.source, a.path, dry_run=a.dry_run,
                            include_subagents=a.include_subagents))
        elif a.command == 'fill-voice':
            emit({'updated': fill_voice(db_path,a.item_id,a.part_index,sys.stdin.read(),
                                        source=a.source,status=a.status)})
        elif a.limit < 1:
            p.error('--limit must be positive')
        else:
            with closing(ro(db_path)) as db:
                if a.command == 'show':
                    conv = resolve(db, a.id)
                    if a.scope and a.scope != conv['trust_scope']:
                        raise ValueError('conversation not found')
                    for row in events(db, conv['conv_id'], a.since, a.until):
                        if not a.human_only or row['kind'] in ('user','final'):
                            emit(row)
                elif a.command == 'export':
                    export(db, a)
                else:
                    rows = search(db, a.query, scope=a.scope, channel=a.channel, workspace=a.workspace,
                                  origin=a.origin, source=a.source, since=a.since, until=a.until,
                                  human=a.human_only, limit=a.limit if a.command == 'query' else -1)
                    seen = set()
                    for row in rows:
                        if a.command == 'threads' and row['conv_id'] in seen:
                            continue
                        emit(row)
                        seen.add(row['conv_id'])
                        if a.command == 'threads' and len(seen) >= a.limit:
                            break
    except (ValueError, OSError, sqlite3.Error) as exc:
        print(f'azimuth-history: {exc}', file=sys.stderr)
        return 1
    return 0


def export(db, a):
    from .read import META
    query = 'SELECT e.*,' + ','.join('c.'+k for k in META) + ' FROM qa_events e JOIN conversations c USING(conv_id)'
    tail, args = '', []
    if a.scope:
        tail += ' AND c.trust_scope=?'
        args.append(a.scope)
    if a.human_only:
        tail += " AND e.kind IN ('user','final')"
    db.execute('BEGIN')
    seq, rev = a.since_seq, a.since_text_revision or 0
    emitted = set()
    for row in db.execute(query + ' WHERE e.event_id>?' + tail + ' ORDER BY e.event_id LIMIT ?', (seq,*args,a.limit)):
        seq = row['event_id']
        emitted.add(seq)
        emit(dict(row))
    # Independently advance revisions, only for events already covered by seq.
    for row in db.execute(query + ' WHERE e.text_revision>? AND e.event_id<=?' + tail +
                          ' ORDER BY e.text_revision LIMIT ?', (rev, seq,*args,a.limit)):
        rev = row['text_revision']
        if row['event_id'] not in emitted:
            emit(dict(row))
    emit(dict(next_seq=seq,next_text_revision=rev))

if __name__ == '__main__':
    sys.exit(main())
