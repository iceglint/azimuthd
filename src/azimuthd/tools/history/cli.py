"""Trusted local history projection, import, search and incremental export."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys

from azimuthd.tools.process import local_config
from azimuthd.tools.process.environment import host_tools_available
from azimuthd.tools.history import copy_snapshot, fill_voice, history_path, ro
from azimuthd.tools.history.project import project
from azimuthd.tools.history.read import events, resolve, search


def output_for(args):
    from azimuthd.tools.process.output_budget import OutputBudget

    budget = OutputBudget(args.max_tokens)

    def output(row):
        if args.fields == 'minimal':
            row = {key: row[key] for key in ('conv_id', 'event_id', 'kind', 'event_ts', 'text') if key in row}
        elif args.fields == 'standard':
            row = {key: row[key] for key in ('conv_id', 'event_id', 'turn_no', 'kind', 'event_ts', 'text',
                     'actor', 'channel_id', 'source_kind', 'trust_scope') if key in row}
        return budget.emit(row)

    return output


def emit(value):
    print(json.dumps(value, ensure_ascii=False))


def main(argv=None):
    if not host_tools_available():
        print('Operation unavailable', file=sys.stderr)
        return 1
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--db', type=Path)
    p.add_argument('--core', type=Path)
    commands = p.add_subparsers(dest='command', required=True)
    run = commands.add_parser('project')
    run.add_argument('--backfill', action='store_true')
    rebuild_parser = commands.add_parser('rebuild', help='reproject Core and preserve existing human history')
    rebuild_parser.add_argument('candidate',type=Path,help='new, nonexistent QA snapshot path')
    rebuild_parser.add_argument('--install',action='store_true',help='commit the rebuilt snapshot to the live database')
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
        from azimuthd.tools.process.output_budget import add_budget
        if verb != 'export':
            add_budget(read)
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
            for flag in ('channel','profile','workspace','origin','source','since','until'):
                read.add_argument('--' + flag)
            read.add_argument('--owner-only', action='store_true')
            read.add_argument('--sort', choices=('relevance','recent'), default='relevance')
    audit = commands.add_parser('audit-voice', help='search failed/unknown input transcripts outside QA (read-only)',
                                epilog="Example: azimuthctl history audit-voice 'mountain'")
    audit.add_argument('query', help='literal substring, case insensitive')
    audit.add_argument('--conversation', help='exact Core session ID')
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
        elif a.command == 'rebuild':
            from .rebuild import rebuild
            emit(rebuild(core,db_path,a.candidate,install=a.install))
        elif a.command == 'backup':
            copy_snapshot(db_path,a.snapshot)
            emit({'snapshot':str(a.snapshot)})
        elif a.command == 'restore':
            copy_snapshot(a.snapshot,db_path)
            emit({'restored':str(db_path)})
        elif a.command == 'import':
            from azimuthd.tools.history.importers import import_all
            emit(import_all(db_path, core, a.source, a.path, dry_run=a.dry_run,
                            include_subagents=a.include_subagents))
        elif a.command == 'audit-voice':
            from .voice import audit_voice
            with closing(ro(core)) as db:
                for hit in audit_voice(db, a.query, a.conversation):
                    emit(hit)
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
                    output = output_for(a)
                    for row in events(db, conv['conv_id'], a.since, a.until):
                        if not a.human_only or row['kind'] in ('user','final'):
                            if not output(row):
                                break
                elif a.command == 'export':
                    export(db, a)
                else:
                    rows = search(db, a.query, scope=a.scope, channel=a.channel, workspace=a.workspace,
                                  origin=a.origin, source=a.source, since=a.since, until=a.until,
                                  human=a.human_only, owner=a.owner_only, profile=a.profile,
                                  limit=a.limit, threads=a.command == 'threads', recent=a.sort == 'recent')
                    output = output_for(a)
                    for row in rows:
                        if not output(row):
                            break
    except (ValueError, OSError, sqlite3.Error) as exc:
        print(f'azimuth-history: {exc}', file=sys.stderr)
        return 1
    return 0


def export(db, a):
    from azimuthd.tools.history.read import META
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
