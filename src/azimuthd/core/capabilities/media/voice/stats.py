"""Read original Inbox ASR metadata; no audio/text copies or derived statistics DB."""
from azimuthd.core.edge.ports import paths
import argparse
from collections import defaultdict
from contextlib import closing
from datetime import datetime
import json
from pathlib import Path
import sqlite3


def summarize(database, *, since=0, until=None, backend=None):
    groups = defaultdict(lambda: {'attempts': 0, 'ok': 0, 'failed': 0, 'cancelled': 0,
        'elapsed_seconds': 0, 'api_requests': 0, 'api_ok': 0,
        'api_audio_seconds': 0, 'api_elapsed_seconds': 0, 'runs_with_fallback': 0,
        'errors': {}})
    runs = ok = failed = 0
    audio_seconds = elapsed_seconds = 0
    fallback_runs = 0
    sql = '''SELECT m.value FROM inbox i,
             json_each(i.source_context, '$.audio_transcription_metrics') m
             WHERE i.source_context LIKE '%audio_transcription_metrics%'
             AND json_extract(m.value, '$.started') >= ?
             AND (? IS NULL OR json_extract(m.value, '$.started') < ?)'''
    with closing(sqlite3.connect(Path(database).resolve().as_uri() + '?mode=ro', uri=True)) as db:
        for (raw,) in db.execute(sql, (since, until, until)):
            entry = json.loads(raw)
            if backend and entry.get('requested_backend') != backend:
                continue
            runs += 1
            ok += entry['status'] == 'ok'
            failed += entry['status'] == 'failed'
            audio_seconds += entry.get('audio_seconds') or 0
            elapsed_seconds += entry.get('elapsed_seconds') or 0
            attempts = entry.get('attempts', [])
            fallback = len({a['backend'] for a in attempts}) > 1
            fallback_runs += fallback
            for name in {a['backend'] for a in attempts}:
                groups[name]['runs_with_fallback'] += fallback
            for attempt in attempts:
                group = groups[attempt['backend']]
                group['attempts'] += 1
                group[attempt['status']] += 1
                group['elapsed_seconds'] += attempt.get('elapsed_seconds', 0)
                if attempt.get('error'):
                    code = attempt['error']
                    group['errors'][code] = group['errors'].get(code, 0) + 1
                for request in attempt.get('requests', []):
                    group['api_requests'] += 1
                    group['api_ok'] += request['status'] == 'ok'
                    group['api_elapsed_seconds'] += request.get('elapsed_seconds', 0)
                    if request['status'] == 'ok':
                        group['api_audio_seconds'] += (request.get('duration_ms') or 0) / 1000
    for group in groups.values():
        group['elapsed_seconds'] = round(group['elapsed_seconds'], 6)
        group['mean_attempt_seconds'] = round(group['elapsed_seconds'] / group['attempts'], 6)
        group['api_elapsed_seconds'] = round(group['api_elapsed_seconds'], 6)
    return {'runs': runs, 'ok': ok, 'failed': failed, 'cancelled': runs - ok - failed,
            'fallback_runs': fallback_runs, 'input_audio_seconds': round(audio_seconds, 6),
            'elapsed_seconds': round(elapsed_seconds, 6),
            'providers': dict(groups),
            'coverage': 'Only recorded ASR runs; historical inputs without metrics are not estimated. '
                        'ASR success is not task/delivery success. API audio counts successful responses, '
                        'not invoices; replayed segments count each real API request.'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--database', default=str(paths.resolve_core_db()))
    parser.add_argument('--since', help='ISO date/time; timezone omission uses local time')
    parser.add_argument('--until', help='Exclusive ISO date/time')
    parser.add_argument('--backend', choices=('dsh', 'agy', 'codex'), help='Requested harness, not actual ASR')
    args = parser.parse_args()
    result = summarize(args.database,
        since=datetime.fromisoformat(args.since).timestamp() if args.since else 0,
        until=datetime.fromisoformat(args.until).timestamp() if args.until else None,
        backend=args.backend)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0
