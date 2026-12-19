"""Host-only cognitive maintenance and commit-anchored memo reads."""
import argparse
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

from azimuthd.tools.process.environment import host_tools_available
from azimuthd.core.cognition.state.cognitive_store import encode
from azimuthd.tools.process.output_budget import OutputBudget, add_budget


def main(argv=None):
    if not host_tools_available():
        print('Operation unavailable', file=sys.stderr)
        return 1
    parser = argparse.ArgumentParser(prog='azimuthctl cognitive', description=__doc__)
    commands = parser.add_subparsers(dest='cmd', required=True)
    m = commands.add_parser('migrate-prefs')
    m.add_argument('--source', type=Path, required=True)
    m.add_argument('--state-dir', type=Path, required=True)
    m.add_argument('--namespace', default='memory')
    flags = m.add_mutually_exclusive_group(required=True)
    for name in ('dry-run', 'shadow-verify', 'cutover'):
        flags.add_argument('--' + name, dest='mode', action='store_const', const=name)
    m.add_argument('--writers-drained', action='store_true',
                   help='Confirm old writer processes are drained and replaced by backend-aware versions')
    r = commands.add_parser('rollback-prefs')
    r.add_argument('--source', type=Path, required=True)
    r.add_argument('--revision', required=True, type=int)
    r = commands.add_parser('reconcile-members')
    for name in ('state-dir', 'core', 'qa'):
        r.add_argument('--' + name, required=True, type=Path)
    w = commands.add_parser('wake-dream', help='Wake one already configured cognitive consumer')
    w.add_argument('--state-dir', required=True, type=Path)
    w.add_argument('--namespace', default='memory')
    w.add_argument('--qa', required=True, type=Path)
    w.add_argument('--core', required=True, type=Path)
    w.add_argument('domain')
    w.add_argument('job')
    n = commands.add_parser('native-memory')
    n.add_argument('harness')
    from azimuthd.tools.history.native_memory import POLICIES, report
    n.add_argument('--policy', choices=POLICIES, default='azimuthd_managed')
    r = commands.add_parser('recall', help='Search the host-authorized private facet snapshot')
    r.add_argument('--state-dir', required=True, type=Path)
    r.add_argument('--namespace', default='memory')
    r.add_argument('--domain', required=True)
    r.add_argument('--subject', required=True)
    r.add_argument('query')
    add_budget(r)
    m = commands.add_parser('memo')
    m.add_argument('--repo', required=True, type=Path)
    m.add_argument('--facts', required=True, type=Path)
    add_budget(m)
    a = parser.parse_args(argv)
    try:
        if a.cmd == 'native-memory':
            print(encode(report(a.harness, {'native_memory_policy': a.policy})))
        elif a.cmd == 'memo':
            from azimuthd.core.cognition.projection.code_fact_memo import CodeFact, assess
            facts = [CodeFact(**raw) for raw in json.loads(a.facts.read_text())]
            result = assess(a.repo, facts)
            output = OutputBudget(a.max_tokens)
            for card in facts:
                status = result[card.key]
                row = {'key': card.key, 'status': status['status']}
                if a.fields != 'minimal':
                    row.update(status, fact=card.fact)
                if a.fields == 'full':
                    row.update(anchor_commit=card.anchor_commit, paths=card.paths)
                if not output.emit(row):
                    break
        elif a.cmd == 'recall':
            from azimuthd.core.cognition.projection.cognitive_projection import Audience, current_facets
            from azimuthd.core.cognition.state.cognitive_store import CognitiveStore
            audience = Audience('owner_private', frozenset(), a.domain, a.subject)
            path = CognitiveStore(a.state_dir, a.namespace).path
            snapshot = current_facets(path, audience, searchable=True)
            output = OutputBudget(a.max_tokens)
            for text in snapshot.search(audience, lambda viewer: current_facets(path, viewer).revision, a.query):
                if not output.emit({'text': text}):
                    break
        elif a.cmd == 'wake-dream':
            from azimuthd.core.cognition.state.cognitive_store import CognitiveStore
            from azimuthd.core.cognition.state.dream_job import DreamJob
            job = DreamJob(CognitiveStore(a.state_dir, a.namespace), a.qa, a.core)
            if not job.wake(a.domain, a.job, 'on_demand'):
                raise ValueError('DreamJob unavailable or off')
            print(encode({'queued': True}))
        elif a.cmd == 'reconcile-members':
            from azimuthd.core.cognition.state.member_cognitive import reconcile
            print(encode(reconcile(a.state_dir, a.core, a.qa)))
        else:
            from azimuthd.core.capabilities.plugins.plugin_registry import resolve
            backend = resolve(None, 'cognitive_preferences')
            if backend is None:
                raise ValueError('preferences plugin is unavailable')
            migrate, rollback = backend()
            if a.cmd == 'migrate-prefs':
                if a.mode == 'cutover' and not a.writers_drained:
                    parser.error('--cutover requires --writers-drained')
                print(encode(migrate(a.source, a.state_dir, a.mode, namespace=a.namespace)))
            else:
                print(encode(rollback(a.source, a.revision)))
    except (ValueError, OSError, sqlite3.Error, subprocess.CalledProcessError) as exc:
        print('cognitive: ' + str(exc), file=sys.stderr)
        return 1
    return 0
