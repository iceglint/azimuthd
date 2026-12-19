"""Arguments only at CLI discovery; implementations load in the selected action."""
from pathlib import Path


def register(sub):
    onboard = sub.add_parser('onboard', help='Prepare, confirm and verify a new local installation')
    verbs = onboard.add_subparsers(dest='onboard_action', required=True)
    for action in ('probe','import','distill','plan','apply','verify','resume','rollback'):
        p = verbs.add_parser(action)
        p.add_argument('--state-dir', type=Path, required=True)
        p.add_argument('--json', action='store_true')
        p.set_defaults(handler=run)
        if action in ('probe','import'):
            p.add_argument('--agy-root', type=Path)
            p.add_argument('--archive', type=Path, action='append', default=[])
        if action == 'import':
            p.add_argument('--owned', action='store_true', help='The selected single-user histories are your own')
            p.add_argument('--owner-speaker', action='append', default=[])
            p.add_argument('--namespace', help='Stable source ID; share it only between volumes of one source')
            p.add_argument('--candidates-out', type=Path)
        if action == 'distill':
            p.add_argument('--receipt', type=Path, required=True)
            p.add_argument('--candidates', type=Path)
            p.add_argument('--output', type=Path, required=True)
            mode = p.add_mutually_exclusive_group(required=True)
            mode.add_argument('--relay-program', type=Path, help='Installer program with JSON stdin/stdout')
            mode.add_argument('--model-config', type=Path, help='Explicitly selected inference configuration')
        if action in ('plan','apply','resume'):
            p.add_argument('--manifest', type=Path, required=True)
        if action == 'plan':
            p.add_argument('--details', action='store_true', help='Show the complete review diff')
        if action == 'apply':
            p.add_argument('--confirmed', action='store_true', help='The installer received approval of the displayed plan')
        if action == 'verify':
            p.add_argument('--no-smoke', action='store_true')
        if action == 'rollback':
            p.add_argument('--batch')


def run(args):
    from azimuthd.plugins.onboard import flow
    state = args.state_dir.expanduser().resolve()
    action = args.onboard_action
    if action == 'probe':
        return flow.probe(state, args.agy_root, args.archive)
    if action == 'verify':
        return flow.verify(state, smoke=not args.no_smoke)
    if action == 'rollback':
        return flow.rollback(state, args.batch)
    if action == 'import':
        return ingest(args, state)
    if action == 'distill':
        return distill(args, state)
    from azimuthd.plugins.onboard.manifest import load
    obj = load(args.manifest, state)
    if action == 'plan':
        result = flow.plan(state, obj)
        return result if args.json else result['confirmation_card'] + ('\n\n' + result['confirmation_details'] if args.details else '')
    return flow.apply(state, obj, confirm=getattr(args, 'confirmed', False), resuming=action == 'resume')


def ingest(args, state):
    from azimuthd.plugins.onboard import flow
    from azimuthd.tools.history import history_path
    from azimuthd.tools.history.onboard_sources import agy, archives
    from azimuthd.tools.history.onboard_sources.common import managed_ids, selected_path, store_session
    from azimuthd.tools.process.atomic_config import write_json

    from azimuthd.plugins.onboard.privacy import safe_ref

    if args.namespace is not None and not safe_ref(args.namespace):
        raise ValueError('namespace must be a non-secret source reference')
    if not args.agy_root and not args.archive:
        raise ValueError('choose at least one local history source')
    require_new_output(args.candidates_out)
    flow.installation(state, begin=True)
    q, core = history_path(state), state/'core.sqlite3'
    if q.parent.is_symlink() or q.is_symlink() or core.is_symlink():
        raise ValueError('history import cannot follow database symlinks')
    managed = managed_ids(q, core)
    report = dict(imported_events=0, conversations=[], unverified_final_steps=0,
                  unknown_timestamps=0, unrecognized_members=0)
    secondary = []
    def store(kind, ident, rows, coverage):
        if ident in managed:
            return
        conv, count = store_session(q, core, kind, ident, rows, coverage=coverage)
        if conv:
            if safe_ref(conv):
                report['conversations'].append(conv)
            report['imported_events'] += count
        for key in ('unknown_timestamps','unverified_final_steps'):
            report[key] += coverage.get(key,0)
    if args.agy_root:
        for ident, rows, coverage in agy.sessions(args.agy_root, managed, owned=args.owned):
            store('agy', ident, rows, coverage)
    for path in args.archive:
        namespace = args.namespace or 'source-' + archives.stable(str(selected_path(path)))
        sessions, candidates, counts = archives.sessions(path, namespace=namespace,
                                                        owned=args.owned, speakers=args.owner_speaker)
        for kind, ident, rows in sessions:
            store(kind, ident, rows, {'unknown_timestamps':sum(r.timestamp_estimated for r in rows)})
        secondary.extend(candidates)
        report['unrecognized_members'] += counts['unrecognized_members']
    if args.candidates_out:
        write_json(args.candidates_out,secondary,mode=0o600,exclusive=True)
    report['conversations'] = list(dict.fromkeys(report['conversations']))
    report['candidate_count'] = len(secondary)
    return report


def distill(args, state):
    import asyncio
    import json
    from azimuthd.plugins.onboard import distill as engine, flow
    from azimuthd.tools.history import history_path
    from azimuthd.tools.process.atomic_config import write_json

    from azimuthd.plugins.onboard.privacy import safe_ref

    require_new_output(args.output)
    flow.installation(state)
    source = flow.read(args.receipt)
    refs = source.get('conversations', [])
    if not isinstance(refs, list) or not all(safe_ref(ref) and ref.startswith('ext:') for ref in refs):
        raise ValueError('invalid conversation receipt references')
    candidates, removed = engine.prepare(history_path(state), refs,
                                         flow.read(args.candidates) if args.candidates else [])
    if args.relay_program:
        async def run(system, packet):
            proc = await asyncio.create_subprocess_exec(
                str(args.relay_program.resolve()), stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
            output, _ = await proc.communicate(json.dumps({'system':system, **packet},ensure_ascii=False).encode())
            if proc.returncode:
                raise ValueError('Installer relay did not return an answer')
            return output.decode()
    else:
        from azimuthd.core.edge.ports.harness_registry import structured_runner
        cfg = flow.read(args.model_config)
        backend = cfg['preferred_harness']
        call = structured_runner(backend, cfg.get('model'), cfg)
        async def run(system, packet):
            return await call(system,json.dumps(packet,ensure_ascii=False))
    result, missing = asyncio.run(engine.classify(candidates, run))
    write_json(args.output,result,mode=0o600,exclusive=True)
    return {'classified':len(result),'unprocessed_parent_ids':missing,'preprocessing_removed':removed}


def require_new_output(path):
    if path is not None and (path.exists() or path.is_symlink()):
        raise ValueError('export destination exists; choose a new output file')
