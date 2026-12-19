"""azimuthctl update and bounded read-only doctor integration."""
from azimuthd.core.host.lifecycle.update.config import Context, RESTART, SCOPES, change
from azimuthd.core.host.lifecycle.update.engine import check, update, view

MODES = {'enable': {'enabled': True, 'notify': True},
         'disable': {'enabled': False, 'notify': False},
         'notify': {'enabled': False, 'notify': True}}


def register(sub):
    p = sub.add_parser('update', help='Check or install a stable Azimuthd release', allow_abbrev=False)
    p.add_argument('--config')
    modes = p.add_mutually_exclusive_group()
    for option in ('check', 'status', 'dry-run', 'auto'):
        modes.add_argument('--' + option, action='store_true')
    settings = p.add_mutually_exclusive_group()
    for option in MODES:
        settings.add_argument('--' + option, action='store_true')
    p.add_argument('--interval-hours', type=float)
    p.add_argument('--scope', choices=SCOPES)
    p.add_argument('--restart-policy', choices=RESTART)
    p.add_argument('--dsh-sync', choices=('on', 'off'))
    p.add_argument('--version')
    p.add_argument('--force', action='store_true', help='Retry an explicitly blacklisted release')
    p.add_argument('--json', action='store_true')
    p.add_argument('--source-pid', type=int, help=__import__('argparse').SUPPRESS)
    p.add_argument('--after-receipt', nargs=2, metavar=('SESSION', 'ITEM'), help=__import__('argparse').SUPPRESS)
    p.set_defaults(handler=execute)


def execute(args):
    from azimuthd.core.host.lifecycle.update.catalog import stable
    ctx = Context.load(args.config)
    if args.version is not None and stable(args.version) is None:
        raise ValueError('--version requires a stable release version')
    edits = {}
    for name, values in MODES.items():
        if getattr(args, name):
            edits.update(values)
    for key, value in (('check_interval_hours', args.interval_hours), ('scope', args.scope),
                       ('restart_policy', args.restart_policy),
                       ('sync_dsh_plugin', args.dsh_sync == 'on' if args.dsh_sync else None)):
        if value is not None:
            edits[key] = value
    if edits and args.dry_run:
        raise ValueError('--dry-run cannot be combined with configuration edits')
    if edits:
        ctx = change(ctx.path, edits)
    if args.status or (edits and not (args.check or args.auto)):
        return view(ctx) | {'status': 'configured' if edits else 'status'}
    if args.check:
        return check(ctx, force=True)
    if args.after_receipt:
        from azimuthd.core.host.lifecycle.update.requests import finish, wait_receipt
        if not wait_receipt(ctx, *args.after_receipt):
            return {'status': 'receipt_not_delivered'}
    status = 'update_precondition_failed'
    try:
        result = update(ctx, automatic=args.auto, dry=args.dry_run, force=args.force,
                        requested=args.version, source_pid=args.source_pid)
        status = result['status']
    finally:
        if args.after_receipt:
            finish(ctx, args.after_receipt[1], status)
    if result['status'] in {'rolled_back', 'rollback_failed', 'update_precondition_failed',
                           'registry_unavailable', 'rollback_artifact_unavailable'}:
        result['result'] = result['status']
        result['status'] = 'failed'
    return result


def doctor_update(path):
    from azimuthd.core.host.lifecycle.update.config import no_check
    ctx = Context.load(path)
    if no_check() or not ctx.policy.notify:
        return 'pass', 'release notification disabled'
    try:
        state = check(ctx)
    except (OSError, ValueError):
        return 'pass', 'release check unavailable'
    if state.get('available'):
        return 'warn', (f"Azimuthd {state['current']} → {state['available']}. "
                        f"Run azimuthctl update --check or consult your installer.")
    return 'pass', 'release check: ' + state['status']
