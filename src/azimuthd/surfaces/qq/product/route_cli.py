"""QQ route command integration for azimuthctl."""
from azimuthd.core.edge.ports.platform_registry import activate
from azimuthd.core.host.lifecycle.route_cli import _explain, cli_spec
from azimuthd.core.policy.routes.routes import RouteTable, edit_routes


def run(args, root, filename):
    table = RouteTable(filename, root=root)
    if args.action == 'groups':
        rows = activate('qq').discover_routes(root)
        bound = table.qq_groups(enabled_only=False)
        return {'groups': [{'group_id': gid, 'name': item.get('group_name'),
                            'bound': gid in bound, 'enabled': bool(bound.get(gid, {}).get('enabled', True)) if gid in bound else False}
                           for gid, item in sorted(rows.items())]}
    return add_group(args, root, filename)


def add_group(args, root, filename):
    candidate = activate('qq').configure_route
    if candidate is None:
        raise ValueError('QQ platform adapter unavailable')
    def update(raw):
        return candidate(raw, root, args.group, action=args.action, access=args.access,
                         mode=args.mode, preset=getattr(args, 'preset', None),
                         workspace=getattr(args, 'workspace', None), model=cli_spec(args.model) if args.model else None,
                         senders=getattr(args, 'authorized_sender', None), name=getattr(args, 'name', None))[0]
    edit_routes(filename, root, update)
    return _explain(RouteTable(filename, root=root), 'qq', args.group)


def register(action):
    action('qq', 'groups', 'Show visible groups and binding status')
    add = action('qq', 'add-group', 'Add a new group to routes.json')
    add.add_argument('group')
    add.add_argument('--access', required=True, choices=('private','semi_public','public'))
    add.add_argument('--preset', choices=('az_like',))
    add.add_argument('--workspace')
    add.add_argument('--mode', choices=('coordinator','routed','per_request','direct'))
    add.add_argument('--model')
    add.add_argument('--authorized-sender', action='append')
    add.add_argument('--name', help='Friendly name shown in the route list')
    mode = action('qq', 'set-mode', 'Change an existing QQ group mode')
    mode.add_argument('group')
    mode.add_argument('--access', choices=('private','semi_public','public'))
    mode.add_argument('--mode', required=True, choices=('coordinator','routed','per_request','direct'))
    mode.add_argument('--model')
