"""Facts about built-in backends, including their existing host isolation paths."""
import os
import json
from pathlib import Path
import tomllib


def _codex_permissions(spec):
    home = Path(spec.get('codex_home') or (spec.get('environment') or {}).get('CODEX_HOME')
                or os.environ.get('CODEX_HOME') or Path.home()/'.codex')
    path = home/'config.toml'
    data = tomllib.loads(path.read_text()) if path.is_file() else {}
    # Match the literal values serialized by codex_launch_command.
    overrides = [(key, json.dumps(value)) for key, value in (spec.get('codex_overrides') or {}).items()]
    arguments = spec.get('codex_raw_args') or ()
    for index, argument in enumerate(arguments):
        if argument in ('-c', '--config') and index+1 < len(arguments):
            assignment = arguments[index+1]
        elif argument.startswith('--config=') or argument.startswith('-c='):
            assignment = argument.partition('=')[2]
        else:
            continue
        key, separator, value = assignment.partition('=')
        if separator:
            overrides.append((key, value))
    for key, literal in overrides:
        # TOML handles quoted profile/path components consistently with Codex.
        parts = tomllib.loads(key+'=0')
        names = []
        while isinstance(parts, dict):
            name, parts = next(iter(parts.items()))
            names.append(name)
        if names[0] != 'permissions':
            continue
        value = tomllib.loads('value='+literal)['value']
        node = data
        for name in names[:-1]:
            node = node.setdefault(name, {})
        node[names[-1]] = value
    profile = (data.get('permissions') or {}).get(spec.get('codex_permission_profile'), {})
    filesystem = profile.get('filesystem') or {}
    hard = filesystem.get(':minimal') == 'read' and filesystem.get('/') not in ('read', 'write')
    secret = filesystem.get(str(home.resolve())) == 'none'
    return hard, secret


def codex(spec, access):
    hard = secret = False
    if spec.get('codex_permission_profile'):
        try:
            hard, secret = _codex_permissions(spec)
        except (OSError, ValueError, TypeError, AttributeError):
            pass
    return {'native_protocol': True, 'mcp': True, 'semi_public_context': True,
            'hard_sandbox': hard, 'secret_isolated': secret,
            'efforts': ('none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max', 'ultra', 'persistent')}


def agy(spec, access):
    # The native callback fences reads and shell commands for workspace-write.
    isolated = spec.get('sandbox') == 'workspace-write'
    return {'native_protocol': True, 'mcp': True, 'semi_public_context': True,
            'hard_sandbox': isolated, 'secret_isolated': isolated,
            'efforts': ('minimal', 'low', 'medium', 'high', 'xhigh', 'max')}


def claude(spec, access):
    return {**private_only(spec, access), 'efforts': ('low', 'medium', 'high', 'xhigh', 'max')}


def dsh(spec, access):
    from azimuthd.core.sandbox_layout import Layout
    from .dsh_provider import model_capabilities, provider, route_provider
    from .dsh_driver import upstream_model_id
    isolated = False
    if spec.get('sandbox') == 'workspace-write' and spec.get('dsh_public_fence'):
        try:
            isolated = bool(Layout.from_wire(spec['dsh_public_fence']).rules)
        except (ValueError, TypeError, KeyError):
            pass
    declaration = {'native_protocol': True, 'mcp': True, 'semi_public_context': True,
                   'hard_sandbox': isolated, 'secret_isolated': isolated}
    try:
        selected = provider(route_provider(spec), spec)
        _, efforts = model_capabilities(selected, upstream_model_id(spec.get('model') or '', selected.name), spec)
        if efforts is not None:
            declaration['efforts'] = tuple(efforts)
    except ValueError:
        pass
    return declaration


def private_only(spec, access):
    return {'native_protocol': True, 'mcp': True, 'semi_public_context': False,
            'hard_sandbox': False, 'secret_isolated': False}
