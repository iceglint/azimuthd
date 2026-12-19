"""Register domain principals before enabling the corresponding publishers."""
import argparse
import json
import os
from pathlib import Path
import secrets
import tempfile

from azimuthd.tools.process.atomic_config import write_json
from azimuthd.tools.process.config_guard import check_file, config_lock, require_service_user
from azimuthd.core.authority.identity.service_auth import service_table


def enrollment(config):
    from azimuthd.core.capabilities.plugins.plugin_registry import call
    plan = call(config, 'event_enrollment')
    if plan is None:
        raise ValueError('No deployment event enrollment plugin is configured')
    return plan


def registrations(credential_dir, specs):
    import re
    if any(not re.fullmatch(r'[a-z][a-z0-9-]*', name) for name in specs):
        raise ValueError('invalid enrollment principal name')
    return {name: {**spec, 'credential_file': str(credential_dir / (name + '.token'))}
            for name, spec in specs.items()}


def configure(config, directory, plan=None):
    specs, existing_events, *subject_defaults = plan if plan is not None else enrollment(config)
    effective = service_table(config)
    if missing := existing_events.keys() - effective.keys():
        raise ValueError('event principals must already be registered: ' + ', '.join(sorted(missing)))
    services = service_table(config, mutable=True)
    for service, patch in registrations(directory, specs).items():
        old = effective.get(service, {})
        if old.get('credential') or old.get('credential_file', patch['credential_file']) != patch['credential_file']:
            raise ValueError(f'{service}: refusing to rotate an existing credential')
        obsolete = {'operations', 'restricted_c2c', 'wakeup_kinds', 'wakeup_prefixes'}
        if obsolete.intersection(old) and not old.get('delegate'):
            raise ValueError(f'{service}: migrate the existing service scope to a delegated principal before enrollment')
        entry = {**patch, **old, 'events': {**patch.get('events', {}), **old.get('events', {})}}
        services[service] = {key: value for key, value in entry.items() if key not in obsolete}
    for name, events in existing_events.items():
        old = services.get(name, effective[name])
        services[name] = {**old, 'events': {**events, **old.get('events', {})}}
    if subject_defaults:
        defaults, = subject_defaults
        subjects = config.setdefault('authority_policy', {}).setdefault('subjects', {})
        for name in specs:
            delegate = services[name].get('delegate')
            if delegate in defaults:
                subjects.setdefault(delegate, defaults[delegate])
    return config


def ensure_credential(path, uid):
    try:
        meta = check_file(path, uid)
    except FileNotFoundError:
        with tempfile.NamedTemporaryFile(mode='w', dir=path.parent, prefix='.event-credential-') as out:
            out.write(secrets.token_urlsafe(48) + '\n')
            out.flush()
            os.fsync(out.fileno())
            try:
                os.link(out.name, path)
            except FileExistsError:
                pass
        meta = check_file(path, uid)
    if meta.st_mode & 0o077 or not path.read_text().strip():
        raise ValueError(f'{path.name}: expected a nonempty credential readable only by the service account')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, required=True)
    parser.add_argument('--credential-dir', type=Path, help='Defaults to companion-credentials beside the config')
    parser.add_argument('--apply', action='store_true', help='Install credentials and update config; never deploys or restarts')
    args = parser.parse_args(argv)
    config_path = args.config.resolve()
    directory = (args.credential_dir or config_path.parent / 'companion-credentials').resolve()
    def read():
        return json.loads(config_path.read_text())
    if args.apply:
        with config_lock(config_path):
            uid = require_service_user(config_path.parent)
            check_file(config_path, uid)
            previous = read()
            plan = enrollment(previous)
            result = configure(read(), directory, plan)
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            require_service_user(directory)
            for name in registrations(directory, plan[0]):
                ensure_credential(directory / (name + '.token'), uid)
            # Only authorizes the private scheduler callback, not a Companion.
            ensure_credential(directory / 'scheduler-tick.token', uid)
            if result != previous:
                write_json(config_path, result)
    else:
        config = read()
        plan = enrollment(config)
        result = configure(config, directory, plan)
    print(json.dumps({
        'applied': args.apply, 'config': str(config_path),
        'services': {service: {k: v for k, v in service_table(result)[service].items()
                               if k in ('credential_file', 'delegate', 'events', 'revisioned_wakeups')}
                     for service in plan[0]},
        'existing_principals': plan[1],
    }, ensure_ascii=False))
    return 0
