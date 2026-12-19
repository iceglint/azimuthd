"""Plan an equivalence-preserving migration of explicit legacy AGY routes."""
from __future__ import annotations

from azimuthd.harnesses.common.execution import scoped_credentials
from hashlib import sha256
from pathlib import Path

from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.core.edge.ports.platform_registry import activate
from azimuthd.core.policy.routes.routes import RouteTable, route_edit, sync_preferred_agy_account
from azimuthd.harnesses import FallbackHarness
from azimuthd.harnesses.common.auth_accounts import (Accounts, CredentialError, account_ids, atomic_bytes,
                                                    native_grants, private_bytes, validate_native)
from azimuthd.harnesses.common.credential_binder import native_file
from azimuthd.tools.process.agy_account_paths import account_token


def _plan(cfg, filename):
    accounts = Accounts(cfg)
    existing = accounts.read()
    table = RouteTable(filename, root=cfg)
    slots = {}
    bindings = []
    issues = []

    def add(source):
        resolved = source.resolve(strict=True)
        raw = private_bytes(resolved)
        validate_native(raw, 'agy')
        # Names come from the canonical source location, not secret bytes.
        for key, value in slots.items():
            if value == raw or native_grants(value, 'agy') & native_grants(raw, 'agy'):
                return key
        matched = accounts.matching_native('agy', raw, entries=existing)
        if matched:
            ident = matched
        else:
            ident = 'agy-legacy-' + sha256(str(resolved).encode()).hexdigest()[:20]
            if ident in existing and (existing[ident]['harness'] != 'agy' or existing[ident]['method'] != 'native'
                                      or accounts.read_source(ident, existing[ident], {}) != raw):
                raise CredentialError('legacy login conflicts with an existing managed account')
        slots[ident] = raw
        return ident

    for platform in table.data['platforms']:
        for channel, route in table.entries(platform).items():
            model = table.model(platform, channel)[0]
            if model['harness'] != 'agy' or route.get('archive_only') or model.get('provider') == 'gemini-api':
                continue
            policy = table.session_policy(platform, channel)
            effective = {**cfg, **table.defaults, **(table.defaults.get(platform) or {}), **route, **model}
            sync_preferred_agy_account(effective, policy)
            if account_ids(effective):
                continue
            session = Session('legacy-migration', Target(platform, channel),
                              route.get('workspace') or '.', 'agy', config=effective)
            try:
                _, steps = FallbackHarness(session).agy_routes(session, model['model'], model.get('provider'),
                                                               allow_routes=True)
                primary = native_file(effective, 'agy', ambient=not scoped_credentials(effective))
                if primary is None:
                    raise CredentialError('scoped route does not declare its primary credential source')
                ids = list(dict.fromkeys(add(account_token(row['home']) if row else primary) for _, _, row in steps))
                if ids:
                    bindings.append((platform, channel, ids))
            except (OSError, ValueError) as exc:
                issues.append({'route': f'{platform}:{channel}',
                               'reason': str(exc) if isinstance(exc, CredentialError) else 'legacy credential is unreadable'})
    return bindings, slots, issues


def _backup_routes(filename):
    raw = filename.read_bytes()
    base = filename.name + '.pre-account-migration'
    version = base + '.' + sha256(raw).hexdigest()[:12]
    index = 0
    while True:
        backup = filename.with_name(base if index == 0 else version if index == 1 else f'{version}.{index}')
        if not (backup.exists() or backup.is_symlink()):
            atomic_bytes(backup, raw)
            return backup
        try:
            if private_bytes(backup) == raw:
                return backup
        except CredentialError:
            pass
        index += 1


def migrate(cfg, filename, *, apply=False):
    filename = Path(filename)
    if not filename.is_file():
        raise CredentialError('legacy route configuration is missing')
    bindings, slots, issues = _plan(cfg, filename)
    result = {'dry_run': not apply, 'bindings': {f'{p}:{c}': ids for p, c, ids in bindings},
              'account_count': len(slots), 'issues': issues}
    if not apply or not bindings or issues:
        if apply and issues:
            result['status'] = 'failed'
        return result
    accounts = Accounts(cfg)
    with route_edit(filename, cfg, preserve_version=True) as stage:
        latest, current, failures = _plan(cfg, filename)
        if failures or latest != bindings or current != slots:
            raise CredentialError('legacy route or credential changed; run the migration preview again')

        def update(raw):
            # Current declarations are already valid. Re-canonicalization
            # would edit unrelated models and embedded Surface settings.
            out = raw
            for platform, channel, ids in bindings:
                adapter = activate(platform)
                # If both accepted shapes are present they must stay identical.
                sections = ((out.get('platforms') or {}).get(platform),
                            out.get(adapter.legacy_config_key))
                for section in sections:
                    if section is not None:
                        route = section[adapter.route_collection][channel]
                        route.pop('preferred_agy_account', None)
                        route['account_pool'] = ids
            return out

        stage(update)
        result['backup_path'] = str(_backup_routes(filename))
        for ident, raw in slots.items():
            if ident not in accounts.read():
                accounts.store(ident, 'agy', native=raw)
    return result
