"""One policy authority and a commit guard shared by host-managed operations."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict, dataclass
import json
from pathlib import Path
import sqlite3
import time
from typing import Protocol

from .hot_document import HotDocument, DocumentUnavailableError

ORIGINS = frozenset({'owner', 'collaborator', 'observer', 'scheduled', 'public_frontend'})
PROTECTED = frozenset({'workspace', 'sandbox', 'credentials', 'owner', 'layout', 'report_target'})
_BEHAVIOR = {'require_mention': bool, 'bare_media_policy': str, 'debounce_ms': int,
             'commentary_projection': bool, 'reply_mode': str, 'ack_reaction': str,
             'model': str, 'effort': str, 'notice_projection': str}
_OBSERVE = {'enabled': bool, 'settle_seconds': int, 'max_batch_wait_seconds': int, 'cooldown_seconds': int}


@dataclass(frozen=True)
class OriginLease:
    turn_origin: str
    platform: str
    channel: str
    subject: str
    capabilities: tuple[str, ...]

    def __post_init__(self):
        if (self.turn_origin not in ORIGINS or not self.platform or not self.channel or not self.subject
                or isinstance(self.capabilities, str)
                or not all(isinstance(cap, str) and cap for cap in self.capabilities)):
            raise ValueError('invalid host origin lease')
        object.__setattr__(self, 'capabilities', tuple(self.capabilities))

    def encode(self):
        return {**asdict(self), 'capabilities': list(self.capabilities)}


class ActionAuthorizer(Protocol):
    def require(self, lease: OriginLease, capability: str, *, target=None, readonly=False) -> None: ...


def reject_protected(document):
    """Check policy fields, not structural identifiers such as the owner origin."""
    def visit(value, scope):
        if isinstance(value, dict):
            for key, child in value.items():
                if scope == 'collection':
                    # Keys are platform/channel identities.
                    visit(child, 'block')
                    continue
                if scope == 'domain_names':
                    visit(child, 'value')
                    continue
                if PROTECTED.intersection(key.split('.')):
                    raise ValueError('protected policy field')
                if scope == 'document':
                    child_scope = {'groups': 'collection', 'platforms': 'collection',
                                   'defaults': 'block'}.get(key, 'value')
                elif scope == 'block':
                    if key in {'constraints', 'capabilities'}:
                        # These structures have their own type/schema validation.
                        # Their keys are capability, origin and subject identifiers.
                        continue
                    child_scope = 'domain_names' if key == 'domains' else 'value'
                else:
                    child_scope = 'value'
                visit(child, child_scope)
        elif isinstance(value, list):
            for child in value:
                visit(child, 'value')

    visit(document, 'document')


def _validate_domains(value):
    if not isinstance(value, dict) or any(
            not key.strip() or not isinstance(block, dict) for key, block in value.items()):
        raise ValueError('domains must map domain names to policy objects')


def _validate_constraints(value):
    if not isinstance(value, dict) or any(
            not key.strip() or not isinstance(choices, list)
            or not all(isinstance(choice, str) and choice.strip() for choice in choices)
            for key, choices in value.items()):
        raise ValueError('constraints must map capability names to lists of values')



def _validate(block, fields):
    if not isinstance(block, dict):
        raise ValueError('invalid policy block')
    for key, value in block.items():
        if key == 'domains':
            _validate_domains(value)
            continue
        if key == 'constraints':
            _validate_constraints(value)
            continue
        if key == 'worker_spin_guard':
            from .spin_guard import validate
            validate(value)
            continue
        if key in _BEHAVIOR:
            if type(value) is not _BEHAVIOR[key] or (type(value) is int and value < 0):
                raise ValueError(f'invalid policy value for {key}')
            if key == 'notice_projection' and value not in {'local_only', 'user_summary'}:
                raise ValueError('invalid notice projection')
        elif key == 'capabilities':
            if not isinstance(value, dict) or any(origin not in ORIGINS for origin in value):
                raise ValueError('invalid capability origins')
            for subjects in value.values():
                if (not isinstance(subjects, dict)
                        or any(not subject or not isinstance(caps, list)
                               or not all(isinstance(cap, str) and cap for cap in caps)
                               for subject, caps in subjects.items())):
                    raise ValueError('invalid subject capabilities')
        elif key == 'observe':
            if (not isinstance(value, dict)
                    or any(k not in _OBSERVE or type(v) is not _OBSERVE[k] or (type(v) is int and v < 0)
                           for k, v in value.items())):
                raise ValueError('invalid observe policy')
        elif key in fields:
            if not fields[key].is_valid(value):
                raise ValueError(f'invalid policy value for {key}')
        else:
            raise ValueError('protected or unsupported policy field')


def _decode(raw, fields):
    data = json.loads(raw)
    reject_protected(data)
    if (not isinstance(data, dict) or not {'version', 'groups'} <= set(data)
            or set(data) - {'version', 'groups', 'defaults', 'platforms'}
            or type(data['version']) is not int or data['version'] < 1 or not isinstance(data['groups'], dict)):
        raise ValueError('invalid live policy')
    for key, block in data['groups'].items():
        if not key.partition(':')[0] or not key.partition(':')[2]:
            raise ValueError('canonical platform:channel required')
        _validate(block, fields.get(key.partition(':')[0], {}))
    return data


def _decode_scoped(raw, fields, declarations):
    data = _decode(raw, fields)
    defaults, platforms = data.get('defaults', {}), data.get('platforms', {})
    if not isinstance(defaults, dict) or not isinstance(platforms, dict):
        raise ValueError('invalid inherited policy block')
    def inherited(block, platform=None):
        if not isinstance(block, dict):
            raise ValueError('invalid inherited policy block')
        for key, value in block.items():
            if key in {'worker_spin_guard', 'domains'} or key == 'constraints' and platform is None:
                _validate({key: value}, {})
                continue
            owner = key.partition('.')[0]
            declaration = declarations.get(owner, {}).get(key)
            if (key in _BEHAVIOR or key in {'capabilities', 'observe'} or key in PROTECTED
                    or not declaration or not declaration.inheritable or platform not in (None, owner)):
                raise ValueError('field does not support inherited policy')
            _validate({key: value}, fields[owner])
    inherited(defaults)
    for platform, block in platforms.items():
        if platform not in declarations:
            raise ValueError('unknown policy platform')
        inherited(block, platform)
    return data


class LivePolicy:
    """Atomic file is authoritative. A DB projection is never consulted for grants."""
    def __init__(self, path, *, platforms=(), receipt_dir=None, code_generation=None, boundary='policy.behavior',
                 receipt_target=None, receipt_platforms=None, receipt_targets=None, receipt_on_demand=False):
        from copy import deepcopy
        from .simple_schema import FieldValidator
        from .platform_registry import PolicyField, activate

        self.path = Path(path).absolute()
        self._fields = {}
        self.declarations = {}
        for platform in platforms:
            adapter = activate(platform)
            if adapter is None:
                raise ValueError(f'unknown policy platform: {platform}')
            fields = {}
            for name, field in adapter.policy_fields.items():
                if (not isinstance(name, str) or not name.startswith(platform + '.')
                        or any(not component for component in name.split('.'))
                        or not isinstance(field, PolicyField)):
                    raise ValueError(f'invalid policy field registration for {platform}')
                schema = deepcopy(field.value_schema)
                if field.scope not in {'global', 'platform', 'target'} or field.reload not in {'hot', 'turn', 'subsystem', 'restart'}:
                    raise ValueError('invalid policy field metadata')
                fields[name] = FieldValidator(schema, local_refs_only=True)
                if field.default is not None and not fields[name].is_valid(field.default):
                    raise ValueError(f'invalid policy default for {name}')
            self._fields[platform] = fields
            self.declarations[platform] = dict(adapter.policy_fields)
        self.document = HotDocument(self.path,
            parse=lambda raw: _decode_scoped(raw, self._fields, self.declarations),
            version_of=lambda value: value['version'], monotonic_version=True)
        self.boundary = boundary
        self.receipt_dir, self.code_generation = receipt_dir, code_generation
        self.receipt_on_demand = receipt_on_demand
        if receipt_dir and not receipt_on_demand:
            from .document_consumption import register_consumer
            register_consumer(receipt_dir, self.document, boundary=boundary, generation=code_generation,
                              platforms=platforms if receipt_platforms is None else receipt_platforms,
                              target=receipt_target, targets=receipt_targets)

    @contextmanager
    def locked(self):
        with self.document.locked():
            yield

    def _read(self):
        snapshot, current, _ = self.document.read_state(bypass_cache=True)
        return snapshot.value if snapshot else None, current

    def explain(self, target, *, bypass_cache=False):
        from copy import deepcopy
        snapshot, current, error = self.document.read_state(bypass_cache=bypass_cache)
        data = snapshot.value if snapshot else {}
        group = data.get('groups', {}).get(f'{target.platform}:{target.channel}', {})
        values, sources = {}, {}
        for key, declaration in self.declarations.get(target.platform, {}).items():
            if declaration.default is not None:
                values[key], sources[key] = deepcopy(declaration.default), 'default'
        for source, block in (('global', data.get('defaults', {})),
                              ('platform', data.get('platforms', {}).get(target.platform, {})),
                              ('target', group)):
            for key, value in block.items():
                declaration = self.declarations.get(target.platform, {}).get(key)
                if key != 'worker_spin_guard' and source != 'target' and not (declaration and declaration.inheritable):
                    continue
                if key in {'capabilities', 'constraints', 'domains'} or key == 'observe' and not current:
                    continue
                values[key], sources[key] = deepcopy(value), source
        return {'values': values, 'sources': sources, 'current': current,
                'version': snapshot.version if snapshot else None,
                'digest': snapshot.digest if snapshot else None,
                'error': 'live_policy_unavailable' if error else None}

    def domain(self, name, *, target=None):
        """Resolve a site or group tuning object, with one coherent version."""
        from copy import deepcopy
        data, current = self._read()
        if not current:
            raise DocumentUnavailableError('live_policy_unavailable')
        group = (data['groups'].get(f'{target.platform}:{target.channel}', {}) if target else {})
        platform = (data.get('platforms', {}).get(target.platform, {}) if target else {})
        values, sources = {}, {}
        for source, block in (('site', data.get('defaults', {})), ('platform', platform), ('group', group)):
            for key, value in block.get('domains', {}).get(name, {}).items():
                values[key], sources[key] = deepcopy(value), source
        if target:
            self._receipt(target)
        return {'version': data['version'], 'values': values, 'sources': sources}

    def require_values(self, lease, capability, requested, *, target=None):
        """Server-only: authorize all requested values (including a baseline).

        The host supplies the original audience lease, not a worker/session
        identity or request JSON. Group entries replace the site baseline.
        Return no allowed-value list; unknown and not granted are identical.
        """
        if (not isinstance(lease, OriginLease) or capability not in lease.capabilities
                or (target is not None and (target.platform, target.channel) != (lease.platform, lease.channel))):
            raise PermissionError('task_capability_denied')
        data, current = self._read()
        if not current:
            raise PermissionError('task_capability_denied')
        group = data['groups'].get(f'{lease.platform}:{lease.channel}', {})
        constraints = group.get('constraints', {})
        allowed = constraints.get(capability, data.get('defaults', {}).get('constraints', {}).get(capability, []))
        if isinstance(requested, str):
            requested = (requested,)
        if not all(value in allowed for value in requested):
            raise PermissionError('task_capability_denied')

    def _receipt(self, target, *, boundary=None, current=True):
        if self.receipt_dir:
            from .document_consumption import record_consumption, register_consumer
            if self.receipt_on_demand:
                register_consumer(self.receipt_dir, self.document, boundary=boundary or self.boundary,
                                  generation=self.code_generation, target=f'{target.platform}:{target.channel}')
            record_consumption(self.receipt_dir, self.document, target,
                               boundary=boundary or self.boundary, code_generation=self.code_generation,
                               current=current)

    def behavior(self, target):
        result = self.explain(target)
        self._receipt(target, current=result['current'])
        return result['values']

    def _require(self, lease, capability, *, target=None, readonly=False):
        if (capability not in lease.capabilities
                or (lease.turn_origin == 'observer' and not readonly)
                or (target is not None and (target.platform, target.channel) != (lease.platform, lease.channel))):
            raise PermissionError('task_capability_denied')
        snapshot, current = self._read()
        from .contracts import Target
        self._receipt(Target(lease.platform, lease.channel), current=current)
        if not current:
            raise PermissionError('task_policy_unavailable')
        group = snapshot['groups'].get(f'{lease.platform}:{lease.channel}', {})
        subjects = group.get('capabilities', {}).get(lease.turn_origin, {})
        if capability not in subjects.get(lease.subject, subjects.get('*', [])):
            raise PermissionError('task_capability_denied')

    def require(self, lease, capability, *, target=None, readonly=False):
        with self.locked():
            self._require(lease, capability, target=target, readonly=readonly)

    @contextmanager
    def commit(self, lease, capability, *, target=None, readonly=False):
        """Serialize short synchronous commits with policy changes, not long I/O."""
        with self.locked():
            self._require(lease, capability, target=target, readonly=readonly)
            yield


class PolicyProjectionPending(RuntimeError):
    """The authority committed; reconcile the projection rather than writing again."""
    def __init__(self, version):
        self.version = version
        super().__init__(f'live policy {version} is authoritative; database projection pending')


def policy_from_config(config):
    path = config.get('live_policy_file')
    return LivePolicy(path, platforms=config.get('live_policy_platforms', ()),
                      receipt_dir=Path(config.get('state_dir') or Path(path).parent)/'document-receipts',
                      code_generation=config.get('_loaded_generation'),
                      boundary=config.get('_policy_boundary', 'policy.behavior'),
                      receipt_target=config.get('_policy_target'),
                      receipt_platforms=config.get('_policy_platforms'),
                      receipt_targets=config.get('_policy_targets'),
                      receipt_on_demand=config.get('_policy_on_demand', False)) if path else None


class PolicyWriter:
    def __init__(self, policy, db: sqlite3.Connection):
        self.policy, self.db = policy, db
        self.db.execute("""CREATE TABLE IF NOT EXISTS live_policy_commits(
                          version INTEGER PRIMARY KEY, document TEXT NOT NULL, observed REAL NOT NULL)""")

    def _project(self, snapshot):
        self.db.execute('INSERT OR REPLACE INTO live_policy_commits VALUES(?,?,?)',
                        (snapshot['version'], json.dumps(snapshot, ensure_ascii=False), time.time()))

    def _retain(self, snapshot):
        from .files import atomic_write_json
        path = self.policy.path.with_name(f'{self.policy.path.name}.pending-{snapshot["version"]}.json')
        atomic_write_json(path, snapshot, mode=0o600, preserve_mode=False)

    def _project_history(self, snapshot):
        # Read a stable batch under the file lock, then release it before any
        # SQLite writes. A subsequent publisher retains its own new versions.
        with self.policy.locked():
            pending = [(path, json.loads(path.read_bytes())) for path in
                       self.policy.path.parent.glob(self.policy.path.name + '.pending-*.json')]
        pending.sort(key=lambda item: item[1]['version'])
        with self.db:
            for _, historical in pending:
                self._project(historical)
            self._project(snapshot)
        # Delete only after the transaction has durably committed. Replaying a
        # committed snapshot after a crash is harmless.
        for path, _ in pending:
            path.unlink(missing_ok=True)

    def reconcile(self):
        with self.policy.locked():
            snapshot, current = self.policy._read()
            if not current:
                raise ValueError('live_policy_unavailable')
        self._project_history(snapshot)
        return snapshot['version']

    def publish(self, groups, *, expected_version):
        from copy import deepcopy
        def mutate(prior):
            snapshot = deepcopy(prior.value) if prior else {}
            snapshot.update(version=expected_version+1, groups=groups)
            return json.dumps(snapshot, ensure_ascii=False, allow_nan=False).encode()
        if not self.policy.path.exists() and self.db.execute('SELECT 1 FROM live_policy_commits LIMIT 1').fetchone():
            raise DocumentUnavailableError('live_policy_unavailable')
        return self.publish_document(mutate, expected_version=expected_version)

    def publish_document(self, mutate, *, expected_version, dry_run=False):
        def capture(prior):
            raw = mutate(prior)
            self.policy.document._candidate(raw, prior.signature if prior else (0, 0, 0, 0))
            if not dry_run and prior is not None:
                self._retain(prior.value)
            return raw
        result = self.policy.document.publish(capture, expected_version=expected_version, dry_run=dry_run)
        snapshot = result.value
        if dry_run:
            return snapshot['version']
        # An Inbox transaction can hold the DB writer while waiting on policy.
        # Project after the authority is committed and the policy lock released.
        try:
            self._project_history(snapshot)
        except sqlite3.Error as exc:
            raise PolicyProjectionPending(snapshot['version']) from exc
        return snapshot['version']
