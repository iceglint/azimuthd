"""Host-owned memory domains. Values and scope names belong to the caller."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from hashlib import sha256
import json
from pathlib import Path
from typing import Any, Iterable

from azimuthd.core.edge.ports.contracts import ContextSection
from azimuthd.core.authority.grants.files import atomic_write_json, atomic_write_text
from azimuthd.core.cognition.state.profile_storage import config_lock
from azimuthd.core.authority.identity.write_provenance import audit_fields, read_source


@dataclass(frozen=True)
class Address:
    scope: str
    key: str

    def __post_init__(self):
        if not self.scope or not self.key:
            raise ValueError('explicit scope and key required')


@dataclass(frozen=True)
class Edit:
    address: Address
    value: Any = None
    remove: bool = False


@dataclass(frozen=True)
class Plan:
    edits: tuple[Edit, ...]
    reads: tuple[Address, ...] = ()


def split_plan(plans: Iterable[Plan], *, readable, writable):
    """An indivisible plan is admitted only if its entire read/write set is allowed."""
    accepted, review = [], []
    for plan in plans:
        ok = (all(address.scope in readable for address in plan.reads)
              and all(edit.address.scope in writable for edit in plan.edits))
        (accepted if ok else review).append(plan)
    return accepted, review


class PreferenceTransaction:
    """Immutable revisions plus one atomic visibility pointer.

    All consumers read via snapshot/section. A prepared journal contains the
    fully validated final images; restart finishes it once. Until the pointer
    changes no partial revision is visible. Old revisions are rollback backups.
    """
    def __init__(self, root, *, scopes):
        self.root = Path(root).resolve()
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.scopes = frozenset(scopes)
        if not self.scopes or '' in self.scopes:
            raise ValueError('explicit domain scopes required')
        self.pointer = self.root / 'current.json'
        self.journal = self.root / 'journal.json'

    def _stage(self, number):
        return self.root / str(number)

    @staticmethod
    def _load(path):
        return json.loads(path.read_text())

    @staticmethod
    def _write(path, value):
        atomic_write_json(path, value, mode=0o600, allow_nan=False)

    def _revision(self):
        return self._load(self.pointer)['revision'] if self.pointer.exists() else 0

    def _recover(self):
        current = self._revision()
        if self.journal.exists():
            packet = self._load(self.journal)
            pending = packet['revision']
            if pending == current + 1:
                return self._complete(packet)
            if pending != current:
                raise ValueError('invalid memory journal revision')
            self.journal.unlink()
        return current

    def _snapshot(self, number):
        if not number:
            return {'hot': {}, 'cold': {}, 'audit': {}}
        return {name: self._load(self._stage(number) / (name+'.json'))
                for name in ('hot', 'cold', 'audit')}

    def snapshot(self, scope, *, common_scope=None):
        if scope not in self.scopes or common_scope is not None and common_scope not in self.scopes:
            raise PermissionError('memory_scope_denied')
        with config_lock(self.pointer):
            number = self._recover()
            data = self._snapshot(number)

            def layer(values):
                return {**values.get(common_scope, {}), **values.get(scope, {})}

            return number, layer(data['hot']), layer(data['cold'])

    def _save(self, number, data):
        packet = {'phase': 'prepared', 'revision': number, 'data': data}
        self._write(self.journal, packet)
        return self._complete(packet)

    def _complete(self, packet):
        number = packet['revision']
        stage = self._stage(number)
        phases = ('prepared', 'hot', 'cold', 'audit')
        for phase in phases[phases.index(packet['phase'])+1:]:
            self._write(stage / (phase+'.json'), packet['data'][phase])
            packet = {**packet, 'phase': phase}
            self._write(self.journal, packet)
        # The pointer fsync also persists the staged directory entry.
        self._write(self.pointer, {'revision': number})
        self._write(self.journal, {'phase': 'done', 'revision': number})
        self.journal.unlink()
        return number

    def _commit(self, plans, *, expected_revision, reason, event_key=None, review=(),
                source=None, actor=None, why=None, source_ref=None, change_summary=None, evidence_summary=None):
        provenance = audit_fields(source, actor, why=why, source_ref=source_ref)
        if change_summary:
            provenance['change_summary'] = change_summary
        if evidence_summary:
            provenance['evidence_summary'] = evidence_summary
        accepted, denied = split_plan(plans, readable=self.scopes, writable=self.scopes)
        if denied:
            raise PermissionError('memory_scope_denied')
        unique = [edit.address for plan in accepted for edit in plan.edits]
        if len(set(unique)) != len(unique):
            raise ValueError('overlapping writes in one transaction')
        with config_lock(self.pointer):
            number = self._recover()
            if event_key:
                for prior in range(number, 0, -1):
                    if self._load(self._stage(prior) / 'audit.json').get('event_key') == event_key:
                        return prior
            if expected_revision != number:
                raise ValueError('memory_revision_conflict')
            data = self._snapshot(number)
            for plan in accepted:
                for edit in plan.edits:
                    hot = data['hot'].setdefault(edit.address.scope, {})
                    cold = data['cold'].setdefault(edit.address.scope, {}).setdefault(edit.address.key, [])
                    if edit.address.key in hot:
                        cold.append({'revision': number, 'value': hot[edit.address.key]})
                    if edit.remove:
                        hot.pop(edit.address.key, None)
                    else:
                        hot[edit.address.key] = edit.value
            data['audit'] = {'revision': number+1, 'reason': reason, 'event_key': event_key,
                             'addresses': [asdict(a) for a in unique], 'review': [asdict(p) for p in review],
                             **provenance}
            return self._save(number+1, data)

    def commit(self, plans, *, expected_revision, reason, source=None, actor=None, why=None, source_ref=None,
               change_summary=None, evidence_summary=None):
        return self._commit(plans, expected_revision=expected_revision, reason=reason,
                            source=source, actor=actor, why=why, source_ref=source_ref,
                            change_summary=change_summary, evidence_summary=evidence_summary)

    def rollback(self, to_revision, *, expected_revision, address: Address | None = None,
                 source=None, actor=None, why=None, source_ref=None):
        provenance = audit_fields(source, actor, why=why, source_ref=source_ref)
        with config_lock(self.pointer):
            current = self._recover()
            if current != expected_revision or not 0 <= to_revision <= current:
                raise ValueError('memory_revision_conflict')
            prior = self._snapshot(to_revision)
            if address is None:
                data = self._snapshot(current)
                live, restored = data['hot'], prior['hot']
                # Whole-domain rollback replaces cold as well as hot. Check
                # only scope images that actually differ before replacing either.
                for name in ('hot', 'cold'):
                    if any(data[name].get(scope, {}) != prior[name].get(scope, {})
                           for scope in data[name].keys() | prior[name].keys() if scope not in self.scopes):
                        raise PermissionError('memory_scope_denied')
                data = prior
                changed = []
                for scope in sorted(live.keys() | restored.keys()):
                    before, after = live.get(scope, {}), restored.get(scope, {})
                    changed.extend(Address(scope, key) for key in sorted(before.keys() | after.keys())
                                   if key not in before or key not in after or before[key] != after[key])
            else:
                if address.scope not in self.scopes:
                    raise PermissionError('memory_scope_denied')
                data = self._snapshot(current)
                hot = data['hot'].setdefault(address.scope, {})
                if address.key in hot:
                    cold = data['cold'].setdefault(address.scope, {}).setdefault(address.key, [])
                    cold.append({'revision': current, 'value': hot[address.key]})
                was = prior['hot'].get(address.scope, {})
                if address.key in was:
                    hot[address.key] = was[address.key]
                else:
                    hot.pop(address.key, None)
                changed = [address]
            data['audit'] = {'revision': current+1, 'reason': 'rollback', 'to_revision': to_revision,
                             'whole_domain': address is None, 'addresses': [asdict(a) for a in changed],
                             **provenance}
            return self._save(current+1, data)

    def section(self, scope, *, key, render, common_scope=None):
        _, hot, _ = self.snapshot(scope, common_scope=common_scope)
        # Content version, not the domain revision: unrelated scope edits must
        # not re-inject a block. Render empty state explicitly to replace old text.
        text = render(hot) or f'[{key} empty: replace its previous contents.]'
        return ContextSection('memory', text, 'bound memory domain', static_key=key,
                              continuation_text=f'[{key} unchanged]',
                              static_version=sha256(text.encode()).hexdigest())

    def export_audit(self):
        """Rebuild local projections; the committed audit lives in each revision."""
        with config_lock(self.pointer):
            rows = [self._load(self._stage(i) / 'audit.json') for i in range(1, self._recover()+1)]
            atomic_write_text(self.root / 'preference-changelog.jsonl',
                              ''.join(json.dumps(row, ensure_ascii=False)+'\n' for row in rows), mode=0o600)
            lines = []
            for row in rows:
                changes = ', '.join(f"{a['scope']}/{a['key']}" for a in row.get('addresses', ()))
                actor = f" · actor: {row['actor']}" if row.get('actor') else ''
                reason = row.get('reason', '')
                if 'to_revision' in row:
                    reason += f" to r{row['to_revision']}"
                lines.append(f"- r{row['revision']}: {reason} · source: {read_source(row)}{actor}"
                             f" · {changes or '(no item edits)'}"
                             f" · held for review: {len(row.get('review', ())) }")
            atomic_write_text(self.root / 'preference-changelog.md', '\n'.join(lines)+'\n', mode=0o600)
