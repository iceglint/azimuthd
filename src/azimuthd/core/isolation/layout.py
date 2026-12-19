"""Versioned, positive filesystem projection shared by native execution domains.

The real host root is never a layer. Deny nodes are namespaces, not masks:
their backing entries are never mounted. An allow branch below a deny node
creates synthetic traversal directories in the executor, not host parents.
"""
from dataclasses import asdict, dataclass
from hashlib import sha256
import json
from pathlib import Path
from typing import ContextManager, Protocol


class ActionAuthorizer(Protocol):
    def hold(self, *, lease: dict, group: str, actor: str, capability: str) -> ContextManager[None]:
        """Hold current committed authorization through the effect, or raise PermissionError.

        The lease is host supplied; its group, actor and capability ceiling
        must intersect the current committed policy. Missing authority denies.
        """


@dataclass(frozen=True)
class Rule:
    path: str
    mode: str


@dataclass(frozen=True)
class Layout:
    rules: tuple[Rule, ...]

    @classmethod
    def compile(cls, *, allow_rw=(), allow_ro=(), ro_overlays=(), deny=()):
        indexed = {}
        for mode, values in (('rw', allow_rw), ('ro', allow_ro), ('overlay', ro_overlays), ('deny', deny)):
            for raw in values:
                path = Path(raw)
                if not path.is_absolute() or path.anchor != '/' or path == Path('/') or '..' in path.parts:
                    raise ValueError('layout requires a named absolute path')
                if path.resolve() != path or '\0' in str(path):
                    raise ValueError('layout roots cannot traverse symlinks')
                if path in indexed and indexed[path] != mode:
                    raise ValueError('conflicting modes at the same layout path')
                indexed[path] = mode

        nodes = sorted(indexed, key=lambda p: (len(p.parts), p))
        for path in nodes:
            mode = indexed[path]
            ancestor = next((item for item in path.parents if item in indexed), None)
            outer = indexed.get(ancestor, 'deny')
            if mode == 'overlay':
                # The immediate mount point must be anchored in the writable
                # bind. A writable intermediate directory could be renamed.
                if outer != 'rw' or path.parent != ancestor:
                    raise ValueError('read-only overlay must be a direct child of its writable bind')
            elif outer != 'deny':
                if mode == outer:
                    continue
                raise ValueError('conflicting nested bind; place denied data outside the projected source')
        return cls(tuple(Rule(str(p), indexed[p]) for p in nodes))

    @property
    def version(self):
        raw = json.dumps([asdict(r) for r in self.rules], separators=(',', ':'))
        return '1:' + sha256(raw.encode()).hexdigest()

    def wire(self):
        return {'version': self.version, 'rules': [asdict(r) for r in self.rules]}

    @classmethod
    def from_wire(cls, value):
        modes = {'rw': 'allow_rw', 'ro': 'allow_ro', 'overlay': 'ro_overlays', 'deny': 'deny'}
        buckets = {name: [] for name in modes.values()}
        try:
            for entry in value['rules']:
                buckets[modes[entry['mode']]].append(entry['path'])
        except (KeyError, TypeError) as exc:
            raise ValueError('invalid compiled layout rules') from exc
        layout = cls.compile(**buckets)
        if layout.wire() != value:
            raise ValueError('invalid compiled layout or version')
        return layout

    def bwrap_mounts(self):
        args = []
        for rule in self.rules:
            if rule.mode == 'deny':
                continue
            if not Path(rule.path).exists():
                raise ValueError('projected layout source does not exist')
            args.extend(('--bind' if rule.mode == 'rw' else '--ro-bind', rule.path, rule.path))
        return args
