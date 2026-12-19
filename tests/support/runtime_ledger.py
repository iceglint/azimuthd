"""Isolated real SQLite ledger and native ingress for test scenarios."""
from contextlib import ExitStack

import pytest

from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.host.composition.ledger import Store


class RuntimeLedgerHarness:
    def __init__(self, root, resources):
        self.root = root
        self.resources = resources

    def open(self, name='core.db'):
        store = Store(self.root / name)
        self.resources.callback(store.close)
        return store

    def session(self, store, sid, platform, channel, thread=None, **kwargs):
        session = Session(sid, Target(platform, channel, thread), str(self.root), **kwargs)
        store.put_session(session)
        return session

    @staticmethod
    def owner_input(store, sid, key, actor="U1"):
        return store.ingest(sid, key, (Part('text', text=key),), actor=actor,
                            source_context={'actor_role': 'owner', 'owner_user_id': actor})

    @staticmethod
    async def owner_c2c(store, session, delivery, text, *, actor='U1'):
        """Deliver background input carrying a real owner's signed task lineage."""
        from azimuthd.core.custody.outbox import Egress
        from azimuthd.core.edge.ports.contracts import TurnResult

        seed = store.ingest(session.session_id, 'background-origin',
                            (Part('text', text='Run the delegated background check.'),), actor=actor)
        original = store.take_box(session.session_id)
        store.consumed(original.turn_id, [seed])
        egress = Egress(store)
        ident = egress.send(session.session_id, 'background-receipt', session.target,
                            (Part('text', text=text),), mode='c2c',
                            request={'source_turn_id': original.turn_id})
        egress.finish(original.turn_id, TurnResult(disposition='no_reply'))
        while await delivery.once():
            pass
        receipt = store.delivery(ident)
        assert receipt['state'] == 'delivered', receipt
        return receipt['target_item']


@pytest.fixture
def runtime_ledger(tmp_path):
    with ExitStack() as resources:
        yield RuntimeLedgerHarness(tmp_path, resources)


def record_qq_receipt(store, delivery_id, message_id):
    """Seed the normalized receipt read by routing; don't mark the delivery itself complete."""
    import json

    store.db.execute("UPDATE delivery_parts SET state='sent', receipt=? WHERE delivery_id=?",
                     (json.dumps({'message_id': message_id, 'confirmed': True}), delivery_id))


def inbox_session(store, item_id):
    return store.db.execute('SELECT session_id FROM inbox WHERE item_id=?', (item_id,)).fetchone()[0]


def memory_sandbox(root, unit_name, *, tools_populated=False, **overrides):
    """Synthetic cgroup files for resource-control cases; never uses /sys/fs/cgroup."""
    import json
    from azimuthd.core.runtime.sessions import budget_domain as bd

    unit = root / 'cgroup' / unit_name
    events = 'populated 1\nfrozen 0\n'
    for child in ('host', 'tools'):
        subgroup = unit / child
        subgroup.mkdir(parents=True)
        for name, value in (('memory.low', '0'), ('memory.high', 'max'),
                            ('memory.max', 'max'), ('memory.oom.group', '0')):
            (subgroup / name).write_text(value + '\n')
    (unit / 'cgroup.events').write_text(events)
    if tools_populated:
        (unit / 'tools' / 'cgroup.events').write_text(events)
    state = root / 'state'
    state.mkdir()
    (state / 'memory-requests.json').write_text(json.dumps({'schema': 1, 'enabled': True}))
    return unit, state, {**bd.DEFAULTS, 'enabled': True, 'cgroup_path': str(unit.parent),
                         'state_dir': str(state), **overrides}


def quiet_memory_pool(monkeypatch, used_bytes, *, host_available=9 * 1024 ** 3):
    """Default idle memory telemetry; the case controls pool usage and unit telemetry."""
    from azimuthd.core.runtime.sessions import budget_domain as bd

    gib = 1024 ** 3

    def pressure():
        return {'some': {'avg10': 0.0}, 'full': {'avg10': 0.0}}

    monkeypatch.setattr(bd, 'pool_state', lambda cfg: {
        'memory.current': used_bytes(), 'memory.high': 8 * gib, 'memory.max': 10 * gib,
        'memory.stat.inactive_file': 0, 'memory.stat.slab_reclaimable': 0, 'pressure': pressure(),
    })
    monkeypatch.setattr(bd, 'host_state', lambda: {
        'available_bytes': host_available, 'total_bytes': 14 * gib, 'pressure': pressure(),
    })
    monkeypatch.setattr(bd, 'legacy_state', lambda cfg: {'bytes': 0, 'unknown': 0, 'age_seconds': 1})
