"""Small trace shared by the independent semantic oracle and layered implementation."""
import asyncio
import sqlite3

import pytest

from azimuthd.im.interaction.archive import Archive, ArchiveEvent
from azimuthd.core.edge.ports.contracts import Target
from azimuthd.plugins.dreaming.local_runner import LocalDreamingRunner
from azimuthd.core.policy.routes.live_policy import LivePolicy, OriginLease, PolicyWriter
from azimuthd.core.cognition.state.memory_domain import Address, Edit, Plan, PreferenceTransaction
from azimuthd.core.runtime.turns.observer import Observer


def test_layered_probe(tmp_path, monkeypatch):
    # Bracket successful replay with deliberate commit failures; oracle values
    # are frozen from the existing compression/retirement and archive semantics.
    expected = {'hot': {'summary': '结论'}, 'retired': '旧项', '公共': '不可改',
                'changes': (1, 2, 3, 4, 5), 'reports': 1, 'denied_writes': 0}
    domain = PreferenceTransaction(tmp_path/'memory', scopes=('private', 'shared'))
    p = lambda k: Address('private', k)
    s = lambda k: Address('shared', k)
    domain.commit([Plan((Edit(p('old'), '旧项'), Edit(s('public'), '不可改')))],
                  expected_revision=0, reason='seed')
    run = LocalDreamingRunner(domain, writable=('private',))
    plans = [Plan((Edit(p('summary'), '结论'), Edit(p('old'), remove=True))),
             Plan((Edit(p('draft'), '不得半应用'), Edit(s('public'), remove=True)))]
    original = domain._write

    def stop_at_cold(path, value):
        if path.name == 'cold.json':
            raise InterruptedError('synthetic interruption')
        original(path, value)

    with monkeypatch.context() as patch:
        patch.setattr(domain, '_write', stop_at_cold)
        with pytest.raises(InterruptedError):
            run.apply(plans, event_key='compress', expected_revision=1)
    domain = PreferenceTransaction(tmp_path/'memory', scopes=('private', 'shared'))
    assert domain._revision() == 1  # The interrupted prepared image was not visible.
    assert domain.snapshot('private')[:2] == (2, expected['hot'])  # restart finishes once
    run = LocalDreamingRunner(domain, writable=('private',))
    assert run.apply(plans, event_key='compress', expected_revision=1) == 2
    assert run.apply(plans, event_key='compress', expected_revision=1) == 2
    rev, hot, cold = domain.snapshot('private')
    assert (rev, hot, cold['old'][0]['value'], domain.snapshot('shared')[1]['public']) == (
        2, expected['hot'], expected['retired'], expected['公共'])
    assert len((domain.root/'preference-changelog.jsonl').read_text().splitlines()) == 2

    archive, other = (Archive(tmp_path/name) for name in ('a.db', 'b.db'))
    other.append(ArchiveEvent('b', 'not-visible', 'message_new', '山水'))
    seq = [archive.append(ArchiveEvent('n', 'one', 'message_new', '青山水色', aliases=('简称',)))]
    assert archive.append(ArchiveEvent('n', 'one', 'message_new', '青山水色', aliases=('简称',))) == 1
    reader = archive.reader()
    assert reader.search('山水') == reader.search('山') == reader.search('青山水') == reader.search('简称')
    assert reader.search('山') == [{'id': 'one', 'body': '青山水色'}]
    assert reader.read('not-visible') is None
    seq.append(archive.append(ArchiveEvent('e', 'one', 'message_edit', '山水新色')))
    with archive._write() as db:
        db.execute("""CREATE TRIGGER break_changes BEFORE INSERT ON archive_changes
                   BEGIN SELECT RAISE(ABORT,'interrupted append'); END""")
    asset = ArchiveEvent('a', 'one', 'asset_ready', 'already-downloaded.bin', 'asset')
    with pytest.raises(sqlite3.IntegrityError):
        archive.append(asset)
    assert reader.read('one')['assets'] == []
    with archive._write() as db:
        db.execute('DROP TRIGGER break_changes')
    seq.append(archive.append(asset))
    seq.append(archive.append(ArchiveEvent('c', 'one', 'caption_ready', '花草', 'asset')))
    assert reader.search('花草')[0]['id'] == 'one'
    seq.append(archive.append(ArchiveEvent('w', 'one', 'message_withdrawn')))
    assert not reader.search('花草') and reader.read('one') is None
    assert tuple(seq) == expected['changes']
    assert other.append(ArchiveEvent('b2', 'only-b', 'message_new', '青山')) == 2

    target = Target('synthetic', 'backend')
    observer = Observer(archive, domain='a', consumer='preset', report_target=target)
    batch = observer.pending(limit=2)
    assert batch.sandbox == 'read-only'
    observer.record(batch, '[[cortex:no-reply]]')
    output = {}

    async def admit(target, text, key):
        output.setdefault(key, (target, text))

    asyncio.run(observer.flush(admit))
    assert output == {}
    batch = observer.pending()
    key = observer.record(batch, '已归档')
    assert observer.record(batch, 'duplicate') == key
    asyncio.run(observer.flush(admit))
    asyncio.run(observer.flush(admit))
    assert observer.pending() is None and output == {key: (target, '已归档')}

    policy = LivePolicy(tmp_path/'policy.json')
    with sqlite3.connect(tmp_path/'core.db', isolation_level=None) as db:
        writer = PolicyWriter(policy, db)
        writer.publish({'synthetic:backend': {'capabilities': {'owner': {'person': ['write']}}}}, expected_version=0)
        signed = OriginLease('owner', 'synthetic', 'backend', 'person', ('write',))
        policy.require(signed, 'write')
        writer.publish({}, expected_version=1)
        effects = []
        with pytest.raises(PermissionError):
            with policy.commit(signed, 'write'):
                effects.append('unreachable')
        assert len(effects) == expected['denied_writes']
