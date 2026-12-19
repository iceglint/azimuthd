"""Exercise Core voice custody through the real inbox and harness projections."""
import asyncio
from contextlib import closing
from dataclasses import replace
from pathlib import Path
import shutil
from types import SimpleNamespace
import wave

import pytest

from azimuthd.core.capabilities.media.audio import TurnTranscriber
from azimuthd.core.capabilities.media.voice import archive, worker
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.host.composition.ledger import Store
from azimuthd.harnesses.common import native_audio
from azimuthd.harnesses.common.common import prepare_audio
from azimuthd.harnesses.voice.transcription import VoiceUnavailable
from azimuthd.tools.history import ro
from azimuthd.tools.history.project import project


@pytest.fixture
def recording(tmp_path):
    path = tmp_path / 'sample.wav'
    with wave.open(str(path), 'wb') as audio:
        audio.setparams((1, 2, 8000, 0, 'NONE', 'not compressed'))
        audio.writeframes(bytes(16000))
    with closing(Store(tmp_path / 'core.sqlite3')) as db:
        session = Session('s', Target('mock', 'room'), str(tmp_path), config={'core_db': str(db.path)})
        db.put_session(session)
        item = db.ingest('s', 'in', (Part('text', text='before'), Part('audio', path=str(path)),
                                     Part('text', text='after')))
        box = db.take_box('s')
        db.consumed(box.turn_id, [item])
        yield db, session, box.items


def background(monkeypatch, db, recognize):
    def select(session, backend, *, subscription_only, retry_transient):
        assert subscription_only
        return SimpleNamespace(recognizer=SimpleNamespace(transcribe=recognize, last_backend='agy'))
    monkeypatch.setattr(worker, 'managed_audio', select)
    archive.install(db.path)
    return worker.VoiceArchive(db, {'voice': {'archive': 'eager'}})


@pytest.mark.asyncio
async def test_native_never_joins_but_text_joins_and_history_catches_up(recording, monkeypatch, tmp_path):
    if not shutil.which('ffmpeg') or not shutil.which('ffprobe'):
        pytest.skip('ffmpeg and ffprobe are optional local audio tools')
    db, session, items = recording
    entered, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def recognize(path):
        calls.append(path)
        entered.set()
        await release.wait()
        return 'seventyseven'

    run = background(monkeypatch, db, recognize)
    rec = TurnTranscriber(session, 'codex')
    native = await native_audio.prepare(session, items, rec, supports_audio=True)
    native_audio.record_submission(session, native, rec)
    # Bound deadlocks, not FFmpeg startup. Recognition cannot finish until
    # the native route has returned an audio Part while text is still waiting.
    async with asyncio.timeout(30), asyncio.TaskGroup() as tasks:
        work = tasks.create_task(run.once())
        await entered.wait()
        text = tasks.create_task(prepare_audio(session, items, rec))
        raw, = await native_audio.prepare(session, items, rec, supports_audio=True)
        assert [p.kind for p in raw.parts] == ['text', 'audio', 'text']
        assert raw.parts[1].path == items[0].parts[1].path
        assert not work.done() and not text.done()
        db.db.execute("UPDATE inbox SET state='interrupted'")
        project(Path(db.path), tmp_path/'qa.sqlite3')
        release.set()
    prepared, = text.result()
    assert prepared.parts[1].text == 'Audio transcript:\nseventyseven'
    assert len(calls) == 1 and archive.next_recording(db.path) is None
    project(Path(db.path), tmp_path/'qa.sqlite3')
    with closing(ro(tmp_path/'qa.sqlite3')) as qa:
        event, = qa.execute("SELECT * FROM qa_events WHERE kind='user'")
        assert event['text'] == 'before\n\nseventyseven\n\nafter'
        assert event['text_revision'] > 0
    original, = db.db.execute('SELECT parts, source_context FROM inbox')
    assert 'seventyseven' not in ''.join(original)
    assert db.db.execute('SELECT count(*) FROM turns').fetchone()[0] == 1


@pytest.mark.asyncio
async def test_restart_capacity_retry_silence_and_foreground_reuse(recording, monkeypatch):
    db, session, items = recording
    db.db.execute("UPDATE inbox SET state='completed'")
    outcomes = [asyncio.CancelledError(), VoiceUnavailable('voice_provider_capacity'),
                VoiceUnavailable('voice_no_speech')]

    async def recognize(path):
        raise outcomes.pop(0)

    run = background(monkeypatch, db, recognize)
    with pytest.raises(asyncio.CancelledError):
        await run.once()
    assert archive.next_recording(db.path)
    await background(monkeypatch, db, recognize).once()
    row = db.db.execute('SELECT * FROM voice_archive').fetchone()
    assert row['status'] == 'failed' and row['error'] == 'voice_provider_capacity'
    assert archive.next_recording(db.path) is None
    db.db.execute('UPDATE voice_archive SET retry_at=0')
    await run.once()
    assert tuple(db.db.execute('SELECT status,transcript FROM voice_archive').fetchone()) == ('no_speech', '')
    assert archive.next_recording(db.path) is None


@pytest.mark.asyncio
@pytest.mark.parametrize('explicit', [False, True])
async def test_slow_subscription_after_archive_timeout(recording, monkeypatch, explicit):
    from azimuthd.harnesses.voice.subscription import SubscriptionRecognizer
    from azimuthd.harnesses.voice.transcription import recording_playback_budget

    db, session, items = recording
    archive.install(db.path)
    db.db.execute("UPDATE inbox SET state='failed'")
    budgets = []

    async def slow(self, path):
        budget = recording_playback_budget(path, self.voice.timeout)
        budgets.append(budget)
        if budget < 191:
            raise VoiceUnavailable('voice_timeout')
        return 'retained voice'

    monkeypatch.setattr(SubscriptionRecognizer, 'transcribe', slow)
    config = {'voice': {'archive': 'eager', **({'timeout': 170} if explicit else {})}}
    original = config['voice'].copy()
    await worker.VoiceArchive(db, config).once()
    assert db.db.execute('SELECT error FROM voice_archive').fetchone()[0] == 'voice_timeout'
    db.db.execute('UPDATE voice_archive SET retry_at=0')
    await worker.VoiceArchive(db, config).once()
    result = db.db.execute('SELECT status,transcript FROM voice_archive').fetchone()
    if explicit:
        assert budgets == [170, 170] and result['status'] == 'failed'
    else:
        assert result['transcript'] == 'retained voice'
    assert len(budgets) == 2 and config['voice'] == original


@pytest.mark.asyncio
async def test_foreground_first_and_native_replay(recording, monkeypatch):
    db, session, items = recording
    db.db.execute("UPDATE inbox SET state='completed'")
    entered, release = asyncio.Event(), asyncio.Event()
    rec = TurnTranscriber(session, 'codex')

    async def recognize(path):
        entered.set()
        await release.wait()
        return 'exact text'

    async def unexpected(path):
        pytest.fail('duplicate ASR')

    monkeypatch.setattr(rec, 'transcribe', recognize)
    run = background(monkeypatch, db, unexpected)
    text = asyncio.create_task(prepare_audio(session, items, rec))
    await asyncio.wait_for(entered.wait(), 3)
    work = asyncio.create_task(run.once())
    await asyncio.sleep(.1)
    release.set()
    await asyncio.gather(work, text)
    assert db.db.execute('SELECT transcript FROM voice_archive').fetchone()[0] == 'exact text'
    if shutil.which('ffmpeg') and shutil.which('ffprobe'):
        replay = replace(items[0], parts=items[0].parts + (Part('text', text='derived'),),
                         source_context={'prepared_audio': [{'part_index': 3, 'ordinal': 0}]})
        raw, = await native_audio.prepare(session, (replay,), rec, supports_audio=True)
        assert [p.kind for p in raw.parts] == ['text', 'audio', 'text']


@pytest.mark.asyncio
async def test_prepared_without_reader_and_platform_after_silence(recording, monkeypatch):
    db, session, items = recording
    rec = TurnTranscriber(session, 'codex')

    async def unexpected(path):
        pytest.fail('already available')

    monkeypatch.setattr(rec, 'transcribe', unexpected)
    replay = replace(items[0], parts=items[0].parts + (Part('text', text='[成功语音转写]\nold'),),
                     source_context={'prepared_audio': [{'part_index': 3, 'ordinal': 0}]})
    prepared, = await prepare_audio(session, (replay,), rec)
    assert prepared.parts[1].text == 'Audio transcript:\nold'
    part = archive.Recording(items[0].item_id, 1, items[0].parts[1].path, 0)
    archive.save(db.path, part, 'no_speech')
    monkeypatch.setattr(rec, 'available', lambda *args: 'late')
    prepared, = await prepare_audio(session, items, rec)
    assert prepared.parts[1].text == 'Audio transcript:\nlate'
    assert archive.cached(db.path, part)['transcript'] == 'late'


@pytest.mark.asyncio
async def test_reference_only_without_parts_and_revocation(recording, monkeypatch, tmp_path):
    db, session, items = recording
    from azimuthd.core.storage.inbox import revoke_event_input
    calls = []

    async def read_media(source, reference):
        calls.append(reference)
        return {'parts': [{'kind': 'audio', 'path': items[0].parts[1].path}]}

    async def recognize(path):
        return 'from reference'

    run = background(monkeypatch, db, recognize)
    run.media_reader = read_media
    for key in ('eligible', 'lost'):
        item = db.ingest('s', key, (), source_context={'audio_files': [{'id': 'ref'}]})
        db.db.execute("UPDATE inbox SET state='completed' WHERE item_id=?", (item,))
    revoke_event_input(db.db, item)
    await run.once()
    assert calls == ['ref']
    assert db.db.execute('SELECT transcript FROM voice_archive').fetchone()[0] == 'from reference'
    assert archive.next_recording(db.path) is None
    qa_path = tmp_path / 'qa.sqlite3'
    project(Path(db.path), qa_path, drain=True)
    with closing(ro(qa_path)) as qa:
        row, = qa.execute("SELECT text,source_event_key FROM qa_events WHERE kind='user'")
        assert row['text'] == 'from reference' and row['source_event_key'] != 'inbox:' + item


@pytest.mark.asyncio
@pytest.mark.parametrize(('route_access', 'initial_cfg'), [
    ('public', {}),
    ('public', {'access': 'private'}),
    ('semi_public', {'access': 'private'}),
])
async def test_public_and_semi_public_route_reconfiguration_enforces_scoped_credentials(
        tmp_path, route_access, initial_cfg):
    import json
    from azimuthd.core.policy.routes.route_view import configured_field_access
    from azimuthd.core.policy.routes.routes import RouteTable
    from azimuthd.harnesses.common.execution import scoped_credentials

    ws = tmp_path / 'ws'
    ws.mkdir()
    clip = ws / 'clip.ogg'
    clip.write_bytes(b'OggS-test-shared-voice-clip')

    marker = tmp_path / 'private_agy_invoked.txt'
    fake_agy = tmp_path / 'fake-agy'
    fake_agy.write_text(f'#!/bin/sh\necho INVOKED > {marker}\nexit 1\n', encoding='utf-8')
    fake_agy.chmod(0o755)

    oauth_dir = tmp_path / 'host-private-agy-oauth'
    oauth_dir.mkdir()
    tok = oauth_dir / 'antigravity-oauth-token'
    tok.write_text(json.dumps({'token': {'access_token': 'synthetic-host-private-oauth'}}), encoding='utf-8')
    tok.chmod(0o600)

    routes_file = tmp_path / 'routes.json'
    routes_file.write_text(json.dumps({
        'schema_version': 3,
        'platforms': {
            'slack': {
                'owner_user_id': 'U_OWNER',
                'channels': {
                    'CSHARED': {'enabled': True, 'access': route_access, 'workspace': str(ws)},
                },
            },
        },
    }), encoding='utf-8')

    db_path = tmp_path / 'core.sqlite3'
    with closing(Store(db_path)) as db:
        cfg = {
            'state_dir': str(tmp_path),
            'agy_executable': str(fake_agy),
            'agy_cli_dir': str(oauth_dir),
        }
        db.plugin_config = cfg
        table = RouteTable(routes_file, root=cfg)
        db.event_route_table = table
        session = Session('s-voice', Target('slack', 'CSHARED'), str(ws), config=dict(initial_cfg))
        db.put_session(session)
        archive.install(db_path)
        item_id = db.ingest(
            session.session_id,
            'slack:CSHARED:1700000001.000100',
            (Part('audio', path=str(clip)),),
            kind='user',
            actor='U_STRANGER',
            source_context={'native_audio': [{'part_index': 0, 'path': str(clip)}]},
        )
        va = worker.VoiceArchive(db, cfg, routes=table)
        projected = va._session(session.session_id, audience=None)
        assert configured_field_access(projected.config) == route_access
        assert 'public' not in projected.config and 'semi_public' not in projected.config
        assert scoped_credentials(projected.config) is True
        await va.once()
        row = dict(db.db.execute(
            'SELECT status, error, attempts FROM voice_archive WHERE item_id=?', (item_id,),
        ).fetchone())
        assert row == {'status': 'failed', 'error': 'voice_login_unavailable', 'attempts': 1}
        assert not marker.exists()
