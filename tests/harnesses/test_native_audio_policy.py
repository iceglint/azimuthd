import asyncio
import base64
from contextlib import closing
from dataclasses import replace
from pathlib import Path
import shutil
import subprocess
from types import SimpleNamespace
import wave

import pytest

from azimuthd.core.edge.ports.contracts import CortexError, Part, Session, Target
from azimuthd.core.host.composition.ledger import Store
from azimuthd.harnesses.common import native_audio
from azimuthd.harnesses.agy.agy import AgyHarness
from azimuthd.harnesses.agy.agy_acp import AgyAcpSession
from azimuthd.harnesses.codex.codex import CodexHarness


@pytest.fixture
def wav_path(tmp_path):
    path = tmp_path / 'sample.wav'
    with wave.open(str(path), 'wb') as wav:
        wav.setparams((1, 2, 8000, 0, 'NONE', 'not compressed'))
        wav.writeframes(b'\x00\x20\x00\xe0' * 4000)
    return path


def audio_box(tmp_path, path, model):
    db = Store(tmp_path / 'inbox.sqlite3')
    db.plugin_config = {'mock_owner_user_id': 'owner'}
    session = Session('sid', Target('mock', 'test'), str(tmp_path), 'codex',
                      config={'model': model, 'core_db': str(tmp_path / 'inbox.sqlite3'), 'owner_user_id': 'owner'})
    db.put_session(session)
    db.ingest('sid', 'audio', (Part('text', text='Describe the recording.'),
                               Part('audio', path=str(path), source='test:audio')),
              actor='owner')
    box = db.take_box('sid')
    db.close()
    return session, box


@pytest.mark.asyncio
@pytest.mark.parametrize('suffix,codec,mime', [
    ('wav', None, 'audio/wav'), ('m4a', 'aac', 'audio/mp4'), ('mp3', 'libmp3lame', 'audio/mpeg'),
    ('ogg', 'libopus', 'audio/ogg'), ('webm', 'libopus', 'audio/webm'),
])
async def test_audio_format_bytes_are_unchanged(tmp_path, wav_path, suffix, codec, mime):
    if not shutil.which('ffmpeg') or not shutil.which('ffprobe'):
        pytest.skip('ffmpeg and ffprobe are optional local audio tools')
    path = wav_path
    if codec:
        path = wav_path.with_suffix('.' + suffix)
        subprocess.run(['ffmpeg', '-v', 'error', '-i', str(wav_path), '-c:a', codec, str(path)], check=True)
    session, box = audio_box(tmp_path, path, 'gemini-4-neon-high')
    prepared = await native_audio.prepare(session, box.items, None, supports_audio=True)
    from azimuthd.core.authority.task_authority import grant_for
    with closing(Store(tmp_path / 'inbox.sqlite3')) as store:
        grant = grant_for(store, session, turn_id=box.turn_id)
        assert grant.prompt_profile.actor == 'mock:owner'
        assert grant.allows('host_ops')
    assert prepared[0].actor == 'owner'
    part = prepared[0].parts[1]
    assert part.path == str(path) and part.media_type == mime and part.source == 'test:audio'
    text, block = AgyHarness._audio_prompt(prepared, 'prompt')
    assert text == {'type': 'text', 'text': 'prompt'}
    assert block['mimeType'] == mime and base64.b64decode(block['data']) == path.read_bytes()
    assert CodexHarness().native_input(prepared)[1] == {'type': 'localAudio', 'path': str(path)}
    assert box.items[0].parts[1].media_type == ''


@pytest.mark.asyncio
@pytest.mark.parametrize('codec', ['amrnb', 'silk'])
async def test_audio_conversion_preserves_original_identity(tmp_path, wav_path, codec):
    if not shutil.which('ffmpeg') or not shutil.which('ffprobe'):
        pytest.skip('optional local audio tools')
    path = wav_path.with_suffix('.' + codec)
    if codec == 'silk':
        pilk = pytest.importorskip('pilk')
        raw = wav_path.with_suffix('.pcm')
        with wave.open(str(wav_path), 'rb') as wav:
            raw.write_bytes(wav.readframes(wav.getnframes()))
        pilk.encode(str(raw), str(path), pcm_rate=8000, silk_rate=8000, tencent=True)
    else:
        # AMR magic + 25 narrowband 4.75 kbps frames.
        path.write_bytes(b'#!AMR\n' + bytes([0x04] + [0] * 12) * 25)
    session, box = audio_box(tmp_path, path, 'native')
    out, = await native_audio.prepare(session, box.items, None, supports_audio=True)
    assert out.parts[1].path != str(path) and out.parts[1].media_type == 'audio/wav'
    assert out.source_context['native_audio'][0]['path'] == str(path)
    with wave.open(out.parts[1].path, 'rb') as result:
        assert result.getnframes() > 0


class Server:
    def __init__(self, supports):
        self.supports = supports
        self.calls = []
        self.calls_by_method = {}
        self.queue = asyncio.Queue()
        self.started = asyncio.Event()

    async def request(self, method, params, **kwargs):
        self.calls.append(method)
        self.calls_by_method[method] = params
        if method == 'model/list':
            assert params['modelProvider'] == 'configured'
            return {'data': [{'id': 'selected', 'inputModalities': ['text', 'audio'] if self.supports else ['text']}]}
        if method == 'turn/start':
            self.started.set()
            return {'turn': {'id': 'turn'}}
        if method == 'turn/steer':
            return {'turnId': 'turn'}
        return {}

    async def next_notification(self):
        return await self.queue.get()

    async def close(self):
        pass


class Transcriber:
    def __init__(self):
        self.calls = []
        self.retained = []

    async def transcribe(self, path):
        self.calls.append(path)
        return 'transcribed'

    def record_native(self, session, item_id, entries):
        self.retained.extend(entries)


@pytest.mark.asyncio
@pytest.mark.parametrize('supported', [True, False])
async def test_codex_real_start_and_steer_typed_rpc(tmp_path, wav_path, supported):
    if supported and not shutil.which('ffprobe'):
        pytest.skip('optional ffprobe tool')
    session, box = audio_box(tmp_path, wav_path, 'selected')
    server, transcriber = Server(supported), Transcriber()
    async def emit(event):
        pass

    class Driver(CodexHarness):
        async def start(self, session):
            self.bound_session = session
            self.server, self.thread_id = server, 'thread'
            self.runtime_provider, self.runtime_model = 'configured', 'selected'
            self.runtime_effort = None

    driver = Driver(transcriber=transcriber)
    async def turn():
        return await driver.run(session, box, emit)
    task = asyncio.create_task(turn())
    started = asyncio.create_task(server.started.wait())
    try:
        # Probe/codec startup is not a latency assertion. Race the actual
        # RPC against driver termination; only bound a deadlock.
        async with asyncio.timeout(30):
            await asyncio.wait((started, task), return_when=asyncio.FIRST_COMPLETED)
        if task.done():
            task.result()
            pytest.fail('driver exited before the test completed the turn')
        await driver.steer(box.turn_id, (replace(box.items[0], item_id='steer'),))
        for method in ['turn/start', 'turn/steer']:
            blocks = server.calls_by_method[method]['input']
            assert any(block['type'] == 'localAudio' for block in blocks) == supported
            assert any('transcribed' in block.get('text', '') for block in blocks) != supported
        assert server.calls_by_method['turn/steer']['expectedTurnId'] == 'turn'
        await server.queue.put({'method': 'turn/completed', 'params': {
            'threadId': 'thread', 'turn': {'id': 'turn', 'status': 'completed',
                                           'items': [{'type': 'agentMessage', 'id': 'answer', 'text': 'ok'}]}}})
        assert (await task).parts[0].text == 'ok'
        assert server.calls.count('model/list') == 1
        assert server.calls.count('turn/start') == 1
        assert len(transcriber.calls) == (0 if supported else 2)
        assert len(transcriber.retained) == (2 if supported else 0)
        assert all(entry['transcription_status'] == 'pending' for entry in transcriber.retained)
    finally:
        if not task.done():
            task.cancel()
        started.cancel()
        await asyncio.gather(started, task, return_exceptions=True)
        await driver.close()


@pytest.mark.asyncio
async def test_no_asr_or_missing_track_never_submits(tmp_path, wav_path):
    session, box = audio_box(tmp_path, wav_path, 'text')
    with pytest.raises(CortexError, match='配置语音转写'):
        await native_audio.prepare(session, box.items, None, supports_audio=False)
    wav_path.unlink()
    with pytest.raises(CortexError, match='缺失'):
        await native_audio.prepare(session, box.items, None, supports_audio=True)
    if shutil.which('ffprobe'):
        wav_path.write_bytes(b'this is not an audio file')
        with pytest.raises(CortexError, match='有效音轨'):
            await native_audio.prepare(session, box.items, None, supports_audio=True)


@pytest.mark.asyncio
async def test_acp_uses_typed_blocks_and_keeps_steer_gate_after_root_end(tmp_path):
    session = AgyAcpSession(['unused'], cwd=tmp_path)
    session.process = SimpleNamespace(stdin=object(), returncode=None)
    session.conversation_id = 'session'
    session._transport = 'acp'
    writes = []
    async def write(payload, **_):
        writes.append(payload)
    session._write_json = write
    driver = AgyHarness()
    driver.core = session
    choice = SimpleNamespace(config={'model': 'gemini-4-neon-high'})
    session.init_payload = {'model': 'gemini-4-neon-high', 'prompt_audio': True}
    assert driver._supports_audio(choice)
    session.init_payload['model'] = 'gemini-4-hydrogen-high'
    assert not driver._supports_audio(choice)
    session._transport = 'stream-json'
    assert not driver._supports_audio(choice)
    session._transport = 'acp'
    prompt = [{'type': 'text', 'text': 'input'}, {'type': 'audio', 'mimeType': 'audio/wav', 'data': 'YQ=='}]
    await session.start_turn('turn', prompt)
    await session.steer_turn('turn', prompt)
    first, second = session.turn_futures
    first.set_result({'stopReason': 'end_turn'})
    session._turn_closing = True
    assert not session.all_turn_futures_done()
    await session.steer_turn('turn', prompt)
    assert [write['params']['prompt'] for write in writes] == [prompt] * 3
    assert writes[0]['id'] != writes[1]['id'] != writes[2]['id']
    second.set_result({'stopReason': 'end_turn'})
    session.turn_futures[-1].set_result({'stopReason': 'end_turn'})
    assert session.all_turn_futures_done() and not session.is_turn_active
    session.clear_turn()
