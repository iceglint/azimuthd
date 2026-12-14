"""Provider-independent, task-bound voice delivery. Never generates speech."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import io
import json
import os
from pathlib import Path
import secrets
import stat
import subprocess
import tempfile
import wave


SOURCE_LIMIT = 20 * 1024 * 1024


def snapshot(workspace: Path, audio_path: str):
    root = workspace.resolve()
    path = Path(audio_path)
    if path.is_absolute():
        path = path.relative_to(root)
    if not path.parts or any(p in ('..', '.') for p in path.parts):
        raise ValueError('audio path must stay in task workspace')
    descriptor = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        for name in path.parts[:-1]:
            next_fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=descriptor)
            os.close(descriptor)
            descriptor = next_fd
        fd = os.open(path.parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=descriptor)
        with os.fdopen(fd, 'rb') as source:
            info = os.fstat(source.fileno())
            if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= SOURCE_LIMIT:
                raise ValueError('audio must be a regular file of at most 20 MiB')
            data = source.read(SOURCE_LIMIT + 1)
            after = os.fstat(source.fileno())
            if (len(data) != info.st_size or len(data) > SOURCE_LIMIT
                    or (after.st_size, after.st_mtime_ns) != (info.st_size, info.st_mtime_ns)):
                raise ValueError('audio changed while reading')
    finally:
        os.close(descriptor)
    return data, path.as_posix()


def normalize(data, workspace):
    if data[:4] == b'RIFF' and data[8:12] == b'WAVE':
        fmt = 'wav'
    elif data[:3] == b'ID3' or (len(data) > 2 and data[0] == 255 and data[1] & 224 == 224):
        fmt = 'mp3'
    else:
        raise ValueError('only WAV and MP3 audio are supported')
    with tempfile.TemporaryDirectory(prefix='.qq-voice-', dir=workspace) as temp:
        source = Path(temp) / 'source'
        output = Path(temp) / 'voice.wav'
        source.write_bytes(data)
        subprocess.run(['/usr/bin/ffmpeg', '-nostdin', '-v', 'error', '-threads', '1',
            '-protocol_whitelist', 'file,pipe', '-f', fmt, '-i', str(source),
            '-map', '0:a:0', '-vn', '-t', '301', '-ac', '1', '-ar', '24000',
            '-c:a', 'pcm_s16le', '-threads', '1', '-fs', str(15 * 1024 * 1024), str(output)],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            check=True, timeout=45)
        result = output.read_bytes()
    with wave.open(io.BytesIO(result)) as wav:
        if not 0 < wav.getnframes() <= 300 * 24000:
            raise ValueError('voice duration must be between zero and 300 seconds')
        duration = wav.getnframes() / wav.getframerate()
    return result, duration


class VoiceService:
    def __init__(self, qq, store):
        self.qq, self.store = qq, store
        self._lock = asyncio.Lock()

    async def _post(self, action, body):
        if len(json.dumps(body).encode()) > 10240:
            raise ValueError('voice request exceeds gateway body limit')
        response = await self.qq.client.post(
            self.qq.base_url + '/api/controller-bridge/voice/' + action,
            json=body, headers=self.qq._headers or None, timeout=30)
        payload = response.json()
        if not isinstance(payload, dict):
            raise ValueError('invalid voice response')
        return response.is_success, payload

    async def send(self, task, workspace, audio_path, operation_id, is_current, transfer_limit=None):
        async with self._lock:
            return await self._send(task, workspace, audio_path, operation_id, is_current, transfer_limit)

    async def _send(self, task, workspace, audio_path, operation_id, is_current, transfer_limit):
        try:
            def original_identity(value):
                if isinstance(value, bool) or not isinstance(value, (str, int)):
                    raise ValueError('invalid task identity')
                if not 0 < len(str(value)) <= 200:
                    raise ValueError('invalid task identity')
                if str(value).isascii() and str(value).isdecimal():
                    if int(value) <= 0:
                        raise ValueError('invalid task identity')
                    return int(value)
                return str(value)
            identity = {'task_id': task['task_id'],
                        'source_message_id': original_identity(task['source_message_id']),
                        'upload_id': secrets.token_hex(16)}
            target = {'group_id': int(task['group_id']),
                      'sender_id': original_identity(task['sender_id'])}
            if target['group_id'] <= 0:
                raise ValueError('invalid destination')
        except (KeyError, TypeError, ValueError):
            return {'status': 'rejected', 'reason': 'invalid_task_identity'}
        try:
            data, relative = await asyncio.to_thread(snapshot, workspace, audio_path)
            audio, duration = await asyncio.to_thread(normalize, data, workspace)
        except (OSError, ValueError, subprocess.SubprocessError, wave.Error, EOFError):
            return {'status': 'rejected', 'reason': 'invalid_audio_path_or_file'}
        key = f"voice:{task['task_id']}:{operation_id}"
        request = {'audio_path': relative, 'content_digest': hashlib.sha256(data).hexdigest(),
                   'group_id': str(task['group_id']), 'bytes': max(len(data), len(audio))}
        claim = self.store.claim_delivery(delivery_key=key, task_id=task['task_id'],
            kind='voice', request=request, immutable_request=True)
        if claim.action != 'send':
            return {'status': {'delivered': 'confirmed', 'ambiguous': 'unknown',
                    'sending': 'unknown'}.get(claim.action, claim.action),
                    'receipt': claim.response, 'idempotent': True}
        if transfer_limit is not None and self.store.task_transfer_usage(task['task_id'])['total_bytes'] > transfer_limit:
            result = {'status': 'rejected', 'reason': 'task_transfer_limit'}
            self.store.finish_delivery(key, 'failed', result)
            return result
        sending = False
        try:
            async with asyncio.timeout(180):
                ok, result = await self._post('init', {**identity, **target,
                    'file_size': len(audio), 'sha256': hashlib.sha256(audio).hexdigest()})
                if not ok or result.get('status') != 'ok' or result.get('upload_id') != identity['upload_id']:
                    raise ValueError('upload initialization rejected')
                for index, offset in enumerate(range(0, len(audio), 4608)):
                    ok, result = await self._post('chunk', {**identity, 'chunk_index': index,
                        'chunk_data': base64.b64encode(audio[offset:offset+4608]).decode()})
                    if not ok or result.get('status') != 'ok' or result.get('next_index') != index + 1:
                        raise ValueError('upload chunk rejected')
                ok, result = await self._post('complete', identity)
                if not ok or result.get('status') != 'ok' or result.get('upload_id') != identity['upload_id']:
                    raise ValueError('upload completion rejected')
                if not is_current():
                    raise ValueError('task no longer owns delivery')
                await self.qq._limiter.acquire()
                if not is_current():
                    raise ValueError('task no longer owns delivery')
                sending = True
                ok, result = await self._post('send', {**identity, **target})
                if (ok and result.get('status') == 'ok' and result.get('outcome') == 'confirmed'
                        and result.get('target') == {'type': 'group', 'id': target['group_id']}
                        and result.get('message_id')):
                    reply = {'status': 'confirmed', 'message_id': str(result['message_id']),
                             'duration_seconds': duration}
                    self.store.finish_delivery(key, 'delivered', reply)
                    return reply
                if result.get('status') == 'error' and result.get('outcome') == 'rejected':
                    sending = False
                raise ValueError('voice not confirmed')
        except asyncio.CancelledError:
            self.store.finish_delivery(key, 'ambiguous' if sending else 'failed',
                                       {'status': 'unknown' if sending else 'rejected', 'reason': 'cancelled'})
            raise
        except Exception as exc:
            reply = {'status': 'unknown' if sending else 'rejected', 'reason': type(exc).__name__}
            self.store.finish_delivery(key, 'ambiguous' if sending else 'failed', reply)
            return reply
        finally:
            try:
                async with asyncio.timeout(5):
                    await self._post('abort', identity)
            except Exception:
                pass
