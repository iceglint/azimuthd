"""Prepare selected audio routes without modifying the original Inbox Parts."""
from __future__ import annotations

import asyncio
from dataclasses import replace
import json
import logging
import os
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.core.authority.grants.files.silk import SilkError, is_silk_v3, voice_wav

# Local, self-contained media demuxers only. Never resolve a playlist or
# remote address on behalf of an attachment. Unknown encodings in these
# containers are normalized to PCM rather than mislabeled as native.
_DEMUXERS = ('wav,mov,mp4,m4a,3gp,3g2,mj2,aac,mp3,ogg,matroska,webm,amr,amrnb,amrwb,'
             'flac,aiff,au,caf,ac3,eac3,flv,avi,asf,rm,mpeg,mpegts,aiff,ape,wv,tta')


def has_audio(items):
    return any(p.kind == 'audio' for item in items for p in item.parts)


def _bad_audio(reason):
    return CortexError('audio_invalid', reason + '。请重新上传语音或补发文字。', category='input', uncertain=False)


def audio_path(value):
    path = Path(value or '')
    if not path.is_absolute() or not path.is_file() or not path.stat().st_size:
        raise _bad_audio('语音文件缺失或为空，未提交给模型')
    return path


async def _media(command, *args):
    process = await asyncio.create_subprocess_exec(command, *args,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
    try:
        data, _ = await process.communicate()
    except BaseException:
        if process.returncode is None:
            process.kill()
        await process.wait()
        raise
    if process.returncode:
        raise _bad_audio('无法读取有效音轨')
    return data


def _native_mime(formats, codec):
    if 'wav' in formats and codec.startswith('pcm_'):
        return 'audio/wav'
    if codec == 'aac':
        if 'mov' in formats:
            return 'audio/mp4'
        if 'aac' in formats:
            return 'audio/aac'
    if 'mp3' in formats and codec == 'mp3':
        return 'audio/mpeg'
    if codec == 'opus':
        if 'ogg' in formats:
            return 'audio/ogg'
        if 'webm' in formats:
            return 'audio/webm'
    return None


async def _materialize(part):
    path = audio_path(part.path)
    with path.open('rb') as stream:
        silk = is_silk_v3(stream.read(10))
    common = ('-v', 'error', '-protocol_whitelist', 'file,pipe', '-format_whitelist', _DEMUXERS)
    try:
        if not silk:
            probe = json.loads(await _media('ffprobe', *common, '-select_streams', 'a:0',
                '-read_intervals', '%+#1', '-show_packets', '-show_streams', '-show_format',
                '-show_entries', 'packet=size:stream=codec_name:format=format_name',
                '-of', 'json', str(path)))
            if not probe.get('streams') or not any(int(p.get('size', 0)) > 0 for p in probe.get('packets', ())):
                raise _bad_audio('无法读取有效音轨')
            containers = set(probe['format']['format_name'].split(','))
            if mime := _native_mime(containers, probe['streams'][0]['codec_name']):
                pcm = await _media('ffmpeg', *common, '-nostdin', '-i', str(path),
                                   '-map', '0:a:0', '-frames:a', '1', '-c:a', 'pcm_s16le', '-f', 's16le', 'pipe:1')
                if not pcm:
                    raise _bad_audio('音轨没有可解码的采样')
                return replace(part, media_type=mime)
        # The source is retained. A derivative is written atomically alongside
        # it so that native-history continuations can still open the typed path.
        out = path.with_name('.' + path.name + '.native-audio.wav')
        if not out.is_file():
            with TemporaryDirectory(dir=path.parent, prefix='.audio-') as directory:
                tmp = Path(directory) / 'audio.wav'
                if silk:
                    tmp.write_bytes(await voice_wav(path.read_bytes()))
                else:
                    await _media('ffmpeg', *common, '-nostdin', '-y', '-i', str(path),
                                 '-map', '0:a:0', '-c:a', 'pcm_s16le', str(tmp))
                os.replace(tmp, out)
        audio_path(str(out))
        return replace(part, path=str(out), media_type='audio/wav')
    except FileNotFoundError as exc:
        raise _bad_audio('缺少音轨校验工具 ffprobe/ffmpeg') from exc
    except SilkError as exc:
        raise _bad_audio(f'SILK 音轨不能解码（{exc.code}）') from exc


async def prepare(session, items, transcriber, *, supports_audio, emit=None):
    from azimuthd.harnesses.common.common import prepare_audio
    if not has_audio(items):
        return items
    if not supports_audio:
        return await prepare_audio(session, items, transcriber, emit=emit)
    result = []
    for item in items:
        parts, records = [], []
        derived = {entry['part_index'] for entry in item.source_context.get('prepared_audio', ())}
        for index, part in enumerate(item.parts):
            if index in derived and part.kind == 'text':
                continue
            if part.kind != 'audio':
                parts.append(part)
                continue
            parts.append(await _materialize(part))
            # Index is in the original immutable Inbox item, not the typed RPC.
            records.append({'part_index': index, 'path': part.path,
                            'transport_path': parts[-1].path, 'transcription_status': 'pending'})
        result.append(replace(item, parts=tuple(parts), source_context={
            **item.source_context, 'native_audio': records}) if records else item)
    return tuple(result)


def record_submission(session, items, transcriber):
    record = getattr(transcriber, 'record_native', None)
    if record:
        for item in items:
            entries = item.source_context.get('native_audio')
            if entries:
                try:
                    record(session, item.item_id, entries)
                except (OSError, ValueError, sqlite3.Error):
                    # A metadata write failure cannot make admitted audio safe to replay.
                    logging.getLogger(__name__).warning(
                        'Could not record native audio submission for %s', item.item_id)
