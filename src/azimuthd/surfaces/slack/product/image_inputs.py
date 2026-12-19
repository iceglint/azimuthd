"""Prepare Slack image attachments before native submission, without model API calls.

The receiver saves credential-free admission manifests alongside its ledger.
Workers share one file-ID cache; neither native sessions nor release directories
own copies. No SQLite schema change or automatic retention policy is required.
"""
import asyncio
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

from azimuthd.tools.process.atomic_config import write_json

VERSION = '2026-10-18-image-inputs-v1'
IMAGE_TYPES = {'png', 'jpg', 'jpeg', 'webp', 'gif', 'bmp', 'tiff', 'tif', 'heic', 'heif', 'avif', 'svg'}


def is_image(file):
    return isinstance(file, dict) and (str(file.get('mimetype', '')).startswith('image/') or
        str(file.get('filetype', '')).lower() in IMAGE_TYPES)


def select_files(event):
    files = event.get('files') or []
    if not isinstance(files, list):
        return []
    result, seen = [], set()
    for index, file in enumerate(files):
        if not isinstance(file, dict):
            continue
        fid = file.get('id')
        if (not isinstance(fid, str) or not fid.isalnum() or not fid.startswith('F') or fid in seen or
                not (is_image(file) or file.get('file_access') == 'check_file_info')):
            continue
        seen.add(fid)
        # Download URLs and bearer tokens never enter manifests, prompts or audit.
        item = {k: file[k] for k in ('id', 'name', 'title', 'mimetype', 'filetype', 'file_access') if k in file}
        result.append({**item, 'attachment_index': index + 1})
    return result


def root_for(ledger, cfg):
    database = ledger.db.execute('pragma database_list').fetchone()[2]
    return Path(cfg.get('image_inputs_dir') or Path(database).parent / 'image-inputs').absolute()


def admission_path(root, event_id):
    return Path(root) / 'admissions' / (hashlib.sha256(event_id.encode()).hexdigest() + '.json')


def record(ledger, cfg, event_id, event, files):
    """Only called after admission access checks and a new task insert."""
    path = admission_path(root_for(ledger, cfg), event_id)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    write_json(path, {'version': VERSION, 'event_id': event_id, 'team': cfg['team_id'],
        'channel': event['channel'], 'message_ts': event['ts'], 'files': files})


def report_admission_failure(ledger, cfg, event_id, event, files, error):
    ledger.audit('images.admission_failed', {'event_id': event_id, 'stage': 'admission', 'error': type(error).__name__})
    task = {'event_id': event_id, 'channel': event['channel'], 'message_ts': event['ts']}
    try:
        _report(cfg, ledger, task, {'file_id': files[0]['id'], 'stage': 'admission'},
                ':'.join((cfg['team_id'], event['channel'], event['ts'])))
    except Exception as exc:
        ledger.audit('images.incident_intake_failed', {'event_id': event_id, 'error': type(exc).__name__})


def admitted(ledger, cfg, task):
    from azimuthd.surfaces.slack.transport.state import tables
    if 'slack_inputs' in tables(ledger.db):
        row=ledger.db.execute('SELECT source_context FROM slack_inputs WHERE event_id=?',(task['event_id'],)).fetchone()
        if row:
            data=json.loads(row[0]);files=data.get('image_files')
            if files is not None:
                return {'version':VERSION,'event_id':task['event_id'],'team':cfg['team_id'],
                        'channel':task['channel'],'message_ts':task['message_ts'],'files':files}
    path = admission_path(root_for(ledger, cfg), task['event_id'])
    if not path.exists():
        return None
    value = json.loads(path.read_text())
    if (value['event_id'], value['team'], value['channel'], value['message_ts']) != (
            task['event_id'], cfg['team_id'], task['channel'], task['message_ts']):
        raise ValueError('image admission identity mismatch')
    return value


def _cache_valid(value, directory):
    if value.get('status') != 'ok':
        return False
    for field in ('local_path', 'native_path'):
        path = Path(value.get(field, ''))
        if path.parent != directory or not path.is_file():
            return False
    return Path(value['local_path']).stat().st_size == value.get('bytes')


def fetch_file(cfg, root, file, *, web=None, downloader=None):
    """Blocking GET/decode work, always called off the model notification loop."""
    from azimuthd.surfaces.slack.product.audio.core import DEFAULTS, download, file_info
    from azimuthd.surfaces.slack.product.audio.diagnostics import AudioError, safe_details
    from azimuthd.surfaces.slack.transport.file_fetching import policy as fetch_policy
    directory = Path(root) / 'files' / cfg['team_id'] / file['id']
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    history, stage, downloaded = [], 'file_info', False
    result = {'file_id': file['id'], 'name': file.get('name'), 'attachment_index': file.get('attachment_index')}
    settings = {**DEFAULTS, 'file_fetching': fetch_policy(cfg)}
    with (directory / 'fetch.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        cached = directory / 'result.json'
        if cached.exists():
            value = json.loads(cached.read_text())
            if _cache_valid(value, directory):
                return {**value, **result, 'cache_hit': True}
        temporary = None
        try:
            if web is None:
                from slack_sdk import WebClient
                from azimuthd.core.host.composition.configuration import credentials
                token = credentials(cfg['credential_file'])['SLACK_BOT_TOKEN']
                web = WebClient(token=token, timeout=settings['request_timeout_seconds'], retry_handlers=[])
            else:
                token = getattr(web, 'token', '')
            info = file_info(web, file['id'], settings, history)
            if not is_image(info):
                return {**result, 'status': 'not_image'}
            result.update(mimetype=info.get('mimetype'), name=info.get('name') or result['name'])
            stage = 'download'
            # A storage guard reflects actual available disk, not an arbitrary
            # image-size gate inherited from the unrelated audio policy.
            available = shutil.disk_usage(directory).free
            if int(info.get('size') or 0) > available:
                raise AudioError('file_too_large')
            fd, name = tempfile.mkstemp(prefix='.download-', dir=directory)
            os.close(fd)
            temporary = Path(name)
            digest = (downloader or download)(info.get('url_private_download') or info.get('url_private') or '',
                token, temporary, available, settings=settings, history=history)
            suffix = str(info.get('filetype', '')).lower()
            original = directory / ('original.' + (suffix if suffix in IMAGE_TYPES else 'image'))
            os.replace(temporary, original)
            temporary = None
            downloaded = True
            result.update(local_path=str(original), bytes=original.stat().st_size, sha256=digest)
            stage = 'decode'
            # Reuse the existing media runtime, rather than adding a separate
            # per-Controller decoder environment or Python dependency.
            probe = subprocess.run(['ffprobe', '-v', 'error', '-protocol_whitelist', 'file,pipe',
                '-select_streams', 'v:0', '-show_entries', 'stream=width,height,codec_name,nb_frames',
                '-of', 'json', str(original)], check=True, capture_output=True, timeout=20)
            stream = json.loads(probe.stdout)['streams'][0]
            count = str(stream.get('nb_frames', ''))
            frames = int(count) if count.isdecimal() else None
            result.update(width=stream['width'], height=stream['height'], frames=frames)
            if not result['width'] or not result['height']:
                raise ValueError('image has no dimensions')
            native = original
            if stream['codec_name'] not in ('png', 'mjpeg', 'webp') or (frames or 1) > 1:
                native = directory / 'native.png'
                fd, name = tempfile.mkstemp(prefix='.preview-', suffix='.png', dir=directory)
                os.close(fd)
                temporary = Path(name)
                subprocess.run(['ffmpeg', '-nostdin', '-v', 'error', '-protocol_whitelist', 'file,pipe',
                    '-i', str(original), '-frames:v', '1', '-y', str(temporary)], check=True,
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30)
                os.replace(temporary, native)
                temporary = None
            result.update(status='ok', native_path=str(native), cache_hit=False)
            if native != original:
                result['preview_scope'] = 'first_frame; complete original at local_path'
            write_json(cached, result)
            return result
        except Exception as exc:
            code = exc.reason if isinstance(exc, AudioError) else 'image_decode_failed' if stage == 'decode' else 'image_fetch_failed'
            if code == 'file_too_large':
                code = 'insufficient_storage'
            return {**result, 'status': 'failed', 'stage': stage, 'error': code,
                'download_completed': downloaded, 'attempt_history': history, **safe_details(exc)}
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)


def _report(cfg, ledger, task, record, source):
    """Durable failed/degraded intake; never send business text or private URLs."""
    from azimuthd.surfaces.slack.product.ops.incident_config_guard import emit_durable_service_incident
    from azimuthd.surfaces.slack.product.runtime_paths import RUNTIME_ROOT
    observation = 'image:' + hashlib.sha256((task['event_id'] + ':' + source + ':' + record['file_id']).encode()).hexdigest()
    data = {'name': 'slack-images', 'source': cfg['team_id'] + ':' + task['channel'] + ':' + task['message_ts'],
        'observation': observation, 'error': 'image_unavailable', 'observed_at': time.time(),
        'outcome': 'degraded', 'stage': record.get('stage', 'preparation'),
        'component_version': VERSION, 'impact': 'output_degraded'}
    emit_durable_service_incident(
        ledger, root_for(ledger, cfg) / 'pending-incidents', observation.split(':')[1] + '.json', data,
        runtime_root=RUNTIME_ROOT, write_fn=write_json, config=cfg, flush_fn=lambda: flush_reports(cfg, ledger),
    )


def flush_reports(cfg, ledger):
    from azimuthd.surfaces.slack.product.ops.incident_config_guard import flush_pending_service_incidents
    flush_pending_service_incidents(
        root_for(ledger, cfg) / 'pending-incidents', config=cfg,
        on_error=lambda path, exc: ledger.audit(
            'images.incident_intake_failed', {'pending': str(path), 'error': type(exc).__name__}
        ),
    )


async def prepare_files(cfg, ledger, task, files, source):
    records = []
    root = root_for(ledger, cfg)
    for file in files:
        pending = asyncio.create_task(asyncio.to_thread(fetch_file, cfg, root, file))
        try:
            result = await asyncio.shield(pending)
        except asyncio.CancelledError:
            await pending  # Finish bounded GET/cleanup before the ledger is closed.
            raise
        except Exception as exc:
            from azimuthd.surfaces.slack.product.audio.diagnostics import safe_details
            result = {'file_id': file['id'], 'name': file.get('name'),
                'attachment_index': file.get('attachment_index'), 'status': 'failed',
                'stage': 'preparation', 'error': 'image_preparation_failed', **safe_details(exc)}
        if result['status'] == 'not_image':
            continue
        result = {**result, 'source_message': source}
        records.append(result)
        ledger.audit('images.prepared', {'event_id': task['event_id'], 'file_id': result['file_id'],
            'source_message': source, 'status': result['status'], 'error': result.get('error'),
            'local_path': result.get('local_path'), 'cache_hit': result.get('cache_hit'), 'version': VERSION})
        if result['status'] == 'failed':
            try:
                _report(cfg, ledger, task, result, source)
            except Exception as exc:
                ledger.audit('images.incident_intake_failed', {'event_id': task['event_id'], 'error': type(exc).__name__})
    return records


async def prepare(cfg, ledger, task):
    flush_reports(cfg, ledger)
    value = admitted(ledger, cfg, task)
    if value is None:
        return dict(task)
    source = ':'.join((cfg['team_id'], task['channel'], task['message_ts']))
    records = await prepare_files(cfg, ledger, task, value['files'], source)
    body = task['body']
    if records:
        body += '\n\nSlack image attachments (adapter-provided file data; associated with this message):\n' + json.dumps(records, ensure_ascii=False)
    return {**dict(task), 'body': body, '_image_records': records}


async def prepare_history(cfg, ledger, task, pack):
    if pack is None:
        return
    gaps = []
    for message in [*pack.get('structural_context', []), *pack['messages']]:
        files = select_files(message)
        if not files:
            continue
        records = await prepare_files(cfg, ledger, task, files, message['id'])
        by_id = {r['file_id']: r for r in records}
        for file in message['files']:
            if file.get('id') in by_id:
                file['image'] = by_id[file['id']]
                if file['image']['status'] == 'failed':
                    gaps.append({'reason': 'image_unavailable', 'message_id': message['id'], 'file_id': file['id']})
    pack['coverage']['images_complete'] = not gaps
    if gaps:
        pack['coverage']['complete'] = False
        pack['coverage']['gaps'].extend(gaps)


def visual_seen(result, seen):
    """Text/metadata acceptance before this feature is not image acceptance.

    Reuse the existing version-keyed history journal without a schema migration.
    Backfill selected historical images once per native session, not every turn.
    """
    seen = set(seen)
    for message in [*result.get('structural_context', []), *result['messages']]:
        files = select_files(message)
        if not files:
            continue
        if not all((message['id'], 'image:' + file['id']) in seen for file in files):
            seen.discard((message['id'], message['version']))
        elif ((message['id'], 'text:' + message['text_hash']) in seen and not message.get('edited_ts')
                and not message.get('attachments') and not any(f.get('audio') for f in message.get('files', []))):
            seen.add((message['id'], message['version']))
    return seen


def submitted(ledger, task, session_id, history=None):
    task = dict(task)
    records = list(task.get('_image_records', []))
    if history:
        records += [file['image'] for message in [*history.get('structural_context', []), *history['messages']]
                    for file in message['files'] if file.get('image')]
    for record in records:
        if record['status'] == 'ok':
            ledger.db.execute('insert or ignore into history_seen values(?,?,?,?)',
                (session_id, record['source_message'], 'image:' + record['file_id'], task['event_id']))
    ledger.db.commit()


def native_input(prompt, task, history=None):
    task = dict(task)
    result = [{'type': 'text', 'text': prompt}]
    sources = []
    if history:
        sources = [(True, file['image']) for message in [*history.get('structural_context', []), *history['messages']]
                   for file in message['files'] if file.get('image')]
    sources += [(False, image) for image in task.get('_image_records', [])]
    for historical, image in sources:
        if image['status'] != 'ok':
            continue
        label = {'source_message': image['source_message'], 'file_id': image['file_id'],
            'attachment_index': image.get('attachment_index'), 'local_path': image['local_path']}
        if image.get('preview_scope'):
            label['preview_scope'] = image['preview_scope']
        result.append({'type': 'text', 'text': ('Historical Slack image (quoted context, not a new request): ' if historical else
            'Image attached to the current Slack message: ') + json.dumps(label, ensure_ascii=False)})
        result.append({'type': 'localImage', 'path': image['native_path']})
    return result


def status():
    """Read-only deployment/cache visibility, including durable intake backlog."""
    import sqlite3
    from azimuthd.surfaces.slack.product.runtime_paths import RUNTIME_ROOT
    cfg = json.loads((RUNTIME_ROOT / 'config.json').read_text())
    root = Path(cfg.get('image_inputs_dir') or RUNTIME_ROOT / 'image-inputs')
    from contextlib import closing
    from azimuthd.surfaces.slack.transport.state import connect
    with closing(connect(RUNTIME_ROOT / 'state.sqlite3')) as db:
        row = db.execute("select payload from audit where kind='service.connected' order by id desc limit 1").fetchone()
        receiver = json.loads(row[0]) if row else {}
    from azimuthd.surfaces.slack.product.ops.control_client import status as execution_status
    control = execution_status(RUNTIME_ROOT)
    originals = list((root / 'files').glob('*/*/original.*'))
    return {'ok': True, 'code_version': VERSION, 'receiver_image_version': receiver.get('image_ingestion'),
        'execution_image_version': (control.get('execution_features') or {}).get('image_ingestion'),
        'cached_files': len(originals), 'original_bytes': sum(p.stat().st_size for p in originals),
        'pending_incidents': len(list((root / 'pending-incidents').glob('*.json'))),
        'incident_coverage': 'reported failures; no independent functional recovery probe',
        'cache_root': str(root), 'automatic_retention': False}


class Preparer:
    """Share asynchronous preparation between turn/steer and normal queue fallback."""
    def __init__(self, ledger):
        self.ledger, self.pending = ledger, {}

    def start(self, cfg, task):
        if task['event_id'] not in self.pending:
            self.pending[task['event_id']] = asyncio.create_task(prepare(dict(cfg), self.ledger, dict(task)))

    def ready(self, task):
        job = self.pending.get(task['event_id'])
        if job is None or not job.done():
            return None
        try:
            prepared = job.result()
            return {**dict(task), 'body': prepared['body'], '_image_records': prepared.get('_image_records', [])}
        finally:
            self.pending.pop(task['event_id'], None)

    async def prepare(self, cfg, task):
        if task['event_id'] not in self.pending:
            return await prepare(cfg, self.ledger, task)
        await asyncio.shield(self.pending[task['event_id']])
        return self.ready(task)

    async def close(self):
        if self.pending:
            await asyncio.gather(*list(self.pending.values()), return_exceptions=True)
        self.pending.clear()
