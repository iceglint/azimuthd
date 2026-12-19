"""Admission stays synchronous; all downloading/decoding runs outside the Slack event loop."""
import asyncio
import json
from pathlib import Path
import time
import weakref

from azimuthd.surfaces.slack.product.audio import store
from azimuthd.surfaces.slack.product.audio.core import attachments, is_audio, policy, process_file
from azimuthd.surfaces.slack.product.audio.diagnostics import AudioError, evidence, failure_presentation, failure_result, safe_details

ACCEPTED_TRANSCRIPT_SOURCES = ('codex-realtime', 'agy-gemini', 'local-whisper', 'deepseek')
NON_INCIDENT_AUDIO_ERRORS = frozenset({
    'voice_no_speech',
    'audio_too_long',
    'transcript_too_long',
    'file_too_large',
    'unsupported_audio',
    'too_many_audio_files',
    'invalid_audio',
    'invalid_audio_metadata',
    'transcription_cancelled',
})

_semaphores = weakref.WeakKeyDictionary()


class Preparer:
    """One bounded preparation per input, shared by steer and the next turn.

    Jobs own no native notification consumer. All SQLite writes stay on the
    session event loop; blocking download/ASR uses prepare's existing worker.
    """
    def __init__(self, ledger):
        self.ledger = ledger
        self.pending = {}

    def start(self, cfg, task):
        event_id = task['event_id']
        if event_id not in self.pending:
            self.pending[event_id] = asyncio.create_task(
                prepare(dict(cfg), self.ledger, dict(task)),
                name='slack-audio-prepare-' + event_id)
        return self.pending[event_id]

    def ready(self, task):
        job = self.pending.get(task['event_id'])
        if job is None or not job.done():
            return None
        try:
            prepared = job.result()
            # Admission/claim state may have changed since preparation started.
            return {**dict(task), 'body': prepared['body']}
        finally:
            self.pending.pop(task['event_id'], None)

    async def prepare(self, cfg, task):
        job = self.pending.get(task['event_id'])
        if job is None:
            return await prepare(cfg, self.ledger, task)
        await asyncio.shield(job)
        return self.ready(task)

    async def close(self):
        # A turn may finish during ASR. Persist its bounded result before the
        # session worker closes SQLite, so the normal queue path can reuse it.
        jobs = list(self.pending.values())
        if jobs:
            await asyncio.gather(*jobs, return_exceptions=True)
        self.pending.clear()


def select(cfg, event):
    files = event.get('files')
    if not isinstance(files, list) or not any(is_audio(f) for f in files):
        return {}, []
    settings = policy(cfg)
    return settings, attachments(event, settings)


def describe(file, result):
    record = {'file_id': file['id'], 'status': result['status']}
    if result['status'] == 'ok':
        record.update(text=result['text'], source=result['source'], model=result.get('model'))
    else:
        record['error'] = result.get('error', 'not_transcribed')
        record['diagnostic'] = result.get('diagnostic') or failure_result(
            record['error'], 'history' if record['error'] == 'not_transcribed' else 'processing',
            checks={'saved_detailed_evidence': False})['diagnostic']
        presentation = failure_presentation(record['diagnostic'].get('stage'), record['diagnostic'].get('checks'))
        record['diagnostic'] = {**record['diagnostic'], **presentation}
        record.update(presentation)
    return record


def _resolve_audio_routing(cfg, ledger, task):
    task_map = dict(task)
    backend = cfg.get('_audio_backend')
    agy_exec = cfg.get('_agy_executable')
    route = cfg.get('_thread_model_route')
    if not backend and isinstance(route, dict) and route.get('backend'):
        backend = route['backend']
        if backend == 'agy' and route.get('executable') and not agy_exec:
            agy_exec = route['executable']
    conv = task_map.get('conversation')
    if not backend and conv:
        bindings = getattr(ledger, 'bindings', None)
        routes = getattr(bindings, 'routes', None)
        if routes and len(conv.split(':')) >= 3:
            selected, _, _ = routes.model('slack', conv.split(':')[1])
            backend = selected['harness']
            agy_exec = agy_exec or selected.get('executable')
    routing = {}
    if backend:
        routing['_audio_backend'] = backend
    if agy_exec:
        routing['_agy_executable'] = agy_exec
    return routing


async def _report_audio_incident(cfg, ledger, task, file_id, result, component_version):
    task_map = dict(task)
    error_reason = result.get('error') or 'transcription_failed'
    if error_reason in NON_INCIDENT_AUDIO_ERRORS:
        return
    try:
        from azimuthd.surfaces.slack.product.runtime_paths import RUNTIME_ROOT
        database = ledger.db.execute('pragma database_list').fetchone()[2]
        if not database or Path(database).resolve().parent != RUNTIME_ROOT.resolve():
            return
        from azimuthd.surfaces.slack.product.incident_hooks import callback
        audio_enabled = callback(cfg, 'audio_enabled')
        if audio_enabled and audio_enabled():
            report_service = callback(cfg, 'report')
            source = f"{cfg.get('team_id', '')}:{task_map.get('channel', '')}:{task_map.get('message_ts', '')}"
            stage = (result.get('diagnostic') or {}).get('stage') or 'processing'
            await asyncio.to_thread(
                report_service,
                'slack-audio-ingestion',
                source,
                f"{task_map['event_id']}:{file_id}",
                error_reason,
                time.time(),
                outcome='failed',
                stage=stage,
                component_version=component_version,
                impact='unavailable',
            )
    except Exception as exc:
        ledger.audit('audio.incident_intake_error', {
            'event_id': task_map.get('event_id'),
            'file_id': file_id,
            'error': type(exc).__name__,
            **({'component': 'slack.incidents'} if type(exc).__name__ == 'ExtensionError' else {}),
        })


async def prepare(cfg, ledger, task, *, processor=None):
    if not store.exists(ledger.db):
        return task
    row = ledger.db.execute('select settings,files from audio_inputs where event_id=?',
                            (task['event_id'],)).fetchone()
    if row is None:
        return task
    settings, files = map(json.loads, row)
    # ModelPool has already pinned this task's workspace/home. Never use the
    # shared receiver's default Codex home or mutate process-global environment.
    settings.update({key: cfg[key] for key in ('codex_home', 'codex_executable') if key in cfg})
    settings.update(_resolve_audio_routing(cfg, ledger, task))
    from azimuthd.core.edge.ports.harness_registry import voice_runtime
    SESSION_SETTINGS = voice_runtime().config.SESSION_SETTINGS
    settings['_voice_config'] = {key: cfg[key] for key in SESSION_SETTINGS if key in cfg}
    target = str(dict(task).get('channel') or '')
    routes = getattr(getattr(ledger, 'bindings', None), 'routes', None)
    if target and routes:
        policy = routes.session_policy('slack', target)
        entry = routes.route('slack', target) or {}
        settings['_voice_config']['_account_route'] = {
            'target': target,
            'config': {**{key: cfg[key] for key in ('state_dir', 'data_dir', 'routes_file', 'routes_path') if key in cfg},
                       **{key: policy[key] for key in ('account', 'account_pool', 'account_policy', 'isolated_context') if key in policy},
                       **{key: entry[key] for key in ('access', 'isolated_context') if key in entry}},
        }
    from azimuthd.surfaces.slack.transport.file_fetching import policy as fetching_policy
    settings['file_fetching'] = fetching_policy(cfg)
    processor = processor or process_file
    loop = asyncio.get_running_loop()
    semaphore = _semaphores.setdefault(loop, asyncio.Semaphore(1))
    records = []
    for index, file in enumerate(files):
        result = store.result_for(ledger.db, task['event_id'], file['id'])
        if result and result.get('status') == 'ok' and result.get('source') not in ACCEPTED_TRANSCRIPT_SOURCES:
            result = None
        if result is None:
            if index >= settings['max_files']:
                result = failure_result('too_many_audio_files', 'admission',
                                        checks={'max_files': settings['max_files']})
            else:
                async with semaphore:
                    # Cancellation waits for bounded download/subprocess cleanup before
                    # releasing the shared ASR slot. SQLite stays on this event loop.
                    pending = asyncio.create_task(asyncio.to_thread(
                        processor, file, settings, cfg.get('credential_file')))
                    try:
                        result = await asyncio.shield(pending)
                    except asyncio.CancelledError:
                        await pending
                        raise
                    except Exception as exc:
                        error = AudioError('audio_processing_failed', details=safe_details(exc))
                        result = failure_result(error.reason, 'processing', [evidence('processing', 1, error)])
            from azimuthd.surfaces.slack.product.audio import VERSION
            result = {**result, 'component_version': VERSION}
            store.save(ledger.db, task['event_id'], file['id'], result)
            ledger.audit('audio.processed', {'event_id': task['event_id'], 'file_id': file['id'],
                                           'status': result['status'], 'source': result.get('source'),
                                           'error': result.get('error'),
                                           'diagnostic': result.get('diagnostic')})
            if result.get('status') != 'ok':
                await _report_audio_incident(cfg, ledger, task, file['id'], result, VERSION)
        records.append(describe(file, result))
    explanation = ('以下是本条 Slack 消息的语音附件自动转写，可能有识别误差。'
                   '成功的转写属于当前用户请求。\n')
    if any(record['status'] != 'ok' for record in records):
        explanation += ('失败的附件没有可理解的内容，不得猜测或声称已听懂。'
                        '适配器已经完成有限的自动重试和失败调查；必须在同一条回复中主动解释'
                        '失败阶段、证据支持的原因、尝试次数、已完成的检查和下一步。'
                        '必须使用 failure_label 指定的失败类别，并说明 progress 中已完成和未进入的阶段；'
                        '附件信息读取或下载失败不得称为转写失败，转写失败须注明已确认的下载状态。'
                        '以 diagnostic 中的调查为依据，区分已确认现象与未确认的底层原因；'
                        '旧记录缺少详细证据时明确说明。不得只报告失败或只让用户重发，'
                        '不需要等待用户追问原因，也不必重复已完成的重试。\n')
    return {**dict(task), 'body': task['body'] + '\n\n' + explanation +
            json.dumps(records, ensure_ascii=False)}


def enrich_message(db, message):
    """Only enrich files still present in a freshly fetched, accessible message."""
    from azimuthd.surfaces.slack.product.history.core import fingerprint
    if not store.exists(db):
        rows = []
    else:
        rows = db.execute('''select r.file_id,r.result from audio_results r
            join audio_inputs i on i.event_id=r.event_id
            where i.team=? and i.channel=? and i.message_ts=?''',
            (message['team_id'], message['channel_id'], message['ts'])).fetchall()
    available = {fid: json.loads(value) for fid, value in rows}
    audio, files, gaps = [], [], []
    for file in message['files']:
        if (file.get('mode') in ('tombstone', 'hidden') or file.get('is_deleted') or
                file.get('is_tombstoned') or file.get('file_access') in ('access_denied', 'check_file_info')):
            files.append(file)
            continue
        result = available.get(file['id'])
        if result is not None or is_audio(file):
            result = result or {'status': 'failed', 'error': 'not_transcribed'}
            record = describe(file, result)
            audio.append(record)
            file = {**file, 'audio': record}
            if result['status'] != 'ok':
                gaps.append({'reason': 'audio_' + result.get('error', 'not_transcribed'),
                             'message_id': message['id'], 'file_id': file['id']})
        files.append(file)
    if not audio:
        return message, gaps
    text = message['text'] + '\n[语音附件自动转写]\n' + json.dumps(audio, ensure_ascii=False)
    return {**message, 'text': text, 'files': files, 'text_hash': fingerprint(text),
            'version': fingerprint(message['version'] + json.dumps(audio, sort_keys=True, ensure_ascii=False))}, gaps


def enrich(db, result):
    gaps = []
    for key in ('messages', 'structural_context'):
        enriched = []
        for message in result.get(key, []):
            message, missing = enrich_message(db, message)
            enriched.append(message)
            gaps.extend(missing)
        if key in result:
            result[key] = enriched
    result['coverage']['audio_complete'] = not gaps
    result['coverage']['gaps'].extend(gaps)
    if gaps:
        result['coverage']['complete'] = False
    return result


def submitted(db, task, session_id):
    if not store.exists(db):
        return
    row = db.execute('select message from audio_inputs where event_id=?', (task['event_id'],)).fetchone()
    if row:
        message, _ = enrich_message(db, json.loads(row[0]))
        db.execute('insert or ignore into history_seen values(?,?,?,?)',
                   (session_id, message['id'], message['version'], task['event_id']))
