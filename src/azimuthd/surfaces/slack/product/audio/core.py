"""Bounded audio downloads. Tokens and private download URLs never enter records."""
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

from azimuthd.core.edge.ports import paths
from azimuthd.core.edge.ports.harness_registry import voice_runtime
from azimuthd.surfaces.slack.product.audio.diagnostics import AudioError, NETWORK_RETRYABLE, STAGES, evidence, failure_result, network_error, safe_details
from azimuthd.surfaces.slack.product.runtime_paths import PROJECT_DATA
from azimuthd.surfaces.slack.product.audio.duration import duration_exceeded, exclusive_duration_limit
POLICY = PROJECT_DATA / 'audio-policy.json'
DEFAULTS = {
    'enabled_channels': [], 'max_files': 3, 'max_bytes': 20 * 1024 * 1024,
    'max_seconds': 300, 'timeout_seconds': 120, 'max_chars': 16000,
    'request_timeout_seconds': 20, 'download_timeout_seconds': 90,
    'network_attempts': 3, 'recognition_attempts': 2, 'retry_delay_seconds': 1,
    'python': paths.resolve_python_executable(),
    'controller_src': str(paths.CORTEX_SRC_ROOT),
    'codex_executable': paths.resolve_codex_executable(),
    'codex_home': str(PROJECT_DATA / 'codex-home'),
}
AUDIO_TYPES = {'mp3', 'mp4', 'm4a', 'aac', 'ogg', 'opus', 'wav', 'webm', 'flac'}


def policy(cfg):
    path = Path(cfg.get('audio_policy_file', POLICY))
    data = json.loads(path.read_text()) if path.exists() else {}
    if not isinstance(data, dict) or set(data) - set(DEFAULTS):
        raise ValueError('invalid audio policy')
    settings = {**DEFAULTS, **data}
    if not isinstance(settings['enabled_channels'], list) or not all(
            isinstance(c, str) for c in settings['enabled_channels']):
        raise ValueError('invalid audio channels')
    bounds = {'max_files': 5, 'max_bytes': 25 * 1024 * 1024, 'max_seconds': 600,
              'timeout_seconds': 600, 'max_chars': 30000,
              'request_timeout_seconds': 60, 'download_timeout_seconds': 180,
              'network_attempts': 3, 'recognition_attempts': 3, 'retry_delay_seconds': 10}
    for key, maximum in bounds.items():
        if type(settings[key]) is not int or not 0 < settings[key] <= maximum:
            raise ValueError('invalid audio limit: ' + key)
    for key in ('python', 'controller_src', 'codex_executable', 'codex_home'):
        if not isinstance(settings[key], str) or not Path(settings[key]).is_absolute():
            raise ValueError('invalid audio path')
    return settings


def is_audio(file):
    if not isinstance(file, dict):
        return False
    mime = str(file.get('mimetype', '')).lower()
    # Slack voice clips may be MP4 containers. Ordinary videos are excluded.
    return (mime.startswith('audio/') or file.get('subtype') == 'azimuthd.surfaces.slack.product.audio' or
            file.get('media_display_type') == 'audio' or
            (not mime or mime == 'application/octet-stream') and
            str(file.get('filetype', '')).lower() in AUDIO_TYPES - {'mp4', 'webm'})


def channel_enabled(channel, settings):
    """The wildcard enables current and future channels; ingress still checks access."""
    return bool(isinstance(channel, str) and channel and
                ('*' in settings['enabled_channels'] or channel in settings['enabled_channels']))


def attachments(event, settings):
    if not channel_enabled(event.get('channel'), settings):
        return []
    files = event.get('files')
    if not isinstance(files, list):
        return []
    result, seen = [], set()
    for file in files:
        if not is_audio(file):
            continue
        fid = file.get('id', '')
        if not isinstance(fid, str) or not re.fullmatch(r'F[A-Z0-9]+', fid) or fid in seen:
            continue
        seen.add(fid)
        # A small extra record makes overflow explicit without persisting arbitrary payloads.
        result.append({'id': fid, 'name': str(file.get('name') or '')[:250],
                       'mimetype': str(file.get('mimetype') or '')[:100]})
        if len(result) > settings['max_files']:
            break
    return result


def validate_url(url):
    try:
        parsed = urllib.parse.urlsplit(url)
        safe = (parsed.scheme == 'https' and parsed.hostname in
                {'files.slack.com', 'files-origin.slack.com'} and
                not parsed.username and not parsed.password and parsed.port in (None, 443))
    except (ValueError, TypeError):
        safe = False
    if not safe:
        raise AudioError('unsafe_download_url')


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def retry_network(operation, settings, stage, history):
    """Retry only typed temporary failures, before the model sees the attachment."""
    deadline = time.monotonic() + settings['download_timeout_seconds']
    for attempt in range(1, settings['network_attempts'] + 1):
        started = time.monotonic()
        try:
            remaining = deadline - started
            if remaining <= 0:
                raise AudioError('file_info_timeout' if stage == 'file_info' else 'download_timeout')
            result = operation(min(settings['request_timeout_seconds'], remaining), deadline)
        except Exception as exc:
            error = network_error(exc, stage)
            history.append(evidence(stage, attempt, error, time.monotonic() - started))
            delay = settings['retry_delay_seconds'] * 2 ** (attempt - 1)
            delay = max(delay, getattr(error, 'retry_after', 0))
            if (error.reason not in NETWORK_RETRYABLE or attempt >= settings['network_attempts']
                    or time.monotonic() + delay >= deadline):
                raise error from None
            history[-1]['retry_wait_seconds'] = delay
            time.sleep(delay)
        else:
            history.append(evidence(stage, attempt, elapsed=time.monotonic() - started))
            return result


def _download_once(url, token, target, max_bytes, opener, timeout, deadline):
    """Restart partial files and validate every redirect before sending credentials."""
    for _ in range(4):
        validate_url(url)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AudioError('download_timeout')
        request = urllib.request.Request(url, headers={'Authorization': 'Bearer ' + token})
        try:
            response = opener.open(request, timeout=min(timeout, remaining))
        except urllib.error.HTTPError as exc:
            if exc.code in (301, 302, 303, 307, 308) and exc.headers.get('Location'):
                url = urllib.parse.urljoin(url, exc.headers['Location'])
                exc.close()
                continue
            error = (AudioError('file_access_denied', details=safe_details(exc))
                     if exc.code in (401, 403, 404) else network_error(exc, 'download'))
            if error.reason == 'audio_processing_failed':
                error = AudioError('download_failed', details=safe_details(exc))
            exc.close()
            error.details['operation'] = 'connect'
            raise error from None
        except Exception as exc:
            error = network_error(exc, 'download')
            error.details['operation'] = 'connect'
            raise error from None
        with response:
            if response.headers.get_content_type() == 'text/html':
                raise AudioError('file_access_denied')
            length = response.headers.get('Content-Length')
            try:
                length = int(length) if length is not None else None
                if length is not None and length < 0:
                    raise ValueError()
            except (ValueError, TypeError):
                raise AudioError('invalid_download_metadata') from None
            if length is not None and length > max_bytes:
                raise AudioError('file_too_large')
            size = 0
            digest = hashlib.sha256()
            with open(target, 'wb') as output:
                while True:
                    if time.monotonic() > deadline:
                        raise AudioError('download_timeout')
                    try:
                        block = getattr(response, 'read1', response.read)(65536)
                    except Exception as exc:
                        error = network_error(exc, 'download')
                        error.details['operation'] = 'read'
                        raise error from None
                    if time.monotonic() > deadline:
                        raise AudioError('download_timeout', details={'operation': 'read'})
                    if not block:
                        break
                    size += len(block)
                    if size > max_bytes:
                        raise AudioError('file_too_large')
                    digest.update(block)
                    output.write(block)
            if not size:
                raise AudioError('empty_file')
            if length is not None and size != length:
                raise AudioError('network_read_failed', details={'operation': 'read'})
            return digest.hexdigest()
    raise AudioError('too_many_redirects')


def download(url, token, target, max_bytes, *, opener=None, settings=None, history=None):
    settings = {**DEFAULTS, **(settings or {})}
    history = history if history is not None else []
    if opener is None and settings.get('file_fetching', {}).get('fallback_proxy'):
        from azimuthd.surfaces.slack.transport.file_fetching import FixedProxyHandler, retrieve
        def fetch(route, proxy, timeout, deadline):
            connection = urllib.request.build_opener(
                FixedProxyHandler({'https':proxy}) if proxy else urllib.request.ProxyHandler({}), NoRedirect())
            return _download_once(url, token, target, max_bytes, connection, timeout, deadline)
        return retrieve(fetch, settings, 'download', history, classify=network_error, record=evidence,
                        retryable=NETWORK_RETRYABLE)
    opener = opener or urllib.request.build_opener(NoRedirect())
    return retry_network(lambda timeout, deadline: _download_once(
        url, token, target, max_bytes, opener, timeout, deadline), settings, 'download', history)


def file_info(web, file_id, settings, history):
    def fetch(timeout, deadline):
        web.timeout = timeout
        try:
            response = web.files_info(file=file_id)
        except Exception as exc:
            reason = getattr(exc, 'response', {}).get('error', '')
            mapped = {'missing_scope': 'missing_scope', 'ratelimited': 'file_info_rate_limited',
                      'internal_error': 'file_info_remote_error', 'fatal_error': 'file_info_remote_error',
                      'service_unavailable': 'file_info_remote_error', 'request_timeout': 'file_info_timeout'}
            if reason in mapped:
                classified = network_error(exc, 'file_info')
                error = AudioError(mapped[reason], details=classified.details)
                error.retry_after = getattr(classified, 'retry_after', 0)
                raise error from None
            error = network_error(exc, 'file_info')
            if reason and error.reason == 'audio_processing_failed':
                error = AudioError('file_unavailable', details=safe_details(exc))
            raise error from None
        if not response.get('ok') or response.get('file', {}).get('id') != file_id:
            raise AudioError('file_unavailable')
        return response['file']
    return retry_network(fetch, settings, 'file_info', history)


def process_file(file, settings, credential_file):
    """Runs off the event loop, with isolated clients and a killable ASR subprocess."""
    settings = {**DEFAULTS, **settings}  # Previously admitted tasks keep their original policy.
    started, history, checks, stage = time.monotonic(), [], {
        'metadata_resolved': False, 'download_completed': False, 'decode_completed': False}, 'runtime'
    try:
        from slack_sdk import WebClient
        keys = dict(line.split('=', 1) for line in Path(credential_file).read_text().splitlines()
                    if '=' in line and not line.startswith('#'))
        token = keys['SLACK_BOT_TOKEN']
        voice_config = settings.get('_voice_config') or {}
        components = voice_runtime()
        voice = components.config.resolve_voice(voice_config)
        if voice.provider == 'disabled':
            raise AudioError('transcriber_unavailable')
        explicit = voice.provider != 'auto'
        audio_backend = 'agy' if settings.get('_audio_backend') == 'agy' else 'codex'
        agy_executable = str(settings.get('_agy_executable') or paths.resolve_agy_executable())
        real_home = Path(os.environ.get('HOME') or Path.home())
        agy_files_ok = Path(settings['python']).is_file() and Path(agy_executable).is_file()
        agy_login_ok = (real_home / '.gemini/antigravity-cli/antigravity-oauth-token').is_file()
        codex_files_ok = Path(settings['python']).is_file() and Path(settings['codex_executable']).is_file()
        codex_login_ok = (Path(settings['codex_home']) / 'auth.json').is_file()
        if account_route := voice_config.get('_account_route'):
            from azimuthd.core.edge.ports.contracts import Target
            from azimuthd.core.edge.ports.harness_registry import runtime_credentials
            port = runtime_credentials()
            target = Target('slack', account_route['target'])
            route_config = account_route['config']
            restricted = port.scoped(route_config)
            def login_available(harness, ambient):
                if restricted and harness == 'agy':
                    return False
                rows = port.explain_attempts(route_config, harness, target, purpose='audio')
                if not rows or any(row.get('account') for row in rows):
                    return any(row.get('account') and row['ok'] for row in rows)
                return ambient and not restricted
            agy_login_ok = login_available('agy', agy_login_ok)
            codex_login_ok = login_available('codex', codex_login_ok)
        agy_voice_mod = components.isolated_agy is not None
        codex_voice_mod = components.transcription is not None
        checks.update(backend_files_present=agy_files_ok if audio_backend == 'agy' else (codex_files_ok or agy_files_ok),
                      login_file_present=agy_login_ok if audio_backend == 'agy' else (codex_login_ok or agy_login_ok),
                      decoder_available=components.config.ffmpeg_executable() is not None,
                      voice_module_present=agy_voice_mod if audio_backend == 'agy' else (codex_voice_mod or agy_voice_mod),
                      proxy_configured=any(os.environ.get(key) for key in
                                           ('HTTPS_PROXY', 'https_proxy', 'ALL_PROXY', 'all_proxy')),
                      request_timeout_seconds=settings['request_timeout_seconds'],
                      network_budget_seconds=settings['download_timeout_seconds'],
                      network_max_attempts=settings['network_attempts'],
                      recognition_max_attempts=settings['recognition_attempts'])
        if settings.get('file_fetching'):
            checks['proxy_environment_configured'] = checks['proxy_configured']
            checks['proxy_fallback_configured'] = bool(settings['file_fetching'].get('fallback_proxy'))
            checks['proxy_configured'] = checks['proxy_configured'] or checks['proxy_fallback_configured']
        web = WebClient(token=token, timeout=settings['request_timeout_seconds'], retry_handlers=[])
        stage = 'file_info'
        info = file_info(web, file['id'], settings, history)
        checks['metadata_resolved'] = True
        stage = 'validation'
        if not is_audio(info) or info.get('is_external'):
            raise AudioError('unsupported_audio')
        try:
            size, duration = int(info.get('size') or 0), float(info.get('duration_ms') or 0)
            if size < 0 or duration < 0 or not math.isfinite(duration):
                raise ValueError()
        except (ValueError, TypeError):
            raise AudioError('invalid_audio_metadata') from None
        checks.update(file_bytes=size, duration_seconds=round(duration / 1000, 3),
                      max_bytes=settings['max_bytes'], max_seconds=settings['max_seconds'],
                      duration_limit_exclusive_seconds=exclusive_duration_limit(settings['max_seconds']))
        if size > settings['max_bytes']:
            raise AudioError('file_too_large')
        if duration_exceeded(duration / 1000, settings['max_seconds']):
            raise AudioError('audio_too_long')
        stage = 'runtime'
        if not explicit and not checks['backend_files_present']:
            raise AudioError('transcriber_unavailable')
        if not explicit and not checks['login_file_present'] and not account_route:
            raise AudioError('voice_login_unavailable')
        with tempfile.TemporaryDirectory(prefix='slack-audio-') as directory:
            path = Path(directory) / 'audio'
            stage = 'download'
            digest = download(info.get('url_private_download') or info.get('url_private') or '',
                              token, path, settings['max_bytes'], settings=settings, history=history)
            checks['download_completed'] = True
            # Only the selected Slack login and controller implementation enter this
            # isolated worker. The shared QQ transcriber creates its own ephemeral
            # Codex home and native process, without the chat notification queue.
            environment = {k: v for k, v in os.environ.items()
                           if k in ('HOME', 'PATH', 'LANG', 'LC_ALL', 'LD_LIBRARY_PATH',
                                    'HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY', 'NO_PROXY',
                                    'http_proxy', 'https_proxy', 'all_proxy', 'no_proxy',
                                    'SSL_CERT_FILE', 'SSL_CERT_DIR')}
            environment.update(CODEX_HOME=settings['codex_home'], PYTHONPATH=settings['controller_src'])
            if voice.provider == 'deepseek':
                if account_route:
                    environment.update(port.audio_key_environment(route_config, target))
                elif os.environ.get('DEEPSEEK_API_KEY'):
                    environment['DEEPSEEK_API_KEY'] = os.environ['DEEPSEEK_API_KEY']
            output_path = Path(directory) / 'result.json'
            command = [settings['python'], str(Path(__file__).with_name('worker.py')),
                       str(path), str(output_path), settings['codex_executable'],
                       str(settings['max_seconds']), str(settings['max_chars']), str(settings['timeout_seconds']),
                       str(settings['recognition_attempts']), str(settings['retry_delay_seconds']),
                       audio_backend, agy_executable]
            if voice_config:
                config_path = Path(directory) / 'voice.json'
                config_path.write_text(json.dumps(voice_config))
                command.append(str(config_path))
            # Setup/decoding and cleanup must not eat the realtime playback budget.
            stage = 'worker'
            per_attempt_budget = 60 + max(settings['timeout_seconds'], exclusive_duration_limit(settings['max_seconds']) + 30)
            extra_fallback_budget = per_attempt_budget if (audio_backend != 'agy' and agy_files_ok and agy_login_ok) else 0
            deadline = (120 + settings['recognition_attempts'] * per_attempt_budget +
                        extra_fallback_budget +
                        settings['retry_delay_seconds'] * (2 ** (settings['recognition_attempts'] - 1) - 1))
            code = run_worker(command, environment, deadline)
            if code or not output_path.exists() or output_path.stat().st_size > 200000:
                raise AudioError('transcription_failed')
            transcript = json.loads(output_path.read_text())
            diagnostic = transcript.get('diagnostic', {})
            # Worker evidence is generated by the same pinned release; never merge arbitrary output.
            if diagnostic.get('stage') in STAGES:
                stage = diagnostic['stage']
            max_recorded_attempts = settings['recognition_attempts'] + 1
            for item in diagnostic.get('attempt_history', [])[:max_recorded_attempts + 1]:
                if not isinstance(item, dict) or item.get('stage') not in ('decode', 'recognition'):
                    continue
                if type(item.get('attempt')) is int and 0 < item['attempt'] <= max_recorded_attempts:
                    error = AudioError(item['error'], details=item) if item.get('status') == 'failed' else None
                    history.append(evidence(item['stage'], item['attempt'], error,
                                            item.get('elapsed_seconds', 0)))
            for key in ('decode_completed', 'decoded_duration_seconds'):
                value = diagnostic.get('checks', {}).get(key)
                if type(value) in (bool, int, float):
                    checks[key] = value
            for key in ('fallback_backend', 'primary_error'):
                value = diagnostic.get('checks', {}).get(key)
                if isinstance(value, str) and value:
                    checks[key] = value
            if transcript.get('status') != 'ok':
                reason = transcript.get('error')
                allowed = ('audio_too_long', 'transcript_too_long', 'invalid_audio', 'decode_timeout',
                           'voice_provider_capacity', 'voice_dependencies_missing',
                           'voice_login_unavailable', 'voice_no_speech',
                           'voice_audio_track_missing', 'voice_connection_failed', 'voice_session_ended',
                           'voice_prepare_timeout', 'voice_playback_timeout', 'transcription_cancelled')
                raise AudioError(reason if reason in allowed else 'transcription_failed')
            text = transcript.get('text')
            if not isinstance(text, str) or not text.strip() or len(text) > settings['max_chars']:
                raise AudioError('invalid_transcript')
            source = transcript.get('source') if transcript.get('source') in ('codex-realtime', 'agy-gemini', 'local-whisper', 'deepseek') else 'codex-realtime'
            result_payload = {'status': 'ok', 'text': text.strip(), 'source': source,
                              'protocol': ('agy-cli-json' if source == 'agy-gemini'
                                           else 'local-whisper' if source == 'local-whisper'
                                           else 'deepseek-asr' if source == 'deepseek' else 'v3'), 'sha256': digest,
                              'diagnostic': {'attempt_history': history, 'checks': checks}}
            if isinstance(transcript.get('model'), str) and transcript['model']:
                result_payload['model'] = transcript['model']
            return result_payload
    except AudioError as exc:
        if not history or history[-1].get('error') != exc.reason or history[-1]['stage'] != stage:
            if history and history[-1]['stage'] == stage and history[-1]['status'] == 'ok':
                last = history.pop()
                history.append(evidence(stage, last['attempt'], exc, last['elapsed_seconds']))
            else:
                history.append(evidence(stage, 1, exc))
        return failure_result(exc.reason, stage, history, checks, elapsed=time.monotonic() - started)
    except Exception as exc:
        error = AudioError('audio_processing_failed', details=safe_details(exc))
        history.append(evidence(stage, 1, error))
        return failure_result(error.reason, stage, history, checks, elapsed=time.monotonic() - started)


def run_worker(command, environment, timeout):
    """Let the recognizer close its peer/native process before any forced teardown."""
    with subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                          env=environment, start_new_session=True) as process:
        try:
            return process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            handles = pin_process_tree(process.pid)
            try:
                import signal
                try:
                    process.terminate()  # worker turns SIGTERM into asyncio cancellation
                except ProcessLookupError:
                    pass
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    pass
                from azimuthd.tools.process.linux_pidfd import pidfd_send_signal
                for fd in handles:
                    try:
                        pidfd_send_signal(fd, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                if process.poll() is None:
                    process.kill()
                process.wait(timeout=5)
                # SIGKILL delivery is asynchronous. Confirm every pinned child
                # has exited before returning the ASR slot to another task.
                import select
                poller = select.poll()
                remaining = set(handles)
                for fd in handles:
                    poller.register(fd, select.POLLIN)
                deadline = time.monotonic() + 5
                while remaining and time.monotonic() < deadline:
                    for fd, _ in poller.poll(max(1, int((deadline - time.monotonic()) * 1000))):
                        remaining.discard(fd)
                        poller.unregister(fd)
                if remaining:
                    raise AudioError('transcription_cleanup_failed')
            finally:
                for fd in handles:
                    os.close(fd)
            raise AudioError('transcription_timeout') from None


def pin_process_tree(root):
    """Pin only this worker's descendants, including app-server's separate group."""
    from azimuthd.tools.process.linux_pidfd import pidfd_open
    parents = {}
    for entry in Path('/proc').iterdir():
        if not entry.name.isdigit():
            continue
        try:
            stat = (entry / 'stat').read_text().rsplit(')', 1)[1].split()
            parents[int(entry.name)] = int(stat[1])
        except (OSError, ValueError, IndexError):
            continue
    selected = {root}
    while True:
        children = {pid for pid, parent in parents.items() if parent in selected}
        if children <= selected:
            break
        selected.update(children)
    handles = []
    for pid in selected:
        try:
            fd = pidfd_open(pid)
            try:
                parent = int(Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()[1])
                if pid == root or parent == parents[pid] and parent in selected:
                    handles.append(fd)
                    fd = None
            finally:
                if fd is not None:
                    os.close(fd)
        except (ProcessLookupError, FileNotFoundError):
            pass
    return handles
