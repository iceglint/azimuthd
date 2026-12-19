"""Typed, credential-free evidence for automatic audio failure investigation."""
import errno
import http.client
import math
import socket
import ssl
import urllib.error


STAGES = {'file_info', 'validation', 'runtime', 'download', 'decode',
          'recognition', 'worker', 'admission', 'processing', 'history'}
STAGE_LABELS = {
    'file_info': '附件信息读取失败', 'validation': '语音附件校验失败',
    'runtime': '语音处理环境异常', 'download': '语音下载失败',
    'decode': '音频解码失败', 'recognition': '语音转写失败',
    'worker': '转写进程异常', 'admission': '语音附件受限',
    'processing': '语音处理失败（阶段未确认）', 'history': '历史语音结果不可用',
}
REASONS = {
    'file_info_timeout': '读取 Slack 附件元数据时连接或响应超时。',
    'download_timeout': '下载 Slack 语音时连接或读取超时。',
    'network_connection_failed': '网络连接中断或无法建立连接。',
    'network_resolution_failed': '无法解析远端服务器地址。',
    'network_read_failed': '远端连接未完整返回文件内容。',
    'network_tls_failed': '远端 TLS 证书验证失败。',
    'file_info_rate_limited': 'Slack 暂时限制了附件元数据请求频率。',
    'download_rate_limited': 'Slack 暂时限制了语音下载请求频率。',
    'file_info_remote_error': 'Slack 附件元数据服务返回临时服务器错误。',
    'download_remote_error': 'Slack 文件服务返回临时服务器错误。',
    'missing_scope': 'Slack 返回 missing_scope，机器人缺少读取附件的权限。',
    'file_unavailable': 'Slack 未返回可访问且匹配的附件元数据。',
    'file_access_denied': 'Slack 拒绝文件下载，或返回了登录页面。',
    'unsupported_audio': '附件不是支持的 Slack 音频，或属于外部文件。',
    'file_too_large': '附件超过配置的文件大小限制。',
    'audio_too_long': '语音超过配置的时长限制。',
    'too_many_audio_files': '本条消息的语音附件数量超过配置限制。',
    'transcript_too_long': '转写文字超过配置限制。',
    'unsafe_download_url': '文件下载地址或重定向目标未通过 Slack 域名检查。',
    'too_many_redirects': '文件下载重定向次数超过限制。',
    'download_failed': 'Slack 文件下载请求失败。',
    'invalid_download_metadata': '下载响应包含无效的文件长度。',
    'empty_file': '下载得到的文件没有内容。',
    'invalid_audio': '音频解码失败，无法生成识别输入。',
    'decode_timeout': '音频解码超过时间限制。',
    'transcriber_unavailable': '转写所需的执行文件不存在。',
    'voice_provider_capacity': '云端语音识别额度或容量已耗尽。',
    'voice_dependencies_missing': 'Codex 转写运行环境缺少依赖。',
    'voice_login_unavailable': '所选 Slack 运行环境没有可用的 Codex 登录文件。',
    'voice_no_speech': 'Codex 未返回可用的输入语音转写。',
    'voice_audio_track_missing': '解码音频中没有可用的音轨。',
    'voice_connection_failed': 'Codex Realtime 媒体连接失败。',
    'voice_session_ended': 'Codex Realtime 会话在转写完成前结束。',
    'voice_prepare_timeout': 'Codex Realtime 启动或连接准备超时。',
    'voice_playback_timeout': 'Codex Realtime 播放或等待转写结果超时。',
    'transcription_cancelled': '转写任务被取消，已执行独立识别进程的清理。',
    'transcription_timeout': '独立转写进程超过总时间限制。',
    'transcription_cleanup_failed': '超时后未能确认独立转写进程已全部退出。',
    'transcription_failed': '独立转写进程未返回有效结果。',
    'invalid_transcript': '转写结果为空或格式无效。',
    'invalid_audio_metadata': 'Slack 返回的音频大小或时长格式无效。',
    'audio_processing_failed': '音频处理发生未分类异常；保留的证据不足以确定底层原因。',
    'not_transcribed': '这条历史附件没有已保存的转写结果。',
}
NETWORK_RETRYABLE = {
    'file_info_timeout', 'download_timeout', 'network_connection_failed',
    'network_resolution_failed', 'network_read_failed', 'file_info_rate_limited',
    'download_rate_limited', 'file_info_remote_error', 'download_remote_error',
}
RECOGNITION_RETRYABLE = {'voice_prepare_timeout', 'voice_connection_failed',
                       'voice_session_ended', 'voice_playback_timeout'}
EXCEPTION_TYPES = {
    'TimeoutError', 'URLError', 'HTTPError', 'ConnectionError', 'ConnectionResetError',
    'ConnectionRefusedError', 'BrokenPipeError', 'gaierror', 'SSLError',
    'SSLCertVerificationError', 'IncompleteRead', 'RemoteDisconnected',
    'OSError', 'RuntimeError', 'ValueError', 'TypeError', 'JSONDecodeError',
    'FileNotFoundError', 'PermissionError', 'KeyError', 'SlackApiError',
    'ImportError', 'ModuleNotFoundError', 'VoiceUnavailable', 'AudioError', 'CancelledError', 'OtherException',
}


def safe_details(exc):
    """Never use exception text, request URLs, headers or a traceback."""
    name = type(exc).__name__
    result = {'exception_type': name if name in EXCEPTION_TYPES else 'OtherException'}
    nested = getattr(exc, 'reason', None)
    if not isinstance(nested, BaseException):
        nested = exc.__cause__
    if isinstance(nested, BaseException):
        name = type(nested).__name__
        result['cause_type'] = name if name in EXCEPTION_TYPES else 'OtherException'
    number = getattr(nested if isinstance(nested, BaseException) else exc, 'errno', None)
    if type(number) is int:
        result['errno'] = number
    response = getattr(exc, 'response', None)
    status = getattr(response, 'status_code', None)
    if isinstance(exc, urllib.error.HTTPError):
        status = exc.code
    if type(status) is int and 100 <= status <= 599:
        result['http_status'] = status
    return result


class AudioError(Exception):
    """Only allowlisted codes and typed evidence cross the adapter boundary."""
    def __init__(self, reason, *, details=None):
        self.reason = reason if reason in REASONS else 'audio_processing_failed'
        self.details = details or {}
        super().__init__(self.reason)


def network_error(exc, stage):
    if isinstance(exc, AudioError):
        return exc
    details = safe_details(exc)
    nested = getattr(exc, 'reason', None)
    cause = nested if isinstance(nested, BaseException) else exc
    status = details.get('http_status')
    if isinstance(cause, (TimeoutError, socket.timeout)) or getattr(cause, 'errno', None) == errno.ETIMEDOUT:
        reason = 'file_info_timeout' if stage == 'file_info' else 'download_timeout'
    elif status == 429:
        reason = 'file_info_rate_limited' if stage == 'file_info' else 'download_rate_limited'
    elif status in (408, 425) or status is not None and 500 <= status <= 599:
        reason = 'file_info_remote_error' if stage == 'file_info' else 'download_remote_error'
    elif status is not None:
        reason = 'file_unavailable' if stage == 'file_info' else 'download_failed'
    elif isinstance(cause, ssl.SSLCertVerificationError):
        reason = 'network_tls_failed'
    elif isinstance(cause, socket.gaierror):
        reason = 'network_resolution_failed'
    elif isinstance(cause, http.client.HTTPException):
        reason = 'network_read_failed'
    elif (isinstance(exc, urllib.error.URLError) or isinstance(cause, (ConnectionError, ssl.SSLError))
          or getattr(cause, 'errno', None) in {errno.ECONNRESET, errno.ECONNREFUSED, errno.ECONNABORTED,
                                             errno.ENETUNREACH, errno.EHOSTUNREACH, errno.EPIPE}):
        reason = 'network_connection_failed'
    else:
        reason = 'audio_processing_failed'
    error = AudioError(reason, details=details)
    response = getattr(exc, 'response', None)
    headers = getattr(response, 'headers', None)
    if isinstance(exc, urllib.error.HTTPError):
        headers = exc.headers
    if status == 429 and headers is not None:
        try:
            value = headers.get('Retry-After') or headers.get('retry-after')
            if isinstance(value, (tuple, list)):
                value = value[0]
            delay = float(value)
            if math.isfinite(delay) and delay >= 0:
                error.retry_after = delay
        except (TypeError, ValueError, IndexError):
            pass
    return error


def evidence(stage, attempt, error=None, elapsed=0, **details):
    result = {'stage': stage if stage in STAGES else 'processing',
              'attempt': attempt, 'status': 'failed' if error else 'ok',
              'elapsed_seconds': round(max(0, elapsed), 3)}
    if error:
        result['error'] = error.reason
        details = {**error.details, **details}
    for key in ('exception_type', 'cause_type'):
        if details.get(key) in EXCEPTION_TYPES:
            result[key] = details[key]
    for key in ('errno', 'http_status'):
        if type(details.get(key)) is int:
            result[key] = details[key]
    if details.get('operation') in ('connect', 'read'):
        result['operation'] = details['operation']
    from azimuthd.surfaces.slack.product.audio.realtime import retain
    result.update(retain(details))
    return result


def failure_presentation(stage, checks=None):
    stage = stage if stage in STAGES else 'processing'
    checks = checks or {}
    if stage == 'file_info':
        progress = '尚未开始下载音频，未进入转写。'
    elif stage in ('validation', 'runtime', 'admission'):
        progress = '未进入转写。'
    elif stage == 'download':
        progress = '音频下载未完成，未进入转写。'
    elif stage == 'decode':
        progress = ('音频已下载，但解码失败，未进入转写。' if checks.get('download_completed') is True
                    else '解码失败，未进入转写。')
    elif stage == 'recognition':
        progress = ('下载和解码均已完成，失败发生在 Codex 转写阶段。'
                    if checks.get('download_completed') is True and checks.get('decode_completed') is True
                    else '失败发生在转写阶段；前序阶段以保存的检查记录为准。')
    elif stage == 'worker':
        progress = ('音频已下载，但转写进程未返回有效结果，无法确认识别进度。'
                    if checks.get('download_completed') is True else '转写进程未返回有效结果，无法确认识别进度。')
    else:
        progress = '缺少可靠的阶段记录，不能判断失败发生在下载还是转写。'
    return {'failure_label': STAGE_LABELS[stage], 'progress': progress}


def failure_result(reason, stage, history=None, checks=None, *, elapsed=0):
    reason = reason if reason in REASONS else 'audio_processing_failed'
    stage = stage if stage in STAGES else 'processing'
    history = history or []
    attempts = sum(item['stage'] == stage for item in history)
    if reason in NETWORK_RETRYABLE | RECOGNITION_RETRYABLE:
        uncertainty = '故障阶段和错误已确认；网络、代理或远端服务的更深层原因尚不能区分。'
        action = '自动重试已结束；检查该阶段的网络或服务状态，恢复后可重新处理语音。'
    elif reason in ('audio_processing_failed', 'transcription_failed', 'file_unavailable',
                    'file_access_denied', 'voice_no_speech'):
        uncertainty = '仅能确认记录中的现象；这些证据不足以确定更深层原因。'
        action = '根据失败阶段检查附件可访问性、音频有效性或转写服务；必要时补充文字。'
    else:
        uncertainty = '已确认记录中的检查或限制失败。'
        action = '修复对应权限、运行环境或附件限制后，再重新处理语音。'
    return {'status': 'failed', 'error': reason, 'diagnostic': {
        **failure_presentation(stage, checks),
        'stage': stage, 'attempts': attempts,
        'elapsed_seconds': round(max(0, elapsed), 3),
        'attempt_history': history, 'checks': checks or {},
        'investigation': {'finding': REASONS[reason], 'uncertainty': uncertainty,
                          'next_step': action},
    }}
