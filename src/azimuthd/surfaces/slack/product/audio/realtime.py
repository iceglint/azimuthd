"""Observe the existing client's audit stream, without a second queue reader.

Used only inside the dedicated, sequential audio worker. The shared controller
source and QQ processes are unchanged; never persist event bodies or speech.
"""
from contextlib import contextmanager


REALTIME_VALUES = {
    'realtime_event': {'error', 'closed'},
    'realtime_close_reason': {'transport_closed', 'requested', 'unknown'},
    'realtime_error_class': {'authentication', 'rate_limited', 'remote_server',
                             'timeout', 'connection', 'unclassified'},
}
REALTIME_FLAGS = ('realtime_started', 'realtime_sdp_received')


def retain(details):
    result = {k: v for k, v in details.items() if k in REALTIME_VALUES
              and isinstance(v, str) and v in REALTIME_VALUES[k]}
    result.update({k: details[k] for k in REALTIME_FLAGS if type(details.get(k)) is bool})
    return result


class RealtimeEvidence:
    def __init__(self):
        self.details = {'realtime_started': False, 'realtime_sdp_received': False}
        self.terminal = False

    def observe(self, direction, message):
        if direction != 'server':
            return
        method = message.get('method')
        if method == 'thread/realtime/started':
            self.details['realtime_started'] = True
        elif method == 'thread/realtime/sdp':
            self.details['realtime_sdp_received'] = True
        elif method in ('thread/realtime/closed', 'thread/realtime/error') and not self.terminal:
            # Keep the first terminal event, not the cleanup's requested stop.
            self.terminal = True
            params = message.get('params') or {}
            self.details['realtime_event'] = method.rsplit('/', 1)[1]
            if method.endswith('/closed'):
                reason = params.get('reason')
                self.details['realtime_close_reason'] = (
                    reason if reason in ('transport_closed', 'requested') else 'unknown')
            else:
                # Match fixed categories in memory; never retain arbitrary remote
                # messages, IDs, SDP, credentials, URLs or transcript content.
                text = str(params.get('message', params.get('error', ''))).lower()
                category = ('authentication' if any(x in text for x in ('unauthorized', '401', '403'))
                            else 'rate_limited' if any(x in text for x in (
                                'rate limit', '429', 'usagelimitexceeded',
                                'usage limit', 'insufficient_quota', 'quota'))
                            else 'remote_server' if any(x in text for x in ('500', '502', '503', 'server error'))
                            else 'timeout' if 'timeout' in text or 'timed out' in text
                            else 'connection' if any(x in text for x in ('connection', 'transport', 'websocket'))
                            else 'unclassified')
                self.details['realtime_error_class'] = category


@contextmanager
def observe_realtime():
    from azimuthd.core.edge.ports.harness_registry import voice_runtime
    voice = voice_runtime().transcription
    original = voice.AsyncJsonlAppServer
    evidence = RealtimeEvidence()

    class ObservedServer(original):
        def __init__(self, *args, **kwargs):
            previous = kwargs.get('audit')

            def audit(direction, message):
                evidence.observe(direction, message)
                if previous:
                    previous(direction, message)

            kwargs['audit'] = audit
            super().__init__(*args, **kwargs)

    voice.AsyncJsonlAppServer = ObservedServer
    try:
        yield evidence.details
    finally:
        voice.AsyncJsonlAppServer = original
