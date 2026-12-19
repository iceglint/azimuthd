"""Observe a live retry episode without reporting recovered transient failures."""
import asyncio
import logging
import math
import httpx


log = logging.getLogger(__name__)
# Existing activity read timeout: two server keepalive periods. Both the
# stream and its presentation sink use this same recovery observation window.
DEFAULT_RETRY_GRACE_SECONDS = 30.0
RETRY_INITIAL_SECONDS = 1


def retryable_transport(error):
    """Transient HTTP transport failures, not local protocol/configuration bugs."""
    if isinstance(error, (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError,
                          ConnectionError)):
        # httpcore surfaces a dropped socket as httpx.ReadError/WriteError, but
        # a caller may still see the underlying BrokenPipe/Reset/Aborted error.
        return True
    if isinstance(error, httpx.HTTPStatusError):
        return error.response.status_code in (408, 429) or error.response.status_code >= 500
    return False


def transport_error_name(code):
    """Classify a recorded exception type name (e.g. an incident code) as transport."""
    import builtins
    error_type = getattr(httpx, str(code or ''), None) or getattr(builtins, str(code or ''), None)
    return isinstance(error_type, type) and issubclass(error_type, (httpx.TransportError, ConnectionError))


class RetryObserver:
    """One bounded live outage, reset only after the operation succeeds."""

    def __init__(self, grace_seconds, on_error, on_recovered, stop, *, label='Activity stream'):
        self.grace = float(grace_seconds)
        if not math.isfinite(self.grace) or self.grace < 0:
            raise ValueError('retry grace seconds must be finite and nonnegative')
        self.on_error, self.on_recovered = on_error, on_recovered
        self.stop, self.label = stop, label
        self.loop = asyncio.get_running_loop()
        self.started = None
        self.attempts = 0
        self.latest = None
        self.reported = None
        self.timer = None

    def failed(self, error, *, retryable):
        self.attempts += 1
        self.latest = error
        if self.started is None:
            self.started = self.loop.time()
            if retryable:
                log.warning('%s reconnecting: %s: %s; grace=%.1fs',
                            self.label, type(error).__name__, error, self.grace)
                self.timer = self.loop.call_later(self.grace, self._report)
        if not retryable or self.reported is not None:
            self._report()

    def _report(self):
        self.close()
        if self.stop.is_set():
            return
        error = self.latest
        signature = (type(error).__name__, str(error))
        if signature != self.reported:
            self.reported = signature
            log.error('%s unavailable: %s: %s; failed_attempts=%d elapsed=%.1fs',
                      self.label, *signature, self.attempts, self.loop.time() - self.started)
            if self.on_error:
                self.on_error(error)

    def applied(self):
        if self.started is not None:
            log.info('%s applied after reconnect: failed_attempts=%d elapsed=%.1fs',
                     self.label, self.attempts, self.loop.time() - self.started)
        self._reset()
        if self.on_recovered:
            self.on_recovered()

    def _reset(self):
        self.close()
        self.started = None
        self.attempts = 0
        self.latest = self.reported = None

    def close(self):
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None
