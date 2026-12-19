'Local job wrapper: python -m azimuthd.core.host.lifecycle.job_runner DB SID SUBJECT -- CMD ...'

import argparse
import json
import os
import subprocess
import tempfile
import time
from contextlib import closing

from azimuthd.core.events.bus.job_monitor import ExitProbePolicy, exited, proc, reconcile, validate
from azimuthd.core.events.bus.points import create, resolve


def tail(file):
    file.seek(max(0, file.tell() - 1500))
    value = file.read().decode(errors="ignore")
    # Never let optional diagnostics invalidate a known process exit.
    return "" if "activity.log" in value else value


def execute(cmd, *, env=None, cancel=None):
    start = time.monotonic()
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
        try:
            if cancel is None:
                rc = subprocess.run(cmd, stdin=subprocess.DEVNULL, stdout=out, stderr=err, env=env).returncode
            else:
                import signal
                with subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=out, stderr=err,
                                      env=env, start_new_session=True) as workload:
                    notified = False
                    while True:
                        try:
                            rc = workload.wait(timeout=1 if not notified else None)
                            break
                        except subprocess.TimeoutExpired:
                            if cancel() and workload.poll() is None:
                                try:
                                    os.killpg(workload.pid, signal.SIGTERM)
                                except ProcessLookupError:
                                    pass
                                notified = True
        except OSError as exc:
            err.write(str(exc).encode())
            rc = 127
        return dict(exit_code=rc, elapsed_seconds=time.monotonic() - start, summary=f"exit {rc}",
                    stdout_tail=tail(out), stderr_tail=tail(err), artifacts=[], log_path=None)


def run(store, owner, subject, cmd):
    instance = dict(pid=os.getpid(), start_time_ticks=proc(os.getpid())[1])
    point = create(store, owner, kind="job", subject=subject, monitor_instance=instance)
    payload = execute(cmd)
    return resolve(store, point["waitpoint_id"], token=point["callback_token"], event_id="exit",
                   subject=subject, type="job.completed" if payload["exit_code"] == 0 else "job.failed",
                   payload=payload, monitor_instance=instance)


def register(parser):
    import argparse

    submit = parser.add_parser("job", help="Run a local job and return its event handle").add_subparsers(
        dest="job_action", required=True).add_parser("submit")
    submit.add_argument("--request-key", required=True)
    submit.add_argument("--cancel-scope", choices=["managed", "detach"])
    submit.add_argument("--token")
    submit.add_argument("--api-url")
    submit.add_argument("argv", nargs=argparse.REMAINDER)
    submit.set_defaults(handler=submit_local, json=True)


def submit_local(args):
    import hashlib
    import secrets
    import sys
    from urllib.parse import urlsplit
    from uuid import uuid4
    from azimuthd.core.host.lifecycle.task_cli import get_result, TaskError
    from azimuthd.tools.process.environment import discard_env

    argv = args.argv[1:] if args.argv[:1] == ['--'] else args.argv
    if not argv:
        raise ValueError('expected argv after --')
    base = args.api_url or os.environ.get('AZIMUTH_TASK_API_URL') or 'http://127.0.0.1:18184'
    url = urlsplit(base)
    if (url.scheme not in {'http', 'https'} or not url.hostname or url.username or url.password
            or url.query or url.fragment or url.path not in {'', '/'}):
        raise ValueError('Invalid configured task API origin')
    secret = secrets.token_urlsafe(32)
    invocation_id = uuid4().hex
    # Start only a handshake helper; the actual argv stays in the submitting sandbox.
    # Closing the protected stdin pipe before release makes the helper exit with no workload.
    env = os.environ.copy()
    for key in ('AZIMUTH_TASK_TOKEN', 'AZIMUTH_SERVICE_TOKEN', 'AZIMUTH_SESSION_ID'):
        discard_env(env, key)
    proc_handle = subprocess.Popen([sys.executable, '-m', __name__, '--local-wrapper'],
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                   start_new_session=True, env=env)
    try:
        ready = json.loads(proc_handle.stdout.readline())
        body = dict(request_key=args.request_key, monitor_instance=ready, invocation_id=invocation_id,
                    command_digest=hashlib.sha256(json.dumps([os.getcwd(), argv]).encode()).hexdigest(),
                    callback_hash=hashlib.sha256(secret.encode()).hexdigest(), cancel_scope=args.cancel_scope)
        for attempt in range(3):
            try:
                receipt = get_result('/v1/jobs/local', base=base, token=args.token,
                                     method='POST', body=body, timeout=10)
                break
            except TaskError as exc:
                status = exc.data['http_status']
                if attempt == 2 or (status is not None and status not in (502, 503, 504)):
                    raise ValueError(exc.data['detail']) from None
        if receipt['launch']:
            workspace = receipt['workspace']
            proc_handle.stdin.write(json.dumps(dict(argv=argv, token=secret, base=base, workspace=workspace,
                                                    point=receipt, cancel_scope=args.cancel_scope)).encode() + b'\n')
            proc_handle.stdin.flush()
            if proc_handle.stdout.readline() != b'accepted\n':
                raise RuntimeError('job wrapper did not acknowledge launch')
        return {k:v for k,v in receipt.items() if k not in {'launch','workspace'}}
    finally:
        proc_handle.stdin.close()
        proc_handle.stdout.close()


def encode_outcome(body):
    from azimuthd.core.events.bus.job_monitor import OUTCOME_LIMIT

    def encode():
        return json.dumps(body, ensure_ascii=False, separators=(',', ':')).encode()

    encoded = encode()
    for field in ('stdout_tail', 'stderr_tail'):
        if len(encoded) <= OUTCOME_LIMIT:
            break
        tail = body['payload'].get(field, '')
        # Choose the largest suffix that fits the serialized envelope.
        lo, hi = 0, len(tail)
        while lo < hi:
            mid = (lo + hi + 1) // 2
            body['payload'][field] = tail[-mid:]
            if len(encode()) <= OUTCOME_LIMIT:
                lo = mid
            else:
                hi = mid - 1
        body['payload'][field] = tail[-lo:] if lo else ''
        encoded = encode()
    if len(encoded) > OUTCOME_LIMIT:
        raise ValueError('local_job_outcome_envelope_too_large')
    return encoded


def local_wrapper():
    import sys
    from azimuthd.core.events.bus.job_monitor import receipt_directory
    from urllib.error import HTTPError, URLError
    from urllib.parse import urlsplit
    from urllib.request import Request, ProxyHandler, build_opener
    from azimuthd.core.host.lifecycle.task_cli import NoRedirect
    from azimuthd.tools.process.environment import env_value

    instance = dict(pid=os.getpid(), start_time_ticks=proc(os.getpid())[1])
    print(json.dumps(instance), flush=True)
    raw = sys.stdin.buffer.readline()
    if not raw:
        return
    cfg = json.loads(raw)
    point = cfg['point']
    spool = receipt_directory(cfg['workspace'])
    opener = build_opener(ProxyHandler({}), NoRedirect())
    def request(path, method='GET', data=None, timeout=10):
        req = Request(cfg['base'].rstrip('/') + '/v1/' + path,
                      method=method, data=data, headers={'Content-Type': 'application/json'})
        req.add_unredirected_header('X-Callback-Token', cfg['token'])
        if env_value('AZIMUTH_TASK_HTTP_PROXY') == 'managed':
            proxy = urlsplit(os.environ.get('http_proxy') or os.environ.get('HTTP_PROXY') or '')
            if not proxy.netloc:
                raise OSError('native managed proxy is unavailable')
            req.set_proxy(proxy.netloc, proxy.scheme)
        return opener.open(req, timeout=timeout)

    requested = False
    def cancel():
        nonlocal requested
        try:
            with request('jobs/local/' + point['waitpoint_id'] + '/cancel', timeout=1) as response:
                requested = bool(json.load(response)['requested'])
        except (OSError, ValueError, KeyError):
            return False
        return requested

    print('accepted', flush=True)
    # Keep the caller's environment, working directory and permission profile.
    payload = execute(cfg['argv'], cancel=cancel if cfg.get('cancel_scope') == 'managed' else None)
    # Existing resolve rejects this host-internal filename anywhere in the body.
    if 'activity.log' in json.dumps(payload):
        payload.update(stdout_tail='', stderr_tail='')
    body = dict(event_id='exit', subject=point['subject'], payload=payload, monitor_instance=instance,
                type='job.completed' if payload['exit_code'] == 0 else 'job.cancelled' if requested else 'job.failed')
    data = encode_outcome(body)
    outcome = spool / (point['invocation_id'] + '.json')
    with tempfile.NamedTemporaryFile(dir=spool, delete=False) as tmp:
        tmp.write(data)
        tmp.flush()
        os.fsync(tmp.fileno())
    os.replace(tmp.name, outcome)
    fd = os.open(spool, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)

    for attempt in range(6):
        try:
            with request('waitpoints/' + point['waitpoint_id'] + '/resolve', 'POST', data):
                outcome.unlink(missing_ok=True)
                return
        except HTTPError as exc:
            if exc.code not in (502, 503, 504):
                return
        except (OSError, URLError):
            pass
        time.sleep(min(0.5 * 2**attempt, 8))


def main():
    from azimuthd.core.host.composition.ledger import Store

    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("db", "session", "subject"):
        parser.add_argument(arg)
    parser.add_argument("cmd", nargs="+")
    args = parser.parse_args()
    with closing(Store(args.db)) as store:
        print(json.dumps(run(store, store.session(args.session), args.subject, args.cmd)))


if __name__ == "__main__":
    import sys
    if sys.argv[1:] == ['--local-wrapper']:
        local_wrapper()
    else:
        main()
