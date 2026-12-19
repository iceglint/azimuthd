from __future__ import annotations

from azimuthd.core.edge.ports.paths import setting as deployment_setting
import sys as _entry_sys
from pathlib import Path as _EntryPath
# The GET-only child executes this stdlib-only file directly. It must not reload
# the entire Cortex generation (and wait on its checkout lock) on every retry.
if __name__=='__main__' and not __package__:
    _entry_sys.path.insert(0,str(_EntryPath(__file__).resolve().parents[5]))
if __name__=='__main__' and not __package__ and _entry_sys.argv[1:2] != ['--fetch-worker']:
    _entry_sys.path.insert(0,str(_EntryPath(__file__).resolve().parents[5]))
    from azimuthd.core.host.lifecycle.cli_entry import run
    run('azimuthd.surfaces.slack.product.models.model_catalog_watch')

from azimuthd.core.edge.ports import paths
import argparse
from concurrent.futures import ThreadPoolExecutor
import fcntl
import gzip
import http.client
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
import zlib


DEFAULT_CODEX = Path(paths.resolve_codex_executable())
DEFAULT_CATALOG_CONFIG = Path(paths.setting('CORTEX_CATALOG_CONFIG', paths.resolve_cortex_config_path()))
_STATE_DIR = Path(paths.setting('CORTEX_CATALOG_STATE_DIR',
                                paths.resolve_state_dir() / 'model-catalog-watch'))
DEFAULT_STATE = _STATE_DIR / 'state.json'
DEFAULT_LOCK = _STATE_DIR / 'watch.lock'
DEFAULT_GROUP_ID = int(deployment_setting('CORTEX_CATALOG_GROUP_ID', '0'))
DEFAULT_AUTH = paths.resolve_codex_home() / 'auth.json'
CATALOG_URL = 'https://chatgpt.com/backend-api/codex/models'
CATALOG_PROXY = deployment_setting('CORTEX_CATALOG_PROXY', '')
VERSION = 'catalog-read-v4'
# Keep the service's 75 s envelope: 40 s fetch (including version/backoff),
# 20 s order observation, 10 s notification, plus margin for local work.
FETCH_BUDGET = 40.0
VERSION_BUDGET = 16.0
VERSION_RETRY_DELAY = 0.25
RETRY_DELAYS = (0.25, 0.5)
MAX_BODY = 4 * 1024 * 1024


class CatalogReadError(RuntimeError):
    def __init__(self, diagnostic, retryable=False):
        self.diagnostic = diagnostic
        self.retryable = retryable
        super().__init__(diagnostic['stage'] + ': ' + diagnostic['error'])


def _read_catalog_once(version, timeout, progress=lambda _: None):
    """One GET, no state writes or downstream effects; errors contain metadata only."""
    detail = {'stage': 'auth', 'received_bytes': 0}
    try:
        config = (json.loads(DEFAULT_CATALOG_CONFIG.read_text(encoding='utf-8'))
                  if DEFAULT_CATALOG_CONFIG.is_file() else {})
        if ident := config.get('model_catalog_account'):
            from azimuthd.core.edge.ports.harness_registry import runtime_credentials
            data = runtime_credentials().host_account(config, ident, 'codex', native=True)
            tokens = json.loads(data)['tokens']
        else:
            tokens = json.loads(DEFAULT_AUTH.read_text(encoding='utf-8'))['tokens']
        request = urllib.request.Request(
            CATALOG_URL + '?client_version=' + version,
            headers={
                'Authorization': 'Bearer ' + tokens['access_token'],
                'ChatGPT-Account-Id': tokens['account_id'],
                'User-Agent': 'codex_cli_rs/' + version,
                'Accept': 'application/json',
                'Accept-Encoding': 'gzip',
            },
        )
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({'https': CATALOG_PROXY} if CATALOG_PROXY else None))
        detail['stage'] = 'open'
        progress(detail)
        with opener.open(request, timeout=timeout) as response:
            detail.update(stage='read', http_status=response.status)
            request_id = response.headers.get('x-request-id', '')
            if request_id and len(request_id) <= 128 and all(
                    c.isascii() and (c.isalnum() or c in '-_.') for c in request_id):
                detail['request_id'] = request_id
            if response.status != 200:
                raise CatalogReadError({**detail, 'error': 'http_status'},
                                       response.status in (408, 500, 502, 503, 504))
            encoding = response.headers.get('Content-Encoding', 'identity').strip().lower()
            if encoding not in ('gzip', 'identity'):
                raise CatalogReadError({**detail, 'error': 'unsupported_content_encoding'})
            detail['content_encoding'] = encoding
            length = response.headers.get('Content-Length')
            # http.client uses chunk framing, not Content-Length, when chunked.
            if length is not None and not getattr(response, 'chunked', False):
                if not length.isascii() or not length.isdigit():
                    raise CatalogReadError({**detail, 'error': 'invalid_length'}, True)
                normalized_length = length.lstrip('0') or '0'
                declared = (MAX_BODY + 1 if len(normalized_length) > len(str(MAX_BODY))
                            else int(normalized_length))
                detail['declared_bytes'] = min(declared, MAX_BODY + 1)
                if declared > MAX_BODY:
                    raise CatalogReadError({**detail, 'error': 'body_too_large'})
            progress(detail)
            chunks = []
            while True:
                chunk = response.read1(min(65536, MAX_BODY + 1 - detail['received_bytes']))
                if not chunk:
                    break
                chunks.append(chunk)
                detail['received_bytes'] += len(chunk)
                progress(detail)
                if detail['received_bytes'] > MAX_BODY:
                    raise CatalogReadError({**detail, 'error': 'body_too_large'})
            if ('declared_bytes' in detail and
                    detail['declared_bytes'] != detail['received_bytes']):
                raise CatalogReadError({**detail, 'error': 'incomplete_body'}, True)
        body = b''.join(chunks)
        if encoding == 'gzip':
            detail['stage'] = 'decode'
            # Content-Length and received_bytes describe the encoded response.
            # Apply the existing catalog limit again to the decoded JSON.
            try:
                with gzip.GzipFile(fileobj=io.BytesIO(body)) as compressed:
                    body = compressed.read(MAX_BODY + 1)
            except (OSError, EOFError, zlib.error):
                raise CatalogReadError({**detail, 'error': 'invalid_gzip'}, True) from None
            if len(body) > MAX_BODY:
                raise CatalogReadError({**detail, 'error': 'body_too_large'})
        detail.update(stage='json', decoded_bytes=len(body))
        payload = json.loads(body)
        detail['stage'] = 'schema'
        _visible_models(payload)
        detail.update(stage='complete', ok=True)
        return payload, detail
    except CatalogReadError:
        raise
    except urllib.error.HTTPError as exc:
        exc.close()
        raise CatalogReadError({**detail, 'error': 'http_status', 'http_status': exc.code},
                               exc.code in (408, 500, 502, 503, 504)) from None
    except http.client.IncompleteRead as exc:
        detail['received_bytes'] += len(exc.partial)
        raise CatalogReadError({**detail, 'error': 'incomplete_body'}, True) from None
    except (OSError, urllib.error.URLError, http.client.HTTPException) as exc:
        raise CatalogReadError({**detail, 'error': type(exc).__name__},
                               detail['stage'] in ('open', 'read')) from None
    except (ValueError, KeyError, TypeError) as exc:
        raise CatalogReadError({**detail, 'error': type(exc).__name__},
                               detail['stage'] == 'json') from None


def _last_worker_progress(stderr):
    if isinstance(stderr, bytes):
        stderr = stderr.decode('utf-8', errors='replace')
    for line in reversed((stderr or '').splitlines()):
        try:
            return json.loads(line)
        except ValueError:
            continue
    return {'stage': 'worker'}


def _run_catalog_worker(version, timeout):
    # run() kills and waits for this GET-only process on deadline; no lingering
    # request threads, body logs, credentials in argv or side-effect retries.
    return subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), '--fetch-worker', version,
         '--fetch-timeout', str(timeout)],
        capture_output=True, text=True, timeout=timeout,
    )


def _run_version(codex, timeout):
    # The installed CLI wrapper starts a Node launcher and a native child.
    # Isolate that tree so a timed-out attempt cannot compete with its retry.
    deadline = time.monotonic() + timeout
    with subprocess.Popen([str(codex), '--version'], stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, text=True, start_new_session=True) as process:
        try:
            stdout, _ = process.communicate(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()
            raise
        return process.returncode, stdout


def _read_version(codex, deadline, diagnostics):
    attempts = diagnostics['version_attempts'] = []
    for attempt in (1, 2):
        started = time.monotonic()
        remaining = deadline - started
        timeout = (remaining - VERSION_RETRY_DELAY) / 2 if attempt == 1 else remaining
        if timeout <= 0:
            break
        detail = {'stage': 'version', 'attempt': attempt, 'timeout_seconds': round(timeout, 3)}
        try:
            exit_code, stdout = _run_version(codex, timeout)
            if exit_code != 0:
                detail.update(error='nonzero_exit', exit_code=exit_code)
            else:
                version = stdout.strip().removeprefix('codex-cli ')
                if not version or any(c not in '0123456789abcdefghijklmnopqrstuvwxyz.-' for c in version):
                    detail['error'] = 'invalid_version'
        except (OSError, subprocess.TimeoutExpired, UnicodeError) as exc:
            detail['error'] = type(exc).__name__
        detail.update(ok='error' not in detail, elapsed_seconds=round(time.monotonic() - started, 3))
        attempts.append(detail)
        if detail['ok']:
            return version
        if (detail['error'] != 'TimeoutExpired' or attempt == 2
                or deadline - time.monotonic() <= VERSION_RETRY_DELAY):
            break
        time.sleep(VERSION_RETRY_DELAY)
    raise CatalogReadError(attempts[-1] if attempts else
                           {'stage': 'version', 'error': 'version_deadline'})


def read_remote_catalog(codex: Path = DEFAULT_CODEX, diagnostics=None) -> dict:
    # debug models can exit successfully with the bundled catalog after a
    # failed refresh. Only an actual remote response may advance our baseline.
    started = time.monotonic()
    deadline = started + FETCH_BUDGET
    diagnostics = diagnostics if diagnostics is not None else {}
    diagnostics.update(budget_seconds=FETCH_BUDGET, attempts=[])
    version_deadline = min(deadline, started + VERSION_BUDGET)
    try:
        version = _read_version(codex, version_deadline, diagnostics)
    except CatalogReadError:
        diagnostics['elapsed_seconds'] = round(time.monotonic() - started, 3)
        raise
    diagnostics['codex_version'] = version
    max_attempts = len(RETRY_DELAYS) + 1
    for attempt in range(1, max_attempts + 1):
        attempt_started = time.monotonic()
        # Reserve backoffs and share remaining time across all unused attempts.
        # A fast failure leaves its unspent time available to later connections.
        available = deadline - attempt_started - sum(RETRY_DELAYS[attempt - 1:])
        if available <= 0:
            break
        timeout = available / (max_attempts - attempt + 1)
        try:
            result = _run_catalog_worker(version, timeout)
            reply = json.loads(result.stdout)
            detail = reply['diagnostic']
            if result.returncode or not reply.get('ok'):
                raise CatalogReadError(detail, reply.get('retryable', False))
            payload = reply['payload']
            _visible_models(payload)
        except subprocess.TimeoutExpired as exc:
            detail = {**_last_worker_progress(exc.stderr), 'error': 'attempt_deadline'}
            error = CatalogReadError(detail, True)
        except CatalogReadError as exc:
            detail, error = exc.diagnostic, exc
        except (OSError, ValueError, KeyError, TypeError) as exc:
            detail = {'stage': 'worker', 'error': type(exc).__name__}
            error = CatalogReadError(detail)
        else:
            diagnostics['attempts'].append({**detail, 'attempt': attempt,
                'timeout_seconds': round(timeout, 3),
                'elapsed_seconds': round(time.monotonic() - attempt_started, 3)})
            diagnostics['elapsed_seconds'] = round(time.monotonic() - started, 3)
            return payload
        diagnostics['attempts'].append({**detail, 'attempt': attempt, 'ok': False,
            'timeout_seconds': round(timeout, 3),
            'elapsed_seconds': round(time.monotonic() - attempt_started, 3)})
        if not error.retryable or attempt == max_attempts:
            break
        delay = RETRY_DELAYS[attempt - 1]
        if deadline - time.monotonic() <= delay:
            break
        time.sleep(delay)
    diagnostics['elapsed_seconds'] = round(time.monotonic() - started, 3)
    diagnostics['budget_exhausted'] = time.monotonic() >= deadline
    raise CatalogReadError(diagnostics['attempts'][-1] if diagnostics['attempts'] else
                           {'stage': 'worker', 'error': 'fetch_deadline'})


def fetch_catalog(codex: Path = DEFAULT_CODEX, diagnostics=None) -> list[dict[str, str]]:
    payload = (read_remote_catalog(codex) if diagnostics is None else
               read_remote_catalog(codex, diagnostics))
    return _visible_models(payload)


def _visible_models(payload):
    if not isinstance(payload, dict):
        raise ValueError('model catalog is not an object')
    models = payload.get("models")
    if not isinstance(models, list):
        raise ValueError("model catalog has no models list")
    visible: list[dict[str, str]] = []
    seen = set()
    for model in models:
        if not isinstance(model, dict) or model.get('visibility') not in ('list', 'hide'):
            raise ValueError('invalid model catalog entry')
        if model.get("visibility") != "list":
            continue
        slug = model.get("slug")
        display_name = model.get("display_name")
        if not isinstance(slug, str) or not slug:
            raise ValueError("visible model has no slug")
        if slug in seen:
            raise ValueError('duplicate visible model')
        seen.add(slug)
        visible.append(
            {
                **{k: model.get(k) for k in ("description", "supported_reasoning_levels", "default_reasoning_level", "context_window", "input_modalities")},
                "slug": slug,
                "display_name": display_name
                if isinstance(display_name, str) and display_name
                else slug,
            }
        )
    visible.sort(key=lambda item: item["slug"])
    if not visible:
        raise ValueError("visible model catalog is empty")
    return visible


def render(models: list[dict[str, str]], previous: list[dict[str, str]] | None) -> str:
    current_slugs = {item["slug"] for item in models}
    previous_slugs = {item["slug"] for item in previous or []}
    lines = ["Codex 当前可用模型列表："]
    lines.extend(
        f"{index}）{item['slug']}（{item['display_name']}）"
        for index, item in enumerate(models, 1)
    )
    if previous is None:
        lines.append("这是首次基线。后续仅在列表变化时推送。")
    else:
        added = sorted(current_slugs - previous_slugs)
        removed = sorted(previous_slugs - current_slugs)
        if added:
            lines.append("新增：" + "、".join(added))
        if removed:
            lines.append("移除：" + "、".join(removed))
    return "\n".join(lines)


def save_state(path: Path, state: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8") as output:
        json.dump(state, output, ensure_ascii=False, indent=2)
        output.flush()
        os.fsync(output.fileno())
    os.replace(temporary, path)


def fetch_custom_models(name):
    from azimuthd.core.policy.models.model_selection import MODEL_NAME, fetch_provider_model_items
    from azimuthd.core.policy.models.surface_harness import provider

    items = fetch_provider_model_items({}, os.environ, provider(name), timeout=5)
    ids = [item.get('id') if isinstance(item, dict) else None for item in items]
    if not all(isinstance(model, str) and MODEL_NAME.fullmatch(model) for model in ids):
        raise ValueError('invalid custom provider model ID')
    return sorted(set(ids))


def observe_custom_models(path, fetch):
    """Track IDs advertised by /models, not endpoint-specific execution health."""
    before = json.loads(path.read_text(encoding='utf-8')) if path.exists() else None
    models = fetch()
    previous = before['models'] if before is not None else []
    added, removed = sorted(set(models) - set(previous)), sorted(set(previous) - set(models))
    outcome = 'baseline' if before is None else 'changed' if added or removed else 'unchanged'
    delta = {'added': added, 'removed': removed, 'checked_at': time.time()}
    save_state(path, {'models': models, 'checked_at': delta['checked_at'],
                      'last_change': delta if outcome != 'unchanged' else before['last_change']})
    return {'outcome': outcome, 'count': len(models), **delta}


def report_custom_models(path, name):
    try:
        result = observe_custom_models(path, lambda: fetch_custom_models(name))
    except Exception as exc:
        result = {'outcome': 'unavailable', 'error': type(exc).__name__}
        if isinstance(exc, urllib.error.HTTPError):
            result['http_status'] = exc.code
            exc.close()
    print(json.dumps({'provider': name, 'catalog': result}), flush=True)
    return result['outcome'] != 'unavailable'


def send(message: str, group_id: int, config_path: Path = DEFAULT_CATALOG_CONFIG) -> dict:
    config = json.loads(config_path.read_text(encoding="utf-8"))
    target = {"type": "group", "id": group_id}
    payload = json.dumps(
        {"target": target, "message": message}, ensure_ascii=False
    ).encode("utf-8")
    request = urllib.request.Request(
        config["qqbot_base_url"].rstrip("/") + "/api/outbound/send",
        data=payload,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.load(response)


def run(
    state_path: Path = DEFAULT_STATE,
    lock_path: Path = DEFAULT_LOCK,
    group_id: int = DEFAULT_GROUP_ID,
    fetcher=fetch_catalog,
    sender=send,
    observer=None,
    results=None,
) -> str:
    results = results if results is not None else {}
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        previous_state = (
            json.loads(state_path.read_text(encoding="utf-8"))
            if state_path.exists()
            else None
        )
        previous = previous_state.get("models") if isinstance(previous_state, dict) else None
        catalog = fetcher()
        errors = []
        try:
            results['notify'] = notify_catalog(catalog, previous, state_path, group_id, sender)
        except Exception as exc:
            results['notify'] = {'error': type(exc).__name__}
            errors.append(exc)
        if observer is not None:
            try:
                results['observe'] = observer(catalog)
            except Exception as exc:
                results['observe'] = {'error': type(exc).__name__}
                errors.append(exc)
        if len(errors) == 2:
            raise ExceptionGroup('QQ notification and model order observation failed', errors)
        if errors:
            raise errors[0]
        return results['notify']['outcome']


def notify_catalog(catalog, previous, state_path, group_id, sender):
    models = [{"slug": m["slug"], "display_name": m["display_name"]} for m in catalog]
    if previous == models:
        return {'outcome': 'unchanged'}
    receipt = sender(render(models, previous), group_id)
    target = {"type": "group", "id": group_id}
    confirmed = (
        receipt.get("status") == "ok"
        and receipt.get("outcome") == "confirmed"
        and receipt.get("target") == target
        and bool(receipt.get("message_id"))
    )
    if not confirmed:
        raise RuntimeError("QQ delivery was not confirmed")
    save_state(state_path, {"models": models})
    return {'outcome': 'confirmed', 'message_id': receipt['message_id']}


def observe_catalog(catalog):
    from azimuthd.surfaces.slack.product.models.model_order import observe_active
    return observe_active(catalog)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--group-id", type=int, default=DEFAULT_GROUP_ID)
    parser.add_argument("--state", type=Path, default=DEFAULT_STATE)
    parser.add_argument("--lock", type=Path, default=DEFAULT_LOCK)
    parser.add_argument('--fetch-worker')
    parser.add_argument('--fetch-timeout', type=float, default=FETCH_BUDGET)
    parser.add_argument('--custom-provider-only', metavar='NAME',
                        help='Check a configured provider /models and record drift without sending messages')
    args = parser.parse_args()
    if args.fetch_worker:
        def progress(detail):
            print(json.dumps(detail), file=sys.stderr, flush=True)
        try:
            payload, detail = _read_catalog_once(args.fetch_worker, args.fetch_timeout, progress)
            print(json.dumps({'ok': True, 'payload': payload, 'diagnostic': detail}))
            return 0
        except CatalogReadError as exc:
            print(json.dumps({'ok': False, 'diagnostic': exc.diagnostic,
                              'retryable': exc.retryable}))
            return 1
    from azimuthd.core.policy.models.surface_harness import definition, definitions

    def observe(name):
        if definition(name) is None:
            raise ValueError('expected a configured custom provider')
        return report_custom_models(args.state.with_name(f'provider-{name}.json'), name)

    if args.custom_provider_only:
        return 0 if observe(args.custom_provider_only) else 1
    names = [name for name in definitions() if (definition(name) or {}).get('watch_models')]
    if not names:
        return run_codex_check(args)
    with ThreadPoolExecutor(max_workers=1) as checks:
        for name in names:
            checks.submit(observe, name)
        return run_codex_check(args)


def run_codex_check(args):
    health = args.state.with_name("health.json")
    diagnostics = {}
    results = {}
    try:
        outcome = run(state_path=args.state, lock_path=args.lock, group_id=args.group_id,
                      fetcher=lambda: fetch_catalog(diagnostics=diagnostics),
                      observer=observe_catalog, sender=send, results=results)
    except Exception as exc:
        stages = [stage for stage, value in results.items() if isinstance(value, dict) and 'error' in value]
        stage, error = '+'.join(stages) or 'catalog', type(exc).__name__
        if isinstance(exc, CatalogReadError):
            diagnostics['failure'] = exc.diagnostic
            stage, error = exc.diagnostic['stage'], exc.diagnostic['error']
        save_state(health, {'ok': False, 'checked_at': time.time(),
            'component_version': VERSION, 'error': error,
            'stage': stage, 'catalog': diagnostics, **results})
        raise
    save_state(health, {'ok': True, 'checked_at': time.time(), 'outcome': outcome,
        'component_version': VERSION, 'catalog': diagnostics, **results})
    print(json.dumps({"outcome": outcome, **results}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
