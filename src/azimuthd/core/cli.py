"""Local operations entry; development, service activation, deploy and resilient send."""
from __future__ import annotations

import argparse
import sys
import asyncio
from dataclasses import asdict
import json
import os
from pathlib import Path
import subprocess
import time
import urllib.error
import urllib.request
import urllib.parse
import uuid


from .platform_registry import activate, adapters, lifecycle, names as surface_names


def deployment_values(config, name):
    return tuple(value for spec in lifecycle('deployment', config) for value in spec.get(name, ()))


def deployment_mapping(config, name):
    return {key: value for spec in lifecycle('deployment', config) for key, value in spec.get(name, {}).items()}


ALL_SYSTEMD_UNITS = (*deployment_values({}, 'source_units'), 'cortex-message.service',
                     'cortex-workers.service', *deployment_values({}, 'host_units'))


def _load_pinned_config(config_path: Path) -> dict:
    from .runtime.daemon import load_config
    return load_config(config_path)


def _single_task_api_request(
    base_url: str, token: str, method: str, path: str, body: dict | None = None, *, timeout: float = 10.0
) -> tuple[int, dict]:
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    headers = {"X-Cortex-Task": token, **({"Content-Type": "application/json"} if data is not None else {})}
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    req = urllib.request.Request(base_url.rstrip("/") + path, data=data, headers=headers, method=method)
    if env_value("AZIMUTH_TASK_HTTP_PROXY") == "managed":
        # Native sandbox networking replaces the proxy environment per terminal
        # command. Bind it explicitly, ignoring inherited NO_PROXY for loopback;
        # private/default callers continue direct transport.
        proxy = os.environ.get("http_proxy") or os.environ.get("HTTP_PROXY")
        if not proxy:
            raise RuntimeError("native managed proxy is unavailable")
        parsed = urllib.parse.urlsplit(proxy)
        req.set_proxy(parsed.netloc, parsed.scheme)
    try:
        with opener.open(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, (json.loads(raw) if raw else {"detail": raw})
        except Exception:
            return exc.code, {"detail": raw}


def task_api_request_json(
    *, api_url: str, token: str, method: str, path: str, payload: dict | None = None,
    max_wait_seconds: float = 30.0, backoff_base: float = 0.5, backoff_cap: float = 5.0,
) -> tuple[int, dict]:
    base = api_url.rstrip("/")
    deadline = time.monotonic() + max(1.0, max_wait_seconds)
    attempt = 0
    while True:
        attempt += 1
        try:
            status, body = _single_task_api_request(base, token, method, path, payload)
            if status not in (502, 503, 504) or time.monotonic() >= deadline:
                return status, body
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as exc:
            if time.monotonic() >= deadline:
                raise RuntimeError(f"{method} {path} unreachable after {attempt} attempts: {exc}") from exc
        time.sleep(min(backoff_cap, backoff_base * (2 ** min(attempt - 1, 4))))


def resilient_send(
    *, api_url: str, token: str, payload: dict, wait_confirm: bool = True, max_wait_seconds: float = 60.0
) -> dict:
    base = api_url.rstrip("/")
    req_payload = {**payload}
    req_payload.setdefault("request_key", "send-" + uuid.uuid4().hex)
    deadline = time.monotonic() + max(1.0, max_wait_seconds)
    status, accepted = task_api_request_json(
        api_url=base, token=token, method="POST", path="/cortex/v1/send",
        payload=req_payload, max_wait_seconds=max_wait_seconds,
    )
    if status not in (200, 202):
        raise RuntimeError(f"POST /cortex/v1/send failed ({status}): {json.dumps(accepted, ensure_ascii=False)}")
    if not wait_confirm:
        return accepted
    delivery_id = accepted["delivery_id"]
    while True:
        try:
            status, st = _single_task_api_request(base, token, "GET", f"/cortex/v1/status/{delivery_id}")
            if status == 200 and st.get("state") in ("delivered", "delivery_failed", "failed"):
                return st
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError):
            pass
        if time.monotonic() >= deadline:
            return {"delivery_id": delivery_id, "state": "wait_timeout", "accepted": accepted}
        time.sleep(0.5)


async def _retire_old_idle_workers(config: dict, target_commit: str) -> dict:
    from .runtime.pool import WorkerPool
    from .store import Store

    state_dir = Path(config["state_dir"])
    db_path = config.get("db_path") or config["db"]
    store = Store(db_path)
    try:
        pool = WorkerPool(
            config["checkout"],
            state_dir,
            config.get("python") or config.get("worker_python"),
            store=store,
            idle_seconds=config.get("worker_idle_seconds", 600),
        )
        try:
            retired = sorted(await pool.retire_idle(generation=target_commit))
        finally:
            await pool.detach()
        return {"retired_sessions": retired, "count": len(retired)}
    finally:
        store.close()


def _http_get_json(url: str, timeout: float = 5.0) -> dict | None:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(urllib.request.Request(url), timeout=timeout) as resp:
            if resp.status == 200:
                return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None
    return None


def _http_post_json(url: str, timeout: float = 5.0, payload=None, headers=None) -> dict | None:
    from .task_mcp import NoRedirect
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
    try:
        req = urllib.request.Request(url, data=json.dumps(payload or {}).encode(), headers={"Content-Type": "application/json", **(headers or {})}, method="POST")
        with opener.open(req, timeout=timeout) as resp:
            if resp.status in (200, 202):
                return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None
    return None


def unit_runtime(unit):
    proc = subprocess.run(['systemctl', 'show', unit, '-p', 'ActiveState', '-p', 'MainPID',
                           '-p', 'SubState', '-p', 'Job', '-p', 'ExecMainStartTimestampMonotonic'],
                          capture_output=True, text=True, check=True)
    return dict(line.split('=', 1) for line in proc.stdout.splitlines() if '=' in line)


def unit_health(config, unit):
    bind = config.get('bind') or f"{config.get('host', '127.0.0.1')}:{config.get('port', 18184)}"
    urls = {
        'cortex-message.service': f'http://{bind}/health',
        **deployment_mapping(config, 'http_health'),
    }
    if unit in urls:
        return _http_get_json(urls[unit], timeout=config.get('health_probe_timeout', 5)) or {}
    name = unit.removeprefix('cortex-').removesuffix('.service')
    return json.loads(Path(config.get('auxiliary_units', {}).get(unit, {}).get('health_file') or
                           Path(config['state_dir']) / (name + '-health.json')).read_text())


def managed_units(config):
    from .runtime.admin import retired_units
    retired = set(retired_units(config))
    return (*ALL_SYSTEMD_UNITS, *(unit for unit in config.get('auxiliary_units', {}) if unit not in retired))


def unit_changed(config, unit, old_commit, target_commit):
    from .runtime.generation import dependencies_changed
    from .runtime.daemon import unit_entries
    if old_commit == target_commit:
        return False
    if not old_commit or not config.get('checkout'):
        return True
    entries = unit_entries(unit, config)
    if unit == 'cortex-workers.service' and (spec := config.get('unified_scheduler')):
        from .platform_registry import extension_modules
        from .scheduling.unified import scheduler_platforms
        # The daemon pins lazy imports too. An unchanged dispatcher can still
        # be running an obsolete adapter callback unless it rolls with it.
        entries += extension_modules(scheduler_platforms(spec))
    return dependencies_changed(str(Path(config['checkout']).resolve()), str(Path(config['state_dir']).resolve()),
                                old_commit, target_commit, entries)


def verify_units(config, target_commit, *, timeout=25, restarting=(), units=None):
    """Running generation equality OR a proven unchanged dependency closure."""
    deadline = time.monotonic() + timeout; results = {}
    selected = tuple(units) if units is not None else managed_units(config)
    while True:
        for unit in selected:
            try:
                runtime = unit_runtime(unit); health = unit_health(config, unit)
                http_unit = unit == 'cortex-message.service' or unit in deployment_mapping(config, 'http_health')
                stamp = health.get('heartbeat', health.get('updated_at', 0))
                fresh = http_unit or 0 <= time.time() - stamp < 30
                functional = bool(health.get('ok') or health.get('status') == 'ok' or health.get('running'))
                if unit == 'cortex-message.service':
                    functional = bool(health.get('background_loops')) and all(health['background_loops'].values())
                commit = (health.get('loaded_generation') or {}).get('git_commit')
                same_pid = int(runtime.get('MainPID') or 0) == health.get('pid') and health.get('pid', 0) > 0
                unchanged = not unit_changed(config, unit, commit, target_commit)
                draining = unit in restarting and runtime.get('ActiveState') == 'deactivating'
                version_ok = unchanged or (unit in restarting and commit == target_commit)
                ok = (runtime.get('ActiveState') == 'active' and same_pid and fresh and functional and version_ok) or draining
                status = 'draining_to_target' if draining else 'restarted' if unit in restarting and commit == target_commit else 'unchanged_valid'
                results[unit] = {'ok': ok, 'status': status if ok else 'unhealthy', 'pid': health.get('pid'),
                    'git_commit': commit, 'closure_changed': not unchanged, 'fresh': fresh,
                    'functional': functional, 'runtime': runtime}
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                results[unit] = {'ok': False, 'error': str(exc)}
        if config.get('router_config') and units is None:
            health = _http_get_json(config.get('api_base_url', 'http://127.0.0.1:18184') + '/_router/health', timeout=1) or {}
            runtime = unit_runtime('cortex-router.service')
            results['cortex-router.service'] = {'ok': bool(health.get('ok') and runtime.get('ActiveState') == 'active'
                and int(runtime.get('MainPID') or 0) == health.get('pid')), 'pid': health.get('pid'), 'routes': health.get('routes')}
        if all(value['ok'] for value in results.values()) or time.monotonic() >= deadline:
            return results
        time.sleep(.5)


def _restart(unit, *, background=False):
    argv = ['sudo', '-n', 'systemctl', 'restart']
    if background: argv.append('--no-block')
    proc = subprocess.run([*argv, unit], capture_output=True, text=True)
    if proc.returncode:
        raise RuntimeError(f'systemctl restart {unit} failed: {proc.stderr.strip()}')


def run_deploy(args) -> dict:
    """Serialize a full rollout, but hold checkout.lock only for source switch.

    Old processes have memory images, so neither a long drain nor a healthy
    unchanged process needs to pin the mutable runtime worktree.
    """
    import fcntl
    config = json.loads(args.config.read_text(encoding='utf-8'))
    state_dir = Path(config['state_dir']); state_dir.mkdir(parents=True, exist_ok=True)
    with (state_dir / 'deploy.lock').open('a+b') as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        return _deploy_locked(args, config)


def _check_release_gate_bootstrap(checkout, runtime_base, target_commit):
    """The pre-gate runner can deploy only the audited bootstrap commit.

    The candidate deployer runs under the normal deployment lock, with the
    actual post-merge target. The pin is inert once present in runtime history.
    """
    pin_file = checkout.state_dir / 'release-gate-bootstrap'
    try:
        pinned = pin_file.read_text(encoding='ascii').strip()
    except FileNotFoundError:
        return
    resolved = checkout.git('rev-parse', '--verify', pinned + '^{commit}').stdout.strip()
    if pinned != resolved:
        raise RuntimeError('invalid release gate bootstrap commit')
    if target_commit == pinned:
        return
    is_installed = checkout.git('merge-base', '--is-ancestor', pinned, runtime_base, check=False)
    if is_installed.returncode:
        raise RuntimeError('release gate bootstrap requires exactly audited commit ' + pinned
                           + '; candidate=' + target_commit)


def _deploy_locked(args, config):
    from .runtime.admin import watchdog_source_status
    from .runtime.generation import Checkout
    checkout = Checkout(config['checkout'], config['state_dir'])
    developer = Checkout(config.get('developer_checkout') or config['checkout'], config['state_dir'])
    runtime_base = checkout.generation()
    expected_base = getattr(args, 'expected_base', None)
    if expected_base is not None:
        expected_base = checkout.git('rev-parse', '--verify', expected_base + '^{commit}').stdout.strip()
        if runtime_base != expected_base:
            raise RuntimeError('deployment base advanced; expected=' + expected_base + '; actual=' + runtime_base
                               + '; integrate the new runtime changes and verify their affected scope')
    ref = getattr(args, 'ref', None) or getattr(args, 'commit', None) or 'HEAD'
    target_commit = developer.git('rev-parse', '--verify', ref + '^{commit}').stdout.strip()
    _check_release_gate_bootstrap(checkout, runtime_base, target_commit)
    watchdog_bootstrap = watchdog_source_status(developer, target_commit)
    if watchdog_bootstrap['state'] == 'drifted':
        print('WARNING: independent Watchdog differs from deployment target; verify with '
              'azimuthd.core.runtime.admin check-watchdog and refresh via prepare-watchdog when intended.',
              file=sys.stderr)
    units = managed_units(config)
    before = {}
    for unit in units:
        try:health = unit_health(config, unit)
        except (OSError,ValueError):health = {}
        before[unit] = (health.get('loaded_generation') or {}).get('git_commit')
    affected = [unit for unit in units if unit_changed(config, unit, before[unit], target_commit)]
    requested = set()
    for item in getattr(args, 'restart', ()):
        unit = item if item.endswith('.service') else item + '.service'
        requested.add(unit if unit.startswith('cortex-') else 'cortex-' + unit)
    if getattr(args, 'restart_all', False): requested.update(units)
    affected = [unit for unit in units if unit in affected or unit in requested]
    restarted = {}; reloads = {}
    base = config.get('api_base_url', 'http://127.0.0.1:18184')
    from .admin_auth import headers as admin_headers
    manage = f"http://127.0.0.1:{config['admin_port']}" if config.get('admin_port') is not None else base
    router_url = config.get('router_admin_url') or base
    router_config = json.loads(Path(config['router_config']).read_text()) if config.get('router_config') else {}
    switched = checkout.switch(target_commit, expected=runtime_base)
    groups = {'cortex-message.service': 'message', **deployment_mapping(config, 'router_groups')}
    # Peripheral hosts may drain in the background; network backends remain
    # fronted by the stable router.
    peripheral = set(deployment_values(config, 'peripheral_units'))
    attempted = []
    selector_migration=None
    try:
        from .runtime.selector_migration import migrate
        selector_migration=migrate(config,config_path=args.config)
        if not getattr(args, 'no_restart', False):
            for unit in affected:
                if unit not in requested:
                    current = verify_units(config, target_commit, timeout=0, units=(unit,)).get(unit, {})
                    if current.get('ok') and current.get('git_commit') == target_commit:
                        # A previous natural drain can finish while earlier
                        # units activate. Do not restart that healthy new PID.
                        restarted[unit] = {'status': 'already_current', 'pid': current.get('pid')}
                        continue
                group = groups.get(unit)
                if group and config.get('router_config'):
                    result = _http_get_json(base + '/_router/health')
                    if not result or not result.get('ok'):raise RuntimeError('router suspend failed: ' + group)
                attempted.append(unit)
                _restart(unit, background=unit in peripheral)
                restarted[unit] = {'status': 'draining_to_target' if unit in peripheral else 'restarted'}
                if group:
                    deadline = time.monotonic() + config.get('hold_timeout', 30)
                    while time.monotonic() < deadline:
                        health = unit_health(config, unit)
                        if (health.get('loaded_generation') or {}).get('git_commit') == target_commit:
                            break
                        time.sleep(.1)
                    else:raise RuntimeError('upstream_recovery_timeout: ' + unit)
        retired = asyncio.run(_retire_old_idle_workers(config, target_commit))
        for name, url in {'message': manage + '/cortex/v1/routes/reload',
                          **deployment_mapping(config, 'reload_urls')}.items():
            result = _http_post_json(url, headers=admin_headers(config)) if name == 'message' and config.get('admin_token_file') else _http_post_json(url)
            if result is not None: reloads[name] = result
        verified = verify_units(config, target_commit, restarting=attempted)
        if not all(value['ok'] for value in verified.values()) and not getattr(args, 'no_restart', False):
            raise RuntimeError('deployment runtime verification failed: ' + json.dumps(verified))
    except Exception as exc:
        # Restoring tracked source reuses the same Git object database. Workers
        # in independent execution domains remain alive throughout recovery.
        if selector_migration is not None:selector_migration.rollback()
        rollback = checkout.switch(switched['before'])
        for unit in attempted:
            _restart(unit, background=unit in peripheral)
        for group in groups.values():
            if config.get('router_config'):_http_post_json(router_url + '/_router/resume', payload={'group': group}, headers=admin_headers(router_config))
        raise RuntimeError(str(exc) + '; rolled back to ' + rollback['generation']) from exc
    return {'ok': True, 'target_commit': target_commit, 'checkout': switched,
        'watchdog_bootstrap': watchdog_bootstrap,
        'selector_migration':selector_migration.summary() if selector_migration else {},
        'retired_idle_workers': retired, 'route_reloads': reloads, 'restarted_units': restarted,
        'verified_units': verified, 'affected_units': affected,
        'activation': 'checkout_only' if getattr(args, 'no_restart', False) else 'automatic_drain'}


from azimuthd.tools.environment import env_value
from azimuthd.core.task_identity import CORE_DB_DEFAULT, resolve_task_token
from azimuthd.core.service_client import DEFAULT_CONFIG


def main(argv=None):
    raw = list(sys.argv[1:] if argv is None else argv)
    if raw[:1] == ['opencode']:
        from .harness_registry import opencode_main
        raise SystemExit(opencode_main(raw[1:]))
    if raw[:1] == ["task"]:
        from azimuthd.core.task_cli import main as task_main
        raise SystemExit(task_main(raw[1:]))
    if raw[:1] == ["context"]:
        from .context_rebuild.__main__ import main as context_main
        return context_main(raw[1:])
    if raw[:1] == ['history']:
        from azimuthd.tools.history.cli import main as history_main
        raise SystemExit(history_main(raw[1:]))
    if raw[:1] == ['service'] and raw[1:2] and raw[1] in {'render', 'install', 'uninstall', 'status', '--help', '-h'}:
        from .harness_registry import standalone_service
        return standalone_service().cli(raw[1:])
    from . import __version__
    parser = argparse.ArgumentParser(prog="azimuthctl" if Path(sys.argv[0]).name == "azimuthctl" else "cortexctl")
    parser.add_argument("--version", action="version", version=__version__)
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("context", help="Inspect or rebuild session context")
    sub.add_parser("history", help="Project, query, import or back up the local IO history")
    sub.add_parser('opencode', help='Managed OpenCode Profile status, models and native login')

    for name in ("service", "workers", "ingress"):
        cmd = sub.add_parser(name, help='Manage user services or run the Core service' if name == 'service' else None)
        cmd.add_argument("--config", required=True, type=Path)
        if name == "ingress":
            cmd.add_argument("--platform", choices=surface_names(), required=True)

    for adapter in adapters(discover=True):
        if adapter.onboarding:
            adapter.onboarding('cli_options', sub)

    host = sub.add_parser("host")
    host.add_argument("--config", required=True, type=Path)
    host.add_argument("--host-config", required=True, type=Path)
    host.add_argument("--platform", choices=surface_names(), required=True)

    status = sub.add_parser("status")
    status.add_argument("--db", type=Path, required=True)

    imp = sub.add_parser("import")
    imp.add_argument("--source", required=True, type=Path)
    imp.add_argument("--platform", choices=(*surface_names(), "uploads"), required=True)
    imp.add_argument("--db", type=Path, required=True)
    imp.add_argument("--bindings", type=Path, required=True)

    update = sub.add_parser("checkout")
    update.add_argument("--root", required=True, type=Path)
    update.add_argument("--state-dir", required=True, type=Path)
    update.add_argument("--commit", required=True)

    deploy = sub.add_parser("deploy")
    deploy.add_argument("--config", required=True, type=Path)
    deploy.add_argument("--ref", "--commit", dest="ref", default="HEAD")
    deploy.add_argument("--no-restart", action="store_true")
    deploy.add_argument("--restart", nargs="*", default=[])
    deploy.add_argument("--restart-all", action="store_true")
    deploy.add_argument("--allow-dirty", action="store_true")
    deploy.add_argument('--expected-base', help='runtime Git commit used for integration/verification; compare after acquiring the deployment lock')

    send_p = sub.add_parser("send")
    send_p.add_argument("--api-url", default=env_value("AZIMUTH_API_BASE_URL", "http://127.0.0.1:18184"))
    send_p.add_argument("--token", default=env_value("AZIMUTH_TASK_TOKEN", ""))
    send_p.add_argument("--request-key", default=None)
    send_p.add_argument("--mode", choices=["display", "c2c"], default="display")
    send_p.add_argument("--wake", choices=["now", "next_turn"], default=None,
                        help="C2C FYI: --mode c2c --wake next_turn buffers until a real wake in an existing private owner session")
    send_p.add_argument("--display", action=argparse.BooleanOptionalAction, default=None,
                        help="show/hide passive C2C push, subject to audience restrictions")
    send_p.add_argument("--coalesce-key", help="replace unread passive snapshots with the same source/key")
    send_p.add_argument("--destination", choices=["existing", "new_thread"], default=None)
    send_p.add_argument("--title", default=None)
    send_p.add_argument("--source-label", default=None)
    send_p.add_argument("--model", "-m", default=None, help="model selector with optional effort suffix, e.g. 6.3-astra-high")
    send_p.add_argument("--harness", default=None)
    send_p.add_argument("--role", help="semantic model role for a new C2C work thread")
    send_p.add_argument("--dispatch-kind", choices=["new_thread", "handoff", "repair"])
    send_p.add_argument("--stage", help="dispatch stage used by route role rules")
    send_p.add_argument("--effort", default=None, help="supported reasoning effort for a new C2C work thread")
    send_p.add_argument("--reply-to", dest="reply_to_message_id", default=None)
    for adapter in adapters(discover=True):
        if adapter.onboarding:
            adapter.onboarding('send_options', send_p)
    send_p.add_argument("--text", default=None)
    send_p.add_argument("--markdown", default=None)
    send_p.add_argument("--file", dest="file_path", default=None)
    send_p.add_argument("--image", dest="image_path", default=None)
    send_p.add_argument("--target-json", default=None)
    send_p.add_argument("--payload-json", default=None)
    send_p.add_argument("--no-wait", action="store_true")
    send_p.add_argument("--max-wait", type=float, default=60.0)

    prompts_p = sub.add_parser("prompts")
    prompts_p.add_argument("action", choices=["list", "show", "render", "explain"])
    prompts_p.add_argument("block_id", nargs="?", default=None)
    prompts_p.add_argument("--config", required=True, type=Path)
    prompts_p.add_argument("--continuation", action="store_true", help="Inspect a warm continuation with matching static receipts")
    prompts_p.add_argument("--session", default=None)
    prompts_p.add_argument("--harness", default=None)
    prompts_p.add_argument("--task-api-variant", choices=["shell", "native-tools"], default=None)

    mem_p = sub.add_parser("memory", help="Inspect, request/adjust (up or down by tier/size), or release session memory budget")
    mem_p.add_argument("action", nargs="?", choices=["status", "tiers", "request", "release"], default="status")
    mem_p.add_argument("target", nargs="?", default=None, help="Tier (light/512m, default/1g, medium/2g, heavy/4g, max/6g) or size/bytes")
    mem_p.add_argument("--tier", dest="tier_opt", default=None, help="Tier or size specification")
    mem_p.add_argument("--bytes", dest="bytes_opt", type=int, default=None, help="Explicit target limit in bytes")
    mem_p.add_argument("--session", dest="session_id", default=None, help="Target session_id for cross-session inspection or adjustment")
    mem_p.add_argument("--reason", default="agent self-service memory tier adjustment")
    mem_p.add_argument("--api-url", default=env_value("AZIMUTH_API_BASE_URL", "http://127.0.0.1:18184"))
    mem_p.add_argument("--token", default=env_value("AZIMUTH_TASK_TOKEN", ""))

    watch_p = sub.add_parser("watch", help="Arm, list, or cancel durable post-turn session wakeups (timer, systemd unit, child session)")
    watch_sub = watch_p.add_subparsers(dest="watch_action", required=True)

    def _add_watch_common(sp):
        sp.add_argument("--session", dest="session_id", default=None, help="Target session_id to wake (defaults to current session)")
        sp.add_argument("--api-url", default=env_value("AZIMUTH_API_BASE_URL", "http://127.0.0.1:18184"))
        sp.add_argument("--token", default=env_value("AZIMUTH_TASK_TOKEN", ""))
        sp.add_argument("--service", "--companion-service", dest="service", default="",
                        help="Local service principal when called outside a turn")
        sp.add_argument("--config", type=Path, default=Path(env_value("AZIMUTH_CONFIG", DEFAULT_CONFIG)))

    wt_p = watch_sub.add_parser("timer", help="Arm a one-shot or lifecycle-bound periodic post-turn timer")
    timing = wt_p.add_mutually_exclusive_group(required=True)
    timing.add_argument("--delay", dest="delay_seconds", help="Seconds or duration (30m, 24h, 2d, 1h30m)")
    timing.add_argument("--at", help="Future ISO-8601 date/time; timestamps without offset are UTC")
    wt_p.add_argument("--new-thread", action="store_true", help="One-shot C2C to a new Slack or QQ coordinator thread")
    wt_p.add_argument("--title", help="Title of the new thread")
    wt_p.add_argument("--brief-path", help="Startup document path inside the source and destination workspace")
    wt_p.add_argument("--channel", help="Destination channel ID (current platform), or slack:ID / qq:ID")
    wt_p.add_argument("--harness")
    wt_p.add_argument("--model")
    wt_p.add_argument("--effort", help="supported reasoning effort for the scheduled new work thread")
    wt_p.add_argument("--message", "-m", required=True, help="Wakeup prompt/context delivered when timer fires")
    wt_p.add_argument("--key", dest="request_key", default=None, help="Idempotent request_key (defaults to timer:<hash>)")
    wt_p.add_argument("--cancel-on-user-turn", action="store_true", help="Auto-cancel if owner sends a new user message first")
    wt_p.add_argument("--input-mode", choices=["queue", "steer"], default="queue")
    wt_p.add_argument("--interval-seconds", type=float)
    wt_p.add_argument("--max-fires", type=int)
    bound = wt_p.add_mutually_exclusive_group()
    bound.add_argument("--until-child", dest="until_child_session_id")
    bound.add_argument("--until-unit", dest="until_unit_name")
    wt_p.add_argument("--label", help="Conversation-safe task label for periodic reminders")
    _add_watch_common(wt_p)

    wu_p = watch_sub.add_parser("unit", help="Arm a detached systemd unit completion + zero-token stall wakeup")
    wu_p.add_argument("unit", help="Systemd unit name (e.g. gpu-bg-foo.service)")
    wu_p.add_argument("--scope", choices=["user", "system"], default="user")
    wu_p.add_argument("--job-name", default=None)
    wu_p.add_argument("--stall-seconds", type=float, default=600.0, help="Zero-output stall alert threshold in seconds (0 disables)")
    wu_p.add_argument("--max-runtime-seconds", type=float, default=None)
    wu_p.add_argument("--poll-seconds", type=float, default=5.0)
    wu_p.add_argument("--meta-path", default=None)
    wu_p.add_argument("--exit-path", default=None)
    wu_p.add_argument("--log-path", default=None)
    wu_p.add_argument("--run-dir", default=None)
    wu_p.add_argument("--expect-meta", default=None)
    wu_p.add_argument("--note", default=None)
    wu_p.add_argument("--key", dest="request_key", default=None, help="Idempotent request_key (defaults to unit:<scope>:<unit>)")
    wu_p.add_argument("--input-mode", choices=["queue", "steer"], default="queue")
    _add_watch_common(wu_p)

    wc_p = watch_sub.add_parser("child", help="Arm a child-session ETA / crash / silent-idle patrol wakeup")
    wc_p.add_argument("watch_session", help="Child session_id to monitor")
    wc_p.add_argument("--label", default=None)
    wc_p.add_argument("--eta-seconds", type=float, default=1200.0, help="Expected completion ETA in seconds")
    wc_p.add_argument("--idle-stall-seconds", type=float, default=300.0, help="Silent idle threshold in seconds without C2C/turn/wakeup")
    wc_p.add_argument("--poll-seconds", type=float, default=5.0)
    wc_p.add_argument("--note", default=None)
    wc_p.add_argument("--key", dest="request_key", default=None, help="Idempotent request_key (defaults to child:<watch_session>)")
    wc_p.add_argument("--input-mode", choices=["queue", "steer"], default="queue")
    _add_watch_common(wc_p)

    wl_p = watch_sub.add_parser("list", help="List wakeups for a session")
    wl_p.add_argument("--all", action="store_true", help="Include fired and cancelled wakeups")
    wl_p.add_argument("--limit", type=int, default=100)
    wl_p.add_argument("--json", action="store_true", help="Original full JSON output")
    _add_watch_common(wl_p)

    wb_p = watch_sub.add_parser("brief", help="Read this thread's delivered startup document snapshot")
    wb_p.add_argument("--api-url", default=env_value("AZIMUTH_API_BASE_URL", "http://127.0.0.1:18184"))
    wb_p.add_argument("--token", default=env_value("AZIMUTH_TASK_TOKEN", ""))
    wb_p.set_defaults(session_id=None, service="")
    wb_p.add_argument("--json", action="store_true")

    wx_p = watch_sub.add_parser("cancel", help="Cancel an armed wakeup by request_key or wakeup_id")
    wx_p.add_argument("key_or_id", help="request_key or wakeup_id")
    _add_watch_common(wx_p)

    from .instructions import policy_packs
    from .plugins import cli as plugins_cli
    from .events import cli as events_cli
    from . import onboarding, route_cli, policy_cli, inspect_cli
    from .update import cli as update_cli
    from .rendering import cli as render_cli
    serve_cmd = sub.add_parser("serve", help="Run standalone Core and manage an installed local renderer")
    serve_cmd.add_argument("--config", type=Path)
    from .platform_registry import behavior
    from .plugin_registry import callbacks
    selector = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    selector.add_argument('--config', type=Path)
    selected, _ = selector.parse_known_args(raw)
    plugin_config = {}
    if selected.config and selected.config.is_file():
        # Read selection before building argparse; the command validates the
        # rest of the configuration as usual.
        try:
            plugin_config = onboarding._read(selected.config)
        except (OSError, ValueError, TypeError):
            pass
    onboarding.register(sub, plugin_config)
    from .harness_registry import standalone_service
    standalone_service().register(sub)
    for module in (policy_packs, plugins_cli, events_cli, render_cli, update_cli, route_cli, policy_cli, inspect_cli):
        module.register(sub)
    behavior('cli', 'register_commands', sub)
    for register in callbacks(plugin_config, 'cli'):
        register(sub)
    args = parser.parse_args(argv)
    if args.command == "serve":
        from .adapters.local_api import serve
        from .onboarding import config_path, _read, runtime_paths
        file = config_path(args.config)
        try:
            cfg = _read(file)
            data, routes, _ = runtime_paths(file, cfg)
            cfg = {**cfg, "data_dir": str(data), "state_dir": str(data), "routes_path": str(routes), "_config_path": str(file)}
            with render_cli.startup_signals(), render_cli.managed_config(cfg) as active:
                return serve(active)
        except (ValueError, OSError, RuntimeError) as exc:
            parser.exit(1, f"serve: {exc}\n")
    if hasattr(args, 'handler'):
        try:
            result = args.handler(args)
        except (ValueError, KeyError, OSError, RuntimeError) as exc:
            parser.exit(1, f"{args.command}: {exc}\n")
        if result is None:
            return
        print(result if isinstance(result, str) and not args.json else json.dumps(result, ensure_ascii=False, indent=2))
        if isinstance(result, dict) and (result.get('status') == 'failed' or (args.command in ('doctor', 'chat') and result.get('ok') is False)):
            raise SystemExit(1)
        return

    if args.command == "watch":
        import hashlib

        headers = {"Accept": "application/json"}
        token = resolve_task_token(args.token)
        if token:
            headers["X-Cortex-Task"] = token
        elif args.service:
            from .service_auth import configured_credential
            cfg_data = json.loads(args.config.read_text(encoding="utf-8"))
            try:
                headers["X-Cortex-Service"] = configured_credential(cfg_data, args.service)
            except (OSError, ValueError) as exc:
                raise SystemExit(str(exc)) from exc
        else:
            raise SystemExit(
                "azimuthctl watch requires an active turn (CORTEX_TASK_TOKEN / CORTEX_SESSION_ID), --token, or --service"
            )

        base = args.api_url.rstrip("/")
        target_sid = args.session_id.strip() if isinstance(args.session_id, str) and args.session_id.strip() else None

        def _call_wakeup_http(method: str, path: str, body: dict | None = None) -> dict:
            req_headers = dict(headers)
            data_bytes = None
            if body is not None:
                if method == "POST" and path == "/cortex/v1/wakeups" and "idempotency_token" not in body:
                    body = {**body, "idempotency_token": uuid.uuid4().hex}
                req_headers["Content-Type"] = "application/json"
                data_bytes = json.dumps(body, ensure_ascii=False).encode("utf-8")
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            deadline = time.monotonic() + 20.0
            while True:
                req = urllib.request.Request(base + path, data=data_bytes, headers=req_headers, method=method)
                if env_value("AZIMUTH_TASK_HTTP_PROXY") == "managed":
                    proxy = os.environ.get("http_proxy") or os.environ.get("HTTP_PROXY")
                    if proxy:
                        p = urllib.parse.urlsplit(proxy)
                        req.set_proxy(p.netloc, p.scheme)
                try:
                    with opener.open(req, timeout=10.0) as resp:
                        return json.loads(resp.read().decode("utf-8"))
                except urllib.error.HTTPError as exc:
                    detail = exc.read().decode("utf-8", errors="replace")
                    if exc.code in (502, 503, 504) and time.monotonic() < deadline:
                        time.sleep(0.5)
                        continue
                    print(detail or json.dumps({"error": f"HTTP {exc.code}"}), file=sys.stderr)
                    raise SystemExit(2)
                except (urllib.error.URLError, TimeoutError, OSError) as exc:
                    if time.monotonic() < deadline:
                        time.sleep(0.5)
                        continue
                    print(json.dumps({"error": type(exc).__name__, "detail": str(exc)}), file=sys.stderr)
                    raise SystemExit(2)

        if args.watch_action == "list":
            params = {"active_only": "false" if args.all else "true", "limit": str(args.limit)}
            if target_sid:
                params["session_id"] = target_sid
            res = _call_wakeup_http("GET", "/cortex/v1/wakeups?" + urllib.parse.urlencode(params))
            if not args.json:
                from .watch_view import format_watch_list
                print(format_watch_list(res["wakeups"]))
                return
        elif args.watch_action == "brief":
            res = _call_wakeup_http("GET", "/cortex/v1/wakeups/origin/brief")
            if not args.json:
                print(res["document"], end="" if res["document"].endswith("\n") else "\n")
                return
        elif args.watch_action == "cancel":
            qs = ("?session_id=" + urllib.parse.quote(target_sid, safe="")) if target_sid else ""
            res = _call_wakeup_http("DELETE", "/cortex/v1/wakeups/" + urllib.parse.quote(args.key_or_id, safe="") + qs)
        elif args.watch_action == "timer":
            from .wakeups import parse_timer_at, parse_timer_delay
            try:
                due = parse_timer_at(args.at) if args.at is not None else None
                if due is not None and due <= time.time():
                    raise ValueError('timer_due_must_be_future')
                delay = parse_timer_delay(args.delay_seconds) if due is None else None
            except ValueError as exc:
                wt_p.error(str(exc))
            extra = {name: getattr(args, name) for name in ('title', 'brief_path', 'harness', 'model', 'effort')
                     if getattr(args, name) is not None}
            if not args.new_thread and (extra or args.channel is not None):
                wt_p.error('--title/--brief-path/--harness/--model/--effort/--channel require --new-thread')
            if args.channel is not None:
                platform, sep, channel = args.channel.partition(':')
                if not sep:
                    channel = platform
                    platform = (target_sid or env_value('AZIMUTH_SESSION_ID', '')).split(':', 1)[0]
                if activate(platform) is None or not channel:
                    wt_p.error('use --channel SURFACE:ID if the current platform is unknown')
                extra['target'] = {'platform': platform, 'channel': channel}
            spec = {
                **({'due_at': due} if due is not None else {'delay_seconds': delay}),
                'message': args.message,
                'cancel_on_user_turn': args.cancel_on_user_turn,
                'input_mode': args.input_mode,
                **extra,
            }
            if args.new_thread:
                spec['destination'] = 'new_thread'
                if any(getattr(args, name) is not None for name in ('interval_seconds', 'until_child_session_id',
                                                                    'until_unit_name', 'label')) or args.max_fires not in (None, 1):
                    wt_p.error('--new-thread is for one-shot timers')
            for field in ('interval_seconds', 'max_fires', 'until_child_session_id', 'until_unit_name', 'label'):
                if (value := getattr(args, field)) is not None:
                    spec[field] = value
            identity = (f'{delay}:{args.message}' if due is None and not args.new_thread and args.interval_seconds is None
                        else json.dumps(spec, sort_keys=True))
            rkey = args.request_key or ('timer:' + hashlib.sha1(identity.encode()).hexdigest()[:12])
            body = {'request_key': rkey, 'kind': 'timer', 'spec': spec}
            if target_sid:
                body["session_id"] = target_sid
            res = _call_wakeup_http("POST", "/cortex/v1/wakeups", body)
        elif args.watch_action == "unit":
            unit_name = args.unit if "." in args.unit else f"{args.unit}.service"
            rkey = args.request_key or f"unit:{args.scope}:{unit_name}"
            spec_d = {
                "unit": unit_name,
                "scope": args.scope,
                "stall_seconds": args.stall_seconds,
                "poll_seconds": args.poll_seconds,
                "input_mode": args.input_mode,
            }
            if args.job_name:
                spec_d["job_name"] = args.job_name
            if args.max_runtime_seconds is not None:
                spec_d["max_runtime_seconds"] = args.max_runtime_seconds
            for attr, field in (("meta_path", "meta_path"), ("exit_path", "exit_path"), ("log_path", "log_path"), ("run_dir", "run_dir"), ("expect_meta", "expect_meta"), ("note", "note")):
                val = getattr(args, attr, None)
                if val:
                    spec_d[field] = str(Path(val).resolve()) if field.endswith("_path") or field in ("run_dir", "expect_meta") else val
            body = {"request_key": rkey, "kind": "systemd_unit", "spec": spec_d}
            if target_sid:
                body["session_id"] = target_sid
            res = _call_wakeup_http("POST", "/cortex/v1/wakeups", body)
        elif args.watch_action == "child":
            rkey = args.request_key or f"child:{args.watch_session}"
            spec_d = {
                "watch_session": args.watch_session,
                "eta_seconds": args.eta_seconds,
                "idle_stall_seconds": args.idle_stall_seconds,
                "poll_seconds": args.poll_seconds,
                "input_mode": args.input_mode,
            }
            if args.label:
                spec_d["label"] = args.label
            if args.note:
                spec_d["note"] = args.note
            body = {"request_key": rkey, "kind": "child_session", "spec": spec_d}
            if target_sid:
                body["session_id"] = target_sid
            res = _call_wakeup_http("POST", "/cortex/v1/wakeups", body)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return

    if args.command == "memory":
        from .runtime import budget_domain as bd

        cfg = bd.policy()
        if args.action == "tiers":
            print(json.dumps({
                "default_limit_bytes": cfg["session_max_bytes"],
                "auto_expand_max_bytes": cfg.get("auto_expand_max_bytes", bd.DEFAULTS["auto_expand_max_bytes"]),
                "min_limit_bytes": min(bd.MIN_SESSION_MEMORY_BYTES, cfg["session_max_bytes"]),
                "pool_admission_limit_bytes": cfg["memory_high_bytes"],
                "tiers": bd.memory_tiers_catalog(cfg),
            }, ensure_ascii=False, indent=2))
            return

        chosen_target = args.tier_opt or args.bytes_opt or args.target
        if args.action == "request" and chosen_target is None:
            raise SystemExit("azimuthctl memory request requires a tier or size (e.g. light, 512m, default, 1g, medium, 2g, heavy, 4g, max, 6g)")

        def _try_http_memory():
            token = resolve_task_token(args.token)
            if not token:
                return None
            base = args.api_url.rstrip("/")
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            target_sid = args.session_id.strip() if isinstance(args.session_id, str) and args.session_id.strip() else None
            if args.action == "status":
                qs = ("?session_id=" + urllib.parse.quote(target_sid, safe="")) if target_sid else ""
                req = urllib.request.Request(base + "/cortex/v1/resources" + qs, headers={"X-Cortex-Task": token}, method="GET")
            elif args.action == "release":
                payload = {"action": "release", "reason": args.reason}
                if target_sid:
                    payload["session_id"] = target_sid
                body_bytes = json.dumps(payload).encode("utf-8")
                req = urllib.request.Request(
                    base + "/cortex/v1/memory",
                    data=body_bytes,
                    headers={"X-Cortex-Task": token, "Content-Type": "application/json"},
                    method="POST",
                )
            else:
                parsed = bd.parse_memory_target(chosen_target, cfg)
                payload = {"target_bytes": parsed, "tier": str(chosen_target), "reason": args.reason}
                if target_sid:
                    payload["session_id"] = target_sid
                body_bytes = json.dumps(payload).encode("utf-8")
                req = urllib.request.Request(
                    base + "/cortex/v1/memory",
                    data=body_bytes,
                    headers={"X-Cortex-Task": token, "Content-Type": "application/json"},
                    method="POST",
                )
            if env_value("AZIMUTH_TASK_HTTP_PROXY") == "managed":
                proxy = os.environ.get("http_proxy") or os.environ.get("HTTP_PROXY")
                if proxy:
                    p = urllib.parse.urlsplit(proxy)
                    req.set_proxy(p.netloc, p.scheme)
            with opener.open(req, timeout=15.0) as resp:
                return json.loads(resp.read().decode("utf-8"))

        result = None
        if args.session_id:
            try:
                result = _try_http_memory()
            except urllib.error.HTTPError as http_exc:
                raw_err = http_exc.read().decode("utf-8", errors="replace")
                print(raw_err or json.dumps({"status": "failed", "http_status": http_exc.code}))
                raise SystemExit(2)
            except Exception as http_exc:
                print(json.dumps({"status": "failed", "error_class": type(http_exc).__name__, "detail": str(http_exc)}, ensure_ascii=False))
                raise SystemExit(2)
            if result is None:
                print(json.dumps({"status": "failed", "detail": "cross-session memory requires an active CORTEX_TASK_TOKEN or --token"}, ensure_ascii=False))
                raise SystemExit(2)
        else:
            try:
                bd.execution_group(cfg)
                if args.action == "status":
                    result = bd.memory_budget_status(cfg)
                elif args.action == "release":
                    result = bd.release_memory(cfg)
                else:
                    parsed_target = bd.parse_memory_target(chosen_target, cfg)
                    result = bd.request_memory(cfg, parsed_target)
            except Exception as direct_exc:
                try:
                    result = _try_http_memory()
                except Exception:
                    result = None
                if result is None:
                    print(json.dumps({"status": "failed", "error_class": type(direct_exc).__name__, "detail": str(direct_exc)}, ensure_ascii=False))
                    raise SystemExit(2)
        if result.get("status") == "unconfirmed":
            try:
                bd.queue_memory_failure(cfg, "memory_limit_unconfirmed")
                result["incident_delivery"] = bd.flush_memory_failures(cfg)
            except Exception:
                pass
        print(json.dumps(result, ensure_ascii=False, indent=2))
        if result.get("status") in ("disabled", "deferred", "infeasible", "unconfirmed", "not_increase", "below_minimum", "in_use", "failed"):
            raise SystemExit(2)
        return

    if args.command == "prompts":
        from .inspect_cli import task_bound, prompt_binding, _database
        from .route_cli import settings
        from contextlib import closing
        if task_bound():
            print('{"state":"unavailable"}')
            return
        from .contracts import Session
        from .instruction_sources import refresh_base
        from .prompts import build_plan_async
        from .session_instructions import SessionInstructions

        _, config, routes_path = settings(args)
        db = _database(config)
        binding = None
        if db is not None:
            with closing(db):
                if args.session:
                    row = db.execute("SELECT data FROM sessions WHERE session_id=?", (args.session,)).fetchone()
                else:
                    row = db.execute("SELECT data FROM sessions ORDER BY session_id LIMIT 1").fetchone()
                if row:
                    raw_s = json.loads(row[0])
                    binding = prompt_binding(config, routes_path, raw_s)
                    if binding is not None:
                        raw_s = SessionInstructions(db).decode(raw_s)
        if binding is None:
            print('{"state":"unavailable"}')
            return
        target, _, components, _ = binding
        sess = Session(
            raw_s["session_id"],
            target,
            raw_s["workspace"],
            args.harness or raw_s.get("harness", "codex"),
            raw_s.get("native_session_id"),
            {**components, **raw_s.get("config", {})},
        )
        sess = refresh_base(sess)
        from .harness_registry import prompt_transport
        variant = args.task_api_variant or prompt_transport().preview_api_variant(sess)
        sample_admission = {"api_base_url": "http://127.0.0.1:18184", "task_token": "<task-token>", "session_id": sess.session_id}
        plan = asyncio.run(build_plan_async(sess, admission=sample_admission, task_api_variant=variant))
        if args.action == "list":
            print(json.dumps({"session_id": plan.session_id, "blocks": [b.summary() for b in plan.blocks]}, ensure_ascii=False, indent=2))
        elif args.action == "show":
            if not args.block_id:
                raise SystemExit("cortexctl prompts show requires <block_id>")
            blk = plan.get(args.block_id)
            if blk is None:
                raise SystemExit(f"unknown block_id: {args.block_id}")
            wanted = args.task_api_variant
            if args.continuation:
                wanted = f"continuation:{variant}" if blk.id == "task_api" else "continuation"
            print(json.dumps({**blk.summary(), "text": blk.text_for_variant(wanted)}, ensure_ascii=False, indent=2))
        elif args.action == "render":
            print(json.dumps({
                "session_id": plan.session_id,
                "harness": plan.harness,
                "task_api_variant": variant,
                "turn_instructions": plan.render_turn_instructions(),
                "context": plan.render_context(task_api_variant=variant, continuation=args.continuation,
                                               seen=plan.receipt_blocks(task_api_variant=variant)),
            }, ensure_ascii=False, indent=2))
        elif args.action == "explain":
            print(json.dumps(plan.explain(task_api_variant=variant), ensure_ascii=False, indent=2))
        return

    if args.command == "send":
        args.token = resolve_task_token(args.token)
        if not args.token:
            raise SystemExit("cortexctl send requires --token, CORTEX_TASK_TOKEN, or a running turn for CORTEX_SESSION_ID")
        if args.payload_json:
            payload = json.loads(args.payload_json)
        else:
            parts = []
            if args.markdown is not None:
                parts.append({"kind": "markdown", "text": args.markdown})
            if args.text is not None:
                parts.append({"kind": "text", "text": args.text})
            if args.image_path is not None:
                parts.append({"kind": "image", "path": str(Path(args.image_path).resolve())})
            if args.file_path is not None:
                parts.append({"kind": "file", "path": str(Path(args.file_path).resolve())})
            if not parts:
                raise SystemExit("cortexctl send requires --text, --markdown, --file, --image, or --payload-json")
            payload = {"mode": args.mode, "parts": parts}
            if args.request_key:
                payload["request_key"] = args.request_key
            if args.target_json:
                payload["target"] = json.loads(args.target_json)
        if args.destination is not None:
            payload["destination"] = args.destination
        elif payload.get("mode") == "c2c" and any(v is not None for v in (args.title, args.model, args.harness, args.effort, args.role, args.dispatch_kind, args.stage)):
            payload.setdefault("destination", "new_thread")
        elif payload.get("mode") == "display" and args.title is not None:
            payload.setdefault("destination", "new_thread")
        if args.title is not None:
            payload["title"] = args.title
        if args.source_label is not None:
            payload["source_label"] = args.source_label
        if args.wake is not None:
            payload['wake'] = args.wake
        if args.display is not None:
            payload['display'] = args.display
        if args.coalesce_key is not None:
            payload['coalesce_key'] = args.coalesce_key
        if args.model is not None:
            payload["model"] = args.model
        if args.harness is not None:
            payload["harness"] = args.harness
        if args.effort is not None:
            payload["effort"] = args.effort
        for field in ('role', 'dispatch_kind', 'stage'):
            if (value := getattr(args, field)) is not None:
                payload[field] = value
        if args.reply_to_message_id is not None:
            payload["reply_to_message_id"] = args.reply_to_message_id
        for adapter in adapters(discover=True):
            if adapter.onboarding:
                adapter.onboarding('send_payload', args, payload)
        res = resilient_send(
            api_url=args.api_url,
            token=args.token,
            payload=payload,
            wait_confirm=not args.no_wait,
            max_wait_seconds=args.max_wait,
        )
        print(json.dumps(res, ensure_ascii=False))
        return

    if args.command == "deploy":
        print(
            json.dumps(
                run_deploy(args),
                ensure_ascii=False,
                default=lambda o: asdict(o) if hasattr(o, "__dataclass_fields__") else str(o),
            )
        )
        return

    if args.command in {"service", "workers", "ingress", "host"}:
        config = _load_pinned_config(args.config)
        if args.command == 'host':
            from .components import load
            name='host:'+args.platform if args.command=='host' else args.command
            from .runtime.daemon import service_entries
            entrypoint=config.get('entrypoints',{}).get(name) or service_entries().get(name)
            if not entrypoint:raise ValueError('configured service entrypoint missing: '+name)
            return asyncio.run(load(entrypoint)(config,host_config=getattr(args,'host_config',None)))
        if args.command == "ingress":
            from .ingress.service import run

            return asyncio.run(run(config, args.platform))
        from .service import serve
        from .service_workers import workers

        return asyncio.run({"service": serve, "workers": workers}[args.command](config))

    if args.command == "checkout":
        from .runtime.generation import Checkout

        print(json.dumps(Checkout(args.root, args.state_dir).switch(args.commit), default=asdict))
        return

    from .store import Store

    with_store = Store(args.db)
    try:
        if args.command == "import":
            from .migration import Importer

            print(
                json.dumps(
                    Importer(
                        with_store,
                        args.source,
                        platform=args.platform,
                        bindings=json.loads(args.bindings.read_text(encoding="utf-8")),
                    ).run()
                )
            )
        else:
            db = with_store.db
            print(
                json.dumps(
                    {
                        "schema": 2,
                        "inbox": dict(db.execute("SELECT state,count(*) FROM inbox GROUP BY state")),
                        "deliveries": dict(
                            db.execute("SELECT state,count(*) FROM deliveries GROUP BY state")
                        ),
                        "unresolved_incidents": [
                            dict(r) for r in db.execute("SELECT * FROM incidents WHERE resolved IS NULL")
                        ],
                    }
                )
            )
    finally:
        with_store.close()


if __name__ == "__main__":
    main()
