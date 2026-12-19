"""Read-only version discovery; registry metadata never supplies a command."""
import asyncio
import re
import time

import httpx
from packaging.version import InvalidVersion, Version

from azimuthd.core.host.lifecycle.update.config import no_check

_SEMVER = re.compile(r'(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)')


def __getattr__(name):
    if name == 'NPM_PACKAGE':
        from azimuthd.core.edge.ports.harness_registry import update_adapter
        return update_adapter().package
    raise AttributeError(name)


def stable(value, npm=False):
    if not isinstance(value, str):
        return None
    if npm and not _SEMVER.fullmatch(value):
        return None
    try:
        v = Version(value)
    except InvalidVersion:
        return None
    return None if v.is_prerelease or v.is_devrelease or v.local else v


def select(values, current, scope, *, npm=False, excluded=()):
    try:
        base = Version(current)
    except InvalidVersion:
        return None
    options = []
    for key in values:
        v = stable(key, npm)
        if v is None or v <= base or key in excluded:
            continue
        if scope in ('minor', 'patch') and (v.epoch, v.major) != (base.epoch, base.major):
            continue
        if scope == 'patch' and v.minor != base.minor:
            continue
        options.append((v, key))
    return max(options, default=(None, None))[1]


async def _query(client, url, parser):
    try:
        async with asyncio.timeout(2):
            async with client.stream('GET', url) as response:
                response.raise_for_status()
                data = bytearray()
                async for chunk in response.aiter_bytes():
                    data.extend(chunk)
                    if len(data) > 16 * 1024 * 1024:
                        raise ValueError('registry metadata too large')
                import json
                return parser(json.loads(data))
    except (httpx.HTTPError, TimeoutError, ValueError, TypeError, AttributeError):
        return None


def _pypi(data):
    releases = data.get('releases')
    if not isinstance(releases, dict):
        raise ValueError('missing PyPI releases')
    return [v for v, files in releases.items() if stable(v) and isinstance(files, list) and any(
        isinstance(f, dict) and not f.get('yanked', False) for f in files)]


def _npm(data):
    versions = data.get('versions')
    if not isinstance(versions, dict):
        raise ValueError('missing npm versions')
    return [v for v in versions if stable(v, npm=True)]


def refresh(ctx, state, *, force=False, automatic=False):
    if no_check():
        return 'disabled_by_env'
    from azimuthd.core.edge.ports.harness_registry import update_adapter
    pypi, _ = ctx.policy.pypi
    npm = update_adapter().registry_url(ctx.policy)
    origins = [pypi, npm]
    now = time.time()
    age = (ctx.policy.check_interval_hours if automatic else ctx.policy.notify_cache_hours) * 3600
    if not force and state.get('catalog_origins') == origins and now - state.get('last_check_at', 0) < age:
        return state.get('check_result', 'cached')

    async def scan():
        async with httpx.AsyncClient(follow_redirects=True, timeout=2) as client:
            return await asyncio.gather(_query(client, pypi, _pypi), _query(client, npm, _npm))

    py, js = asyncio.run(scan())
    result = 'offline' if py is None and js is None else 'partial' if py is None or js is None else 'checked'
    state.update(last_check_at=now, catalog_origins=origins, check_result=result,
                 pypi_versions=py or [], npm_versions=js or [],
                 latest_pypi=max(py or [], key=Version, default=None),
                 latest_npm=max(js or [], key=Version, default=None))
    return result
