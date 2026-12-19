"""Workspace-owned, opt-in harness selection; absence preserves Codex behavior."""
from azimuthd.core.edge.ports import paths
import json
import os
import re
import subprocess
from pathlib import Path
from azimuthd.core.policy.models.model_selection import CLAUDE_MODEL_NAME, SUPPORTED_HARNESSES


MODEL_NAME = re.compile(r'[A-Za-z0-9][A-Za-z0-9._:/-]*')
CHANNEL_ID = re.compile(r'[CG][A-Z0-9]+')
DEFAULT_AGY_EXECUTABLE = paths.resolve_agy_executable()
_AGY_CATALOG_CACHE: dict[tuple[str, int, int], frozenset[str]] = {}


def agy_model_catalog(executable=DEFAULT_AGY_EXECUTABLE):
    """Read and cache valid AGY model IDs keyed by binary realpath + mtime."""
    try:
        resolved = os.path.realpath(str(executable))
        st = os.stat(resolved)
    except OSError:
        return frozenset()
    cache_key = (resolved, st.st_mtime_ns, st.st_size)
    cached = _AGY_CATALOG_CACHE.get(cache_key)
    if cached is not None:
        return cached
    try:
        result = subprocess.run(
            [str(executable), 'models'],
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        )
    except (OSError, subprocess.SubprocessError):
        return frozenset()
    names = set()
    for line in result.stdout.splitlines():
        name, sep, _label = line.partition('\t')
        if sep and MODEL_NAME.fullmatch(name):
            names.add(name)
    catalog = frozenset(names)
    if catalog:
        _AGY_CATALOG_CACHE.clear()
        _AGY_CATALOG_CACHE[cache_key] = catalog
    return catalog


class ThreadOptionError(ValueError):
    """A user command needs correction, not a service failure/retry."""


def thread_input(text):
    """Read leading model/harness options; leave task text out of shell parsing."""
    if re.match(r'^--(?:\s|$)', text):
        return text[2:].lstrip(), None
    rest = text
    model = None
    harness = None
    while True:
        if re.match(r'^--(?:\s|$)', rest):
            rest = rest[2:].lstrip()
            break
        match = re.match(r'^(?:--model|-m)(?:\s+|=)(\S+)(?:\s+|$)', rest)
        if match is not None:
            requested = match[1]
            if not CLAUDE_MODEL_NAME.fullmatch(requested):
                raise ThreadOptionError('模型名称无效；请填写 3.8f、4 或完整模型 ID。')
            model = requested
            rest = rest[match.end():]
            continue
        if rest in ('--model', '-m') or rest.startswith(('--model=', '-m=')):
            raise ThreadOptionError('请在 --model 后填写模型，例如 --model 4 任务正文。')
        h_match = re.match(r'^--harness(?:\s+|=)(\S+)(?:\s+|$)', rest)
        if h_match is not None:
            requested_h = h_match[1].lower()
            if requested_h not in SUPPORTED_HARNESSES:
                raise ThreadOptionError('Harness 名称无效；请填写 codex、agy、dsh 或 claude。')
            harness = requested_h
            rest = rest[h_match.end():]
            continue
        if rest == '--harness' or rest.startswith('--harness='):
            raise ThreadOptionError('请在 --harness 后填写后端（codex、agy、dsh 或 claude），例如 --harness agy 任务正文。')
        break
    if harness and model:
        return rest, f'{harness}/{model}'
    return rest, (harness or model)
