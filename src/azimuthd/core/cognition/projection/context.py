"""Refresh admitted owner and group context from external sources on every turn."""
from __future__ import annotations

from azimuthd.tools.process.environment import env_value
from functools import lru_cache
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from typing import Any


def _active_generation(explicit: str | None = None) -> str:
    if explicit:
        return str(explicit)
    from azimuthd.core.runtime.sessions.generation import MemoryFinder
    for finder in sys.meta_path:
        if isinstance(finder, MemoryFinder):
            return str(finder.image.generation)
    return 'worktree'


@lru_cache(maxsize=32)
def _admitted_text_cached(package: str, document: str, generation: str) -> str:
    from importlib.resources import files
    from azimuthd.core.cognition.projection.instruction_admission import validate_manifest
    root = files(package)
    manifest = json.loads(root.joinpath('admission.json').read_text())
    texts = {entry['path']: root.joinpath(entry['path']).read_text() for entry in manifest['documents']}
    with TemporaryDirectory(prefix='cortex-admission-') as directory:
        for name, text in texts.items():
            path = Path(directory) / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        validate_manifest(Path(directory), manifest)
    return texts[document].strip()


def admitted_text(package: str, document: str, *, generation: str | None = None,
                  deployment_context: bool = True) -> str:
    """Read a governed resource, or the operator's current infrastructure template."""
    bundled = _admitted_text_cached(package, document, _active_generation(generation))
    if deployment_context and (package, document) == ('azimuthd.core.host.lifecycle.infrastructure', 'context.md'):
        override = env_value('AZIMUTH_INFRASTRUCTURE_CONTEXT')
        if override:
            return Path(override).read_text(encoding='utf-8').strip()
        from azimuthd.core.edge.ports.paths import resolve_state_dir
        local = resolve_state_dir() / "infrastructure-context.md"
        if local.is_file():
            return local.read_text(encoding="utf-8").strip()
    return bundled


def task_event_controls(template: str) -> tuple[str, str]:
    """Share the governed event section between shell and native Task API projections."""
    opening, closing = '<!-- event-controls -->\n', '<!-- /event-controls -->\n'
    before, _, suffix = template.partition(opening)
    if not suffix:
        return template, ''
    controls, _, after = suffix.partition(closing)
    return before + controls + after, controls.rstrip()


def task_api(admission: dict[str, Any], *, generation: str | None = None) -> str:
    template = admitted_text('azimuthd.core.cognition.projection.instructions', 'task-api.md', generation=generation)
    return task_event_controls(template)[0].format(context_controls='', **admission)


def for_session(session, *, generation=None):
    from azimuthd.core.cognition.projection.prompts import build_plan_sync

    return build_plan_sync(session, generation=generation).render_context()


async def for_session_bundle(session, *, generation=None, box=None):
    from azimuthd.core.cognition.projection.prompts import build_plan_async

    plan = await build_plan_async(session, generation=generation, box=box, include_c2c=False)
    return plan.render_context(), plan.render_turn_instructions()


async def for_session_async(session, *, generation=None, box=None):
    text, instructions = await for_session_bundle(session, generation=generation, box=box)
    return '\n\n'.join(piece for piece in (instructions, text) if piece)
