"""Render only the human copy. Durable input and original parts stay intact."""
from dataclasses import dataclass, replace
import re

from azimuthd.core.edge.ports.contracts import Part, Reference, Target
from azimuthd.core.edge.ports.platform_registry import activate
from azimuthd.core.policy.routes.route_view import configured_field_access


@dataclass(frozen=True)
class Audience:
    target: Target
    source_target: Target
    visibility: str = 'unknown'


_LINK = re.compile(
    r'!?\[(?P<label>[^\]\n]*)\]\(<?(?P<md>https?://[^\s<>()]+)>?(?:[ \t]+["\x27][^"\x27\n]*["\x27])?\)'
    r'|<(?P<autolink>https?://[^\s<>|]+)(?:\|(?P<title>[^>\n]*))?>'
    r'|(?P<bare>https?://[^\s<>\x60"\[\]()，。；！？、「」《》]+)',
    re.IGNORECASE,
)
_BARE_LINK_TEXT_END = re.compile(r'[\u3000-\u30ff\u3400-\u9fff\uff00-\uffef]')


def project_text(text, audience, adapter):
    if not adapter or not adapter.display_references:
        return text

    def project(match):
        raw = match['md'] or match['autolink'] or match['bare']
        end = _BARE_LINK_TEXT_END.search(raw) if match['bare'] else None
        url = (raw[:end.start()] if end else raw).rstrip('.,;:!?') if match['bare'] else raw
        suffix = raw[len(url):]
        label = match['label'] or match['title'] or ''
        reference = adapter.display_references(url, label, audience)
        if reference is None:
            return match[0]
        resolved = adapter.resolve_display_ref(reference, audience) if adapter.resolve_display_ref else None
        if resolved:
            return resolved + suffix
        return (project_text(reference.label, audience, adapter) if reference.label else '') + suffix

    return _LINK.sub(project, text)


def visibility(session):
    if session is None:
        return 'unknown'
    return configured_field_access(session.config)


def project_human(parts, meta, audience, *, adapter=None):
    adapter = adapter or activate(audience.target.platform)
    if not adapter or not (adapter.display_references or adapter.present_human):
        return parts, meta
    visible = []
    for part in parts:
        if part.kind in {'text', 'markdown'}:
            cleaned = project_text(part.text, audience, adapter)
            if cleaned != part.text:
                if not cleaned.strip():
                    continue
                part = replace(part, text=cleaned)
        visible.append(part)
    if meta:
        meta = {k: ([project_text(s, audience, adapter) for s in v] if isinstance(v, list)
                    else project_text(v, audience, adapter) if isinstance(v, str) else v)
                for k, v in meta.items()}
    visible = tuple(visible) or (Part('text', text='此处无可直接打开的内容。'),)
    return adapter.present_human(visible, meta, audience) if adapter.present_human else (visible, meta)
