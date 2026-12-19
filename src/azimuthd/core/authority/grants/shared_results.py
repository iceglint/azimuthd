"""Redact internal coordinates from cross-audience result text."""
from dataclasses import replace
import re

from azimuthd.core.edge.ports.platform_registry import behavior


def result_parts(parts, platform=None):
    """Only scrub backend metadata from text; normal prose and media keep their format."""
    cleaned = []
    for part in parts:
        text = re.sub(r'https?://[^\s<>]*\bslack\.com(?:/[^\s<>]*)?|slack://[^\s<>]+',
                      '', part.text or '', flags=re.I)
        text = re.sub(r'(?<![\w:/])(?:file://|[A-Za-z]:[\\/]|~/|/(?:[\w.-]+/|home\b|srv\b|tmp\b))[^\s`<>，。；]*',
                      '本地文件', text)
        text = re.sub(r'\b(?:qq|slack):[A-Za-z0-9_.:-]+|\bc2c-[a-z0-9]+\b', '', text)
        text = re.sub(r'\b(?:session_id|request_key|delivery_id|thread_ts)\s*[:=]\s*\S+', '', text)
        text = '\n'.join(line for line in text.split('\n') if not re.match(
            r'\s*(?:\[Verified Cortex |Source session:|(?:session_id|request_key|delivery_id|thread_ts)\s*[:=])', line))
        if part.kind in ('text', 'markdown') and not text.strip():
            continue
        cleaned.append(replace(part, text=text))
    if platform:
        return behavior(platform, 'scrub_admin_result', tuple(cleaned), default=tuple(cleaned))
    return tuple(cleaned)


_HOST_PATH = re.compile(
    r'(?<![\w/])(?:file://|~/|[A-Za-z]:\\|/(?:home|srv|etc|var|tmp|opt|root|usr|proc|sys)/)'
    r'[^\s"\'\x60<>|，。；]+'
)
_SECRET = re.compile(
    r'(?i:\bbearer[ \t]+)[A-Za-z0-9_.~+/=-]{8,}|'
    r'(?<![\w-])(?:sk-|xox[baprs]-|gh[pousr]_|github_pat_)[A-Za-z0-9_-]{8,}'
)


def safe_field_text(text):
    """Mask host paths and credential shapes without dropping surrounding text."""
    return _SECRET.sub('[redacted-secret]', _HOST_PATH.sub('[redacted-path]', str(text)))
