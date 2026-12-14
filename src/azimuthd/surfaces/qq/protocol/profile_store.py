"""Per-member profiles shared by immediate preferences and background dreaming."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import json
import os
from pathlib import Path
import re
import tempfile

from azimuthd.surfaces.qq.protocol._managed_markdown import split_block

START = '<!-- GROUP PROFILE DATA START -->'
END = '<!-- GROUP PROFILE DATA END -->'
FORMAT = 'group-profiles-v1'
_LEGACY_FORMAT = 'az-profiles-v1'
_LEGACY_MARKERS = ('<!-- AZ PROFILE DATA START -->', '<!-- AZ PROFILE DATA END -->')
_MARKER_PAIRS = ((START, END), _LEGACY_MARKERS)
_SUBJECTS_SCHEMA = 'group-member-subjects-v1'
_LEGACY_SUBJECTS_SCHEMA = 'az-member-subjects-v1'
_H2_RE = re.compile(r'^##[ \t]+(.+?)[ \t]*#*[ \t]*$')
_FENCE_RE = re.compile(r'^[ \t]*(`{3,}|~{3,})')


class ProfileError(ValueError):
    pass


class ProfileConflict(ProfileError):
    pass


def identity(value: str) -> str:
    if not isinstance(value, str) or not value.isdigit() or int(value) <= 0:
        raise ProfileError('A verified positive QQ identity is required.')
    return value


def root(workspace: Path) -> Path:
    return Path(workspace) / 'memory' / 'profiles'


def _declared_format(workspace: Path) -> str | None:
    path = root(workspace) / '.format.json'
    if not path.exists():
        return None
    try:
        value = json.loads(path.read_text(encoding='utf-8'))['format']
        return value if isinstance(value, str) else None
    except (ValueError, KeyError, TypeError) as exc:
        raise ProfileError('Invalid profile format declaration.') from exc


def enabled(workspace: Path) -> bool:
    return _declared_format(workspace) in (FORMAT, _LEGACY_FORMAT)


def _load_subjects(workspace: Path) -> dict:
    path = root(workspace) / 'subjects.json'
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        raise ProfileError('Invalid subjects.json registry.') from exc
    if not isinstance(data, dict) or data.get('schema') not in (_SUBJECTS_SCHEMA, _LEGACY_SUBJECTS_SCHEMA):
        raise ProfileError('Invalid subjects.json schema declaration.')
    return data


def _excluded_bot_ids(workspace: Path) -> dict[str, str]:
    try:
        data = _load_subjects(workspace)
    except ProfileError:
        return {}
    bots: dict[str, str] = {}
    for row in data.get('excluded_non_human_accounts') or ():
        if isinstance(row, dict):
            qq = str(row.get('qq') or '').strip()
            if qq.isdigit():
                bots[qq] = str(row.get('label') or 'bot').strip()
    return bots


def _subject_record(workspace: Path, qq_id: str) -> dict | None:
    qq_id = identity(qq_id)
    try:
        data = _load_subjects(workspace)
    except ProfileError:
        return None
    for subj in data.get('subjects') or ():
        if not isinstance(subj, dict):
            continue
        primary = str(subj.get('primary_qq') or '').strip()
        if primary == qq_id:
            return subj
        for acc in subj.get('accounts') or ():
            if isinstance(acc, dict) and str(acc.get('qq') or '').strip() == qq_id:
                return subj
    return None


def _resolve_primary_qq(workspace: Path, qq_id: str) -> str:
    qq_id = identity(qq_id)
    subj = _subject_record(workspace, qq_id)
    if subj is not None:
        primary = str(subj.get('primary_qq') or '').strip()
        if primary.isdigit() and int(primary) > 0:
            return primary
    return qq_id


@dataclass(frozen=True)
class Profile:
    qq_id: str
    body: str
    revision: int
    preferences: dict
    removed_preferences: dict
    exists: bool


@dataclass(frozen=True)
class ProfileLayers:
    hot_card: str
    cold_card: str
    fact_locations: str
    is_layered: bool


def _classify_layer_heading(heading_text: str) -> str:
    label = heading_text.strip()
    for kind, prefix in (
        ('hot', '热卡'),
        ('cold', '冷卡'),
        ('locations', '所引用的事实位置'),
    ):
        if label == prefix:
            return kind
        if label.startswith(prefix) and label[len(prefix)] in ' \t（(:：-—':
            return kind
    return 'other'


def split_profile_layers(body: str) -> ProfileLayers:
    """Split a profile body into Hot Card, Cold Card, and Fact Locations.

    Unsplit legacy/stub/other-group profiles without explicit Cold Card or Fact
    Locations headings fall back with `is_layered=False` and full body as
    `hot_card`.
    """
    text = (body or '').strip()
    if not text:
        return ProfileLayers('', '', '', False)

    lines = text.splitlines()
    preamble_lines: list[str] = []
    sections: list[tuple[str, str]] = []
    current_kind: str | None = None
    current_lines: list[str] = []
    fence: str | None = None

    for line in lines:
        fence_match = _FENCE_RE.match(line)
        if fence_match:
            marker = fence_match.group(1)
            if fence is None:
                fence = marker[0]
            elif marker[0] == fence:
                fence = None
        if fence is None:
            h2_match = _H2_RE.match(line)
            if h2_match:
                if current_kind is not None:
                    sections.append((current_kind, '\n'.join(current_lines).strip()))
                current_kind = _classify_layer_heading(h2_match.group(1))
                current_lines = [line]
                continue
        if current_kind is None:
            preamble_lines.append(line)
        else:
            current_lines.append(line)

    if current_kind is not None:
        sections.append((current_kind, '\n'.join(current_lines).strip()))

    if not any(kind in {'cold', 'locations'} for kind, _ in sections):
        return ProfileLayers(text, '', '', False)

    preamble = '\n'.join(preamble_lines).strip()
    hot_parts: list[str] = [preamble] if preamble else []
    cold_parts: list[str] = []
    loc_parts: list[str] = []
    seen_cold_or_loc = False

    for kind, sec_text in sections:
        if not sec_text:
            continue
        if kind == 'hot':
            hot_parts.append(sec_text)
        elif kind == 'cold':
            seen_cold_or_loc = True
            cold_parts.append(sec_text)
        elif kind == 'locations':
            seen_cold_or_loc = True
            loc_parts.append(sec_text)
        elif not seen_cold_or_loc:
            hot_parts.append(sec_text)
        else:
            cold_parts.append(sec_text)

    return ProfileLayers(
        hot_card='\n\n'.join(hot_parts).strip(),
        cold_card='\n\n'.join(cold_parts).strip(),
        fact_locations='\n\n'.join(loc_parts).strip(),
        is_layered=True,
    )


def _managed_block(text: str):
    try:
        return split_block(text, *_MARKER_PAIRS)
    except ValueError as exc:
        raise ProfileError('Profile managed data markers are malformed.') from exc


def parse(qq_id: str, text: str, *, exists: bool = True) -> Profile:
    identity(qq_id)
    block = _managed_block(text)
    if block is None:
        return Profile(qq_id, text.strip(), 0, {}, {}, exists)
    before, raw, after, _ = block
    try:
        data = json.loads(raw)
        revision = data['revision']
        prefs = data['preferences']
        removed = data.get('removed_preferences', {})
        if type(revision) is not int or revision < 0 or not isinstance(prefs, dict) or not isinstance(removed, dict):
            raise ValueError()
        if any(not isinstance(record, dict) or not isinstance(record.get('preference'), str) for record in prefs.values()):
            raise ValueError()
    except (ValueError, TypeError, KeyError) as exc:
        raise ProfileError('Profile managed data is malformed.') from exc
    return Profile(qq_id, (before + after).strip(), revision, prefs, removed, exists)


def read_profile(workspace: Path, qq_id: str) -> Profile:
    qq_id = _resolve_primary_qq(workspace, qq_id)
    path = root(workspace) / f'{qq_id}.md'
    if not path.exists():
        return parse(qq_id, '', exists=False)
    if not path.resolve().is_relative_to(root(workspace).resolve()):
        raise ProfileError('Profile path escapes the member directory.')
    return parse(qq_id, path.read_text(encoding='utf-8'))


@contextmanager
def locked(workspace: Path):
    directory = root(workspace)
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / '.write.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


from azimuthd.core.files import atomic_write_text as atomic_text


def save(workspace: Path, profile: Profile) -> None:
    # Callers hold the common lock; foreground and background share revisions.
    if any(marker in profile.body for pair in _MARKER_PAIRS for marker in pair):
        raise ProfileError('Understanding text contains a managed data marker.')
    directory = root(workspace)
    path = directory / f'{identity(profile.qq_id)}.md'
    if not path.resolve().is_relative_to(directory.resolve()):
        raise ProfileError('Profile path escapes the member directory.')
    try:
        block = _managed_block(path.read_text(encoding='utf-8'))
    except FileNotFoundError:
        block = None
    # Existing files keep their pair even in a workspace with mixed generations.
    # New files must also be readable by the workspace's current Dreaming producer.
    start, end = block[3] if block else (
        _LEGACY_MARKERS if _declared_format(workspace) == _LEGACY_FORMAT else (START, END)
    )
    data = json.dumps({'revision': profile.revision, 'preferences': profile.preferences,
                       'removed_preferences': profile.removed_preferences}, ensure_ascii=False, indent=2)
    data = data.replace('<', '\\u003c').replace('>', '\\u003e')
    atomic_text(path, profile.body.rstrip() + '\n\n' + start + '\n' + data + '\n' + end + '\n')


def update_understanding(workspace: Path, qq_id: str, body: str, expected_revision: int) -> Profile:
    if not isinstance(body, str) or not body.strip():
        raise ProfileError('Provide the updated member understanding.')
    layers = split_profile_layers(body)
    if layers.is_layered and not layers.hot_card:
        raise ProfileError('Layered profile must retain a non-empty hot card.')
    qq_id = _resolve_primary_qq(workspace, qq_id)
    with locked(workspace):
        current = read_profile(workspace, qq_id)
        if current.body == body.strip():
            return current
        if current.revision != expected_revision:
            raise ProfileConflict(f'{qq_id}: expected revision {expected_revision}, current {current.revision}; re-read and merge.')
        updated = Profile(qq_id, body.strip(), current.revision + 1,
                          current.preferences, current.removed_preferences, True)
        save(workspace, updated)
        return updated


def update_preference(workspace: Path, qq_id: str, *, operation: str, key: str,
                      preference: str, source: dict, source_kind: str = 'explicit_request',
                      confidence: str | None = None) -> dict:
    from azimuthd.surfaces.qq.protocol.personal_preferences import preference_record, require_source

    require_source(qq_id, source)
    qq_id = _resolve_primary_qq(workspace, qq_id)
    with locked(workspace):
        current = read_profile(workspace, qq_id)
        prefs, removed = dict(current.preferences), dict(current.removed_preferences)
        if operation == 'set':
            prefs[key] = preference_record(prefs.get(key, {}), preference=preference, source=source,
                                           source_kind=source_kind, confidence=confidence)
            removed.pop(key, None)
        else:
            previous = prefs.pop(key, None)
            removed[key] = {'previous': previous or removed.get(key, {}).get('previous'), 'source': dict(source)}
        subj = _subject_record(workspace, qq_id)
        title = f'# {qq_id} / {subj["canonical_name"]}' if subj and subj.get('canonical_name') else f'# {qq_id}'
        body = current.body or f'{title}\n\n尚未整理其他个人了解。'
        save(workspace, Profile(qq_id, body, current.revision + 1, prefs, removed, True))
        return prefs


def migrate(workspace: Path) -> dict:
    """Move legacy explicit records into profiles before retiring their AGENTS copy."""
    from azimuthd.surfaces.qq.protocol.personal_preferences import _split, _managed_block as preference_block
    agents = Path(workspace) / 'AGENTS.md'
    text = agents.read_text(encoding='utf-8') if agents.exists() else ''
    before, records, after = _split(text)
    with locked(workspace):
        for qq_id, own in records.items():
            identity(qq_id)
            if not isinstance(own, dict):
                raise ProfileError('Legacy personal preferences are malformed.')
            primary = _resolve_primary_qq(workspace, qq_id)
            current = read_profile(workspace, primary)
            merged = dict(own)
            merged.update(current.preferences)
            for key in current.removed_preferences:
                merged.pop(key, None)
            if merged != current.preferences or not current.exists:
                save(workspace, Profile(primary, current.body or f'# {primary}\n\n尚未整理其他个人了解。',
                                        current.revision + 1, merged, current.removed_preferences, True))
        format_name = FORMAT
        if _declared_format(workspace) == _LEGACY_FORMAT:
            format_name = _LEGACY_FORMAT  # Keep the old producer's enablement declaration.
        else:
            atomic_text(root(workspace) / '.format.json', json.dumps({'format': format_name}) + '\n')
        if preference_block(text):
            atomic_text(agents, before.rstrip() + '\n' + after.lstrip())
    return {'format': format_name, 'migrated_people': len(records)}
