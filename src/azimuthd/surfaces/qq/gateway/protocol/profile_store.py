"""Per-member profiles shared by immediate preferences and background dreaming."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import json
import math
import os
from pathlib import Path
import re
import stat

from azimuthd.surfaces.qq.gateway.protocol._managed_markdown import split_block

START = '<!-- GROUP PROFILE DATA START -->'
END = '<!-- GROUP PROFILE DATA END -->'
FORMAT = 'group-profiles-v1'
_LEGACY_FORMAT = 'az-profiles-v1'
_LEGACY_MARKERS = ('<!-- AZ PROFILE DATA START -->', '<!-- AZ PROFILE DATA END -->')
_MARKER_PAIRS = ((START, END), _LEGACY_MARKERS)
_SUBJECTS_SCHEMA = 'group-member-subjects-v1'
_LEGACY_SUBJECTS_SCHEMA = 'az-member-subjects-v1'
_HEADING_RE = re.compile(r'^ {0,3}#{1,6}[ \t]+(.+?)[ \t]*#*[ \t]*$')
_COLD_MARKER = re.compile(r'冷卡|事实位置|cold[ \t]+card|fact[ \t]+locations', re.I)
_FENCE_RE = re.compile(r'^[ \t]*(`{3,}|~{3,})')


class ProfileError(ValueError):
    pass


class ProfileConflict(ProfileError):
    pass


def identity(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r'[1-9][0-9]*', value):
        raise ProfileError('A verified positive QQ identity is required.')
    return value


def root(workspace: Path) -> Path:
    return Path(workspace) / 'memory' / 'profiles'


def _declared_format(workspace: Path) -> str | None:
    try:
        value = json.loads(_read_local_profile_file(workspace, '.format.json'))['format']
        return value if isinstance(value, str) else None
    except (FileNotFoundError, NotADirectoryError):
        return None
    except (ValueError, KeyError, TypeError) as exc:
        raise ProfileError('Invalid profile format declaration.') from exc


def enabled(workspace: Path) -> bool:
    return _declared_format(workspace) in (FORMAT, _LEGACY_FORMAT)


def _load_subjects(workspace: Path | None = None, *, dir_fd=None) -> dict:
    try:
        data = json.loads(_read_regular('subjects.json', dir_fd=dir_fd) if dir_fd is not None else
                          _read_local_profile_file(workspace, 'subjects.json'))
    except (FileNotFoundError, NotADirectoryError):
        return {}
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


def _read_regular(path: Path | str, *, max_bytes: int | None = None, dir_fd=None) -> str:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    with os.fdopen(fd, 'rb') as handle:
        info = os.fstat(handle.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ProfileError('Expected a regular, unlinked profile data file.')
        raw = handle.read() if max_bytes is None else handle.read(max_bytes + 1)
    if max_bytes is not None and len(raw) > max_bytes:
        raise ProfileError('Profile data exceeds its read budget.')
    return raw.decode('utf-8')


def _read_local_profile_file(workspace: Path, name: str) -> str:
    from azimuthd.core.policy.routes.hot_document import pinned_directory
    with pinned_directory(Path(workspace), 'memory', 'profiles') as fd:
        return _read_regular(name, dir_fd=fd)


def cross_group_primary(qq_id: str, identity_map: Path | None) -> str:
    """Host-only account normalization; no names or original group metadata."""
    if identity_map is None:
        # The workspace registry can decorate local memory, but cannot
        # authorize an alias to read or edit a shared subject's data.
        return identity(qq_id)
    path = Path(identity_map)
    if path.resolve() != path:
        raise ProfileError('Invalid shared identity map path.')
    try:
        accounts = json.loads(_read_regular(path))
        if not isinstance(accounts, dict):
            raise ValueError()
        primary = identity(accounts.get(identity(qq_id), qq_id))
        if accounts.get(primary, primary) != primary:
            raise ValueError()
        return primary
    except (ValueError, UnicodeError) as exc:
        raise ProfileError('Invalid shared identity map.') from exc


def read_base_impression(directory: Path, primary: str, *, max_bytes: int) -> str:
    from azimuthd.core.policy.routes.hot_document import pinned_directory
    with pinned_directory(directory) as fd:
        return read_pinned_impression(fd, primary, max_bytes=max_bytes)


def read_pinned_impression(fd, primary, *, max_bytes):
    return _read_regular(f'{identity(primary)}.md', max_bytes=max_bytes, dir_fd=fd).strip()


def read_pinned_profile(fd, primary):
    primary = identity(primary)
    try:
        if fd is not None:
            return parse(primary, _read_regular(f'{primary}.md', dir_fd=fd))
    except FileNotFoundError:
        pass
    return parse(primary, '', exists=False)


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
    label = heading_text.strip().casefold()
    for kind, prefix in (
        ('hot', '热卡'),
        ('cold', '冷卡'),
        ('locations', '所引用的事实位置'),
        ('hot', 'hot card'),
        ('cold', 'cold card'),
        ('locations', 'fact locations'),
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
    text = (body or '').strip('\r\n')
    if not text.strip():
        return ProfileLayers('', '', '', False)

    lines = text.splitlines()
    preamble_lines: list[str] = []
    sections: list[tuple[str, str]] = []
    current_kind: str | None = None
    current_level = 0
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
            heading = _HEADING_RE.match(line)
            stripped = line.lstrip()
            ambiguous = not heading and stripped.startswith(('#', '**', '__')) and _COLD_MARKER.search(stripped)
            kind = _classify_layer_heading(heading[1]) if heading else 'other'
            if ambiguous or (heading and kind == 'other' and _COLD_MARKER.search(heading[1])):
                kind = 'cold'
            level = len(stripped) - len(stripped.lstrip('#')) if heading else 6
            if heading and current_kind in {'cold', 'locations'} and level > current_level:
                current_lines.append(line)
                continue
            if heading or ambiguous:
                current_level = level
                if current_kind is not None:
                    sections.append((current_kind, '\n'.join(current_lines).strip()))
                current_kind = kind
                current_lines = [line]
                continue
        if current_kind is None:
            preamble_lines.append(line)
        else:
            current_lines.append(line)

    if current_kind is not None:
        sections.append((current_kind, '\n'.join(current_lines).strip()))

    if not any(kind in {'cold', 'locations'} for kind, _ in sections):
        return ProfileLayers(text.strip(), '', '', False)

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
        return Profile(qq_id, text.strip('\r\n'), 0, {}, {}, exists)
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
    return Profile(qq_id, (before + after).strip('\r\n'), revision, prefs, removed, exists)


def read_profile(workspace: Path, qq_id: str) -> Profile:
    qq_id = _resolve_primary_qq(workspace, qq_id)
    try:
        return parse(qq_id, _read_local_profile_file(workspace, f'{qq_id}.md'))
    except FileNotFoundError:
        return parse(qq_id, '', exists=False)


@contextmanager
def locked(workspace: Path):
    directory = root(workspace)
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / '.write.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


from azimuthd.core.authority.grants.files import atomic_write_json, atomic_write_text as atomic_text


def _shared_path(directory: Path, primary: str) -> Path:
    directory = Path(directory)
    if directory.resolve() != directory:
        raise ProfileError('Invalid shared preference directory.')
    return directory / f'{identity(primary)}.json'


def _read_shared_state(path: Path) -> dict:
    try:
        state = json.loads(_read_regular(path))
    except FileNotFoundError:
        return {'revision': 0, 'preferences': {}, 'removed_preferences': {}}
    except (ValueError, UnicodeError) as exc:
        raise ProfileError('Invalid shared preference record.') from exc
    if (not isinstance(state, dict) or type(state.get('revision')) is not int or state['revision'] < 0
            or not all(isinstance(state.get(field), dict) for field in ('preferences', 'removed_preferences'))
            or any(not isinstance(r, dict) or not isinstance(r.get('preference'), str)
                   for r in state['preferences'].values())
            or any(not isinstance(r, dict) for r in state['removed_preferences'].values())
            or state['preferences'].keys() & state['removed_preferences'].keys()):
        raise ProfileError('Invalid shared preference record.')
    return state


def read_shared_preferences(directory: Path, primary: str) -> dict:
    return _read_shared_state(_shared_path(directory, primary))['preferences']


@contextmanager
def _shared_lock(path: Path):
    # Provisioning owns the directory; never fall back to a writable workspace.
    fd = os.open(path.with_suffix('.lock'), os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ProfileError('Invalid shared preference lock.')
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def update_shared_preference(directory: Path, primary: str, *, operation: str, key: str,
                             preference: str, source: dict, source_kind: str, confidence: str | None) -> dict:
    from azimuthd.surfaces.qq.gateway.protocol.personal_preferences import PreferenceError, preference_record

    identity(source.get('group_id'))
    created = source.get('input_created')
    if type(created) not in (int, float) or not math.isfinite(created) or created <= 0:
        raise PreferenceError('A verified shared-preference input is required.')
    path = _shared_path(directory, primary)
    with _shared_lock(path):
        state = _read_shared_state(path)
        own, removed = state['preferences'], state['removed_preferences']
        previous = own.get(key, {})
        tombstone = removed.get(key, {})
        last = (previous or tombstone).get('source', {})
        if last.get('input_created', 0) >= created:
            if last == source and (operation == 'remove' and tombstone
                                    or operation == 'set' and previous.get('preference') == preference.strip()):
                return own
            raise ProfileConflict('A newer preference operation already exists; use a new member message.')
        if operation == 'set':
            own[key] = preference_record(previous, preference=preference, source=source,
                                         source_kind=source_kind, confidence=confidence)
            removed.pop(key, None)
        else:
            removed[key] = {'source': dict(source),
                            'previous': own.pop(key, None) or tombstone.get('previous')}
        state['revision'] += 1
        atomic_write_json(path, state, mode=0o600, preserve_mode=False)
        return own


def seed_shared_preferences(workspace: Path, directory: Path, identity_map: Path, source_group: str) -> int:
    """Import managed blocks only (not profile text); run before switching the route.

    Existing shared keys and tombstones win over all local records. The caller
    owns the migration window: block legacy writers through route cutover.
    """
    identity(source_group)
    imported = 0
    by_primary: dict[str, list[Profile]] = {}
    for file in sorted(root(workspace).glob('*.md')):
        if not re.fullmatch(r'[1-9][0-9]*', file.stem):
            continue
        local = parse(file.stem, _read_local_profile_file(workspace, file.name))
        if not (local.preferences or local.removed_preferences):
            continue
        primary = cross_group_primary(file.stem, identity_map)
        by_primary.setdefault(primary, []).append(local)
    for primary, profiles in by_primary.items():
        path = _shared_path(directory, primary)
        with _shared_lock(path):
            state = _read_shared_state(path)
            own, removed = state['preferences'], state['removed_preferences']
            # Known tombstones win over records even in a legacy inconsistent file.
            changed = False
            for field, dest in (('removed_preferences', removed), ('preferences', own)):
                for local in sorted(profiles, key=lambda p: p.qq_id != primary):
                    for key, record in getattr(local, field).items():
                        if key not in own and key not in removed and isinstance(record, dict):
                            dest[key] = {**record,
                                         'source': {**(record.get('source') or {}), 'group_id': source_group}}
                            changed = True
            if changed:
                state['revision'] += 1
                atomic_write_json(path, state, mode=0o600, preserve_mode=False)
                imported += 1
    return imported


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
    from azimuthd.surfaces.qq.gateway.protocol.personal_preferences import preference_record, require_source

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
    from azimuthd.surfaces.qq.gateway.protocol.personal_preferences import _split, _managed_block as preference_block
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
