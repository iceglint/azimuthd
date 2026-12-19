"""One file-selection path for the owner's current base, across adapters."""
from dataclasses import replace
import json
from pathlib import Path
import tomllib


WORKSPACE_DEV_START = '<!-- WORKSPACE_DEVELOPER_INSTRUCTIONS_START -->'
WORKSPACE_DEV_END = '<!-- WORKSPACE_DEVELOPER_INSTRUCTIONS_END -->'


def configured_source(home, override=None):
    home = Path(home)
    if override is None:
        file = home / 'config.toml'
        config = tomllib.loads(file.read_text()) if file.is_file() else {}
        value = config.get('model_instructions_file')
    else:
        value = override
    if value is None:
        return None
    path = Path(value)
    if not path.is_absolute():
        path = home / path
    return path.resolve(strict=True)


def configured_base(home, override=None):
    path = configured_source(home, override)
    return path.read_text(encoding='utf-8').strip() if path is not None else None


def workspace_developer_instructions(workspace):
    if not workspace:
        return None
    path = Path(workspace) / '.agents' / 'instructions' / 'developer-instructions.md'
    return path.read_text(encoding='utf-8').strip() if path.is_file() else None


def merge_workspace_developer_instructions(text, workspace):
    extra = workspace_developer_instructions(workspace)
    base = str(text or '')
    if WORKSPACE_DEV_START in base and WORKSPACE_DEV_END in base:
        before, rest = base.split(WORKSPACE_DEV_START, 1)
        _, after = rest.split(WORKSPACE_DEV_END, 1)
        base = (before.rstrip() + ('\n\n' + after.lstrip() if after.strip() else '')).strip()
    if not extra:
        return base
    block = f'{WORKSPACE_DEV_START}\n{extra}\n{WORKSPACE_DEV_END}'
    return f'{base.rstrip()}\n\n{block}' if base.strip() else block


def refresh_base(session):
    from azimuthd.core.cognition.projection.prompts import is_isolated_review, review_session
    if is_isolated_review(session):
        return review_session(session)
    cfg = dict(session.config)
    previous_overflow = cfg.pop('_workspace_instruction_overflow', '')
    updated = bool(previous_overflow)
    if previous_overflow:
        cfg['developer_instructions'] = str(cfg.get('developer_instructions') or '').removesuffix(previous_overflow).rstrip()
    source = cfg.get('base_instructions_config')
    if source and _accepts_configured_base(session):
        selected = json.loads(Path(source).read_text())
        expected = cfg.get('base_instructions_owner') or {
            'team_id': cfg.get('team_id'), 'owner_user_id': cfg.get('owner_user_id')}
        if any(expected.get(k) != selected.get(k) for k in ('team_id', 'owner_user_id')):
            raise ValueError('base instruction source owner mismatch')
        cfg['base_instructions'] = configured_base(cfg['codex_home'], selected.get('base_instructions_file'))
        updated = True
    elif source:
        cfg.pop('base_instructions', None)
        updated = True
    if workspace_developer_instructions(session.workspace) is not None or WORKSPACE_DEV_START in str(cfg.get('developer_instructions') or ''):
        cfg['developer_instructions'] = merge_workspace_developer_instructions(
            cfg.get('developer_instructions'), session.workspace
        )
        updated = True
    from azimuthd.core.edge.ports.platform_registry import activate
    adapter = activate(session.target.platform)
    if session.workspace and adapter and adapter.continuation:
        overflow = adapter.continuation(Path(session.workspace))
        if overflow:
            cfg['_workspace_instruction_overflow'] = '\n\n'.join(overflow.values())
            cfg['developer_instructions'] = '\n\n'.join(filter(None, (
                cfg.get('developer_instructions'), cfg['_workspace_instruction_overflow'],
            )))
            updated = True
    return replace(session, config=cfg) if updated else session


def without_foreign_base(session):
    """A route change may keep the source binding but not the Codex base payload."""
    cfg = session.config
    if _accepts_configured_base(session) or not cfg.get('base_instructions_config'):
        return session
    return replace(session, config={k: v for k, v in cfg.items() if k != 'base_instructions'})


def _accepts_configured_base(session):
    from azimuthd.core.edge.ports.harness_registry import prompt_transport
    return prompt_transport().accepts_configured_base(session.harness)
