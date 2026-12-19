"""Alternate AGY login states (other Google accounts) usable as quota failover.

AGY 的登录态是 ``$HOME/.gemini/antigravity-cli/antigravity-oauth-token`` 一份文件，
CLI 本身没有账号切换能力。多账号因此靠“每个账号一份隔离 HOME”实现：本模块只负责
读取账号登记表，并把非当前账号暴露成 FallbackHarness 的一条候选路由。

旧版备用账号登记表的结构::

    {"accounts": {"primary": {"home": "...", "email": "..."},
                  "account-2": {"home": "...", "email": "..."}}}

``home`` 是该账号隔离 HOME 的根；其 token 位于
``<home>/.gemini/antigravity-cli/antigravity-oauth-token``。
"""
from __future__ import annotations
from azimuthd.core.edge.ports.paths import setting as deployment_setting
from azimuthd.core.edge.ports import paths

from pathlib import Path
import shutil

from azimuthd.tools.process.agy_account_paths import ACCOUNT_ID, account_token, gemini_api_account_home, private_account_home, public_account_home, public_accounts_root, read_accounts, valid_account_id

DEFAULT_REGISTRY = str(paths.resolve_state_dir() / 'google/agy-accounts/accounts.json')
def registry_path(cfg=None) -> Path:
    explicit = (cfg or {}).get('agy_accounts_file') or deployment_setting('CORTEX_AGY_ACCOUNTS_FILE')
    return Path(explicit) if explicit else Path(DEFAULT_REGISTRY)


def agy_conversation_db(*, native_id, target, config, base_home, isolated, bound):
    """Locate one AGY attempt via its bound account, never scan sibling HOMEs."""
    if not native_id or Path(native_id).name != native_id or native_id.startswith('.'):
        return None
    account = config.get('agy_account_id') if bound else None
    credential = config.get('_credential_account') if bound else None
    if valid_account_id(credential):
        from azimuthd.harnesses.common.credential_binder import CredentialBinder
        home = CredentialBinder(config, 'agy').account_home(target, credential)
    elif not base_home:
        return None
    elif account == 'gemini-api' or (bound and config.get('provider') == 'gemini-api'):
        home = gemini_api_account_home(base_home, registry_path(config), public=isolated)
    elif valid_account_id(account) and account != 'primary':
        if isolated:
            home = public_account_home(base_home, account)
        else:
            entry = next((row for row in load_accounts(config) if row['id'] == account), None)
            if entry is None:
                return None
            home = private_account_home(entry, base_home)
    else:
        home = Path(base_home)
    db_path = home / '.gemini/antigravity-cli/conversations' / (native_id + '.db')
    return db_path if db_path.is_file() else None


def load_accounts(cfg=None, *, exclude_home=None) -> list:
    return read_accounts(registry_path(cfg), exclude_home=exclude_home)


# 这些配置决定“同一个群在备用账号上看到的能力”与主账号一致：MCP 服务器、
# 权限/信任工作区、hooks 与内置插件目录。会话、token、日志、缓存仍各自独立。
MIRRORED_CONFIG = (
    '.gemini/config/mcp_config.json',
    '.gemini/antigravity-cli/settings.json',
    '.gemini/antigravity-cli/hooks.json',
    '.gemini/antigravity-cli/builtin',
)


def gemini_api_home(primary_home, *, public, cfg=None):
    """Seed a durable per-binding API HOME, without an OAuth authority."""
    from azimuthd.harnesses.codex.cold_home import _locked, initialize_agy_settings, require_private_native_paths
    from azimuthd.core.authority.grants.files import atomic_write_json
    import json

    primary = Path(primary_home).expanduser().resolve()
    home = gemini_api_account_home(primary, registry_path(cfg), public=public)
    cli = '.gemini/antigravity-cli'
    require_private_native_paths(home.parent)
    with _locked(home.parent / '.init.lock'):
        if account_token(home).exists() or account_token(home).is_symlink():
            raise ValueError('Gemini API HOME must not contain an OAuth token')
        _seed_isolated_config(home, primary)
        settings_path = home / cli / 'settings.json'
        if public:
            initialize_agy_settings(settings_path, default={'enableTerminalSandbox': True, 'modelProvider': 'gemini'})
        settings = json.loads(settings_path.read_text()) if settings_path.exists() else {}
        if settings.get('modelProvider') != 'gemini':
            settings['modelProvider'] = 'gemini'
            atomic_write_json(settings_path, settings, mode=0o600, preserve_mode=False)
    return home


def materialized_home(account: dict, primary_home, *, public=False) -> Path:
    """Return this account's HOME for one primary home, seeding it on first use.

    每个主 HOME（通常是一个群）在备用账号下都有独立的镜像 HOME：token 指向该
    账号，配置项软链到主 HOME，因此 MCP/权限/hooks 与主账号完全一致，而会话、
    日志与缓存不会跨群或跨账号混在一起。
    """
    primary = Path(primary_home).expanduser()
    if public:
        return _materialize_public_home(account, primary)
    home = private_account_home(account, primary)
    token_dir = home / '.gemini/antigravity-cli'
    token_dir.mkdir(parents=True, exist_ok=True)
    token = token_dir / 'antigravity-oauth-token'
    source_token = account_token(account['home'])
    if not token.exists() and source_token.is_file():
        token.symlink_to(source_token)
    for relative in MIRRORED_CONFIG:
        source = primary / relative
        target = home / relative
        if source.exists() and not target.exists() and not target.is_symlink():
            target.parent.mkdir(parents=True, exist_ok=True)
            target.symlink_to(source, target_is_directory=source.is_dir())
    return home


def _materialize_public_home(account, primary):
    from azimuthd.harnesses.codex.cold_home import _locked, initialize_agy_settings, require_private_native_paths

    home = public_account_home(primary, account['id'])
    root = home.parent
    require_private_native_paths(root)
    with _locked(root / '.init.lock'):
        _seed_isolated_config(home, primary)
        initialize_agy_settings(home / '.gemini/antigravity-cli/settings.json')
        token = account_token(home)
        source_token = account_token(account['home'])
        if not token.exists() and not token.is_symlink() and source_token.is_file():
            token.symlink_to(source_token)
    return home


def _seed_isolated_config(home, primary):
    from azimuthd.harnesses.codex.cold_home import require_private_native_paths
    from azimuthd.core.authority.grants.files import atomic_write_bytes

    cli = '.gemini/antigravity-cli'
    project_dirs = ('.gemini/config/projects', f'{cli}/projects')
    require_private_native_paths(home, '.gemini/config', cli, f'{cli}/brain',
                                 f'{cli}/conversations', *project_dirs, *MIRRORED_CONFIG)
    for directory in (home, home / '.gemini', home / cli):
        directory.mkdir(mode=0o700, exist_ok=True)
    # Keep project grants and native state separate. AGY owns its built-ins;
    # do not follow symlinks outside the binding HOME or copy credential files.
    for source in [*(primary / relative for relative in MIRRORED_CONFIG),
                   *(p for relative in project_dirs for p in (primary / relative).glob('*.json'))]:
        target = home / source.relative_to(primary)
        if (source.is_file() and source.resolve().is_relative_to(primary)
                and not target.exists() and not target.is_symlink()):
            target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            atomic_write_bytes(target, source.read_bytes(), mode=0o600)
