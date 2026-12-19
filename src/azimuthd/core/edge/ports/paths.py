"""Centralized configuration, runtime directory, and CLI executable resolution.

Allows Cortex to run on any clean Linux server from explicit JSON config or
standard user/environment defaults, without requiring a specific account, virtual environment, or repository layout.
"""
from __future__ import annotations

from azimuthd.tools.process.environment import env_value
from functools import lru_cache
import json
import os
from pathlib import Path
import shutil
import sys
from typing import Mapping

CORTEX_SRC_ROOT = Path(__file__).resolve().parents[4]
STANDALONE_STATE_DIR = Path('/srv/cortex')


def _deployment_defaults():
    """Trusted host data beside a managed runtime-checkout; never scan the cwd."""
    checkout = CORTEX_SRC_ROOT.parent
    if checkout.name != 'runtime-checkout':
        return {}
    path = checkout.parent / 'deployment-defaults.json'
    try:
        info = path.stat()
        return _read_deployment_defaults(path, (info.st_dev, info.st_ino, info.st_mtime_ns,
                                                info.st_ctime_ns, info.st_size))
    except (FileNotFoundError, PermissionError):
        # Standalone installations and isolated tool clients have no host profile.
        return {}


@lru_cache(maxsize=1)
def _read_deployment_defaults(path, _version):
    return json.loads(path.read_text())


_deployment_defaults.cache_clear = _read_deployment_defaults.cache_clear


def setting(key, default=None):
    return env_value(key, _deployment_defaults().get(key, default))


def deployment_workspace(key: str, workspace: Path):
    return _deployment_defaults().get(key, {}).get(str(workspace.resolve()), {})


def _cfg_str(cfg: Mapping | None, *keys: str) -> str | None:
    if not isinstance(cfg, Mapping):
        return None
    for key in keys:
        val = cfg.get(key)
        if isinstance(val, (str, Path)) and str(val).strip():
            return str(val).strip()
    return None


def executable(name):
    return shutil.which(name) or name


def service_tools():
    return resolve_shared_tools_dir() or resolve_state_dir() / 'tools'


def python_bin():
    return Path(resolve_python_executable()).parent


def resolve_state_dir(cfg: Mapping | None = None) -> Path:
    explicit = _cfg_str(cfg, 'state_dir') or env_value('AZIMUTH_DATA_DIR') or setting('CORTEX_STATE_DIR')
    if explicit:
        return Path(explicit)
    if STANDALONE_STATE_DIR.exists():
        return STANDALONE_STATE_DIR
    return Path(os.environ.get('XDG_STATE_HOME') or Path.home()/'.local/state') / 'cortex'


def resolve_cortex_config_path(explicit: str | Path | None = None) -> Path:
    if explicit:
        return Path(explicit)
    env_val = env_value('AZIMUTH_CONFIG', '').strip()
    if env_val:
        return Path(env_val)
    if env_value('AZIMUTH_DATA_DIR') or setting('CORTEX_STATE_DIR') or (STANDALONE_STATE_DIR / 'config.json').is_file():
        return resolve_state_dir() / 'config.json'
    return config_dir() / 'config.json'


def config_dir():
    return Path(os.environ.get('XDG_CONFIG_HOME') or Path.home()/'.config') / 'cortex'


def resolve_core_db(cfg: Mapping | None = None) -> Path:
    explicit = _cfg_str(cfg, 'db_path', 'core_db', 'cortex_db') or env_value('AZIMUTH_DB_PATH', '').strip()
    if explicit:
        return Path(explicit)
    return resolve_state_dir(cfg) / 'core.sqlite3'


def resolve_python_executable(cfg: Mapping | None = None) -> str:
    explicit = _cfg_str(cfg, 'python') or env_value('AZIMUTH_PYTHON', '').strip()
    if explicit:
        return explicit
    if sys.executable and Path(sys.executable).is_file():
        return sys.executable
    return shutil.which('python3') or 'python3'


def resolve_python_env(cfg: Mapping | None = None) -> Path | None:
    explicit = _cfg_str(cfg, 'python_env') or env_value('AZIMUTH_PYTHON_ENV', '').strip()
    if explicit:
        cand = Path(explicit)
        return cand if (cand / 'bin/python').is_file() else None
    py = _cfg_str(cfg, 'python') or env_value('AZIMUTH_PYTHON', '').strip()
    if py:
        py_path = Path(py)
        if py_path.parent.name == 'bin' and (py_path.parent.parent / 'bin/python').is_file():
            return py_path.parent.parent
    prefix = Path(sys.prefix)
    if (prefix / 'bin/python').is_file() and (
        (prefix / 'pyvenv.cfg').is_file() or (prefix / 'conda-meta/history').is_file()
    ):
        return prefix
    return None


def _tool(cfg, name, *keys):
    return (_cfg_str(cfg, *keys) or setting(f'CORTEX_{name.upper()}_EXECUTABLE')
            or executable(name))


def resolve_codex_executable(cfg: Mapping | None = None) -> str:
    return _tool(cfg, 'codex', 'codex_executable')


def resolve_agy_executable(cfg: Mapping | None = None) -> str:
    return _tool(cfg, 'agy', 'agy_executable', '_agy_executable')


def resolve_codex_home(cfg: Mapping | None = None) -> Path:
    explicit = _cfg_str(cfg, 'codex_home')
    if not explicit and isinstance(cfg, Mapping) and isinstance(cfg.get('environment'), Mapping):
        explicit = _cfg_str(cfg['environment'], 'CODEX_HOME')
    if not explicit:
        explicit = os.environ.get('CODEX_HOME', '').strip() or None
    if explicit:
        return Path(explicit)
    return Path.home() / '.codex'


def resolve_agy_cli_dir(cfg: Mapping | None = None) -> Path:
    explicit_dir = _cfg_str(cfg, 'agy_cli_dir') or env_value('AZIMUTH_AGY_CLI_DIR', '').strip()
    if explicit_dir:
        return Path(explicit_dir)
    home = _cfg_str(cfg, 'agy_home')
    if not home and isinstance(cfg, Mapping) and isinstance(cfg.get('environment'), Mapping):
        home = _cfg_str(cfg['environment'], 'HOME')
    base = Path(home) if home else Path(os.environ.get('HOME') or Path.home())
    if (base / 'antigravity-oauth-token').exists() or base.name == 'antigravity-cli':
        return base
    return base / '.gemini/antigravity-cli'


def resolve_dsh_executable(cfg: Mapping | None = None) -> str:
    return _tool(cfg, 'dsh', 'dsh_executable')


def resolve_claude_executable(cfg: Mapping | None = None) -> str:
    return _tool(cfg, 'claude', 'claude_executable')


def resolve_dsh_home(cfg: Mapping | None = None) -> Path:
    explicit = _cfg_str(cfg, 'dsh_home')
    if not explicit and isinstance(cfg, Mapping) and isinstance(cfg.get('environment'), Mapping):
        explicit = _cfg_str(cfg['environment'], 'DSH_HOME')
    if not explicit:
        explicit = os.environ.get('DSH_HOME', '').strip() or None
    if explicit:
        return Path(explicit)
    return Path.home() / '.dsh'


def resolve_deepseek_api_key_file(cfg: Mapping | None = None) -> Path:
    explicit = _cfg_str(cfg, 'deepseek_api_key_file', 'dsh_api_key_file') or setting('CORTEX_DEEPSEEK_ENV', '').strip()
    if explicit:
        return Path(explicit)
    for cand in (
        config_dir() / 'deepseek.env',
        resolve_state_dir(cfg) / 'deepseek.env',
    ):
        if cand.is_file():
            return cand
    return config_dir() / 'deepseek.env'


def resolve_ark_api_key_file(cfg: Mapping | None = None) -> Path:
    explicit = _cfg_str(cfg, 'ark_api_key_file') or setting('CORTEX_ARK_ENV', '').strip()
    if explicit:
        return Path(explicit)
    for cand in (
        config_dir() / 'ark.env',
        resolve_state_dir(cfg) / 'ark.env',
    ):
        if cand.is_file():
            return cand
    return config_dir() / 'ark.env'


def resolve_shared_center_root(cfg: Mapping | None = None) -> Path | None:
    legacy_key = setting('CORTEX_LEGACY_SUPPORT_CONFIG_KEY')
    legacy_env = setting('CORTEX_LEGACY_SUPPORT_ENV_KEY')
    explicit = (_cfg_str(cfg, 'shared_support_dir') or (_cfg_str(cfg, legacy_key) if legacy_key else None)
                or setting('CORTEX_SHARED_SUPPORT_DIR')
                or (setting(legacy_env) if legacy_env else None))
    if explicit:
        cand = Path(explicit)
        return cand if cand.is_dir() else None
    return None


def resolve_shared_docs_dir(cfg: Mapping | None = None) -> Path:
    explicit = _cfg_str(cfg, 'shared_docs_dir') or env_value('AZIMUTH_SHARED_DOCS_DIR', '').strip()
    if explicit:
        return Path(explicit)
    center = resolve_shared_center_root(cfg)
    if center and (center / 'docs').is_dir():
        return center / 'docs'
    return resolve_state_dir(cfg) / 'shared-docs'


def resolve_shared_tools_dir(cfg: Mapping | None = None) -> Path | None:
    explicit = _cfg_str(cfg, 'shared_tools_dir') or setting('CORTEX_SHARED_TOOLS_DIR', '').strip()
    if explicit:
        cand = Path(explicit)
        return cand if cand.is_dir() else None
    center = resolve_shared_center_root(cfg)
    if center and (center / 'tools').is_dir():
        return center / 'tools'
    return None


def resolve_infractl(cfg: Mapping | None = None) -> str | None:
    explicit = _cfg_str(cfg, 'incident_cli') or setting('CORTEX_INCIDENT_CLI', '').strip()
    return explicit if explicit and Path(explicit).is_file() else None


def resolve_task_executable(source=None):
    """Keep source deployments working, or resolve the installed console script."""
    import shutil
    if source and Path(source).is_file():
        return str(source)
    for name in ('azimuth-task', 'cortex-task'):
        sibling = Path(sys.executable).parent / name
        if sibling.is_file():
            return str(sibling)
        if found := shutil.which(name):
            return found
    return None


def read_config(path):
    config=json.loads(Path(path).read_text())
    for field in ('db_path','state_dir'):
        if field not in config: raise ValueError('config missing '+field)
    return config
