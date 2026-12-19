"""Resolve only the host-local configuration needed by standalone tools."""
from azimuthd.tools.process.environment import env_value
import json
import os
from pathlib import Path
import stat


DEFAULT_RENDER_PORT = 18187


def render_port(config, override=None, *, default=DEFAULT_RENDER_PORT, env_port=None):
    if override is not None:
        return override
    return int(env_port or config.get('renderer_port', default))


def path(value):
    return Path(value).expanduser().resolve()


def config_exists(candidate):
    # Unlike is_file/lexists, a permission failure is not "not configured".
    try:
        Path(candidate).lstat()
    except FileNotFoundError:
        return False
    return True


def location():
    if value := (env_value("AZIMUTH_DATA_DIR") or env_value("AZIMUTH_STATE_DIR")):
        return path(value)
    if config_exists("cortex-data/config.json"):
        return path("cortex-data")
    return path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state") / "cortex"


def read_config(*, strict=False):
    explicit = env_value("AZIMUTH_CONFIG")
    if explicit:
        candidate = Path(explicit).expanduser()
    else:
        candidate = location() / "config.json"
        if not config_exists(candidate):
            candidate = path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config") / "cortex/config.json"
    required = strict and (explicit or config_exists(candidate))
    file = candidate.resolve()
    try:
        data = json.loads(file.read_text(encoding="utf-8"))
    except FileNotFoundError:
        if required:
            raise
        data = {}
    if not isinstance(data, dict):
        raise ValueError("expected configuration object")
    return file, data


def data_dir(*, strict=False):
    file, cfg = read_config(strict=strict)
    override = env_value("AZIMUTH_DATA_DIR") or env_value("AZIMUTH_STATE_DIR")
    if strict:
        for key in ("data_dir", "state_dir"):
            if key in cfg and (not isinstance(cfg[key], str) or not cfg[key].strip()):
                raise ValueError(f"invalid {key}: expected a non-empty path")
    configured = cfg.get("data_dir") or cfg.get("state_dir")
    resolved = path(override) if override else (
        path(file.parent / Path(configured).expanduser()) if configured else location()
    )
    if strict:
        try:
            mode = resolved.stat().st_mode
        except FileNotFoundError:
            pass
        else:
            if not stat.S_ISDIR(mode):
                raise ValueError("configured data path is not a directory")
    return resolved


def core_db():
    file, cfg = read_config()
    if override := env_value("AZIMUTH_DB_PATH"):
        return path(override)
    configured = cfg.get("db_path") or cfg.get("db") or cfg.get("core_db")
    return path(file.parent / Path(configured).expanduser()) if configured else data_dir() / "core.sqlite3"


def preference_file():
    file, cfg = read_config()
    configured = env_value("AZIMUTH_PROFILE_PREFERENCES_FILE") or cfg.get("profile_preferences_file")
    return path(file.parent / Path(configured).expanduser()) if configured else data_dir() / "profile-preferences.json"


def harness_env(harness, name):
    """Use environment configuration without reading harness credential files."""
    if value := os.environ.get(name):
        return value
    _, cfg = read_config()
    harnesses = cfg.get("harnesses") or {}
    section = harnesses.get(harness) or {}
    return (section.get("environment") or {}).get(name) or (cfg.get("environment") or {}).get(name)
