"""Product-level Cortex storage autonomy for Harness caches and diagnostic logs.

Prevents N-way duplication of static Codex plugin catalogs/caches across
per-workspace CODEX_HOMEs and bounds Harness CLI diagnostic log directories.
"""
from __future__ import annotations

from azimuthd.core.edge.ports.paths import setting as deployment_setting
import os
from pathlib import Path
import shutil
import time

_LAST_SWEEP_AT: dict[str, float] = {}
DEFAULT_AGY_LOG_CAP_BYTES = 50 * 1024 * 1024
SWEEP_INTERVAL_SECONDS = 3600.0


def _resolve_shared_codex_cache_root(codex_home: Path) -> Path:
    explicit = deployment_setting('CORTEX_CODEX_SHARED_CACHE', '').strip()
    if explicit:
        return Path(explicit)
    user_home = Path(os.environ.get('HOME') or str(Path.home()))
    return user_home / '.cache' / 'cortex' / 'codex-plugin-cache'


def _prune_stale_tmp_files(directory: Path, *, max_age_seconds: float = 3600.0) -> None:
    if not directory.is_dir() or directory.is_symlink():
        return
    now = time.time()
    try:
        for entry in directory.iterdir():
            if entry.name.startswith('.tmp') and entry.is_file() and not entry.is_symlink():
                try:
                    if (now - entry.stat().st_mtime) >= max_age_seconds:
                        entry.unlink(missing_ok=True)
                except OSError:
                    pass
    except OSError:
        pass


def _converge_subdir_to_shared(local_dir: Path, shared_dir: Path) -> None:
    shared_dir.mkdir(parents=True, mode=0o755, exist_ok=True)
    _prune_stale_tmp_files(shared_dir)
    local_dir.parent.mkdir(parents=True, mode=0o700, exist_ok=True)

    if local_dir.is_symlink():
        try:
            if local_dir.resolve() == shared_dir.resolve():
                return
        except OSError:
            pass
        local_dir.unlink(missing_ok=True)

    if local_dir.is_dir():
        _prune_stale_tmp_files(local_dir, max_age_seconds=600.0)
        # Seed shared_dir with newest regular entries if missing or newer
        try:
            for item in local_dir.iterdir():
                if item.name.startswith('.tmp') or item.is_symlink():
                    continue
                dest = shared_dir / item.name
                if item.is_file():
                    if not dest.exists() or item.stat().st_mtime > dest.stat().st_mtime:
                        tmp_dest = shared_dir / f'.seed-{os.getpid()}-{item.name}'
                        shutil.copy2(item, tmp_dest)
                        os.replace(tmp_dest, dest)
                elif item.is_dir() and not dest.exists():
                    tmp_dest = shared_dir / f'.seed-{os.getpid()}-{item.name}'
                    if tmp_dest.exists():
                        shutil.rmtree(tmp_dest, ignore_errors=True)
                    shutil.copytree(item, tmp_dest, symlinks=True)
                    try:
                        os.replace(tmp_dest, dest)
                    except OSError:
                        shutil.rmtree(tmp_dest, ignore_errors=True)
            shutil.rmtree(local_dir)
        except OSError:
            return

    if not local_dir.exists() and not local_dir.is_symlink():
        tmp_link = local_dir.parent / f'.{local_dir.name}.link-{os.getpid()}'
        try:
            tmp_link.unlink(missing_ok=True)
            tmp_link.symlink_to(shared_dir)
            os.replace(tmp_link, local_dir)
        except OSError:
            tmp_link.unlink(missing_ok=True)


def ensure_shared_codex_caches(
    codex_home: str | Path | None,
    *,
    public: bool = False,
    shared_root: str | Path | None = None,
) -> None:
    """Converge remote_plugin_catalog and plugins/cache to a single shared directory."""
    if not codex_home:
        return
    home = Path(codex_home)
    if not home.is_dir():
        return
    if public:
        # Public sandboxed sessions isolate filesystem mounts; only prune aborted .tmp files.
        _prune_stale_tmp_files(home / 'cache' / 'remote_plugin_catalog')
        return
    try:
        sroot = Path(shared_root) if shared_root else _resolve_shared_codex_cache_root(home)
        if home.resolve() == sroot.resolve():
            return
        _converge_subdir_to_shared(
            home / 'cache' / 'remote_plugin_catalog',
            sroot / 'remote_plugin_catalog',
        )
        _converge_subdir_to_shared(
            home / 'plugins' / 'cache',
            sroot / 'plugins_cache',
        )
    except OSError:
        pass


def _infer_ephemeral_shared_root(source_home: Path, shared_root: str | Path | None) -> Path | None:
    if shared_root:
        return Path(shared_root)
    explicit = deployment_setting('CORTEX_CODEX_SHARED_CACHE', '').strip()
    if explicit:
        return Path(explicit)
    cat_link = source_home / 'cache' / 'remote_plugin_catalog'
    if cat_link.is_symlink():
        try:
            return cat_link.resolve().parent
        except OSError:
            pass
    try:
        real_src = source_home.resolve()
    except OSError:
        real_src = source_home
    user_codex = (Path(os.environ.get('HOME') or str(Path.home())) / '.codex').resolve()
    if real_src == user_codex:
        return _resolve_shared_codex_cache_root(source_home)
    return None


def link_ephemeral_codex_home(
    ephemeral_home: Path,
    source_home: Path,
    *,
    shared_root: str | Path | None = None,
) -> Path:
    """Link auth, config, models_cache, plugins, and shared cache into an ephemeral CODEX_HOME."""
    ephemeral_home.mkdir(parents=True, mode=0o700, exist_ok=True)
    effective_shared = _infer_ephemeral_shared_root(source_home, shared_root)
    if effective_shared is not None and source_home.is_dir():
        ensure_shared_codex_caches(source_home, public=False, shared_root=effective_shared)
    for fname in ('auth.json', 'config.toml', 'models_cache.json', 'plugins'):
        origin = source_home / fname
        dest = ephemeral_home / fname
        if origin.exists() and not dest.exists() and not dest.is_symlink():
            dest.symlink_to(origin.resolve())
    if effective_shared is not None:
        ensure_shared_codex_caches(ephemeral_home, public=False, shared_root=effective_shared)
    else:
        origin_cat = source_home / 'cache' / 'remote_plugin_catalog'
        dest_cat = ephemeral_home / 'cache' / 'remote_plugin_catalog'
        if origin_cat.exists() and not dest_cat.exists() and not dest_cat.is_symlink():
            dest_cat.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
            dest_cat.symlink_to(origin_cat.resolve())
    return ephemeral_home


def link_ephemeral_agy_home(
    isolated_home: str | Path,
    agy_home: str | Path | None = None,
) -> Path:
    """Link read-only AGY OAuth/state files into an isolated HOME without conversation stores."""
    home = Path(isolated_home)
    agy_dir = home / '.gemini' / 'antigravity-cli'
    agy_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
    raw = str(agy_home or '').strip()
    if raw:
        cand = Path(raw)
        src_agy = cand if (cand / 'antigravity-oauth-token').exists() else cand / '.gemini' / 'antigravity-cli'
    else:
        src_agy = Path(os.environ.get('HOME') or str(Path.home())) / '.gemini' / 'antigravity-cli'
    for fname in ('antigravity-oauth-token', 'jetski_state.pbtxt', 'installation_id'):
        origin = src_agy / fname
        dest = agy_dir / fname
        if origin.is_file() and not dest.exists() and not dest.is_symlink():
            dest.symlink_to(origin.resolve())
    return home


def is_ephemeral_codex_cache_relpath(rel_path: str) -> bool:
    """Return True if a relative path inside an execution directory is a transient cache/log."""
    parts = Path(rel_path).parts
    if not parts:
        return False
    # Handle nested provider-home/... or direct CODEX_HOME relative paths
    if parts[0] in ('provider-home', 'codex-home'):
        parts = parts[1:]
    if not parts:
        return False
    if parts[0] in ('cache', 'tmp', 'log'):
        return True
    if len(parts) >= 2 and parts[0] == 'plugins' and parts[1] in ('cache', '.remote-plugin-install-staging'):
        return True
    if parts[-1].startswith('.tmp'):
        return True
    return False


def trim_agy_diagnostic_logs(
    agy_cli_dir: str | Path | None,
    *,
    max_bytes: int = DEFAULT_AGY_LOG_CAP_BYTES,
    force: bool = False,
) -> int:
    """Cap antigravity-cli/log diagnostic files by mtime (throttled once per hour)."""
    if not agy_cli_dir:
        return 0
    log_dir = Path(agy_cli_dir) / 'log'
    if not log_dir.is_dir() or log_dir.is_symlink():
        return 0
    key = str(log_dir)
    now = time.monotonic()
    if not force and (now - _LAST_SWEEP_AT.get(key, -SWEEP_INTERVAL_SECONDS * 2)) < SWEEP_INTERVAL_SECONDS:
        return 0
    _LAST_SWEEP_AT[key] = now

    entries: list[tuple[float, int, Path]] = []
    wall_now = time.time()
    try:
        for p in log_dir.rglob('*'):
            if p.is_file() and not p.is_symlink():
                try:
                    st = p.lstat()
                    entries.append((st.st_mtime, st.st_blocks * 512, p))
                except OSError:
                    continue
    except OSError:
        return 0

    entries.sort(reverse=True)
    kept = 0
    freed = 0
    for mtime, alloc, p in entries:
        # Never touch files modified within the last 10 minutes (potentially open by live turn)
        if (wall_now - mtime) < 600.0 or kept + alloc <= max_bytes:
            kept += alloc
            continue
        try:
            p.unlink(missing_ok=True)
            freed += alloc
            parent = p.parent
            if parent != log_dir:
                try:
                    if not any(parent.iterdir()):
                        parent.rmdir()
                except OSError:
                    pass
        except OSError:
            kept += alloc
    return freed
