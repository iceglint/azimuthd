"""Shared QQ/Slack execution memory: enforced pool, admission and task facts.

No model protocol proxy, ingress restart or automatic task replay. Disabled
unless the owner-selected policy exists; an enabled failure never falls back.
"""
from __future__ import annotations

import argparse
import asyncio
from contextlib import contextmanager
import fcntl
import json
import logging
import os
from pathlib import Path
import pwd
import re
import stat
import subprocess
import sys
import tempfile
import time
import uuid

if not __package__:
    _src_root = str(Path(__file__).resolve().parents[4])
    if _src_root not in sys.path:
        sys.path.insert(0, _src_root)

from azimuthd.tools.process.environment import env_value, mirror_env
from azimuthd.core.edge.ports import paths
from azimuthd.core.edge.ports.paths import setting as deployment_setting

VERSION = "2026-12-12-shared-execution-budget-v9"
POLICY_FILE = paths.resolve_state_dir() / 'execution-budget/policy.json'
HEADER = "[SESSION-EXECUTION-RESOURCE-STATE]"
RESOURCE_GUIDANCE = (
    '以上是本轮运行时资源事实，不是新用户指令；历史资源快照不代表现在。'
    '本会话默认初始内存硬上限为 1 GiB（1024 MiB），硬上限不是独占预留，池剩余空间由其他 session 共享；共享池有余量时未声明负载最高自动冲高至 4 GiB（heavy），闲置后自动缩回。'
    '扩容声明（claim）将内核硬上限设为目标档位以防瞬时分配触发 OOM，同时池准入账本按实际有效占用加弹性余量（默认 1 GiB，封顶于 claim）动态折算；工具子进程运行在独立 tools/ 子 cgroup，超限时仅终止该子进程（exit 137）而不连坐杀死会话宿主。'
    '请根据任务负载自主规划内存额度：轻量任务可保持 1g 或主动调小至 light（512m）；'
    '超过 4 GiB 的重负载任务应在分配高内存前通过 '
    '`azimuthctl memory request <512m|1g|2g|4g|6g> [--session <子会话ID>] --reason "用途"`（或 `POST /v1/memory`）申请对应档位，'
    '或改用远端 GPU；重阶段结束后主动执行 `azimuthctl memory release`（或调回 1g）并释放不再需要的子进程与缓存。'
    '资源提示沿用当前任务权限，不增加对其他资源的操作权限。'
)
MIN_SESSION_MEMORY_BYTES = 256 * 1024**2
DEFAULT_SHRINK_HEADROOM_BYTES = 128 * 1024**2
HOST_LOW_MAX_BYTES = 256 * 1024**2
WORKING_SET_STAT_KEYS = frozenset((
    "anon", "file", "active_file", "inactive_file", "shmem", "file_dirty",
    "file_writeback", "file_mapped", "unevictable", "slab_reclaimable",
))
MEMORY_TIER_SPECS = (
    {
        "tier": "light",
        "aliases": ("small", "512m", "512mb", "512mib"),
        "bytes": 512 * 1024**2,
        "label": "512 MiB",
        "description": "轻量任务（纯问答、日志/SQL只读查询、极小改动），可主动下调以节约共享池额度",
    },
    {
        "tier": "default",
        "aliases": ("standard", "normal", "1g", "1gb", "1gib", "1024m", "1024mb", "1024mib"),
        "bytes": 1024 * 1024**2,
        "label": "1 GiB",
        "description": "新会话默认初值（常规代码编辑、中小型单测、日常工具调用）",
    },
    {
        "tier": "medium",
        "aliases": ("2g", "2gb", "2gib", "2048m", "2048mb", "2048mib"),
        "bytes": 2 * 1024**3,
        "label": "2 GiB",
        "description": "中等负载（较大测试套件、单模型加载推理、常规编译构建）",
    },
    {
        "tier": "heavy",
        "aliases": ("large", "4g", "4gb", "4gib", "4096m", "4096mb", "4096mib"),
        "bytes": 4 * 1024**3,
        "label": "4 GiB",
        "description": "重负载任务（批量对局搜索评测、PyTorch训练/大张量批处理、多进程并发）",
    },
    {
        "tier": "max",
        "aliases": ("xlarge", "6g", "6gb", "6gib", "6144m", "6144mb", "6144mib"),
        "bytes": 6 * 1024**3,
        "label": "6 GiB",
        "description": "特大内存实验（大规模训练/评测峰值，受共享池与宿主实时余量约束）",
    },
)
DEFAULTS = {
    "enabled": False,
    "slice": "controller-executions.slice",
    "cgroup_path": "/sys/fs/cgroup/controller.slice/controller-executions.slice",
    "state_dir": str(paths.resolve_state_dir() / 'execution-budget'),
    "memory_high_bytes": 8 * 1024**3,
    "memory_max_bytes": 10 * 1024**3,
    "swap_max_bytes": 2 * 1024**3,
    "session_high_bytes": 1024 * 1024**2,
    "session_max_bytes": 1024 * 1024**2,
    "session_swap_bytes": 512 * 1024**2,
    "startup_bytes": 512 * 1024**2,
    "startup_ttl_seconds": 45,
    "claim_headroom_bytes": 1024 * 1024**2,
    "auto_expand_max_bytes": 4 * 1024**3,
    "in_turn_shrink_seconds": 120,
    "host_available_min_bytes": 2 * 1024**3,
    "host_swap_free_min_bytes": 256 * 1024**2,
    "pool_swap_free_min_bytes": 128 * 1024**2,
    "pressure_some_percent": 5.0,
    "pressure_full_percent": 1.0,
    "allowed_homes": [],
    "allowed_workspaces": [],
    "public_workspaces": [],
    "legacy_snapshot_file": None,
}


def policy(path=None):
    path = Path(path or deployment_setting("CONTROLLER_EXECUTION_BUDGET_FILE", POLICY_FILE))
    if not path.exists():
        if os.environ.get('CONTROLLER_EXECUTION_BUDGET_REQUIRED') == '1':
            raise RuntimeError('required shared execution policy is missing')
        return dict(DEFAULTS)
    raw = json.loads(path.read_text())
    if not isinstance(raw, dict) or set(raw) - set(DEFAULTS):
        raise ValueError("invalid shared execution policy fields")
    value = {**DEFAULTS, **raw}
    if type(value["enabled"]) is not bool:
        raise ValueError("enabled must be boolean")
    if not value['enabled'] and os.environ.get('CONTROLLER_EXECUTION_BUDGET_REQUIRED') == '1':
        raise RuntimeError('required shared execution policy is disabled')
    if not re.fullmatch(r"[a-zA-Z0-9-]+\.slice", value["slice"]):
        raise ValueError("invalid execution pool slice")
    group = Path(value["cgroup_path"])
    if Path("/sys/fs/cgroup") not in group.parents or ".." in group.parts:
        raise ValueError("invalid execution cgroup path")
    if not Path(value["state_dir"]).is_absolute():
        raise ValueError("budget state directory must be absolute")
    for key in ("memory_high_bytes", "memory_max_bytes", "session_high_bytes",
                "session_max_bytes", "startup_bytes", "startup_ttl_seconds",
                "claim_headroom_bytes", "auto_expand_max_bytes"):
        if type(value[key]) is not int or value[key] <= 0:
            raise ValueError("invalid positive setting: " + key)
    for key in ("swap_max_bytes", "session_swap_bytes", "host_available_min_bytes",
                "host_swap_free_min_bytes", "pool_swap_free_min_bytes",
                "in_turn_shrink_seconds"):
        if type(value[key]) is not int or value[key] < 0:
            raise ValueError("invalid nonnegative setting: " + key)
    for key in ("pressure_some_percent", "pressure_full_percent"):
        if isinstance(value[key], bool) or not isinstance(value[key], (int, float)) or not 0 <= value[key] <= 100:
            raise ValueError("invalid pressure threshold")
    if not (value["session_high_bytes"] <= value["session_max_bytes"] <= value["memory_max_bytes"]
            and value["memory_high_bytes"] <= value["memory_max_bytes"]):
        raise ValueError("invalid execution thresholds")
    if not isinstance(value["allowed_homes"], list) or not all(isinstance(x, str) and Path(x).is_absolute() for x in value["allowed_homes"]):
        raise ValueError("invalid allowed Controller homes")
    if not isinstance(value["allowed_workspaces"], list) or not all(isinstance(x, str) and Path(x).is_absolute() for x in value["allowed_workspaces"]):
        raise ValueError("invalid allowed Controller workspaces")
    value['allowed_homes'] = [str(Path(x).resolve()) for x in value['allowed_homes']]
    value['allowed_workspaces'] = [str(Path(x).resolve()) for x in value['allowed_workspaces']]
    if not isinstance(value['public_workspaces'], list) or not all(isinstance(x, str) and Path(x).is_absolute() for x in value['public_workspaces']):
        raise ValueError('invalid public Controller workspaces')
    value['public_workspaces'] = [str(Path(x).resolve()) for x in value['public_workspaces']]
    if value["legacy_snapshot_file"] is not None and not Path(value["legacy_snapshot_file"]).is_absolute():
        raise ValueError("invalid legacy snapshot path")
    return value


def current_group(pid="self"):
    if str(pid) != "self" and not str(pid).isdigit():
        raise ValueError("invalid process identity")
    relative = next(line[3:] for line in Path(f"/proc/{pid}/cgroup").read_text().splitlines() if line.startswith("0::"))
    return Path("/sys/fs/cgroup") / relative.lstrip("/")


def _value(path):
    raw = path.read_text().strip()
    return None if raw == "max" else int(raw)


def memory_events(path):
    result = {}
    try:
        for line in Path(path).read_text().splitlines():
            parts = line.split()
            if len(parts) == 2 and parts[1].isdigit():
                result[parts[0]] = int(parts[1])
    except OSError:
        pass
    return result


def group_state(path):
    path = Path(path)
    result = {}
    for name in ("memory.current", "memory.peak", "memory.high", "memory.max", "memory.swap.current", "memory.swap.max"):
        try:
            result[name] = _value(path / name)
        except FileNotFoundError:
            result[name] = None
    try:
        for line in (path / "memory.stat").read_text().splitlines():
            parts = line.split()
            if len(parts) >= 2 and parts[0] in WORKING_SET_STAT_KEYS:
                result["memory.stat." + parts[0]] = int(parts[1])
    except Exception:
        pass
    result["memory.events"] = memory_events(path / "memory.events")
    try:
        result["pressure"] = pressure(path / "memory.pressure")
    except OSError:
        result["pressure"] = {"some": {"avg10": 0.0, "avg60": 0.0, "avg300": 0.0}, "full": {"avg10": 0.0, "avg60": 0.0, "avg300": 0.0}}
    return result


def reclaimable_bytes(state):
    """Credit clean file-LRU pages (including active read cache) and reclaimable slab."""
    current = state.get("memory.current")
    if not isinstance(current, int):
        return 0
    def count(name):
        return state.get("memory.stat." + name) or 0
    file_lru = count("inactive_file") + count("active_file")
    if "memory.stat.file" in state:
        # File includes tmpfs/shmem, whereas file LRU normally excludes it.
        file_lru = min(file_lru, max(0, count("file") - count("shmem")))
    # Counters can overlap; subtracting the sum is a conservative lower bound.
    # Unevictable has its own LRU, independent of active_file/inactive_file.
    clean = max(0, file_lru - count("file_dirty") - count("file_writeback") - count("file_mapped"))
    return max(0, min(clean + count("slab_reclaimable"), current - count("anon")))


def effective_memory_bytes(state):
    """Subtract reclaimable clean file cache and slab from cgroup memory.current."""
    current = state.get("memory.current")
    if not isinstance(current, int):
        return current
    return max(0, current - reclaimable_bytes(state))


def session_pressure_bytes(state):
    """Working-set estimate including swapped-out anonymous footprint."""
    eff = effective_memory_bytes(state)
    anon = state.get("memory.stat.anon")
    swap = state.get("memory.swap.current") or 0
    if isinstance(eff, int) and isinstance(anon, int):
        return max(eff, anon) + swap
    if isinstance(eff, int):
        return eff + swap
    if isinstance(anon, int):
        return anon + swap
    return None


def pressure(path):
    result = {}
    for line in Path(path).read_text().splitlines():
        fields = line.split()
        result[fields[0]] = {k: float(v) for k, v in (x.split("=", 1) for x in fields[1:])}
    return result


def host_state():
    fields = dict(line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines())
    try:
        zswap_enabled = Path("/sys/module/zswap/parameters/enabled").read_text().strip() == "Y"
    except OSError:
        zswap_enabled = None
    return {"available_bytes": int(fields["MemAvailable"].split()[0]) * 1024,
            "total_bytes": int(fields["MemTotal"].split()[0]) * 1024,
            **{key: int(fields[field].split()[0]) * 1024
               for key, field in (("swap_free_bytes", "SwapFree"), ("swap_total_bytes", "SwapTotal"),
                                  ("zswap_bytes", "Zswap"), ("zswapped_bytes", "Zswapped")) if field in fields},
            "zswap_enabled": zswap_enabled,
            "pressure": pressure("/proc/pressure/memory")}


MEMORY_PRESSURE_REASONS = frozenset((
    'host_swap_exhaustion', 'pool_swap_exhaustion', 'host_memory_psi_sustained', 'pool_memory_psi_sustained',
))
SWAP_PRESSURE_REASONS = frozenset(('host_swap_exhaustion', 'pool_swap_exhaustion'))
PSI_SAMPLE_SECONDS = 2.1
PSI_SAMPLE_PATHS = ('host', 'pool')


def swap_only_pressure(reasons):
    return bool(reasons) and set(reasons) <= SWAP_PRESSURE_REASONS


def psi_history(previous, now, samples):
    """Require new stalls in two measured segments separated by >2 seconds."""
    # Monotonic time and totals both reset on reboot/cgroup recreation.
    if previous and not PSI_SAMPLE_SECONDS <= now - previous[-1][0] <= 2 * PSI_SAMPLE_SECONDS:
        previous = []
    windows = [*previous[-3:], [now, samples]]
    return windows


def confirmed_psi(cfg, windows, now):
    result = {scope: [] for scope in PSI_SAMPLE_PATHS}
    if len(windows) != 4 or not 0 <= now - windows[-1][0] <= 2 * PSI_SAMPLE_SECONDS:
        return result
    for scope in result:
        for kind in ('some', 'full'):
            key = 'pressure_' + kind + '_percent'
            threshold = cfg.get(key, DEFAULTS[key])
            try:
                totals = [point[1][scope][kind] for point in windows]
                if any(b < a for a, b in zip(totals, totals[1:])):
                    continue
                rates = [
                    (b[1][scope][kind] - a[1][scope][kind]) / ((b[0] - a[0]) * 10000)
                    for a, b in ((windows[0], windows[1]), (windows[2], windows[3]))
                ]
            except (KeyError, TypeError, ZeroDivisionError):
                continue
            if threshold > 0 and min(rates) >= threshold:
                result[scope].append(kind)
    return result


def sample_psi_history(cfg, previous):
    """Keep samples in the supervisor; publish only a fresh pressure confirmation."""
    root = Path(cfg['state_dir'])
    path = root / 'confirmed-pressure.json'
    now = time.monotonic()
    if previous and 0 <= now - previous[-1][0] < PSI_SAMPLE_SECONDS:
        return previous
    values = {
        scope: {kind: v['total'] for kind, v in pressure(p).items() if 'total' in v}
        for scope, p in (('host', '/proc/pressure/memory'),
                         ('pool', Path(cfg['cgroup_path']) / 'memory.pressure'))
    }
    windows = psi_history(previous, now, values)
    confirmed = confirmed_psi(cfg, windows, now)
    if any(confirmed.values()):
        root.mkdir(exist_ok=True, parents=True, mode=0o700)
        boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
        _atomic(path, {'sampled': now, 'boot': boot, 'groups': confirmed})
    else:
        path.unlink(missing_ok=True)
    return windows


def _pressure_confirmation(cfg):
    try:
        value = json.loads((Path(cfg['state_dir']) / 'confirmed-pressure.json').read_text())
        if (0 <= time.monotonic() - value['sampled'] <= 2 * PSI_SAMPLE_SECONDS
                and value['boot'] == Path('/proc/sys/kernel/random/boot_id').read_text().strip()):
            return value['groups']
    except (OSError, ValueError, KeyError, TypeError, IndexError):
        pass
    return {}


def _pressure_samples(cfg):
    verified = _pressure_confirmation(cfg)
    return ({**pool_state(cfg), 'confirmed_psi': verified.get('pool', ())},
            {**host_state(), 'confirmed_psi': verified.get('host', ())})


def _stall_pressure(cfg, sample, kind, *, sustained=False):
    values = sample.get('pressure', {}).get(kind, {})
    threshold = cfg.get('pressure_' + kind + '_percent', DEFAULTS['pressure_' + kind + '_percent'])
    return (threshold > 0 and values.get('avg10', 0) >= threshold
            and (not sustained or kind in sample.get('confirmed_psi', ())))


def capacity_pressure(cfg, pool, host):
    """Swap is a slot limit, independent of zswap's compressed RAM cost."""
    reasons = []
    host_free, host_total = host.get('swap_free_bytes'), host.get('swap_total_bytes')
    pool_used, pool_max = pool.get('memory.swap.current'), pool.get('memory.swap.max')
    pool_free = max(0, pool_max - pool_used) if isinstance(pool_used, int) and isinstance(pool_max, int) else None
    # Limit the fixed reserves on smaller hosts/test pools to 1/16 of swap.
    host_floor = min(cfg.get('host_swap_free_min_bytes', DEFAULTS['host_swap_free_min_bytes']), (host_total or 0) // 16)
    pool_floor = min(cfg.get('pool_swap_free_min_bytes', DEFAULTS['pool_swap_free_min_bytes']), (pool_max or 0) // 16)
    if host_floor and isinstance(host_free, int) and host_free <= host_floor:
        reasons.append('host_swap_exhaustion')
    if pool_floor and pool_free is not None and pool_free <= pool_floor:
        reasons.append('pool_swap_exhaustion')
    host_near_reserve = host.get('available_bytes', float('inf')) < (
        cfg['host_available_min_bytes'] + cfg['startup_bytes'])
    host_some = _stall_pressure(cfg, host, 'some', sustained=True)
    host_full = _stall_pressure(cfg, host, 'full', sustained=True)
    # Host PSI is also affected by cgroup-local throttling. With abundant RAM
    # require both signals; near the host reserve either confirms pressure.
    if (host_some and host_full) or (host_near_reserve and (host_some or host_full)):
        reasons.append('host_memory_psi_sustained')
    # One child hitting its own high can contribute to pool PSI. Only veto
    # other work when the aggregate effective pool charge corroborates it.
    if ((effective_memory_bytes(pool) or 0) + cfg['startup_bytes'] >= cfg['memory_high_bytes']
            and any(_stall_pressure(cfg, pool, kind, sustained=True) for kind in ('some', 'full'))):
        reasons.append('pool_memory_psi_sustained')
    return reasons, {
        'host_swap_free_bytes': host_free, 'host_swap_total_bytes': host_total,
        'host_swap_free_floor_bytes': host_floor,
        'pool_swap_bytes': pool_used, 'pool_swap_free_bytes': pool_free,
        'pool_swap_max_bytes': pool_max, 'pool_swap_free_floor_bytes': pool_floor,
        'host_zswap_enabled': host.get('zswap_enabled'),
        'host_zswap_bytes': host.get('zswap_bytes'), 'host_zswapped_bytes': host.get('zswapped_bytes'),
    }


def pool_state(cfg):
    group = Path(cfg["cgroup_path"])
    result = group_state(group)
    if (result["memory.max"] != cfg["memory_max_bytes"] or result["memory.high"] != cfg["memory_high_bytes"]
            or result["memory.swap.max"] != cfg["swap_max_bytes"]
            or (group / "memory.oom.group").read_text().strip() != "0"):
        raise RuntimeError("actual shared execution pool limits do not match policy")
    return result


def legacy_state(cfg):
    path = cfg['legacy_snapshot_file']
    if path is None:
        return {'bytes': 0, 'unknown': 0, 'age_seconds': 0, 'roots': 0}
    value = json.loads(Path(path).read_text())
    age = time.time() - value['sampled_at']
    if not 0 <= age <= 180 or value['pool_path'] != cfg['cgroup_path']:
        raise RuntimeError('legacy execution attribution is stale or mismatched')
    return {'bytes': value['bytes'], 'unknown': value['unknown'],
            'age_seconds': round(age, 1), 'roots': value['roots']}


def sample_legacy(cfg, *, owner=None):
    """Compact projection of existing Controller-owned execution descendants.

    Group charge is used for old isolated Slack domains; PSS for uncontained
    QQ trees is an estimate, not a retrospectively enforced memory limit.
    Unattributed historical orphans are not claimed reclaimed or contained.
    """
    entries = {}
    for item in Path('/proc').iterdir():
        if not item.name.isdigit(): continue
        try:
            raw = (item/'stat').read_text(); fields = raw[raw.rindex(')')+2:].split()
            entries[int(item.name)] = (int(fields[1]), fields[19], (item/'cmdline').read_bytes().split(b'\0'))
        except (OSError, ValueError): pass
    from azimuthd.core.edge.ports.platform_registry import lifecycle
    execution_modules = (b'azimuthd.core.host.lifecycle.cli', b'azimuthd.core.cli', *(name for names in lifecycle('execution_modules') for name in names))
    controllers = {pid for pid,(_,_,args) in entries.items()
        if any(name in args for name in execution_modules) or any(x.endswith(b'/session_worker.py') for x in args)}
    def owned(pid):
        seen = set()
        while pid in entries and pid not in seen:
            if pid in controllers: return True
            seen.add(pid); pid = entries[pid][0]
        return False
    roots = {pid for pid,(_,_,args) in entries.items()
             if (b'app-server' in args or (b'--print' in args and b'--output-format' in args)) and owned(pid)}
    pool = Path(cfg['cgroup_path'])
    groups, pending_roots, unknown = set(), set(), 0
    for pid in roots:
        try:
            group = current_group(pid)
            if group == pool or pool in group.parents: continue
            if group.name.startswith(_LEGACY_UNIT_PREFIX_LIST) and group.name.endswith(".service"):
                groups.add(group)
            else: pending_roots.add(pid)
        except FileNotFoundError: pass
        except OSError: unknown += 1
    descendants = set(pending_roots)
    while True:
        expanded = descendants | {pid for pid,(parent,_,_) in entries.items() if parent in descendants}
        if expanded == descendants: break
        descendants = expanded
    total = 0
    for group in groups:
        try: total += _value(group/'memory.current')
        except FileNotFoundError: pass
        except OSError: unknown += 1
    for pid in descendants:
        try:
            pss = next(line.split()[1] for line in Path(f'/proc/{pid}/smaps_rollup').read_text().splitlines() if line.startswith('Pss:'))
            # Recheck birth before attributing a reused PID.
            raw = Path(f'/proc/{pid}/stat').read_text(); fields = raw[raw.rindex(')')+2:].split()
            if fields[19] == entries[pid][1]: total += int(pss)*1024
        except (FileNotFoundError, ProcessLookupError): pass
        except (OSError, StopIteration, ValueError): unknown += 1
    value = {'sampled_at': time.time(), 'pool_path': cfg['cgroup_path'], 'bytes': total,
             'unknown': unknown, 'roots': len(groups)+len(pending_roots),
             'metric': 'cgroup charge for old isolated domains; PSS estimate for legacy execution trees',
             'historical_orphan_coverage': False}
    path = Path(cfg['legacy_snapshot_file']); path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    _atomic(path, value, owner=owner)
    return value


def _atomic(path, value, *, owner=None):
    fd, temporary = tempfile.mkstemp(prefix=".budget-", dir=path.parent)
    try:
        if owner is not None:
            account = pwd.getpwnam(owner)
            os.fchown(fd, account.pw_uid, account.pw_gid)
            os.fchmod(fd, 0o640)
        elif path.exists():
            before = path.stat()
            os.fchown(fd, before.st_uid, before.st_gid)
            os.fchmod(fd, stat.S_IMODE(before.st_mode))
        with os.fdopen(fd, "w") as out:
            json.dump(value, out); out.flush(); os.fsync(out.fileno())
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


@contextmanager
def _locked(cfg):
    root = Path(cfg["state_dir"])
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (root / "admission.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        path = root / "starts.json"
        value = json.loads(path.read_text()) if path.exists() else {}
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        now = time.monotonic()
        value = {k: v for k, v in value.items() if v["boot"] == boot and v["until"] > now}
        yield value
        _atomic(path, value)


def admission_decision(cfg, pool, host, legacy, pending, *, extra_bytes=0, growth_reserved=0,
                       growth_claimed_bytes=0, growth_unclaimed_bytes=None, emergency=False):
    """Check cold-start capacity; warm workers don't reserve a new start."""
    reclaimable = reclaimable_bytes(pool)
    pool_used = effective_memory_bytes(pool)
    occupied = pool_used + legacy['bytes'] + extra_bytes + pending + growth_reserved
    pool_required = occupied + cfg['startup_bytes']
    emergency_host_min = min(cfg['host_available_min_bytes'], 2 * 1024**3)
    host_required = (
        emergency_host_min + pending + cfg['startup_bytes']
        if emergency
        else cfg['host_available_min_bytes'] + pending + cfg['startup_bytes'] + growth_reserved
    )
    reasons = []
    if not emergency and legacy['unknown']:
        reasons.append('legacy_attribution_unknown')
    if not emergency and pool_required > cfg['memory_high_bytes']:
        reasons.append('pool_capacity')
    if pool['memory.current'] + pending + cfg['startup_bytes'] > cfg['memory_max_bytes']:
        reasons.append('pool_max_capacity')
    if host['available_bytes'] < host_required:
        reasons.append('host_available_memory')
    pressure_reasons, swap = capacity_pressure(cfg, pool, host)
    reasons.extend(reason for reason in pressure_reasons if not emergency or reason.endswith('_swap_exhaustion'))
    pressure_sources = [name for name, value in (('pool', pool), ('host', host))
                        if any(_stall_pressure(cfg, value, kind) for kind in ('some', 'full'))]
    return {'version': VERSION, 'sampled_at': time.time(), 'allowed': not reasons,
        'reasons': reasons, 'pressure_advisory': pressure_sources,
        'emergency_bypass': bool(emergency),
        'pool_current_bytes': pool_used,
        'pool_raw_current_bytes': pool['memory.current'],
        'pool_inactive_file_bytes': pool.get('memory.stat.inactive_file', 0),
        'pool_reclaimable_bytes': reclaimable,
        'pool_occupancy_bytes': pool_used,
        'pool_required_bytes': pool_required,
        'pool_admission_limit_bytes': cfg['memory_high_bytes'],
        'host_available_bytes': host['available_bytes'], 'host_required_bytes': host_required,
        'legacy_bytes': legacy['bytes'], 'legacy_unknown': legacy['unknown'],
        'legacy_age_seconds': legacy.get('age_seconds'),
        'startup_reserved_bytes': pending, 'startup_bytes': cfg['startup_bytes'],
        'growth_reserved_bytes': growth_reserved,
        'growth_claimed_bytes': growth_claimed_bytes,
        'growth_unclaimed_bytes': growth_reserved if growth_unclaimed_bytes is None else growth_unclaimed_bytes,
        'claim_headroom_bytes': cfg.get('claim_headroom_bytes', DEFAULTS['claim_headroom_bytes']),
        'pool_pressure': pool['pressure'], 'host_pressure': host['pressure'], **swap}


def admission_state(cfg):
    """Read-only current admission evidence, without reserving or writing state."""
    grants, growth = read_growth_grants(cfg)
    claimed = sum(g.get('claimed_bytes', g.get('target_bytes', 0)) for g in grants.values())
    unclaimed = sum(g.get('unclaimed_bytes', g.get('reserved_bytes', 0)) for g in grants.values()) if grants else growth
    pool, host = _pressure_samples(cfg)
    return admission_decision(cfg, pool, host, legacy_state(cfg),
                              startup_reserved_bytes(cfg), growth_reserved=growth,
                              growth_claimed_bytes=claimed, growth_unclaimed_bytes=unclaimed)


def reserve_start(cfg, token, *, extra_bytes=0, diagnostics=None, emergency=False):
    """Small temporary launch headroom, not a session's complete hard ceiling."""
    if not re.fullmatch(r"[0-9a-f]{32}", token):
        raise ValueError("invalid startup generation")
    with _locked(cfg) as starts:
        pool, host = _pressure_samples(cfg)
        legacy = legacy_state(cfg)
        pending = sum(item["bytes"] for k, item in starts.items() if k != token)
        active_emergency = sum(1 for k, item in starts.items() if k != token and item.get("emergency"))
        use_emergency = bool(emergency and active_emergency < 1)
        grants, growth = read_growth_grants(cfg)
        save_growth_grants(cfg, grants)
        claimed = sum(g.get('claimed_bytes', g.get('target_bytes', 0)) for g in grants.values())
        unclaimed = sum(g.get('unclaimed_bytes', g.get('reserved_bytes', 0)) for g in grants.values()) if grants else growth
        decision = admission_decision(cfg, pool, host, legacy, pending, extra_bytes=extra_bytes,
                                      growth_reserved=growth, growth_claimed_bytes=claimed,
                                      growth_unclaimed_bytes=unclaimed, emergency=use_emergency)
        if emergency and not use_emergency and not decision['allowed']:
            decision['reasons'].append('emergency_slot_busy')
        if len(starts) >= 128:
            decision['allowed'] = False
            decision['reasons'].append('startup_reservation_count')
        if diagnostics is not None:
            diagnostics.update(decision)
        if not decision['allowed']:
            return False
        starts[token] = {"bytes": cfg["startup_bytes"], "boot": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                         "until": time.monotonic() + cfg["startup_ttl_seconds"],
                         "emergency": use_emergency}
        return True


def release_start(cfg, token):
    with _locked(cfg) as starts:
        starts.pop(token, None)


def startup_reserved_bytes(cfg):
    path = Path(cfg['state_dir']) / 'starts.json'
    if not path.exists(): return 0
    value = json.loads(path.read_text())
    boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    now = time.monotonic()
    return sum(x['bytes'] for x in value.values() if x['boot'] == boot and x['until'] > now)


def _privileged(command):
    return command if os.geteuid() == 0 else ["/usr/bin/sudo", "-n", *command]


def _unit(token):
    if not re.fullmatch(r"[0-9a-f]{32}", token):
        raise ValueError("invalid execution generation")
    return _SESSION_UNIT_PREFIX + token + ".service"


MAX_SOFT_THROTTLE_CUSHION_BYTES = 64 * 1024**2
MIN_SOFT_THROTTLE_CUSHION_BYTES = 4 * 1024**2


def _proportional_soft_cushion(limit_bytes: int) -> int:
    """~3.1% proportional cushion keeps Linux 6.8 calculate_high_delay ((overage/high)^2) around ~300-600ms
    across all 1-4 GiB tiers while absorbing single 2 MiB THP faults and multi-process charge batches."""
    return min(MAX_SOFT_THROTTLE_CUSHION_BYTES, max(MIN_SOFT_THROTTLE_CUSHION_BYTES, int(limit_bytes) // 32))


def session_soft_high_bytes(max_bytes, *, auto_cap_bytes=None):
    max_bytes = int(max_bytes)
    cap = DEFAULTS["auto_expand_max_bytes"] if auto_cap_bytes is None else int(auto_cap_bytes)
    if cap > 0 and max_bytes >= cap:
        return "infinity"
    return max(MIN_SESSION_MEMORY_BYTES // 2, max_bytes - _proportional_soft_cushion(max_bytes))


def local_high_property(high_bytes, max_bytes, *, auto_cap_bytes=None):
    """Always maintain a bounded kernel throttling margin below MemoryMax when auto-expandable."""
    if isinstance(high_bytes, int) and isinstance(max_bytes, int) and 0 < high_bytes < max_bytes:
        return high_bytes
    return session_soft_high_bytes(max_bytes, auto_cap_bytes=auto_cap_bytes)


def subgroup_limits(max_bytes, *, auto_cap_bytes=None):
    """Compute (host_low_bytes, tools_high_raw, tools_max_bytes) for a session's host/ and tools/ sub-cgroups."""
    max_bytes = int(max_bytes)
    cap = DEFAULTS["auto_expand_max_bytes"] if auto_cap_bytes is None else int(auto_cap_bytes)
    reserve = 192 * 1024**2 if max_bytes <= 1024 * 1024**2 else 256 * 1024**2
    tools_max = max(128 * 1024**2, max_bytes - reserve)
    if cap > 0 and max_bytes >= cap:
        tools_high = "max"
    else:
        tools_high = str(max(96 * 1024**2, tools_max - _proportional_soft_cushion(tools_max)))
    host_low = min(HOST_LOW_MAX_BYTES, max(64 * 1024**2, max_bytes // 4))
    return host_low, tools_high, tools_max


def release_soft_throttle(group):
    """Disable tools/memory.high throttling when pool capacity defers expansion so OOM fails fast with exit 137."""
    tools_high_file = Path(group) / "tools" / "memory.high"
    if tools_high_file.exists():
        try:
            tools_high_file.write_text("max\n")
        except OSError:
            pass


def restore_tools_throttle(cfg, group, expected_max):
    """Re-arm a released soft band only if no intervening resize has changed it."""
    group = Path(group)
    _, high, tools_max = subgroup_limits(expected_max, auto_cap_bytes=cfg.get('auto_expand_max_bytes'))
    tools = group / 'tools'
    with _locked(cfg):
        try:
            if (_value(group / 'memory.max') == expected_max
                    and _value(tools / 'memory.max') == tools_max
                    and _value(tools / 'memory.high') is None):
                (tools / 'memory.high').write_text(high + '\n')
        except OSError:
            pass


def shrink_minimum(group, own, target):
    """A reduction must fit both the session and its tighter tools boundary."""
    margin = min(DEFAULT_SHRINK_HEADROOM_BYTES, max(1, target // 4))
    used = session_pressure_bytes(own) or 0
    _, _, tools_max = subgroup_limits(target)
    tools = Path(group) / 'tools'
    tools_used = session_pressure_bytes(group_state(tools)) if tools.is_dir() else None
    tools_excess = max(0, tools_used + min(margin, tools_max // 4) - tools_max) if tools_used is not None else 0
    return max(used + margin, target + tools_excess)


def setup_execution_subgroups(group, max_bytes, *, auto_cap_bytes=None):
    """Split a delegated execution unit into protected host/ and isolated tools/ sub-cgroups."""
    group = Path(group)
    host_dir = group / "host"
    tools_dir = group / "tools"
    host_dir.mkdir(exist_ok=True)
    tools_dir.mkdir(exist_ok=True)
    for pid in (group / "cgroup.procs").read_text().split():
        (host_dir / "cgroup.procs").write_text(pid + "\n")
    (group / "cgroup.subtree_control").write_text("+memory +pids\n")
    host_low, tools_high, tools_max = subgroup_limits(max_bytes, auto_cap_bytes=auto_cap_bytes)
    (host_dir / "memory.low").write_text(f"{host_low}\n")
    (host_dir / "memory.oom.group").write_text("0\n")
    (tools_dir / "memory.max").write_text(f"{tools_max}\n")
    (tools_dir / "memory.high").write_text(f"{tools_high}\n")
    (tools_dir / "memory.oom.group").write_text("0\n")
    return tools_dir


def _sync_subgroups_limits(group, target_bytes, *, auto_cap_bytes=None):
    """Best-effort unprivileged sync of host/memory.low and tools/memory.{high,max}."""
    group = Path(group)
    tools_max_file = group / "tools" / "memory.max"
    if not tools_max_file.exists():
        return
    host_low, tools_high, tools_max = subgroup_limits(target_bytes, auto_cap_bytes=auto_cap_bytes)
    try:
        current_tools_max = _value(tools_max_file)
        if isinstance(current_tools_max, int) and tools_max < current_tools_max:
            (group / "tools" / "memory.high").write_text(f"{tools_high}\n")
            tools_max_file.write_text(f"{tools_max}\n")
        else:
            tools_max_file.write_text(f"{tools_max}\n")
            (group / "tools" / "memory.high").write_text(f"{tools_high}\n")
        (group / "host" / "memory.low").write_text(f"{host_low}\n")
    except OSError:
        pass


def launch_command(cfg, token, command, cwd, env, *, print_context=False, public_context=False, detached=False, initial_max_bytes=None):
    root = Path(cfg["state_dir"]) / "launches"
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    path = root / (token + ".json")
    session_max = int(initial_max_bytes) if isinstance(initial_max_bytes, int) and initial_max_bytes > 0 else cfg["session_max_bytes"]
    auto_cap = cfg.get("auto_expand_max_bytes", DEFAULTS["auto_expand_max_bytes"])
    effective_high = local_high_property(cfg["session_high_bytes"] if session_max == cfg["session_max_bytes"] else session_max, session_max, auto_cap_bytes=auto_cap)
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w") as out:
        json.dump({"uid": os.geteuid(), "argv": list(command), "cwd": str(cwd), "env": dict(env),
                   "subgroups": True, "session_max_bytes": session_max, "auto_expand_max_bytes": auto_cap,
                   "print_context_policy": cfg if print_context else None}, out)
    if print_context:
        payload = json.loads(path.read_text()); payload['public_context'] = public_context
        path.write_text(json.dumps(payload))
    properties = {"MemoryAccounting": "yes", "MemoryHigh": effective_high, "MemoryLow": HOST_LOW_MAX_BYTES,
                  "MemoryMax": session_max, "MemorySwapMax": cfg["session_swap_bytes"],
                  "TasksMax": 512, "Delegate": "yes", "OOMPolicy": "continue",
                  "OOMScoreAdjust": "-300", "KillMode": "control-group",
                  "TimeoutStopSec": "5s", "Restart": "no", "UMask": "0077"}
    mode_flags = ["--quiet", "--no-block"] if detached else ["--quiet", "--pipe", "--wait"]
    argv = ["/usr/bin/systemd-run", *mode_flags, "--service-type=exec",
            "--unit=" + _unit(token), "--slice=" + cfg["slice"], "--uid=" + str(os.geteuid()), "--gid=" + str(os.getegid())]
    argv += ["--property=" + k + "=" + str(v) for k, v in properties.items()]
    argv += ["--", sys.executable, str(Path(__file__).resolve()), "--exec-spec", str(path)]
    return _privileged(argv)


def _opt_systemd_int(raw):
    if not raw or raw in {"[not set]", "infinity", "18446744073709551615"}:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def unit_status(cfg, token):
    unit = _unit(token)
    result = subprocess.run(
        ["/usr/bin/systemctl", "show", unit,
         "--property=ActiveState,SubState,Result,ExecMainPID,ExecMainCode,ExecMainStatus,MemoryPeak,MemorySwapPeak,MemoryMax"],
        capture_output=True, text=True, timeout=5,
    )
    fields = {}
    for line in (result.stdout or "").splitlines():
        key, sep, val = line.partition("=")
        if sep:
            fields[key.strip()] = val.strip()
    return fields


_KERNEL_USAGE_RE = re.compile(r"memory:\s*usage\s*(\d+)kB,\s*limit\s*(\d+)kB")
_KERNEL_SWAP_RE = re.compile(r"swap:\s*usage\s*(\d+)kB,\s*limit\s*(\d+)kB")


def _kernel_oom_evidence(unit, exec_main_pid=None):
    """Under OOMPolicy=continue, systemd reports Result=signal (SIGKILL) and clears MemoryPeak on exit.
    Inspect recent kernel OOM lines for this exact unit (excluding tools/-only OOMs) to recover ground truth."""
    out = {"host_oom_killed": False, "peak_bytes": None, "swap_peak_bytes": None, "limit_bytes": None}
    try:
        res = subprocess.run(
            _privileged(["/usr/bin/journalctl", "-k", "--since", "-120s", "--no-pager", "-o", "cat"]),
            capture_output=True, text=True, timeout=4,
        )
        lines = (res.stdout or "").splitlines()
    except (OSError, subprocess.SubprocessError):
        lines = []
    in_unit_block = False
    for line in lines:
        if f"/{unit}" in line and "Memory cgroup stats" in line:
            in_unit_block = True
        if in_unit_block or unit in line:
            m_mem = _KERNEL_USAGE_RE.search(line)
            if m_mem:
                out["peak_bytes"] = int(m_mem.group(1)) * 1024
                out["limit_bytes"] = int(m_mem.group(2)) * 1024
            m_swp = _KERNEL_SWAP_RE.search(line)
            if m_swp:
                out["swap_peak_bytes"] = int(m_swp.group(1)) * 1024
        if line.startswith("oom-kill:") and unit in line:
            in_unit_block = False
            is_tools_task = f"task_memcg=/" in line and f"/{unit}/tools" in line
            pid_match = bool(exec_main_pid and f"pid={exec_main_pid}," in line)
            if pid_match or not is_tools_task:
                out["host_oom_killed"] = True
    if not out["host_oom_killed"] and exec_main_pid:
        try:
            ures = subprocess.run(
                _privileged(["/usr/bin/journalctl", "-u", unit, "-n", "25", "--no-pager", "-o", "cat"]),
                capture_output=True, text=True, timeout=4,
            )
            utext = ures.stdout or ""
            if "killed by the OOM killer" in utext and "Main process exited, code=killed, status=9/KILL" in utext:
                out["host_oom_killed"] = True
        except (OSError, subprocess.SubprocessError):
            pass
    return out


def unit_diagnostics(cfg, token):
    """Collect post-mortem / live unit Result, peak memory, and cgroup/kernel OOM evidence before cleanup."""
    unit = _unit(token)
    fields = unit_status(cfg, token)
    group = Path(cfg["cgroup_path"]) / unit
    outer_events = memory_events(group / "memory.events") if group.exists() else {}
    tools_events = memory_events(group / "tools" / "memory.events") if (group / "tools").exists() else {}
    own = group_state(group) if group.exists() else {}
    outer_oom_kills = int(outer_events.get("oom_kill", 0))
    tools_oom_kills = int(tools_events.get("oom_kill", 0))
    non_tool_oom_kills = max(0, outer_oom_kills - tools_oom_kills)
    unit_result = fields.get("Result", "")
    exec_main_pid = fields.get("ExecMainPID")
    oom_killed = (unit_result == "oom-kill") or (non_tool_oom_kills > 0)
    peak_bytes = own.get("memory.peak")
    if peak_bytes is None:
        peak_bytes = _opt_systemd_int(fields.get("MemoryPeak"))
    swap_peak_bytes = _opt_systemd_int(fields.get("MemorySwapPeak"))
    limit_bytes = own.get("memory.max")
    if limit_bytes is None:
        limit_bytes = _opt_systemd_int(fields.get("MemoryMax"))
    if not oom_killed and (unit_result in {"signal", "oom-kill"} or fields.get("ExecMainStatus") == "9"):
        k_ev = _kernel_oom_evidence(unit, exec_main_pid=exec_main_pid)
        if k_ev["host_oom_killed"]:
            oom_killed = True
            unit_result = "oom-kill"
        if peak_bytes is None and k_ev["peak_bytes"] is not None:
            peak_bytes = k_ev["peak_bytes"]
        if swap_peak_bytes is None and k_ev["swap_peak_bytes"] is not None:
            swap_peak_bytes = k_ev["swap_peak_bytes"]
        if limit_bytes is None and k_ev["limit_bytes"] is not None:
            limit_bytes = k_ev["limit_bytes"]
    return {
        "unit": unit,
        "active_state": fields.get("ActiveState"),
        "sub_state": fields.get("SubState"),
        "unit_result": unit_result,
        "exec_main_code": fields.get("ExecMainCode"),
        "exec_main_status": fields.get("ExecMainStatus"),
        "oom_killed": oom_killed,
        "outer_oom_kills": outer_oom_kills,
        "tools_oom_kills": tools_oom_kills,
        "non_tool_oom_kills": non_tool_oom_kills,
        "peak_bytes": peak_bytes,
        "swap_peak_bytes": swap_peak_bytes,
        "limit_bytes": limit_bytes,
    }


def stop_unit(cfg, token):
    unit = _unit(token)
    result = subprocess.run(_privileged(["/usr/bin/systemctl", "stop", unit]), capture_output=True, timeout=9)
    group = Path(cfg["cgroup_path"]) / unit
    if group.exists() and "populated 1" in (group / "cgroup.events").read_text():
        subprocess.run(_privileged(["/usr/bin/systemctl", "kill", "--kill-who=all", "-s", "SIGKILL", unit]), capture_output=True, timeout=5)
        subprocess.run(_privileged(["/usr/bin/systemctl", "stop", unit]), capture_output=True, timeout=5)
    if group.exists() and "populated 1" in (group / "cgroup.events").read_text():
        raise RuntimeError("execution generation cleanup unconfirmed")
    if result.returncode and group.exists():
        raise RuntimeError("execution unit stop rejected")
    subprocess.run(_privileged(["/usr/bin/systemctl", "reset-failed", unit]), capture_output=True, timeout=5)
    (Path(cfg["state_dir"]) / "launches" / (token + ".json")).unlink(missing_ok=True)
    release_start(cfg, token)


class ClientBudget:
    def __init__(self, cfg, *, inherited=False, token=None):
        self.cfg, self.inherited = cfg, inherited
        self.token = token or uuid.uuid4().hex
        self.group = current_group() if inherited else Path(cfg["cgroup_path"]) / _unit(self.token)
        self.public = False

    @classmethod
    def selected(cls, env):
        cfg = policy()
        home = env.get("CODEX_HOME", "")
        workspace = env.get('CONTROLLER_EXECUTION_WORKSPACE', '')
        home = str(Path(home).resolve()) if home else ''
        workspace = str(Path(workspace).resolve()) if workspace else ''
        if not cfg['enabled']:
            return None
        group = current_group()
        parent = Path(cfg["cgroup_path"])
        inherited = parent in group.parents
        if not inherited and home not in cfg["allowed_homes"] and workspace not in cfg['allowed_workspaces']:
            return None
        value = cls(cfg, inherited=inherited, token=env.get("CONTROLLER_EXECUTION_START_TOKEN") if inherited else None)
        value.public = workspace in cfg['public_workspaces']
        return value

    async def prepare(self, command, cwd, env, *, print_context=False, audit=None):
        if self.inherited:
            pool_state(self.cfg)
            return tuple(command)
        # The caller's existing task deadline owns this wait; no model input is
        # submitted and no additional executor is launched while waiting.
        since, previous = None, None
        def emit(kind, details):
            payload = {'token': self.token, **details}
            if audit is not None:
                audit('execution.resource_' + kind, payload)
            else:
                logging.getLogger(__name__).warning('%s %s', 'execution.resource_' + kind,
                                                    json.dumps(payload, separators=(',', ':')))
        try:
            while True:
                details = {}
                try:
                    self.refresh_policy()
                    ready = await asyncio.to_thread(reserve_start, self.cfg, self.token, diagnostics=details)
                except (OSError, ValueError, RuntimeError) as exc:
                    ready = False
                    details = {'allowed': False, 'reasons': ['resource_state_unavailable'],
                               'error_type': type(exc).__name__, 'sampled_at': time.time()}
                if ready:
                    if since is not None:
                        emit('resumed', {'wait_seconds': time.time() - since, 'decision': details})
                        since = None
                    break
                signature = (tuple(details.get('reasons', [])), details.get('error_type'))
                if since is None:
                    since = time.time()
                    emit('queued', {'since': since, 'decision': details})
                elif signature != previous:
                    emit('wait_changed', {'since': since, 'wait_seconds': time.time() - since, 'decision': details})
                previous = signature
                await asyncio.sleep(1)
        finally:
            if since is not None:
                emit('wait_cancelled', {'since': since, 'wait_seconds': time.time() - since})
        return tuple(launch_command(self.cfg, self.token, command, cwd, env, print_context=print_context, public_context=self.public))

    def initialized(self):
        release_start(self.cfg, self.token)

    def refresh_policy(self):
        # Global hot policy changes must not leave a live client comparing
        # current kernel limits against stale pool/swap configuration.
        if not self.cfg.get('enabled'):
            return  # Compatibility-only clients used without selected policy.
        current = policy()
        if (not current['enabled'] or current['cgroup_path'] != self.cfg['cgroup_path']
                or current['state_dir'] != self.cfg['state_dir']):
            raise RuntimeError('active resource ownership policy changed')
        self.cfg = current

    def context(self):
        try:
            self.refresh_policy()
        except (OSError, ValueError, RuntimeError) as exc:
            state = {'sampled_at': time.time(), 'pressure_level': 'unknown', 'reason': type(exc).__name__}
            return HEADER + '\n' + json.dumps(state, separators=(',', ':')) + '\n' + RESOURCE_GUIDANCE
        return task_context(self.cfg, self.group, public=self.public)

    def stop(self):
        if not self.inherited:
            stop_unit(self.cfg, self.token)


def task_context(cfg, group, *, public=False):
    sampled = time.time()
    try:
        own, pool, host, legacy = group_state(group), pool_state(cfg), host_state(), legacy_state(cfg)
        state = {"sampled_at": sampled, "session": own, "pool": pool,
                 "pool_ram_ceiling_bytes": cfg["memory_max_bytes"], "host": host, "legacy_execution": legacy,
                 "temporary_startup_reserved_bytes": startup_reserved_bytes(cfg),
                 "containment_complete": legacy['roots'] == 0 and legacy['unknown'] == 0,
                 "historical_orphan_coverage": False,
                 "scope": "QQ/Slack executors and local tools; ingress and shared services excluded"}
        signals = (pool['pressure'], host['pressure'])
        def pressured(window):
            return any(x['some'].get(window, 0) >= cfg['pressure_some_percent']
                       or x['full'].get(window, 0) >= cfg['pressure_full_percent'] for x in signals)
        warnings = []
        own_used, own_max = effective_memory_bytes(own), own.get('memory.max')
        if isinstance(own_used, int) and isinstance(own_max, int):
            state['session_ram_headroom_bytes'] = max(0, own_max - own_used)
            if own_max - own_used < min(cfg['startup_bytes'], own_max // 4):
                warnings.append('session_near_ram_hard_limit')
        swap_used, swap_max = own.get('memory.swap.current'), own.get('memory.swap.max')
        if isinstance(swap_used, int) and isinstance(swap_max, int):
            state['session_swap_headroom_bytes'] = max(0, swap_max - swap_used)
            if swap_max and swap_used >= swap_max * .9:
                warnings.append('session_swap_near_limit')
        if 'memory.high' in own:
            state['session_local_soft_limit'] = 'disabled' if own['memory.high'] is None else own['memory.high']
        recent = pressured('avg60') or pressured('avg300')
        pool_used = effective_memory_bytes(pool)
        urgent = (legacy['unknown'] or pool_used + legacy['bytes'] >= cfg['memory_high_bytes']
                  or host['available_bytes'] < cfg['host_available_min_bytes'] or pressured('avg10') or warnings)
        status = 'warning' if urgent else 'recovering' if recent else 'normal'
        state['pressure_windows'] = {'short': 'warning' if pressured('avg10') else 'normal',
                                     'recent': 'warning' if recent else 'normal'}
        state['warnings'] = warnings
        state["pressure_level"] = status
        state['admission_basis'] = 'capacity_with_pressure_advisory'
        if memory_requests_enabled(cfg):
            state['memory_budget'] = memory_budget_status(cfg, group)
        if public:
            state = {'snapshot_age_seconds': 0, 'session': own, 'pool_ram_ceiling_bytes': cfg['memory_max_bytes'],
                     'pool_used_percent': round(pool_used/cfg['memory_max_bytes']*100,1),
                     'host_available_percent': round(host['available_bytes']/host['total_bytes']*100,1),
                     'pressure_level': status, 'pressure_windows': state['pressure_windows'],
                     'warnings': warnings, 'session_local_soft_limit': state.get('session_local_soft_limit'),
                     'coverage': 'transition' if legacy['roots'] or legacy['unknown'] else 'live_executors_contained'}
            if memory_requests_enabled(cfg):
                state['memory_budget'] = memory_budget_status(cfg, group, public=True)
    except (OSError, ValueError, RuntimeError) as exc:
        state = {"sampled_at": sampled, "pressure_level": "unknown", "reason": type(exc).__name__}
    return HEADER + "\n" + json.dumps(state, ensure_ascii=False, separators=(",", ":")) + "\n" + RESOURCE_GUIDANCE



def augment_input(params, context):
    value = dict(params or {})
    inputs = list(value.get("input", []))
    inputs.append({"type": "text", "text": context})
    value["input"] = inputs
    return value


def runtime_facts():
    """Use the existing Controller startup audit, not a second receipt store."""
    from azimuthd.core.edge.ports.harness_registry import budgeted_rpc
    app_server = budgeted_rpc()
    result = {'version': VERSION, 'module': str(Path(__file__).resolve()),
            'jsonl_client_module': str(Path(app_server.__file__).resolve()),
            'jsonl_budget_hook_loaded': BudgetMixin in app_server.AsyncJsonlAppServer.__mro__}
    try:
        cfg = policy()
        result.update(policy_enabled=cfg['enabled'], pool_slice=cfg['slice'],
                      pool_high_bytes=cfg['memory_high_bytes'], pool_max_bytes=cfg['memory_max_bytes'],
                      pool_swap_bytes=cfg['swap_max_bytes'],
                      session_high_property=local_high_property(cfg['session_high_bytes'], cfg['session_max_bytes']),
                      session_max_bytes=cfg['session_max_bytes'], session_swap_bytes=cfg['session_swap_bytes'])
    except (OSError, ValueError, RuntimeError) as exc:
        result.update(policy_enabled='unknown', reason=type(exc).__name__)
    return result


class BudgetMixin:
    """Additive hooks for existing QQ and Slack JSONL clients."""
    async def start(self):
        env = self.env if self.env is not None else dict(os.environ)
        selected = {**env, 'CONTROLLER_EXECUTION_WORKSPACE': str(self.cwd)}
        budget = self._execution_budget = ClientBudget.selected(selected)
        original = self.command
        try:
            if budget is not None:
                self.command = await budget.prepare(original, self.cwd, env, audit=self.audit)
            await super().start()
        except BaseException:
            if budget is not None:
                await asyncio.to_thread(budget.stop)
            raise
        finally:
            self.command = original

    async def request(self, method, params=None, *, timeout=30):
        budget = getattr(self, '_execution_budget', None)
        if budget is not None and method in ('turn/start', 'turn/steer'):
            params = augment_input(params, budget.context())
        result = await super().request(method, params, timeout=timeout)
        if budget is not None and method == 'initialize':
            budget.initialized()
        return result

    async def close(self, *, close_process_group=False):
        budget = getattr(self, '_execution_budget', None)
        # A sudo/systemd-run relay can have root-owned helper processes. The
        # service manager owns those and the native domain, not the caller's
        # POSIX process-group signalling. Stop the owned unit first.
        if budget is not None and not budget.inherited:
            await asyncio.to_thread(budget.stop)
            if self.process is not None:
                await asyncio.wait_for(self.process.wait(), timeout=5)
            close_process_group = False
        try:
            await super().close(close_process_group=close_process_group)
        finally:
            self._execution_budget = None


# Keep recognizing configured older units while a deployment migrates its writer.
_SESSION_UNIT_PREFIX = paths.setting("CORTEX_SESSION_UNIT_PREFIX", "cortex-session-")
_LEGACY_UNIT_PREFIXES = paths.setting("CORTEX_LEGACY_SESSION_UNIT_PREFIXES", "")
_LEGACY_UNIT_PREFIX_LIST = tuple(p.strip() for p in _LEGACY_UNIT_PREFIXES.split(",") if p.strip())
_UNIT_PREFIXES = (_SESSION_UNIT_PREFIX, *_LEGACY_UNIT_PREFIX_LIST)
_EXECUTION_UNIT = re.compile(r"(?:" + "|".join(map(re.escape, _UNIT_PREFIXES)) + r")[0-9a-f]{32}\.service")


def memory_requests_enabled(cfg):
    """Separate activation from policy schema: old v4 clients reject new keys."""
    path = Path(cfg['state_dir']) / 'memory-requests.json'
    if not path.exists():
        return False
    value = json.loads(path.read_text())
    if value.get('schema') != 1 or type(value.get('enabled')) is not bool:
        raise ValueError('invalid memory request activation')
    return cfg['enabled'] and value['enabled']


def execution_group(cfg, path=None):
    """Resolve only the current execution domain, including nested tool groups."""
    path = Path(path) if path is not None else current_group()
    pool = Path(cfg['cgroup_path'])
    relative = path.relative_to(pool)
    if not relative.parts or not _EXECUTION_UNIT.fullmatch(relative.parts[0]):
        raise PermissionError('caller is not in a managed execution domain')
    return pool / relative.parts[0]


def _generation(path):
    info = path.stat()
    return [info.st_dev, info.st_ino]


def _populated(path):
    fields = dict(line.split() for line in (path / 'cgroup.events').read_text().splitlines())
    return fields['populated'] == '1'


def memory_tiers_catalog(cfg=None):
    default_bytes = int((cfg or DEFAULTS).get("session_max_bytes", DEFAULTS["session_max_bytes"]))
    catalog = {}
    for spec in MEMORY_TIER_SPECS:
        tier_bytes = default_bytes if spec["tier"] == "default" else spec["bytes"]
        catalog[spec["tier"]] = {
            "bytes": tier_bytes,
            "label": spec["label"] if spec["tier"] != "default" or tier_bytes == 1024 * 1024**2 else f"{tier_bytes // (1024**2)} MiB",
            "aliases": list(spec["aliases"]),
            "description": spec["description"],
        }
    return catalog


def tier_name_for_bytes(target_bytes, cfg=None):
    if type(target_bytes) is not int:
        return "unknown"
    for tier_name, info in memory_tiers_catalog(cfg).items():
        if info["bytes"] == target_bytes:
            return tier_name
    return "custom"


_SIZE_WITH_UNIT = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*(b|k|kb|kib|m|mb|mib|g|gb|gib)\s*$", re.IGNORECASE)


def parse_memory_target(value, cfg=None):
    """Resolve an integer byte count, tier name ('light', 'heavy', ...), or size string ('512m', '4g')."""
    if isinstance(value, bool):
        raise ValueError("target must be a positive integer number of bytes or tier spec")
    if isinstance(value, int):
        if value <= 0:
            raise ValueError("target must be a positive integer number of bytes")
        return value
    if not isinstance(value, str):
        raise ValueError("target must be a positive integer number of bytes or tier spec")
    raw = value.strip().lower()
    if not raw:
        raise ValueError("target must not be empty")
    default_bytes = int((cfg or DEFAULTS).get("session_max_bytes", DEFAULTS["session_max_bytes"]))
    for spec in MEMORY_TIER_SPECS:
        if raw == spec["tier"] or raw in ("default", "standard", "normal") and spec["tier"] == "default":
            return default_bytes if spec["tier"] == "default" else spec["bytes"]
        if raw in spec["aliases"] and raw not in ("1g", "1gb", "1gib", "1024m", "1024mb", "1024mib"):
            return spec["bytes"]
    if raw.isdigit():
        parsed = int(raw)
        if parsed <= 0:
            raise ValueError("target must be a positive integer number of bytes")
        return parsed
    match = _SIZE_WITH_UNIT.match(raw)
    if match:
        amount = float(match.group(1))
        unit = match.group(2).lower()
        mult = {
            "b": 1,
            "k": 1024, "kb": 1024, "kib": 1024,
            "m": 1024**2, "mb": 1024**2, "mib": 1024**2,
            "g": 1024**3, "gb": 1024**3, "gib": 1024**3,
        }[unit]
        parsed = int(round(amount * mult))
        if parsed <= 0:
            raise ValueError("target must be a positive integer number of bytes")
        return parsed
    raise ValueError(f"unsupported memory target or tier: {value!r}")


def claim_reserved_bytes(cfg, claim_bytes, used_bytes, *, applying_from=None):
    """Reserve elastic headroom for demonstrated use above the default limit.

    Explicit and automatic limits are kernel ceilings, not demand signals.
    While a kernel update is in flight, also fund its unconsumed increment.
    """
    baseline = cfg['session_max_bytes']
    unused = max(0, claim_bytes - max(baseline, used_bytes))
    demand = max(0, used_bytes - baseline)
    if applying_from is not None:
        demand = max(demand, claim_bytes - max(baseline, used_bytes, applying_from))
    reserved = min(unused, demand)
    headroom = cfg.get('claim_headroom_bytes', DEFAULTS['claim_headroom_bytes'])
    if isinstance(headroom, int) and headroom > 0:
        return min(reserved, headroom)
    return reserved


def read_growth_grants(cfg):
    """Only live grants above default session_max_bytes reserve elastic growth headroom.

    Kernel MemoryMax stays at the claimed limit to prevent burst-allocation OOMs,
    while paper admission charges only demand-backed headroom above the default
    limit so idle headroom remains available to other sessions until used.
    Use boot plus cgroup inode to avoid confusing a replaced domain with its owner.
    Read-only callers get the same pruned projection without writing a new record.
    """
    path = Path(cfg['state_dir']) / 'memory-grants.json'
    if not path.exists():
        return {}, 0
    value = json.loads(path.read_text())
    if value.get('schema') != 1 or not isinstance(value.get('grants'), dict):
        raise ValueError('invalid memory grant ledger')
    boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    if value['boot'] != boot:
        return {}, 0
    live, reserved = {}, 0
    for name, grant in value['grants'].items():
        if not _EXECUTION_UNIT.fullmatch(name):
            raise ValueError('invalid memory grant owner')
        group = Path(cfg['cgroup_path']) / name
        try:
            if _generation(group) != grant['generation'] or not _populated(group):
                continue
            own = group_state(group)
        except FileNotFoundError:
            continue
        target, actual, used = grant['target_bytes'], own['memory.max'], effective_memory_bytes(own)
        if (type(target) is not int or target <= 0 or type(actual) is not int
                or type(used) is not int or grant['phase'] not in ('applying', 'active', 'release_pending')):
            raise ValueError('unverifiable memory grant state')
        if grant['phase'] != 'applying' and max(target, actual) <= cfg['session_max_bytes']:
            continue
        # Retain pending/unknown writes until reconciled, including larger live caps.
        claim = max(target, actual)
        unclaimed = max(0, claim - used)
        applying_from = grant.get('previous_bytes', cfg['session_max_bytes']) if grant['phase'] == 'applying' else None
        amount = claim_reserved_bytes(cfg, claim, used, applying_from=applying_from)
        live[name] = {**grant, 'claimed_bytes': claim, 'unclaimed_bytes': unclaimed, 'reserved_bytes': amount,
                      'resident_bytes': used, 'swap_bytes': own.get('memory.swap.current') or 0,
                      'exposed_growth_bytes': max(0, claim - used)}
        reserved += amount
    return live, reserved


_TRANSIENT_GRANT_FIELDS = frozenset({'reserved_bytes', 'claimed_bytes', 'unclaimed_bytes',
                                    'resident_bytes', 'swap_bytes', 'exposed_growth_bytes'})


def save_growth_grants(cfg, grants):
    """Caller holds admission.lock. No persistent per-sample/attempt history."""
    path = Path(cfg['state_dir']) / 'memory-grants.json'
    if not grants and not path.exists():
        return
    compact = {name: {k: v for k, v in grant.items() if k not in _TRANSIENT_GRANT_FIELDS}
               for name, grant in grants.items()}
    _atomic(path, {'schema': 1, 'boot': Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
                   'grants': compact})


def growth_reserved_bytes(cfg):
    return read_growth_grants(cfg)[1]


def exposed_growth_bytes(cfg, limit, resident):
    """Above-baseline allocation the current kernel ceiling can still admit."""
    return max(0, limit - max(cfg['session_max_bytes'], resident))


def growth_pool_base(cfg, pool, grants, name, own):
    """Count each enlarged domain as one commitment, not two timed samples."""
    other = [grant for unit, grant in grants.items() if unit != name]
    resident = effective_memory_bytes(own)
    covered_resident = resident + sum(g['resident_bytes'] for g in other)
    covered_swap = (own.get('memory.swap.current') or 0) + sum(g['swap_bytes'] for g in other)
    commitment = sum(max(g['resident_bytes'], g['claimed_bytes']) for g in other)
    # Independently count uncovered live groups: a covered group's motion
    # between parent and child samples cannot hide an unrelated allocation.
    uncovered_resident, uncovered_swap = 0, 0
    for group in Path(cfg['cgroup_path']).iterdir():
        if group.name == name or group.name in grants or not group.is_dir():
            continue
        try:
            sample = group_state(group)
        except FileNotFoundError:
            continue
        uncovered_resident += effective_memory_bytes(sample) or 0
        uncovered_swap += sample.get('memory.swap.current') or 0
    residual_resident = max(uncovered_resident, effective_memory_bytes(pool) - covered_resident)
    residual_swap = max(uncovered_swap, (pool.get('memory.swap.current') or 0) - covered_swap)
    return commitment + max(cfg['session_max_bytes'], resident) + residual_resident + residual_swap


def growth_decision(cfg, pool, host, legacy, starts, other_grants, used, target, *, pool_base=None):
    reclaimable = reclaimable_bytes(pool)
    pool_used = effective_memory_bytes(pool)
    # Swapped-out work is not spare capacity for another enlarged ceiling.
    pool_swap = pool.get('memory.swap.current') or 0
    claimed_growth = max(0, target - used)
    requested = exposed_growth_bytes(cfg, target, used)
    future = starts + other_grants + requested
    required = (pool_used + pool_swap + future if pool_base is None else
                pool_base + starts + requested) + legacy['bytes']
    reasons = []
    if legacy['unknown']:
        reasons.append('legacy_attribution_unknown')
    if required > cfg['memory_high_bytes']:
        reasons.append('pool_capacity')
    if pool['memory.current'] + starts + requested > cfg['memory_max_bytes']:
        reasons.append('pool_max_capacity')
    if host['available_bytes'] < cfg['host_available_min_bytes'] + future:
        reasons.append('host_available_memory')
    pressure_reasons, swap = capacity_pressure(cfg, pool, host)
    if target > cfg['session_max_bytes']:
        reasons.extend(pressure_reasons)
    impossible = target > cfg['memory_high_bytes'] or target > host['total_bytes'] - cfg['host_available_min_bytes']
    if impossible:
        reasons.append('target_exceeds_available_pool_or_host')
    return {'status': 'infeasible' if impossible else 'deferred' if reasons else 'eligible',
            'reasons': reasons, 'requested_limit_bytes': target,
            'requested_growth_bytes': requested, 'claimed_growth_bytes': claimed_growth,
            'other_growth_reserved_bytes': other_grants, 'startup_reserved_bytes': starts,
            'pool_required_bytes': required,
            'pool_current_bytes': pool['memory.current'],
            'pool_reclaimable_bytes': reclaimable, 'pool_occupancy_bytes': pool_used,
            'pool_admission_limit_bytes': cfg['memory_high_bytes'],
            'host_required_bytes': cfg['host_available_min_bytes'] + future,
            'host_available_bytes': host['available_bytes'],
            'host_pressure': host['pressure'], 'pool_pressure': pool['pressure'], **swap}


def _set_memory_max(unit, target):
    soft_high = session_soft_high_bytes(target)
    subprocess.run(_privileged(['/usr/bin/systemctl', 'set-property', '--runtime', unit,
                               'MemoryMax=' + str(target), 'MemoryHigh=' + str(soft_high)]),
                   check=True, timeout=10, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def _read_tools_oom_kill(group):
    """Read current tools/memory.events oom_kill right before changing tools/memory.max."""
    tools_dir = Path(group) / 'tools'
    if not tools_dir.exists():
        return None
    try:
        events = (group_state(tools_dir).get('memory.events') or {})
    except OSError:
        return None
    val = events.get('oom_kill')
    return val if isinstance(val, int) else None


def _capture_tools_oom_boundary(group):
    """Bracket a tools/memory.events oom_kill read in userspace CLOCK_MONOTONIC microseconds."""
    start_us = time.monotonic_ns() // 1000
    count = _read_tools_oom_kill(group)
    end_us = time.monotonic_ns() // 1000
    return count, (start_us, end_us)


_MAX_LIMIT_TRANSITIONS = 8


def _merge_limit_transitions(existing_transitions, *, from_bytes, to_bytes, tools_oom, pre_sync_us):
    """Keep bounded pre-sync tools OOM watermarks across limit changes for cross-process attribution."""
    items = [dict(t) for t in (existing_transitions or ()) if isinstance(t, dict)]
    if not isinstance(tools_oom, int) or tools_oom <= 0 or from_bytes == to_bytes:
        return items[-_MAX_LIMIT_TRANSITIONS:]
    start_us, end_us = pre_sync_us if pre_sync_us else (None, None)
    if items and items[-1].get('tools_oom') == tools_oom:
        # Preserve the original from_bytes where this oom_kill count was first observed;
        # only advance to_bytes when a follow-up raise increases the active ceiling further.
        if to_bytes > from_bytes and to_bytes > int(items[-1].get('to_bytes') or 0):
            items[-1]['to_bytes'] = int(to_bytes)
        return items[-_MAX_LIMIT_TRANSITIONS:]
    if items and tools_oom < int(items[-1].get('tools_oom') or 0):
        return items[-_MAX_LIMIT_TRANSITIONS:]
    entry = {
        'from_bytes': int(from_bytes),
        'to_bytes': int(to_bytes),
        'tools_oom': int(tools_oom),
    }
    if isinstance(start_us, int) and isinstance(end_us, int):
        entry['start_us'] = start_us
        entry['end_us'] = end_us
    items.append(entry)
    return items[-_MAX_LIMIT_TRANSITIONS:]


def _grant_record(generation, target, previous, *, phase, source, explicit_bytes, default_limit, granted_at=None, limit_transitions=None):
    record = {'generation': generation, 'target_bytes': target,
              'previous_bytes': previous, 'phase': phase, 'source': source,
              'granted_at': time.time() if granted_at is None else granted_at}
    if isinstance(explicit_bytes, int) and explicit_bytes > default_limit:
        record['explicit_bytes'] = explicit_bytes
    if limit_transitions:
        record['limit_transitions'] = list(limit_transitions[-_MAX_LIMIT_TRANSITIONS:])
    return record


def _minimum_satisfied(cfg, target, current, source):
    if isinstance(current, int) and current >= target:
        return {'status': 'approved', 'changed': False, 'direction': 'unchanged',
                'actual_limit_bytes': current, 'previous_limit_bytes': current,
                'requested_limit_bytes': target, 'source': source,
                'tier': tier_name_for_bytes(current, cfg)}
    return None


def request_memory(cfg, target, *, source=None, group=None, at_least=False):
    """Set a total hard limit, or ensure a minimum without overwriting a higher grant."""
    target = parse_memory_target(target, cfg)
    req_source = 'auto' if source == 'auto' else 'explicit'
    if not memory_requests_enabled(cfg):
        return {'status': 'disabled', 'reasons': ['memory_requests_not_activated']}
    group = execution_group(cfg, group)
    if at_least:
        # Dispatcher revisits the floor on each tick. Leave the grant and
        # both cgroup limits untouched when the kernel already satisfies it.
        try:
            current = _value(group / 'memory.max')
        except FileNotFoundError:
            current = None
        satisfied = _minimum_satisfied(cfg, target, current, req_source)
        if satisfied is not None:
            return satisfied
    auto_cap_bytes = cfg.get('auto_expand_max_bytes')
    with _locked(cfg) as starts:
        own, generation = group_state(group), _generation(group)
        if not _populated(group) or type(own['memory.max']) is not int:
            raise RuntimeError('execution domain is not live and bounded')
        if at_least:
            # Growth may have won between the lock-free sample and the lock.
            satisfied = _minimum_satisfied(cfg, target, own['memory.max'], req_source)
            if satisfied is not None:
                return satisfied
        grants, _ = read_growth_grants(cfg)
        name = group.name
        existing = grants.get(name)
        existing_transitions = existing.get('limit_transitions') if isinstance(existing, dict) else None
        current_max = own['memory.max']
        used = effective_memory_bytes(own)
        default_limit = cfg['session_max_bytes']
        prev_explicit = int(existing.get('explicit_bytes') or 0) if existing else 0
        if existing and existing.get('source') != 'auto' and prev_explicit == 0 and existing.get('target_bytes', 0) > default_limit:
            prev_explicit = int(existing['target_bytes'])
        if target == current_max and (not existing or existing['target_bytes'] <= target or existing['phase'] != 'applying'):
            _sync_subgroups_limits(group, target, auto_cap_bytes=auto_cap_bytes)
            if target <= default_limit:
                grants.pop(name, None)
            elif req_source == 'explicit':
                grants[name] = _grant_record(
                    generation, target, existing.get('previous_bytes', current_max) if existing else current_max,
                    phase='active', source='explicit', explicit_bytes=target, default_limit=default_limit,
                    limit_transitions=existing_transitions,
                )
            elif existing:
                grants[name].update(phase='active', target_bytes=target, granted_at=time.time())
            else:
                grants[name] = _grant_record(
                    generation, target, current_max, phase='active',
                    source=req_source, explicit_bytes=0, default_limit=default_limit,
                    limit_transitions=existing_transitions,
                )
            save_growth_grants(cfg, grants)
            return {'status': 'approved', 'changed': False, 'direction': 'unchanged',
                    'actual_limit_bytes': target, 'previous_limit_bytes': current_max,
                    'requested_limit_bytes': target,
                    'source': grants[name].get('source', req_source) if name in grants else req_source,
                    'tier': tier_name_for_bytes(target, cfg)}
        if target < current_max:
            min_floor = min(MIN_SESSION_MEMORY_BYTES, default_limit)
            if target < min_floor:
                save_growth_grants(cfg, grants)
                return {'status': 'below_minimum', 'reasons': ['target_below_session_minimum'],
                        'min_limit_bytes': min_floor, 'actual_limit_bytes': current_max,
                        'requested_limit_bytes': target}
            required_floor = shrink_minimum(group, own, target)
            if target < required_floor:
                if existing and target >= default_limit and req_source == 'explicit':
                    existing['phase'] = 'release_pending'
                save_growth_grants(cfg, grants)
                return {'status': 'in_use', 'reasons': ['current_usage_exceeds_target_headroom'],
                        'actual_limit_bytes': current_max, 'requested_limit_bytes': target,
                        'current_effective_bytes': used, 'min_safe_target_bytes': required_floor}
            error = None
            tools_oom_before_sync, pre_sync_us = None, None
            try:
                if _generation(group) != generation:
                    raise RuntimeError('execution generation changed')
                tools_oom_before_sync, pre_sync_us = _capture_tools_oom_boundary(group)
                _sync_subgroups_limits(group, target, auto_cap_bytes=auto_cap_bytes)
                _set_memory_max(name, target)
            except (OSError, subprocess.SubprocessError, RuntimeError) as exc:
                error = type(exc).__name__
            try:
                if _generation(group) != generation:
                    raise RuntimeError('execution generation changed')
                actual = group_state(group)['memory.max']
            except (OSError, ValueError, RuntimeError) as exc:
                return {'status': 'unconfirmed', 'reasons': ['kernel_readback_unavailable'],
                        'error_class': type(exc).__name__, 'actual_limit_bytes': None,
                        'requested_limit_bytes': target}
            if actual == target:
                _sync_subgroups_limits(group, actual, auto_cap_bytes=auto_cap_bytes)
                transitions = _merge_limit_transitions(
                    existing_transitions, from_bytes=current_max, to_bytes=actual,
                    tools_oom=tools_oom_before_sync, pre_sync_us=pre_sync_us,
                )
                if target <= default_limit:
                    grants.pop(name, None)
                elif req_source == 'explicit':
                    grants[name] = _grant_record(
                        generation, target, current_max, phase='active',
                        source='explicit', explicit_bytes=target, default_limit=default_limit,
                        limit_transitions=transitions,
                    )
                elif prev_explicit >= target:
                    grants[name] = _grant_record(
                        generation, target, current_max, phase='active',
                        source='explicit', explicit_bytes=target, default_limit=default_limit,
                        limit_transitions=transitions,
                    )
                else:
                    grants[name] = _grant_record(
                        generation, target, current_max, phase='active',
                        source='auto', explicit_bytes=prev_explicit, default_limit=default_limit,
                        limit_transitions=transitions,
                    )
                save_growth_grants(cfg, grants)
                return {'status': 'approved', 'changed': True, 'direction': 'decrease', 'reasons': [],
                        'actual_limit_bytes': actual, 'previous_limit_bytes': current_max,
                        'requested_limit_bytes': target,
                        'tools_oom_before_sync': tools_oom_before_sync, 'tools_oom_pre_sync_us': pre_sync_us,
                        'source': grants[name].get('source', req_source) if name in grants else req_source,
                        'tier': tier_name_for_bytes(actual, cfg), 'write_error_class': error}
            _sync_subgroups_limits(group, actual or current_max, auto_cap_bytes=auto_cap_bytes)
            return {'status': 'unconfirmed', 'reasons': ['kernel_limit_not_confirmed'],
                    'actual_limit_bytes': actual, 'requested_limit_bytes': target, 'error_class': error}
        # Competing live and unresolved kernel ceilings are real growth
        # exposure, even when lightweight starts use elastic accounting.
        other = sum(grant['exposed_growth_bytes'] for unit, grant in grants.items() if unit != name)
        # Only an unresolved in-flight 'applying' write must keep its higher target
        # and original baseline until the kernel readback is reconciled.
        applying = existing and existing.get('phase') == 'applying'
        applying_from = current_max
        if applying:
            target = max(target, existing['target_bytes'])
            applying_from = existing.get('previous_bytes', current_max)
        legacy = legacy_state(cfg)
        pool, host = _pressure_samples(cfg)
        snapshot = (cfg, pool, host, legacy,
                    sum(x['bytes'] for x in starts.values()), other, used)
        pool_base = growth_pool_base(cfg, snapshot[1], grants, name, own)
        decision = growth_decision(*snapshot, target, pool_base=pool_base)
        if (at_least and req_source == 'auto' and not applying
                and decision['status'] in ('deferred', 'infeasible') and not legacy['unknown']):
            # Capacity decreases monotonically with the candidate. Find the
            # largest page-aligned increment in the same locked snapshot, and
            # perform just one kernel write. An explicit floor remains exact.
            page = os.sysconf('SC_PAGE_SIZE')
            lo, hi = current_max // page + 1, (target - 1) // page
            while lo <= hi:
                mid = (lo + hi) // 2
                candidate = growth_decision(*snapshot, mid * page, pool_base=pool_base)
                if candidate['status'] == 'eligible':
                    decision = candidate
                    lo = mid + 1
                else:
                    hi = mid - 1
            target = decision['requested_limit_bytes']
        if decision['status'] != 'eligible':
            save_growth_grants(cfg, grants)
            return {**decision, 'actual_limit_bytes': current_max}
        try:
            live_tools_max = _value(group / 'tools/memory.max')
        except FileNotFoundError:
            live_tools_max = None
        if isinstance(live_tools_max, int) and subgroup_limits(target)[2] < live_tools_max:
            save_growth_grants(cfg, grants)
            return {**decision, 'status': 'deferred', 'reasons': ['tools_limit_would_decrease'],
                    'actual_limit_bytes': current_max, 'tools_limit_bytes': live_tools_max}
        explicit_floor = target if req_source == 'explicit' else prev_explicit
        grant_source = 'explicit' if req_source == 'explicit' else 'auto'
        grants[name] = _grant_record(
            generation, target, applying_from, phase='applying',
            source=grant_source, explicit_bytes=explicit_floor, default_limit=default_limit,
            limit_transitions=existing_transitions,
        )
        save_growth_grants(cfg, grants)  # survives a crash after the kernel write
        error = None
        tools_oom_before_sync, pre_sync_us = None, None
        try:
            if _generation(group) != generation:
                raise RuntimeError('execution generation changed')
            # Keep tools/memory.max <= outer/memory.max - reserve during the systemd write,
            # then capture tools/memory.events right before raising tools/memory.max so any
            # kill during the expansion window stays attributed to current_max.
            _set_memory_max(name, target)
            tools_oom_before_sync, pre_sync_us = _capture_tools_oom_boundary(group)
            _sync_subgroups_limits(group, target, auto_cap_bytes=auto_cap_bytes)
        except (OSError, subprocess.SubprocessError, RuntimeError) as exc:
            error = type(exc).__name__
        try:
            if _generation(group) != generation:
                raise RuntimeError('execution generation changed')
            actual = group_state(group)['memory.max']
        except (OSError, ValueError, RuntimeError) as exc:
            return {**decision, 'status': 'unconfirmed', 'reasons': ['kernel_readback_unavailable'],
                    'error_class': type(exc).__name__, 'actual_limit_bytes': None}
        if actual == target:
            if tools_oom_before_sync is None:
                tools_oom_before_sync, pre_sync_us = _capture_tools_oom_boundary(group)
            _sync_subgroups_limits(group, actual, auto_cap_bytes=auto_cap_bytes)
            transitions = _merge_limit_transitions(
                existing_transitions, from_bytes=current_max, to_bytes=actual,
                tools_oom=tools_oom_before_sync, pre_sync_us=pre_sync_us,
            )
            if target <= default_limit:
                grants.pop(name, None)
            else:
                grants[name]['phase'] = 'active'
                if transitions:
                    grants[name]['limit_transitions'] = transitions
            save_growth_grants(cfg, grants)
            return {**decision, 'status': 'approved', 'changed': True, 'direction': 'increase', 'reasons': [],
                    'actual_limit_bytes': actual, 'previous_limit_bytes': current_max,
                    'tools_oom_before_sync': tools_oom_before_sync, 'tools_oom_pre_sync_us': pre_sync_us,
                    'source': grant_source,
                    'tier': tier_name_for_bytes(actual, cfg), 'write_error_class': error}
        # systemctl may have timed out before a queued write is applied. Keep the
        # commitment; retry of this same target reconciles it instead of double adding.
        return {**decision, 'status': 'unconfirmed', 'reasons': ['kernel_limit_not_confirmed'],
                'actual_limit_bytes': actual, 'error_class': error}


def tools_quiescent(group):
    """Only an empty tools subtree permits an automatic idle release."""
    tools = Path(group) / 'tools'
    try:
        return 'populated 0' in (tools / 'cgroup.events').read_text().splitlines()
    except FileNotFoundError:
        return not tools.exists()
    except OSError:
        return False


def release_memory(cfg, *, group=None, only_if_tools_empty=False):
    """Restore session memory limit to default_limit_bytes when usage permits, or mark release_pending."""
    group = execution_group(cfg, group)
    auto_cap_bytes = cfg.get('auto_expand_max_bytes')
    with _locked(cfg):
        if only_if_tools_empty and not tools_quiescent(group):
            return {'status': 'tools_busy', 'changed': False}
        grants, _ = read_growth_grants(cfg)
        own, generation = group_state(group), _generation(group)
        name = group.name
        grant = grants.get(name)
        default_target = cfg['session_max_bytes']
        current_max = own['memory.max']
        used = effective_memory_bytes(own)
        if not isinstance(current_max, int) or current_max <= default_target:
            _sync_subgroups_limits(
                group, current_max if isinstance(current_max, int) else default_target,
                auto_cap_bytes=auto_cap_bytes,
            )
            if grant:
                grants.pop(name, None)
                save_growth_grants(cfg, grants)
                return {'status': 'released', 'changed': False, 'actual_limit_bytes': current_max,
                        'default_limit_bytes': default_target, 'release_condition': 'immediate',
                        'reserved_bytes': 0}
            save_growth_grants(cfg, grants)
            return {'status': 'no_grant', 'changed': False, 'actual_limit_bytes': current_max,
                    'default_limit_bytes': default_target, 'release_condition': 'execution_domain_exit',
                    'reserved_bytes': 0}
        required_floor = shrink_minimum(group, own, default_target)
        if required_floor <= default_target:
            error = None
            tools_oom_before_sync, pre_sync_us = None, None
            try:
                if _generation(group) != generation:
                    raise RuntimeError('execution generation changed')
                tools_oom_before_sync, pre_sync_us = _capture_tools_oom_boundary(group)
                _sync_subgroups_limits(group, default_target, auto_cap_bytes=auto_cap_bytes)
                _set_memory_max(name, default_target)
            except (OSError, subprocess.SubprocessError, RuntimeError) as exc:
                error = type(exc).__name__
            try:
                actual = group_state(group)['memory.max']
            except (OSError, ValueError, RuntimeError):
                actual = current_max
            if actual == default_target:
                _sync_subgroups_limits(group, actual, auto_cap_bytes=auto_cap_bytes)
                grants.pop(name, None)
                save_growth_grants(cfg, grants)
                return {'status': 'released', 'changed': True, 'actual_limit_bytes': actual,
                        'previous_limit_bytes': current_max,
                        'tools_oom_before_sync': tools_oom_before_sync, 'tools_oom_pre_sync_us': pre_sync_us,
                        'default_limit_bytes': default_target, 'release_condition': 'immediate',
                        'reserved_bytes': 0, 'write_error_class': error}
            _sync_subgroups_limits(group, actual or current_max, auto_cap_bytes=auto_cap_bytes)
        if grant:
            grant['phase'] = 'release_pending'
        save_growth_grants(cfg, grants)
        return {'status': 'release_pending', 'changed': False,
                'actual_limit_bytes': current_max, 'default_limit_bytes': default_target,
                'current_effective_bytes': used,
                'release_condition': 'usage_below_default_or_exit',
                'reserved_bytes': grant['reserved_bytes'] if grant else claim_reserved_bytes(cfg, current_max, used or 0)}


def memory_budget_status(cfg, group=None, *, public=False):
    group = execution_group(cfg, group)
    grants, reserved = read_growth_grants(cfg)
    grant = grants.get(group.name)
    own = group_state(group)
    tools_dir = group / 'tools'
    tools_own = group_state(tools_dir) if tools_dir.exists() else None
    actual_max = own['memory.max']
    result = {'enabled': memory_requests_enabled(cfg), 'actual_limit_bytes': actual_max,
              'default_limit_bytes': cfg['session_max_bytes'],
              'auto_expand_max_bytes': cfg.get('auto_expand_max_bytes', DEFAULTS['auto_expand_max_bytes']),
              'min_limit_bytes': min(MIN_SESSION_MEMORY_BYTES, cfg['session_max_bytes']),
              'claim_headroom_bytes': cfg.get('claim_headroom_bytes', DEFAULTS['claim_headroom_bytes']),
              'in_turn_shrink_seconds': cfg.get('in_turn_shrink_seconds', DEFAULTS['in_turn_shrink_seconds']),
              'current_tier': tier_name_for_bytes(actual_max, cfg),
              'current_effective_bytes': effective_memory_bytes(own),
              'current_pressure_bytes': session_pressure_bytes(own),
              'current_anon_bytes': own.get('memory.stat.anon'),
              'current_swap_bytes': own.get('memory.swap.current'),
              'subgroups_enabled': tools_own is not None,
              'tools_limit_bytes': tools_own.get('memory.max') if tools_own else None,
              'tools_shrink_used_bytes': (max(effective_memory_bytes(tools_own) or 0,
                                              session_pressure_bytes(tools_own) or 0) if tools_own else None),
              'tools_oom_kills': (tools_own.get('memory.events') or {}).get('oom_kill', 0) if tools_own else 0,
              'tiers': memory_tiers_catalog(cfg),
              'grant': {k: v for k, v in grant.items() if k not in ('generation', 'limit_transitions')} if grant else None,
              'commands': {'status': [paths.executable("azimuthctl memory"), 'status'],
                           'request': [paths.executable("azimuthctl memory"), 'request', 'TIER_OR_BYTES', '--reason', 'TASK_PURPOSE'],
                           'release': [paths.executable("azimuthctl memory"), 'release']},
              'request_semantics': 'elastic_claim_tier_or_bytes; kernel_max_at_claim; host_and_tools_subgroups; auto_expand_up_to_4g; auto_shrink_in_turn; release_or_downscale_when_done',
              'release_condition': 'immediate_when_usage_permits_else_exit'}
    if not public:
        result['pool_growth_reserved_bytes'] = reserved
        result['pool_growth_claimed_bytes'] = sum(g.get('claimed_bytes', g.get('target_bytes', 0)) for g in grants.values())
        result['pool_growth_unclaimed_bytes'] = sum(g.get('unclaimed_bytes', g.get('reserved_bytes', 0)) for g in grants.values())
    return result


MEMORY_INCIDENT_SOURCE = env_value('AZIMUTH_MEMORY_INCIDENT_SOURCE', 'memory-budget')


def queue_memory_failure(cfg, code):
    """Coalesce outstanding classifications; never retain task text or outputs."""
    if code not in ('memory_state_unavailable', 'memory_limit_unconfirmed'):
        raise ValueError('unknown memory failure class')
    root = Path(cfg['state_dir'])
    with _locked(cfg):
        path = root / 'memory-incident-pending.json'
        pending = json.loads(path.read_text()) if path.exists() else {}
        now = time.time()
        if code not in pending:
            pending[code] = {'observation': 'memory-budget-' + uuid.uuid4().hex,
                             'first_at': now, 'count': 0}
        pending[code].update(last_at=now, count=pending[code]['count'] + 1)
        _atomic(path, pending)


def flush_memory_failures(cfg):
    """Bridge to the existing durable incident journal, without another sender.

    Uncertain delivery retains the same observation ID for idempotent replay.
    Only called by memory CLI operations or the explicit maintenance flush entry.
    """
    from azimuthd.tools.inspection.incident_cli import service_report_argv
    root = Path(cfg['state_dir'])
    pending_path = root / 'memory-incident-pending.json'
    if not pending_path.exists():
        return {'status': 'empty'}
    # Do not hold admission.lock while a separate service records an incident.
    with (root / 'memory-incident-flush.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {'status': 'already_flushing'}
        pending = json.loads(pending_path.read_text())
        for code, item in pending.items():
            cmd = service_report_argv(paths.setting, arguments=[
                   '--service', 'session-memory-budget', '--source', MEMORY_INCIDENT_SOURCE,
                   '--observation', item['observation'], '--error', code,
                   '--observed-at', str(item['first_at']), '--outcome', 'failed',
                   '--stage', 'memory_budget', '--component-version', VERSION, '--impact', 'unavailable'])
            try:
                result = subprocess.run(cmd, capture_output=True, text=True, timeout=15, check=True)
                if json.loads(result.stdout).get('ok') is not True:
                    raise RuntimeError('incident intake did not acknowledge')
            except (OSError, subprocess.SubprocessError, ValueError, RuntimeError) as exc:
                return {'status': 'pending', 'error_class': type(exc).__name__}
            with _locked(cfg):
                current = json.loads(pending_path.read_text())
                if current.get(code, {}).get('observation') == item['observation']:
                    current.pop(code)
                _atomic(pending_path, current)
        return {'status': 'delivered'}


def consume_spec(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd) as stream:
        metadata = os.fstat(stream.fileno())
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_uid != os.geteuid() or metadata.st_mode & 0o077:
            raise PermissionError("unsafe execution launch spec")
        value = json.load(stream)
    if value["uid"] != os.geteuid() or not value["argv"] or not os.path.isabs(value["argv"][0]):
        raise ValueError("invalid execution launch identity")
    if not all(isinstance(x, str) for x in value["argv"]) or not all(isinstance(k, str) and isinstance(v, str) and "=" not in k and "\0" not in k + v for k, v in value["env"].items()):
        raise ValueError("invalid execution launch arguments")
    Path(path).unlink()
    os.chdir(value["cwd"])
    own_group = current_group()
    if value.get("subgroups") and _EXECUTION_UNIT.fullmatch(own_group.name):
        tools_dir = setup_execution_subgroups(
            own_group,
            value.get("session_max_bytes") or DEFAULTS["session_max_bytes"],
            auto_cap_bytes=value.get("auto_expand_max_bytes"),
        )
        repo_bin = Path(__file__).resolve().parents[5] / "bin"
        mirror_env(value["env"], "AZIMUTH_TOOLS_CGROUP", str(tools_dir))
        if (repo_bin / "cortex-tool-bashenv.sh").is_file() and (repo_bin / "cortex-tool-shell").is_file():
            mirror_env(value["env"], "AZIMUTH_TOOL_BASHENV", str(repo_bin / "cortex-tool-bashenv.sh"))
            mirror_env(value["env"], "AZIMUTH_TOOL_SHELL", str(repo_bin / "cortex-tool-shell"))
    if value.get('print_context_policy') is not None:
        index = value['argv'].index('--print') + 1
        value['argv'][index] += '\n\n' + task_context(value['print_context_policy'], own_group, public=value.get('public_context',False))
    os.execve(value["argv"][0], value["argv"], value["env"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--exec-spec")
    group.add_argument("--sample-legacy", metavar='POLICY')
    group.add_argument('--memory-status', action='store_true')
    group.add_argument('--request-memory', type=str, metavar='TIER_OR_BYTES')
    group.add_argument('--release-memory', action='store_true')
    group.add_argument('--flush-memory-incidents', action='store_true')
    parser.add_argument('--snapshot-owner')
    parser.add_argument('--reason', default='self-service memory adjustment')
    parser.add_argument('--source', choices=('explicit', 'auto'), default='explicit')
    args = parser.parse_args()
    if args.exec_spec: consume_spec(args.exec_spec)
    elif args.sample_legacy: print(json.dumps(sample_legacy(policy(args.sample_legacy), owner=args.snapshot_owner)))
    else:
        cfg = policy()
        if args.memory_status:
            result = memory_budget_status(cfg)
        elif args.flush_memory_incidents:
            result = flush_memory_failures(cfg)
        else:
            if args.request_memory is not None:
                try:
                    parsed_target = parse_memory_target(args.request_memory, cfg)
                except ValueError as exc:
                    parser.error(str(exc))
            else:
                parsed_target = None
            execution_group(cfg)  # caller/input mistakes are not service incidents
            try:
                result = request_memory(cfg, parsed_target, source=args.source) if parsed_target is not None else release_memory(cfg)
            except (OSError, ValueError, RuntimeError) as exc:
                queue_memory_failure(cfg, 'memory_state_unavailable')
                result = {'status': 'failed', 'error_class': type(exc).__name__}
            if result.get('status') == 'unconfirmed':
                queue_memory_failure(cfg, 'memory_limit_unconfirmed')
            result['incident_delivery'] = flush_memory_failures(cfg)
        print(json.dumps(result, ensure_ascii=False))
        if result.get('status') in ('disabled', 'deferred', 'infeasible', 'unconfirmed', 'not_increase', 'below_minimum', 'in_use', 'failed'):
            sys.exit(2)
