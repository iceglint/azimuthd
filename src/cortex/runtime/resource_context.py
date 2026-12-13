from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import time
from typing import Any, Callable


RESOURCE_CONTEXT_SCHEMA = "controller-resource-snapshot.v1"
RESOURCE_CONTEXT_HEADER = "[CONTROLLER-TURN-RESOURCE-STATE]"


def _number(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("resource value must be numeric")
    return float(value)


def _integer(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("resource value must be an integer")
    return value


def _percent(value: Any) -> float:
    number = _number(value)
    if not 0 <= number <= 100:
        raise ValueError("percentage outside [0,100]")
    return round(number, 1)


def _level(value: Any) -> str:
    level = str(value)
    if level not in {"normal", "warning", "critical", "unknown"}:
        raise ValueError("invalid resource level")
    return level


def _guidance(level: str, *, public: bool) -> str:
    privacy = (
        "这是内部调度状态；除非用户明确询问且回答确有需要，不主动向公开群用户披露这些数值。"
        if public
        else "这是只读的任务基线，不授予清理、重启、中断任务或其它运维操作权限。"
    )
    if level == "critical":
        action = "资源严重紧张；避免浏览器等高内存活动，优先采用低资源路径。"
    elif level == "warning":
        action = "资源偏紧；优先采用较低资源路径，仅在任务确有需要时重新核对状态。"
    elif level == "unknown":
        action = "资源状态未知；不要为了本提示自行刷新或扫描主机，按现有权限与任务需要谨慎执行。"
    else:
        action = "当前基线正常；仍按任务本身所需使用资源。"
    return action + privacy


def unavailable_resource_context(*, public: bool, reason: str = "unavailable") -> str:
    return (
        f"{RESOURCE_CONTEXT_HEADER}\n"
        f"状态：unknown（{reason}）。\n"
        f"{_guidance('unknown', public=public)}"
    )


def load_resource_context(
    path: Path | None,
    *,
    public: bool,
    now: float | None = None,
    max_age_seconds: float = 180,
    reader: Callable[..., str] | None = None,
) -> str:
    if path is None:
        return unavailable_resource_context(public=public, reason="未配置快照")
    reader = Path.read_text if reader is None else reader
    try:
        raw = reader(path, encoding="utf-8")
        payload = json.loads(raw)
        if not isinstance(payload, dict) or payload.get("schema") != RESOURCE_CONTEXT_SCHEMA:
            raise ValueError("schema")
        sampled_at = _number(payload["sampled_at"])
        age = max(0, (time.time() if now is None else now) - sampled_at)
        if age > max_age_seconds:
            return unavailable_resource_context(public=public, reason=f"快照已过期 {int(age)} 秒")
        overall = _level(payload["overall_level"])
        memory = payload["memory"]
        swap = payload["swap"]
        filesystems = payload["filesystems"]
        if not isinstance(memory, dict) or not isinstance(swap, dict) or not isinstance(filesystems, dict):
            raise ValueError("shape")
        memory_percent = _percent(memory["available_percent"])
        swap_level = _level(swap["level"])
        root = filesystems["root"]
        data = filesystems["data"]
        if not isinstance(root, dict) or not isinstance(data, dict):
            raise ValueError("filesystem shape")
        root_percent = _percent(root["used_percent"])
        data_percent = _percent(data["used_percent"])
        sampled = datetime.fromtimestamp(sampled_at, timezone.utc).isoformat(timespec="seconds")
        memory_level = _level(memory["level"])
        root_level = _level(root["level"])
        data_level = _level(data["level"])
        lines = [RESOURCE_CONTEXT_HEADER]
        if public:
            lines.extend(
                [
                    f"快照年龄：{int(age)} 秒；总体：{overall}。",
                    f"内存可用：{memory_percent}%（{memory_level}）；swap 压力：{swap_level}。",
                    f"系统盘已用：{root_percent}%（{root_level}）；数据盘已用：{data_percent}%（{data_level}）。",
                ]
            )
        else:
            lines.extend(
                [
                    f"采样时间：{sampled}；年龄：{int(age)} 秒；总体：{overall}。",
                    f"内存可用：{memory_percent}%；swap 压力：{swap_level}。",
                    f"系统盘已用：{root_percent}%；数据盘已用：{data_percent}%。",
                ]
            )
        if not public:
            lines[2] = (
                f"内存可用：{_integer(memory['available_bytes'])} 字节（{memory_percent}%）；"
                f"swap 压力：{swap_level}，近期变化 {_integer(swap['recent_growth_bytes'])} 字节。"
            )
            lines[3] = (
                f"系统盘：已用 {root_percent}%，剩余 {_integer(root['remaining_bytes'])} 字节，趋势 {root['trend']}；"
                f"数据盘：已用 {data_percent}%，剩余 {_integer(data['remaining_bytes'])} 字节，趋势 {data['trend']}。"
            )
            lines.append(f"近期 OOM：{'是' if bool(payload['recent_oom']) else '否'}。")
        lines.append(_guidance(overall, public=public))
        return "\n".join(lines)
    except (OSError, UnicodeError, ValueError, TypeError, KeyError, json.JSONDecodeError):
        return unavailable_resource_context(public=public)


def append_resource_context(prompt: str, context: str) -> str:
    return f"{prompt.rstrip()}\n\n{context}\n"
