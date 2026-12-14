"""Compact projection of the existing wakeup JSON response."""
from datetime import datetime, timezone


def one_line(value, width):
    if value is None:
        return "-"
    text = " ".join(str(value).split())
    return text if len(text) <= width else text[:width - 1] + "…"


def format_watch_list(rows):
    lines = ["key | kind | target | state | fires/next"]
    for row in rows:
        spec = row.get("spec") or {}
        state = row["state"]
        rt = row.get("runtime_state") or {}
        target = (spec.get("unit") or spec.get("watch_session") or spec.get("label")
                  or spec.get("target") or spec.get("message"))
        fires = rt.get("fires", int(state == "fired"))
        when = row.get("due_at") if state == "armed" else None
        next_fire = (datetime.fromtimestamp(when, timezone.utc).strftime("%m-%d %H:%M:%SZ")
                     if when is not None else "-")
        lines.append(" | ".join((one_line(row["request_key"], 80), row["kind"],
                                 one_line(target, 72), state,
                                 f"{fires}/{spec.get('max_fires', 1)} · {next_fire}")))
    return "\n".join(lines)
