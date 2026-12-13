"""Operator-owned QQ observation subscriptions; the Core outbox owns delivery truth."""
from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
from datetime import date, datetime, time as clock_time, timedelta
import fcntl
import json
import math
from pathlib import Path
import re
import sqlite3
import tempfile
import time
from zoneinfo import ZoneInfo

ZONE = ZoneInfo("Asia/Shanghai")
from cortex.paths import resolve_state_dir
EVENT = re.compile(r"\[EVENT: (\d{4}-\d{2}-\d{2})\s*\|\s*label=([^|\]\n]+)\s*\|\s*signal=(max|medium)\]")
# Crash recovery for a reservation that never reached the admission API.
# Longer than the runner's HTTP timeout; real queued/active work has no TTL.
RESERVATION_GRACE_SECONDS = 60


def timestamp(value):
    try:
        ts = float(value)
    except (ValueError, TypeError):
        dt = value if isinstance(value, datetime) else datetime.fromisoformat(value)
        ts = (dt if dt.tzinfo else dt.replace(tzinfo=ZONE)).timestamp()
    if not math.isfinite(ts):
        raise ValueError("window must be finite")
    return ts


def entry(event_id, primary, qq_ids, label, signal, start, end, prob, debounce):
    start, end = timestamp(start), timestamp(end)
    if not (start <= end and 0 < prob < 1 and math.isfinite(debounce) and debounce >= 0):
        raise ValueError("invalid window, probability or debounce")
    if not event_id or not primary.isdecimal() or signal not in {"max", "medium"}:
        raise ValueError("invalid event ID, primary QQ or signal")
    return dict(event_id=event_id, primary_qq=primary, qq_ids=sorted({primary, *qq_ids}),
                label=label, signal_level=signal, window_start=start, window_end=end,
                wakeup_prob=prob, silent_debounce_seconds=debounce, state="armed",
                last_triggered_at=None, last_silent_at=None, consumed_at=None,
                consumed_turn_id=None, pending_obs_tasks=[])


class ObservationTargets:
    def __init__(self, state_dir: Path, group_id: str, db: Path):
        if not group_id.isdecimal():
            raise ValueError("invalid QQ group")
        self.group_id, self.db = group_id, Path(db)
        self.path = state_dir / f"observation-targets-{group_id}.json"

    @contextmanager
    def edit(self, *, create=False):
        if not create and not self.path.exists():
            yield {}
            return
        fd = self.path.with_suffix(".lock")
        with fd.open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            old = self.path.read_text() if self.path.exists() else "{}"
            data = json.loads(old)
            yield data
            if data != json.loads(old):
                tmp_path = None
                try:
                    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8",
                            dir=self.path.parent, prefix="." + self.path.stem, delete=False) as tmp:
                        tmp_path = Path(tmp.name)
                        json.dump(data, tmp, ensure_ascii=False, indent=2)
                        tmp.write("\n")
                    tmp_path.chmod(0o640)
                    tmp_path.replace(self.path)
                finally:
                    if tmp_path:
                        tmp_path.unlink(missing_ok=True)

    def upsert(self, data, row):
        previous = data.get(row["event_id"])
        if previous:
            if row["primary_qq"] != previous["primary_qq"]:
                raise ValueError("event ID belongs to a different member")
            row = {**previous, **{k: v for k, v in row.items()
                      if k in ("qq_ids", "label", "signal_level", "wakeup_prob",
                               "silent_debounce_seconds", "window_start", "window_end")}}
            if row["state"] == "expired" and row["window_end"] >= time.time():
                row["state"] = "armed"
        data[row["event_id"]] = row

    def _reconcile(self, data, now):
        pending = [r for r in data.values() if r["pending_obs_tasks"]]
        if pending:
            with closing(sqlite3.connect(self.db.resolve().as_uri() + "?mode=ro", uri=True,
                                         timeout=0.1)) as con:
                con.row_factory = sqlite3.Row
                con.execute("BEGIN")
                for row in pending:
                    self._settle(con, row, now)
        for row in data.values():
            if row["state"] == "armed" and not row["pending_obs_tasks"] and now > row["window_end"]:
                row["state"] = "expired"

    def _settle(self, con, row, now):
        for task_id in tuple(row["pending_obs_tasks"]):
            sid = "qq:obs:" + task_id
            turn = con.execute(
                "SELECT turn_id,state,finished FROM turns WHERE session_id=? ORDER BY started DESC LIMIT 1",
                (sid,)).fetchone()
            if not turn:
                queued = con.execute("SELECT state FROM inbox WHERE session_id=? AND source_key=?",
                                     (sid, task_id)).fetchone()
                if ((queued and queued["state"] not in {"queued", "preparing", "staged", "processing"})
                    or (not queued and now - row["last_triggered_at"] > RESERVATION_GRACE_SECONDS)):
                    row["pending_obs_tasks"].remove(task_id)
                continue
            if not turn["finished"] or turn["state"] == "running":
                continue
            # Each observation owns an ephemeral session; explicit display
            # requests may use custom idempotency keys. Exclude other targets.
            receipts = con.execute("""
                SELECT d.state,d.updated FROM deliveries d
                WHERE d.source_session=?
                  AND json_extract(d.target,'$.platform')='qq'
                  AND json_extract(d.target,'$.channel')=?
                  AND d.mode='display'
                  AND d.request_key NOT GLOB 'turn-error:*'
                  AND d.request_key NOT GLOB 'worker-lost:*'
                ORDER BY d.updated
                """, (sid, self.group_id)).fetchall()
            delivered = next((d for d in receipts if d["state"] == "delivered"), None)
            if delivered:
                if row["state"] != "cancelled":
                    row.update(state="consumed", consumed_at=delivered["updated"],
                               consumed_turn_id=turn["turn_id"])
                row["pending_obs_tasks"].clear()
                return
            if any(d["state"] not in {"delivery_failed", "cancelled"} for d in receipts):
                continue
            if con.execute("SELECT 1 FROM outputs WHERE turn_id=?", (turn["turn_id"],)).fetchone():
                continue
            row["pending_obs_tasks"].remove(task_id)
            if turn["state"] == "completed":
                row["last_silent_at"] = turn["finished"]

    def reconcile(self, now):
        with self.edit() as data:
            self._reconcile(data, now)
        return data

    def reserve(self, sender, task_id, now, draw):
        with self.edit() as data:
            self._reconcile(data, now)
            candidates = [r for r in data.values()
                          if r["state"] == "armed" and sender in r["qq_ids"]
                          and not r["pending_obs_tasks"]
                          and r["window_start"] <= now <= r["window_end"]
                          and (r["last_silent_at"] is None
                               or now >= r["last_silent_at"] + r["silent_debounce_seconds"])]
            if not candidates:
                return None, False
            row = min(candidates, key=lambda r: (r["signal_level"] != "max", r["window_end"], r["event_id"]))
            if draw() >= row["wakeup_prob"]:
                return None, True
            row["pending_obs_tasks"].append(task_id)
            row["last_triggered_at"] = now
            return {"watched_qq_id": row["primary_qq"], "signal_level": row["signal_level"],
                    "event_id": row["event_id"]}, True

    def rejected(self, task_id):
        with self.edit() as data:
            for row in data.values():
                if task_id in row["pending_obs_tasks"]:
                    row["pending_obs_tasks"].remove(task_id)


def registry(workspace):
    return {str(s["primary_qq"]): [str(a["qq"]) for a in s["accounts"]
                                    if a.get("role") in {"primary", "alt"}]
            for s in json.loads((workspace / "memory/profiles/subjects.json").read_text())["subjects"]}


def sync_from_profiles(store, workspace, today):
    from .protocol.profile_store import split_profile_layers

    aliases = registry(workspace)
    with store.edit(create=True) as data:
        for primary, accounts in aliases.items():
            path = workspace / f"memory/profiles/{primary}.md"
            if not path.is_file():
                continue
            body = split_profile_layers(path.read_text()).cold_card
            for day, label, signal in EVENT.findall(body):
                d = date.fromisoformat(day)
                if not -2 <= (d - today).days <= 3:
                    continue
                # Explicit operator windows take precedence over derived ones.
                if any(r["primary_qq"] == primary and r["event_id"].startswith(day + "-")
                       and not r["event_id"].startswith(day + "-profile-") for r in data.values()):
                    continue
                store.upsert(data, entry(f"{day}-profile-{primary}-{label.strip()}", primary,
                    accounts, label.strip(), signal, datetime.combine(d + timedelta(days=1), clock_time(), ZONE),
                    datetime.combine(d + timedelta(days=2), clock_time(23, 59, 59), ZONE),
                    .65 if signal == "max" else .35, 180))
        store._reconcile(data, time.time())
    return data


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--state-dir", type=Path, default=resolve_state_dir())
    p.add_argument("--db", type=Path)
    p.add_argument("--group-id", required=True)
    p.add_argument("--workspace", type=Path)
    p.add_argument("--json", action="store_true", help="output formatted JSON (also the default)")
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("list")
    sub.add_parser("reconcile")
    sub.add_parser("sync-from-profiles")
    cancel = sub.add_parser("cancel")
    cancel.add_argument("event_id")
    add = sub.add_parser("upsert")
    for arg in ("event-id", "primary-qq", "label", "window-start", "window-end"):
        add.add_argument("--" + arg, required=True)
    add.add_argument("--signal-level", choices=("max", "medium"), required=True)
    add.add_argument("--wakeup-prob", type=float, required=True)
    add.add_argument("--silent-debounce-seconds", type=float, default=180)
    a = p.parse_args()
    if a.command in {"sync-from-profiles", "upsert"} and not a.workspace:
        p.error("--workspace is required for " + a.command)
    store = ObservationTargets(a.state_dir, a.group_id, a.db or a.state_dir / "core.sqlite3")
    if a.command == "reconcile":
        data = store.reconcile(time.time())
    elif a.command == "sync-from-profiles":
        data = sync_from_profiles(store, a.workspace, datetime.now(ZONE).date())
    elif a.command == "list":
        data = json.loads(store.path.read_text()) if store.path.exists() else {}
    else:
        with store.edit(create=a.command == "upsert") as data:
            if a.command == "cancel":
                data[a.event_id]["state"] = "cancelled"
            else:
                accounts = registry(a.workspace)
                store.upsert(data, entry(a.event_id, a.primary_qq, accounts[a.primary_qq],
                    a.label, a.signal_level, a.window_start, a.window_end, a.wakeup_prob,
                    a.silent_debounce_seconds))
    print(json.dumps(data, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
