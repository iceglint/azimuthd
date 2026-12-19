"""Durable wait. WAL notifications are hints, never the source of truth."""

import asyncio
import ctypes
import json
import os
import time

from azimuthd.core.events.bus.barrier import head, replay_matches, result, finish, quarantine
from azimuthd.core.events.bus.subscriptions import change, claim_task


def claim(store, owner, spec, *, task_authority_id=None, grant=None):
    key = spec.get("wait_key")
    if (
        not isinstance(key, str)
        or not key.strip()
        or spec.get("session_id", owner.session_id) != owner.session_id
    ):
        raise ValueError("invalid_wait_key_or_target")
    spec = {**spec, "wait_mode": "blocking"}
    resume = spec.pop("resume_run_id", None)
    if resume is not None and (not isinstance(resume, str) or not resume):
        raise ValueError("invalid_resume_run_id")
    sid = owner.session_id
    with store.tx():
        db = store.db
        # Never open a new wave before looking up a disconnected wait.
        # A later dispatch must explicitly name a failed wave to resume it.
        latest = db.execute(
            "SELECT run_id,state FROM event_runs WHERE session_id=? ORDER BY rowid DESC LIMIT 1", (sid,)
        ).fetchone()
        run = resume or (latest["run_id"] if latest and latest["state"] != "settled" else None)
        sub = db.execute(
            """SELECT s.* FROM event_subscriptions s JOIN event_runs r ON r.run_id=s.run_id
            WHERE r.session_id=? AND s.manager=? AND s.session_id=? AND s.run_id=? AND s.wait_key=?
              AND (r.finished IS NULL OR (r.state='failed' AND s.state IN ('active','ready')))""",
            (sid, sid, sid, run, key),
        ).fetchone()
        if not sub:
            if resume:
                raise ValueError("request_key_conflict")
            created = change(store, owner, owner, spec, sync=key, task_authority_id=task_authority_id,
                             grant=grant, enforce_creator=grant is not None)
            return created["id"], 1
        if (
            not replay_matches(sub, spec, sid)
            or claim_task(store, sub) != task_authority_id
            or sub["claim_mode"] != "sync_wait"
            or sub["state"] not in ("active", "ready")
        ):
            raise ValueError("request_key_conflict")
        if not result(store, sub, sub["combinator"]):
            raise PermissionError("subscription_target_not_found")
        db.execute(
            "UPDATE event_subscriptions SET claim_generation=claim_generation+1 WHERE id=?", (sub["id"],)
        )
        return sub["id"], sub["claim_generation"] + 1


def poll(store, owner, key, generation, *, ack=False, task_authority_id=None):
    db = store.db
    sid = owner.session_id
    with store.tx():
        sub = head(store, key)
        if (
            not sub
            or sub["manager"] != sid
            or sub["session_id"] != sid
            or sub["claim_mode"] != "sync_wait"
            or sub["claim_generation"] != generation
            or claim_task(store, sub) != task_authority_id
        ):
            raise ValueError("request_key_conflict")
        status = dict(subscription_id=key, claim_generation=generation)
        if sub["state"] not in ("active", "ready"):
            return dict(status, status=sub["state"])
        if sub["timeout_at"] is not None and sub["timeout_at"] <= time.time() and sub["state"] == "active":
            finish(store, sub, "timeout")
            sub = head(store, key)
        if ack and sub["state"] != "ready":
            raise ValueError("result_not_ready")
        pending = (
            None
            if ack
            else db.execute(
                """SELECT kind FROM inbox WHERE session_id=? AND kind IN ('user','c2c') AND mode!='passive'
             AND state IN ('queued','preparing','staged') AND coalesce(disposition,'')!='turn_input'
             ORDER BY kind='user' DESC LIMIT 1""",
                (sid,),
            ).fetchone()
        )
        if pending:
            db.execute("UPDATE event_subscriptions SET claim_mode='async' WHERE id=?", (key,))
            if (
                pending["kind"] == "user"
                and sub["state"] == "active"
                and sub["type"] == "user.replied"
                and sub["combinator"] == "one"
                and sub["subject"] in (None, sid)
            ):
                db.execute(
                    "UPDATE event_subscription_members SET state='settled',settled_at=? WHERE subscription_id=?",
                    (time.time(), key),
                )
                db.execute(
                    "UPDATE event_subscriptions SET state='completed',remaining_count=0 WHERE id=?", (key,)
                )
            elif sub["state"] == "ready":
                finish(store, head(store, key), json.loads(sub["result_json"])["mode"])
            return dict(status, status="yielded", reason="inbox_message")
        if sub["state"] == "ready":
            data = result(store, sub, json.loads(sub["result_json"])["mode"])
            if not data:
                quarantine(store, sub)
                return dict(status, status="quarantined")
            if ack:
                db.execute(
                    "UPDATE event_subscription_members SET matched_payload_json=NULL WHERE subscription_id=?",
                    (key,),
                )
                db.execute("UPDATE event_matches SET state='consumed' WHERE subscription=?", (key,))
                db.execute(
                    "UPDATE event_subscriptions SET state='completed',result_json=NULL WHERE id=?", (key,)
                )
                return dict(status, status="completed")
            return dict(status, status="ready", **data)


async def wait(store, owner, spec, authorize=None, *, task_authority_id=None, grant=None):
    loop = asyncio.get_running_loop()
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
    if fd < 0:
        raise OSError(ctypes.get_errno(), "inotify_init")
    signal = asyncio.Event()

    def wake():
        try:
            os.read(fd, 65536)
        except BlockingIOError:
            return
        signal.set()

    try:
        # Keep this connection open so SQLite cannot unlink the WAL. BEGIN
        # IMMEDIATE in poll waits out even a pre-commit IN_MODIFY notification.
        if libc.inotify_add_watch(fd, os.fsencode(store.path + "-wal"), 2) < 0:
            raise OSError(ctypes.get_errno(), "watch WAL")
        loop.add_reader(fd, wake)
        authority = dict(task_authority_id=task_authority_id)
        key, generation = claim(store, owner, spec, grant=grant, **authority)
        while True:
            signal.clear()
            if authorize:
                await authorize()
            value = poll(store, owner, key, generation, **authority)
            if value:
                return value
            deadline = spec.get("timeout_at")
            try:
                await asyncio.wait_for(
                    signal.wait(), None if deadline is None else max(0, deadline - time.time())
                )
            except asyncio.TimeoutError:
                pass
    finally:
        loop.remove_reader(fd)
        os.close(fd)
