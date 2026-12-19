"""Start one private Surface work thread from a reviewed local phase brief."""
from __future__ import annotations

from azimuthd.tools.process.environment import env_value
import argparse
import json
import re
from pathlib import Path
import sqlite3
import subprocess
import sys

from azimuthd.core.host.lifecycle.session_context_cli import command_json, inspect_session
from azimuthd.core.edge.ports.platform_registry import supports, behavior

_MUTATION_ERRORS = (ValueError, OSError, RuntimeError, subprocess.SubprocessError)


def plan_handoff(args):
    snapshot = inspect_session(args.old)
    if args.cancel_old_watches and snapshot["watches"] is None:
        raise ValueError("Cannot enumerate watches to cancel; nothing changed")
    brief = args.brief_file.resolve()
    if not brief.is_file() or not brief.read_text(encoding="utf-8").strip():
        raise ValueError("--brief-file must be a readable non-empty Markdown file")
    to_channel = args.to_channel
    target = dict(snapshot['target'])
    target.update(channel=to_channel, thread=None)
    if not supports(target['platform'], 'lead_handoff'):
        raise ValueError('source Surface does not support lead handoff')
    behavior(target['platform'], 'handoff_target_guard', target)
    return {
        "old_session_id": args.old, "target": target, "to_channel": to_channel, "brief": str(brief),
        "title": args.title, "model": args.model, "harness": args.harness,
        "stage": args.stage, "role": args.role,
        "input_tokens": snapshot["input_tokens"], "watermark": snapshot["watermark"],
        "core_turns": snapshot["core_turns"],
        "transfer_bookings": args.transfer_bookings,
        "bookings": snapshot["bookings"] if args.transfer_bookings else [],
        "bookings_status": snapshot["bookings_status"],
        "cancel_old_watches": args.cancel_old_watches,
        "watches": snapshot["watches"] if args.cancel_old_watches else [],
    }


def send_handoff(plan):
    bookings = ", ".join(row["booking_id"] for row in plan["bookings"]) or "无"
    body = (
        f"阶段接棒｜旧线：`{plan['old_session_id']}`（不唤醒）\n"
        f"尾态：输入 {plan['input_tokens'] if plan['input_tokens'] is not None else '未知'} tokens"
        f" · {plan['watermark']} · Core {plan['core_turns']} 轮\n"
        f"请先读阶段简报／冻结任务书：`{plan['brief']}`\n"
        f"拟迁移 GPU 预约：{bookings}。如列有预约，确认归属迁移后再操作。"
    )
    target = plan['target']
    selection = [arg for key in ('harness', 'model', 'role', 'stage') if plan.get(key) for arg in ('--'+key, plan[key])]
    return command_json([
        "azimuthctl", "send", "--mode", "c2c", "--destination", "new_thread",
        "--title", plan["title"], "--dispatch-kind", "handoff", *selection,
        "--target-json", json.dumps(target), "--markdown", body, "--max-wait", "60",
    ], timeout=75)


def apply_handoff(plan):
    sid = plan["old_session_id"]
    result = {"old_session_id": sid, "new_session_id": None, "delivery_id": None,
              "transferred_bookings": 0, "cancelled_watches": 0, "bookings": [], "watches": []}
    if plan["transfer_bookings"] and plan["bookings_status"] != "ok":
        return {**result, "state": "not_sent", "error": "GPU booking lookup unavailable; nothing changed"}

    delivery = send_handoff(plan)
    result["delivery_id"] = delivery.get("delivery_id")
    target = delivery.get("target") or {}
    new_sid = delivery.get("target_session")
    if (delivery.get("state") != "delivered" or not result["delivery_id"] or not delivery.get("target_item")
            or not isinstance(new_sid, str) or not new_sid or new_sid == sid
            or not supports(target.get('platform'), 'lead_handoff') or target.get("channel") != plan["to_channel"]
            or not target.get("thread")):
        return {**result, "state": "unconfirmed", "error": (
            f"new thread not confirmed ({delivery.get('state', 'unknown')}); "
            "old session unchanged. Check the original delivery before retrying.")}

    result["new_session_id"] = new_sid
    from azimuthd.core.host.lifecycle.session_context_cli import booking_command
    for booking in plan["bookings"]:
        bid = booking["booking_id"]
        entry = {"booking_id": bid}
        try:
            reply = command_json(booking_command("transfer", bid, "--to-session", new_sid,
                                  "--expected-generation", str(booking["owner_generation"])), timeout=30)
            if not (reply.get("ok") and reply.get("booking_id") == bid and reply.get("owner_session") == new_sid):
                raise RuntimeError("booking transfer receipt did not confirm ownership")
            entry["state"] = "transferred"
            result["transferred_bookings"] += 1
        except _MUTATION_ERRORS as exc:
            entry.update(state="failed", error=str(exc))
        result["bookings"].append(entry)

    failed_booking_keys = {booking["wakeup_request_key"] for booking, entry
                           in zip(plan["bookings"], result["bookings"]) if entry["state"] == "failed"}
    for watch in plan["watches"]:
        wid = watch["wakeup_id"]
        entry = {"wakeup_id": wid, "request_key": watch["request_key"]}
        if watch["request_key"] in failed_booking_keys:
            entry.update(state="preserved", error="booking transfer not confirmed")
        else:
            try:
                reply = command_json(["azimuthctl", "watch", "cancel", "--session", sid, wid])
                if reply.get("wakeup_id") != wid or reply.get("session_id") != sid:
                    raise RuntimeError("cancellation receipt did not match old wakeup")
                if reply.get("state") == "cancelled":
                    entry["state"] = "cancelled"
                    result["cancelled_watches"] += 1
                elif reply.get("state") == "fired":
                    entry["state"] = "already_fired"
                else:
                    raise RuntimeError("cancellation not confirmed")
            except _MUTATION_ERRORS as exc:
                entry.update(state="failed", error=str(exc))
        result["watches"].append(entry)
    partial = any(row["state"] in {"failed", "preserved"} for row in result["bookings"] + result["watches"])
    return {**result, "state": "partial" if partial else "completed"}


def format_result(result):
    summary = [f"state: {result['state']}"]
    fields = ("old_session_id", "new_session_id", "delivery_id", "transferred_bookings", "cancelled_watches", "error")
    summary.extend(f"{k}: {result[k] if result[k] is not None else '-'}" for k in fields if k in result)
    if result["state"] == "dry-run":
        summary.extend(f"{k}: {result[k]}" for k in
                       ("to_channel", "brief", "title", "harness", "model", "watermark", "input_tokens", "core_turns"))
        booking_ids = ", ".join(b["booking_id"] for b in result["bookings"]) or "none"
        watch_keys = ", ".join(w["request_key"] for w in result["watches"]) or "none"
        inventory = booking_ids if result["bookings_status"] == "ok" else "lookup unavailable"
        summary.append(f"transfer bookings: {inventory if result['transfer_bookings'] else 'not requested'}")
        summary.append(f"cancel old watches: {watch_keys if result['cancel_old_watches'] else 'not requested'}")
    else:
        for entry in result["bookings"] + result["watches"]:
            name = entry.get("booking_id") or entry.get("request_key")
            summary.append(f"{name}: {entry['state']}" + (f" — {entry['error']}" if "error" in entry else ""))
    return "\n".join(summary)


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv[:1] == ['lead']:
        return lead_main(argv[1:])
    parser = argparse.ArgumentParser(description=__doc__, epilog=
        'For an atomic lead handoff that preserves watches: python -m azimuthd.core.host.lifecycle.handoff_cli lead --help')
    parser.add_argument("--from", dest="old", required=True, metavar="SESSION_ID")
    parser.add_argument("--to-channel", required=True)
    parser.add_argument("--brief-file", type=Path, required=True)
    parser.add_argument("--title", default="阶段接棒")
    parser.add_argument("--harness", choices=("codex", "agy", "dsh"))
    parser.add_argument("--role")
    parser.add_argument("--stage")
    parser.add_argument("--model", help="Override the target channel default")
    parser.add_argument("--transfer-bookings", action="store_true")
    parser.add_argument("--cancel-old-watches", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    try:
        plan = plan_handoff(args)
        result = ({"state": "dry-run", **plan} if args.dry_run else apply_handoff(plan))
    except (*_MUTATION_ERRORS, sqlite3.Error) as exc:
        print(f"handoff: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2) if args.json else format_result(result))
    return int(result["state"] not in {"completed", "dry-run"})


def lead_main(argv):
    import os
    import urllib.error
    import urllib.request
    import uuid
    from azimuthd.core.host.lifecycle.cli import resolve_task_token

    parser = argparse.ArgumentParser(prog='python -m azimuthd.core.host.lifecycle.handoff_cli lead', description=
        'Open a clean Surface lead thread and transparently move watches and callbacks.')
    parser.add_argument('--brief-file', type=Path, required=True, help='New phase goal, artifacts, constraints, and in-flight items')
    parser.add_argument('--title', default='阶段接棒')
    parser.add_argument('--stage', help='dispatch stage for route role rules')
    parser.add_argument('--to-channel', help='Defaults to the current Surface channel')
    parser.add_argument('--request-key', default='lead-' + uuid.uuid4().hex)
    args = parser.parse_args(argv)
    token = resolve_task_token(os.environ.get('AZIMUTH_TASK_TOKEN', ''))
    if not token:
        parser.error('active task token required')
    url = os.environ.get('AZIMUTH_TASK_API_URL') or 'http://127.0.0.1:18184'
    try:
        payload = dict(request_key=args.request_key, title=args.title, channel=args.to_channel, stage=args.stage,
                       brief=args.brief_file.read_text(encoding='utf-8'))
        req = urllib.request.Request(url.rstrip('/') + '/v1/context/lead-handoff',
            data=json.dumps(payload).encode(), headers={'X-Azimuth-Task': token, 'Content-Type': 'application/json'})
        if env_value('AZIMUTH_TASK_HTTP_PROXY') == 'managed':
            from urllib.parse import urlsplit
            proxy = urlsplit(os.environ.get('http_proxy') or os.environ.get('HTTP_PROXY') or '')
            if not proxy.netloc:
                parser.error('managed sandbox proxy unavailable')
            req.set_proxy(proxy.netloc, proxy.scheme)
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req, timeout=15) as stream:
            result = json.load(stream)
    except urllib.error.HTTPError as exc:
        print(exc.read().decode(errors='replace'), file=sys.stderr)
        return 1
    except OSError as exc:
        print(f'lead handoff: {exc}', file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
