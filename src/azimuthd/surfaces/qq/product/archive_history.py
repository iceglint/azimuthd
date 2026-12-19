"""Read-only message-ID gateway history pulls; mutations go only to the archive writer.

The history cursor is a signed OneBot message_id. It is not the sequence used
to audit the DB. Pages are inclusive and need not be contiguous.
"""
from __future__ import annotations

from azimuthd.surfaces.qq.gateway.protocol.history_protocol import LEGACY_NAMESPACE

import argparse
import asyncio
from collections.abc import Awaitable, Callable, MutableMapping
from dataclasses import dataclass
from datetime import datetime
import json
import math
from pathlib import Path
import sqlite3
import sys
import time
from typing import Any

DEFAULT_COUNT = 100
DEFAULT_INTERVAL_SECONDS = 0.5
DEFAULT_GAP_RETRY_SECONDS = 900.0
NAMESPACE = LEGACY_NAMESPACE
from azimuthd.core.edge.ports.paths import resolve_state_dir, setting

ARCHIVE_DB = Path(setting('CORTEX_QQ_ARCHIVE_DB', resolve_state_dir() / 'qq-archive.sqlite3'))
Call = Callable[[str, dict[str, Any]], Awaitable[Any]]
Record = Callable[[dict[str, Any]], Awaitable[bool | str]]


def _int(value: Any) -> int:
    if isinstance(value, bool):
        return 0
    try:
        return int(str(value))
    except (TypeError, ValueError):
        return 0


def _missing(entries: dict[int, int], *, lower: int | None = None) -> list[tuple[int, int]]:
    missing = []
    previous = lower - 1 if lower is not None else None
    for seq in sorted(entries):
        if lower is not None and seq < lower:
            continue
        if previous is not None and seq > previous + 1:
            missing.append((previous + 1, seq - 1))
        previous = seq
    return missing


@dataclass
class ArchiveSnapshot:
    entries: dict[int, int]
    first_time: float | None
    last_time: float | None
    messages: int
    unsequenced: int
    duplicate_sequences: list[int]
    queue_rows: int

    def summary(self) -> dict[str, Any]:
        gaps = _missing(self.entries)
        return {
            "messages": self.messages,
            "first_timestamp": self.first_time,
            "last_timestamp": self.last_time,
            "first_seq": min(self.entries, default=None),
            "last_seq": max(self.entries, default=None),
            "distinct_sequences": len(self.entries),
            "missing_seq_count": sum(hi - lo + 1 for lo, hi in gaps),
            "gaps": [list(gap) for gap in gaps],
            "unsequenced_messages": self.unsequenced,
            "duplicate_sequences": self.duplicate_sequences,
            "reliable_queue_rows": self.queue_rows,
        }


def read_archive(
    db_path: str | Path, group_id: int, *,
    namespace: str = NAMESPACE,
) -> ArchiveSnapshot:
    uri = Path(db_path).resolve().as_uri() + "?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=5)
    entries: dict[int, int] = {}
    duplicates: set[int] = set()
    earliest = latest = None
    messages = unsequenced = 0
    try:
        # Single consistent read snapshot for history and consumption evidence.
        connection.execute("BEGIN")
        for mid_raw, at, seq_raw in connection.execute(
            """
            SELECT message_id, timestamp,
                   CASE WHEN json_valid(metadata)
                        THEN json_extract(metadata, '$.qq_real_seq_v1') END
            FROM messages
            WHERE chat_id = ? AND message_namespace = ? AND message_type = 'group'
            """, (str(group_id), namespace),
        ):
            earliest = at if earliest is None else min(earliest, at)
            latest = at if latest is None else max(latest, at)
            messages += 1
            seq = _int(seq_raw)
            mid = _int(mid_raw)
            if seq <= 0 or mid == 0:
                unsequenced += 1
            elif seq in entries:
                duplicates.add(seq)
            else:
                entries[seq] = mid
        queue_rows = connection.execute(
            "SELECT COUNT(*) FROM reliable_inbound WHERE namespace = ? AND chat_id = ?",
            (namespace, str(group_id)),
        ).fetchone()[0]
    finally:
        connection.close()
    return ArchiveSnapshot(entries, earliest, latest, messages, unsequenced, sorted(duplicates), queue_rows)


class _History:
    def __init__(
        self, group_id: int, expected_self_id: str, call: Call, record: Record,
        *, count: int, interval_seconds: float,
    ):
        if group_id <= 0 or _int(expected_self_id) <= 0:
            raise ValueError("archive group and expected account must be positive IDs")
        if count < 2 or not math.isfinite(interval_seconds) or interval_seconds < 0:
            raise ValueError("history count must be >= 2 and interval must be non-negative")
        self.group_id = group_id
        self.expected_self_id = str(expected_self_id)
        self.call = call
        self.record = record
        self.count = count
        self.interval_seconds = interval_seconds
        self.pages = self.recorded = self.duplicates = self.already_present = 0
        self.lowest_seen_seq: int | None = None
        self.lowest_seen_time: float | None = None

    async def check_account(self) -> bool:
        login = await self.call("get_login_info", {})
        return isinstance(login, dict) and str(login.get("user_id", "")) == self.expected_self_id

    async def page(
        self, mid: int = 0, *, anchor: int | None = None, reverse: bool = True,
    ) -> list[dict[str, Any]]:
        if self.pages and self.interval_seconds:
            await asyncio.sleep(self.interval_seconds)
        self.pages += 1
        data = await self.call("get_group_msg_history", {
            "group_id": self.group_id, "message_id": mid,
            "count": self.count, "reverse_order": reverse,
        })
        if not isinstance(data, dict) or not isinstance(data.get("messages"), list):
            raise RuntimeError("history response has no message list")
        entries: dict[int, dict[str, Any]] = {}
        for event in data["messages"]:
            if not isinstance(event, dict) or _int(event.get("group_id")) != self.group_id:
                raise RuntimeError("history response contains another group or invalid event")
            if event.get("self_id") not in (None, 0, "0", "") and str(event["self_id"]) != self.expected_self_id:
                raise RuntimeError("history event does not match expected archive account")
            seq, event_mid = _int(event.get("message_seq")), _int(event.get("message_id"))
            ts = _int(event.get("time"))
            if seq <= 0 or event_mid == 0 or ts <= 0:
                raise RuntimeError("history event lacks valid sequence, message ID or native time")
            if anchor is not None and ((reverse and seq > anchor) or (not reverse and seq < anchor)):
                raise RuntimeError("anchored history returned a sequence beyond the requested direction")
            if seq in entries and _int(entries[seq]["message_id"]) != event_mid:
                raise RuntimeError("history page returned two message IDs for one sequence")
            # Keep native time, identity and segments intact; message-ID gateway's
            # get_group_msg_history is get_msg-shaped (no post_type/self_id).
            entries[seq] = {**event, "post_type": "message", "message_type": "group"}
            self.lowest_seen_seq = seq if self.lowest_seen_seq is None else min(self.lowest_seen_seq, seq)
            self.lowest_seen_time = ts if self.lowest_seen_time is None else min(self.lowest_seen_time, ts)
        return [entries[seq] for seq in sorted(entries)]

    async def write(self, event: dict[str, Any], known: dict[int, int]) -> None:
        seq = _int(event["message_seq"])
        if seq in known:
            self.already_present += 1
            return
        status = await self.record(event)
        if status == "recorded" or status is True:
            self.recorded += 1
        elif status == "duplicate":
            self.duplicates += 1
        else:
            raise RuntimeError(f"Gateway did not confirm archive-only write at seq {seq}")
        known[seq] = _int(event["message_id"])

    def stats(self) -> dict[str, Any]:
        return {
            "pages": self.pages,
            "recorded": self.recorded,
            "duplicates": self.duplicates,
            "already_present": self.already_present,
            "lowest_upstream_seq_seen": self.lowest_seen_seq,
            "lowest_upstream_timestamp_seen": self.lowest_seen_time,
        }


async def recover_archive_history(
    *, db_path: str | Path, group_id: int, expected_self_id: str, call: Call,
    record: Record, count: int = DEFAULT_COUNT, interval_seconds: float = DEFAULT_INTERVAL_SECONDS,
    gap_retry: MutableMapping[tuple[int, int], float] | None = None,
    gap_retry_seconds: float = DEFAULT_GAP_RETRY_SECONDS, start_seq: int | None = None,
) -> dict[str, Any]:
    pull = _History(group_id, expected_self_id, call, record, count=count, interval_seconds=interval_seconds)
    before = await asyncio.to_thread(read_archive, db_path, group_id)
    floor = start_seq or min(before.entries, default=1)
    known = {seq: mid for seq, mid in before.entries.items() if seq >= floor}
    source_head = None
    error = None
    status = "ok"
    attempted: list[tuple[int, int]] = []

    try:
        if not await pull.check_account():
            status = "account_mismatch"
        else:
            latest = await pull.page()
            if latest:
                source_head = _int(latest[-1]["message_seq"])
                for event in latest:
                    if _int(event["message_seq"]) >= floor:
                        await pull.write(event, known)
            # message-ID gateway starts an unanchored request at the latest sequence it
            # has observed, which can be stale after its own reconnect. Walk
            # forward from that anchor (or the durable head if more recent).
            upper = max(known, default=0)
            while upper:
                newer_page = await pull.page(known[upper], anchor=upper, reverse=False)
                if not newer_page:
                    break
                newest = _int(newer_page[-1]["message_seq"])
                source_head = max(source_head or 0, newest)
                for event in newer_page:
                    await pull.write(event, known)
                if newest <= upper:
                    break
                upper = newest
            for lo, hi in reversed(_missing(known, lower=start_seq)):
                if gap_retry is not None and gap_retry.get((lo, hi), 0.0) > time.monotonic():
                    continue
                upper = hi + 1
                while upper > lo:
                    page = await pull.page(known[upper], anchor=upper)
                    if not page:
                        break
                    oldest = _int(page[0]["message_seq"])
                    for event in page:
                        seq = _int(event["message_seq"])
                        if lo <= seq <= hi:
                            await pull.write(event, known)
                    if oldest >= upper or oldest <= lo:
                        break
                    upper = oldest
                attempted.append((lo, hi))
            if source_head is None:
                status = "upstream_empty"
            elif source_head < max(before.entries, default=0):
                status = "source_stale"
    except Exception as exc:
        status, error = "error", f"{type(exc).__name__}: {exc}"

    after = await asyncio.to_thread(read_archive, db_path, group_id)
    remaining = _missing(after.entries, lower=start_seq)
    if gap_retry is not None:
        old_retry = dict(gap_retry)
        gap_retry.clear()
        for gap in remaining:
            if any(lo <= gap[0] <= gap[1] <= hi for lo, hi in attempted):
                gap_retry[gap] = time.monotonic() + gap_retry_seconds
            elif gap in old_retry:
                gap_retry[gap] = old_retry[gap]
    if status == "ok":
        if source_head is not None and source_head >= floor and max(after.entries, default=0) < source_head:
            status, error = "error", "observed QQ head has no durable sequence row"
        elif remaining:
            status = "gaps_remaining"
        elif not any(seq >= floor for seq in after.entries):
            status = "upstream_empty"
    return {
        "status": status, "error": error, "source_head_seq": source_head,
        "recovery_start_seq": start_seq, "recovery_gaps": [list(gap) for gap in remaining],
        "before": before.summary(), "after": after.summary(), **pull.stats(),
    }


async def backfill_archive_history(
    *, db_path: str | Path, group_id: int, expected_self_id: str, call: Call,
    record: Record, before_seq: int, since: float | None = None,
    count: int = DEFAULT_COUNT, interval_seconds: float = DEFAULT_INTERVAL_SECONDS,
    max_pages: int | None = None, progress: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    pull = _History(group_id, expected_self_id, call, record, count=count, interval_seconds=interval_seconds)
    before = await asyncio.to_thread(read_archive, db_path, group_id)
    known = dict(before.entries)
    upper = before_seq
    error = None
    status = "anchor_not_found"
    if upper in known:
        try:
            if not await pull.check_account():
                status = "account_mismatch"
            else:
                while True:
                    if max_pages is not None and pull.pages >= max_pages:
                        status = "page_limit"
                        break
                    page = await pull.page(known[upper], anchor=upper)
                    older = [event for event in page if _int(event["message_seq"]) < upper]
                    if not older:
                        status = "no_older_returned"
                        break
                    for event in older:
                        if since is None or _int(event["time"]) >= since:
                            await pull.write(event, known)
                    if progress is not None:
                        progress({"oldest_visited_seq": _int(older[0]["message_seq"]), **pull.stats()})
                    if since is not None and min(_int(event["time"]) for event in page) < since:
                        status = "cutoff_reached"
                        break
                    upper = _int(older[0]["message_seq"])
        except Exception as exc:
            status, error = "error", f"{type(exc).__name__}: {exc}"
    after = await asyncio.to_thread(read_archive, db_path, group_id)
    return {
        "status": status, "error": error, "start_seq": before_seq, "since_timestamp": since,
        "before": before.summary(), "after": after.summary(), **pull.stats(),
    }


def _cutoff(value: str) -> float:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise argparse.ArgumentTypeError("cutoff must be ISO-8601 with timezone (e.g. 2026-11-26T19:58:16+08:00)")
    return parsed.timestamp()


async def _cli(args: argparse.Namespace) -> tuple[dict[str, Any], int]:
    from azimuthd.surfaces.qq.source.onebot_ws import OneBotWsIngress

    root = json.loads(args.config.read_text())
    ingress = OneBotWsIngress.from_config(root["providers"]["qq"])
    try:
        ingress.configure_archive(root)
        group = ingress.archive_groups.get(args.group)
        if group is None:
            return {"status": "group_not_archive_only"}, 1
        expected_self_id = group["archive_expected_self_id"]
        if args.expected_self_id is not None and args.expected_self_id != str(expected_self_id):
            return {"status": "configured_account_mismatch"}, 1
        db_path = ingress.archive_db_path
        if args.mode == "audit":
            summary = (await asyncio.to_thread(read_archive, db_path, args.group)).summary()
            healthy = (
                summary["distinct_sequences"] > 0 and not summary["gaps"]
                and not summary["duplicate_sequences"] and not summary["unsequenced_messages"]
                and not summary["reliable_queue_rows"]
            )
            return {"status": "ok" if healthy else "attention", **summary}, 0 if healthy else 2
        kwargs = dict(
            db_path=db_path, group_id=args.group, expected_self_id=str(expected_self_id),
            call=ingress._napcat_post, record=ingress.record_archive_history,
            count=args.count if args.count is not None else group.get("archive_count", DEFAULT_COUNT),
            interval_seconds=(
                args.interval_seconds if args.interval_seconds is not None
                else group.get("archive_interval_seconds", DEFAULT_INTERVAL_SECONDS)
            ),
        )
        if args.mode == "recover":
            result = await recover_archive_history(**kwargs, start_seq=group.get("archive_start_seq"))
            return result, 0 if result["status"] == "ok" else 2
        def report(payload: dict[str, Any]) -> None:
            if args.progress_every and payload["pages"] % args.progress_every == 0:
                print(json.dumps(payload), file=sys.stderr, flush=True)

        result = await backfill_archive_history(
            **kwargs, before_seq=args.before_seq, since=args.since, max_pages=args.max_pages,
            progress=report if args.progress_every else None,
        )
        completed = result["status"] == "cutoff_reached" or (
            args.to_earliest and result["status"] == "no_older_returned"
            and result["lowest_upstream_seq_seen"] is not None
            and result["lowest_upstream_seq_seen"] < args.before_seq
        )
        return result, 0 if completed else 2
    finally:
        await ingress.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Audit and recover explicitly archive-only QQ group history.")
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--group", type=int, required=True, help="explicitly archive-only QQ group ID")
    parser.add_argument("--expected-self-id", help="assert that the configured archive account matches this QQ ID")
    subparsers = parser.add_subparsers(dest="mode", required=True)
    subparsers.add_parser("audit", help="read-only sequence coverage and reliable queue count from the live DB")
    recover = subparsers.add_parser("recover", help="check live head and fill missing ranges via the archive writer")
    backfill = subparsers.add_parser("backfill", help="page backwards from a sequence already present in the DB")
    for command in (recover, backfill):
        command.add_argument("--count", type=int, help="number of messages to request per page; includes anchor")
        command.add_argument("--interval-seconds", type=float, help="delay between page requests")
    backfill.add_argument("--before-seq", type=int, required=True)
    backfill.add_argument("--max-pages", type=int, help="optional operator-selected stop point for incremental runs")
    backfill.add_argument("--progress-every", type=int, default=0, metavar="PAGES",
                          help="emit body-free progress JSON to stderr every N pages (0 disables)")
    end = backfill.add_mutually_exclusive_group(required=True)
    end.add_argument("--since", type=_cutoff, help="stop on crossing timestamp; ISO-8601 with timezone")
    end.add_argument("--to-earliest", action="store_true", help="keep paging while the endpoint returns older messages")
    args = parser.parse_args()
    if getattr(args, "max_pages", None) is not None and args.max_pages < 1:
        parser.error("--max-pages must be positive")
    if getattr(args, "progress_every", 0) < 0:
        parser.error("--progress-every must be non-negative")
    try:
        result, code = asyncio.run(_cli(args))
    except Exception as exc:
        result, code = {"status": "error", "error": f"{type(exc).__name__}: {exc}"}, 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(code)


if __name__ == "__main__":
    main()
