#!/usr/bin/env python3
"""Run the real offline Inbox/Mock/Outbox pipeline and optionally record a GIF."""
from __future__ import annotations

import argparse
import asyncio
from contextlib import closing
from dataclasses import replace
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
REQUEST = "Summarize queue status"
NOTE = "Source: offline Mock"
SIZE = (1120, 432)
DURATIONS = (4200, 4800, 4600, 6400)  # Reading time, not measured execution time.


def db_and_routes(config_path):
    from azimuthd.core.host.lifecycle.onboarding import _read, runtime_paths
    from azimuthd.core.host.composition.ledger import Store

    config = _read(config_path)
    data, routes, _ = runtime_paths(config_path, config)
    return Store(config_path.parent / (config.get("db") or config.get("db_path")
                                      or data / "core.sqlite3")), config, routes


def enqueue(store, config, routes):
    from azimuthd.surfaces.mock_cli import bind
    from azimuthd.core.edge.ports.contracts import Part
    from azimuthd.core.host.composition.route_bindings import RouteTable

    session = bind(store, RouteTable(routes, store=store, root=config), config, "mock")
    item_id = store.ingest(session.session_id, "custody-demo", (Part("text", text=REQUEST),),
                           mode="queue", target=session.target)
    row = store.db.execute("SELECT state FROM inbox WHERE item_id=?", (item_id,)).fetchone()
    assert row["state"] == "queued"
    print(json.dumps(dict(pid=os.getpid(), session=session.session_id,
                          item=item_id, state=row["state"])), flush=True)
    os._exit(0)  # No Store.close(), no worker ran, no graceful SQLite checkpoint.


async def resume(store, config, session_id, item_id):
    from azimuthd.surfaces.mock_cli import MockHarness
    from azimuthd.core.edge.ports.contracts import Part
    from azimuthd.core.custody.outbox import Egress
    from azimuthd.core.cognition.projection.prompts import build_plan_sync

    saved = store.db.execute("SELECT state FROM inbox WHERE item_id=?", (item_id,)).fetchone()
    assert saved["state"] == "queued"
    session = store.session(session_id)
    box = store.take_box(session_id)
    assert [item.item_id for item in box.items] == [item_id]
    plan = build_plan_sync(session, actor=session.config.get("owner_user_id"))
    runtime = replace(session, config={**config, **session.config, "prompt_plan": plan.to_dict()})

    async def emit(event):
        if event.kind == "consumed":
            store.consumed(box.turn_id, event.item_ids)

    harness = MockHarness()
    try:
        result = await harness.run(runtime, box, emit)
    finally:
        await harness.close()
    assert len(result.parts) == 1 and result.parts[0].text.endswith(REQUEST)
    # A clearly labeled second text part lets the real Outbox record two receipts.
    delivery_id = Egress(store).finish(box.turn_id, replace(
        result, parts=(*result.parts, Part("text", text=NOTE))))
    row = store.delivery(delivery_id)
    assert row["state"] == "pending" and len(row["parts"]) == 2 and all(
        r["state"] == "pending" and not r["receipt"] for r in row["receipts"]), row
    return dict(pid=os.getpid(), item=item_id, state=saved["state"], turn=box.turn_id,
                delivery=delivery_id, outbox=row["state"], parts=len(row["parts"]))


async def deliver(store, delivery_id):
    from azimuthd.surfaces.mock_cli import TerminalProvider
    from azimuthd.core.custody.outbox import Delivery

    assert store.delivery(delivery_id)["state"] == "pending"
    stream = io.StringIO()
    worker = Delivery(store, {"mock": TerminalProvider(stream), "cli": TerminalProvider(stream)})
    with worker.owner():
        assert await worker.once()
    row = store.delivery(delivery_id)
    receipts = [r["receipt"] for r in row["receipts"]]
    messages = stream.getvalue().splitlines()
    assert row["state"] == "delivered" and len(receipts) == len(messages) == 2
    assert [r["text"] for r in receipts] == messages
    assert all(r["confirmed"] is True and r["transport"] == "terminal" for r in receipts)
    assert len({r["message_id"] for r in receipts}) == 2
    return dict(pid=os.getpid(), delivery=delivery_id, state=row["state"],
                lines=messages, receipts=receipts)


def child(config_path, stage, values):
    store, config, routes = db_and_routes(config_path)
    with closing(store):
        if stage == "enqueue":
            enqueue(store, config, routes)
        result = asyncio.run(resume(store, config, *values) if stage == "resume"
                             else deliver(store, *values))
        print(json.dumps(result))


def run(root):
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    data = root / "demo"
    subprocess.run([sys.executable, "-m", "azimuthd.core.host.lifecycle.cli", "init", "--data-dir", str(data)],
                   cwd=root, env=env, check=True, stdout=subprocess.PIPE, text=True)

    def invoke(stage, *values):
        result = subprocess.run([sys.executable, str(Path(__file__).resolve()), "--stage",
                                 stage, str(data / "config.json"), *values],
                                cwd=root, env=env, check=True, stdout=subprocess.PIPE, text=True)
        return json.loads(result.stdout)

    first = invoke("enqueue")
    second = invoke("resume", first["session"], first["item"])
    third = invoke("deliver", second["delivery"])
    assert first["pid"] != second["pid"] != third["pid"]
    return first, second, third


def scenes(first, second, third):
    item, delivery = first["item"][:10], second["delivery"][:10]
    return (
        ("Queue the request", [
            ("cmd", f'Input: "{REQUEST}"'),
            ("ok", f'SQLite Inbox  {first["state"]:<9}  item {item}'),
            ("note", "Committed before any harness starts."),
        ], first),
        ("Exit and reopen SQLite", [
            ("cmd", f'Writer exited  (PID {first["pid"]}; no cleanup)'),
            ("cmd", f'Worker started (PID {second["pid"]})'),
            ("ok", f'SQLite Inbox  {second["state"]:<9}  same item {second["item"][:10]}'),
        ], {"writer_pid": first["pid"], "worker_pid": second["pid"],
            "item": second["item"], "state": second["state"]}),
        ("Run Mock and persist its output", [
            ("cmd", f'Claim item {item} with Mock'),
            ("ok", f'SQLite Outbox {second["outbox"]:<9}  delivery {delivery}'),
            ("note", f'{second["parts"]} output parts saved before delivery.'),
        ], {key: second[key] for key in ("pid", "item", "turn", "delivery", "outbox", "parts")}),
        ("Deliver both parts to the terminal", [
            ("cmd", f'Drain Outbox  delivery {third["delivery"][:10]}'),
            ("plain", third["lines"][0]),
            ("plain", third["lines"][1]),
            *[("ok", f'Part {n}  confirmed: {json.dumps(r["confirmed"])}')
              for n, r in enumerate(third["receipts"], 1)],
        ], third),
    )


def record(path, stages, font_path):
    from PIL import Image, ImageDraw, ImageFont

    fonts = {n: ImageFont.truetype(font_path, n) for n in (16, 19, 24, 32)}
    colors = {"cmd": "#9dc9ff", "ok": "#81edbf", "note": "#aebfdb", "plain": "#e7f0ff"}
    frames = []
    for i, (title, rows, _) in enumerate(stages, 1):
        frame = Image.new("RGB", SIZE, "#101827")
        draw = ImageDraw.Draw(frame)
        draw.rounded_rectangle((25, 24, 1095, 408), radius=21, fill="#162338", outline="#386083", width=2)
        badge, left, padding = "AZIMUTHD / LOCAL MOCK", 48, 14
        right = left + 2 * padding + round(draw.textlength(badge, font=fonts[19]))
        draw.rounded_rectangle((left, 48, right, 83), radius=9, fill="#24425d")
        draw.text((left + padding, 54), badge, fill="#d4e7ff", font=fonts[19])
        draw.text((970, 52), f"0{i} / 04", fill="#9dc9ff", font=fonts[19])
        draw.text((55, 102), title, fill="#f4f8ff", font=fonts[32])
        draw.line((56, 153, 1060, 153), fill="#386083", width=2)
        for line, (kind, value) in enumerate(rows):
            assert draw.textlength(value, font=fonts[24]) < 1006, value
            draw.text((56, 176 + 37 * line), value, fill=colors[kind], font=fonts[24])
        draw.text((56, 373), "Offline terminal receipts  /  No network or IM account",
                  fill="#aebfdb", font=fonts[16])
        frames.append(frame)
    frames[0].save(path, save_all=True, append_images=frames[1:], duration=DURATIONS,
                   loop=0, optimize=True, disposal=2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gif", type=Path, help="render the observed run as a 20-second GIF (Pillow)")
    parser.add_argument("--font", default="DejaVuSansMono.ttf", help="monospace font file for Pillow")
    parser.add_argument("--stage", nargs="+", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.stage:
        stage, config, *values = args.stage
        child(Path(config), stage, values)
        return
    with tempfile.TemporaryDirectory(prefix="azimuthd-custody-") as directory:
        evidence = run(Path(directory))
    stages = scenes(*evidence)
    for title, rows, actual in stages:
        print(title)
        for _, value in rows:
            print(f"  {value}")
        print(f"  {json.dumps(actual, ensure_ascii=False)}")
    if args.gif:
        record(args.gif, stages, args.font)


if __name__ == "__main__":
    main()
