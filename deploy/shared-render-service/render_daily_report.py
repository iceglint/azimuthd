from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path

from azimuthd.core.capabilities.media.rendering.service_assets.client import RenderServiceClient


def parse_resource(value: str) -> tuple[str, Path]:
    ref, separator, source = value.partition("=")
    if not separator or not ref or not source:
        raise argparse.ArgumentTypeError("resource must be REF=PATH")
    return ref, Path(source)


async def run(args: argparse.Namespace) -> None:
    payload = json.loads(args.input.read_text(encoding="utf-8"))
    resources = dict(args.resource)
    await RenderServiceClient(args.url).render_daily_report(payload, args.output, resources)


def main() -> None:
    parser = argparse.ArgumentParser(description="Render one daily-report payload through the shared service")
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--url", default="http://127.0.0.1:8792")
    parser.add_argument("--resource", action="append", type=parse_resource, default=[])
    asyncio.run(run(parser.parse_args()))


if __name__ == "__main__":
    main()
