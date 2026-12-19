from __future__ import annotations
import asyncio,json,re
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs,urlsplit
import httpx
from azimuthd.core.authority.grants.files.authority import FileError, PlatformRejected


def failure_diagnostics(exc):
    """Keep failure location and causal types, never request URLs/credentials."""
    chain, context, seen = [], {}, set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        chain.append(type(exc).__name__)
        context.update(getattr(exc, "delivery_context", {}))
        exc = exc.__cause__ or (None if exc.__suppress_context__ else exc.__context__)
    return {**context, "exception_chain": chain}

def display_name(value, fallback):
    name = str(value or fallback).replace("\\", "/").rsplit("/", 1)[-1]
    name = "".join(c for c in name if ord(c) >= 32 and c != "\x7f").strip()
    if name in ("", ".", ".."):
        raise FileError("invalid_display_name")
    return name
