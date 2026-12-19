"""Legacy Playwright CLI and import path."""
import os
import sys

from azimuthd.core.isolation.egress_gateway import PublicEgressProxy, main as _core_main


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    legacy = os.environ.get("QQ_AGENT_SERVICE_INGRESS_URL", "").strip()
    if legacy:
        args = ["--allow-local-endpoint", legacy, *args]
    return _core_main(args)


__all__ = ["PublicEgressProxy", "main"]

if __name__ == "__main__":
    raise SystemExit(main())
