"""Host infrastructure discovery, independent of IM and model harness."""
from azimuthd.core.host.lifecycle.infrastructure.context import append_context, snapshot, render, report_failure

__all__ = ["append_context", "snapshot", "render", "report_failure"]
