"""Host infrastructure discovery, independent of IM and model harness."""
from .context import append_context, snapshot, render, report_failure

__all__ = ["append_context", "snapshot", "render", "report_failure"]
