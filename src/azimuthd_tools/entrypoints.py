"""Console interfaces for trusted local use, not bridge or public tool endpoints."""
from importlib import import_module
import os
import sys
from functools import partial


def _run(module):
    if (os.environ.get("CORTEX_PUBLIC_SESSION") == "1"
            or os.environ.get("CORTEX_SEMI_PUBLIC_SESSION") == "1"
            or os.environ.get("CORTEX_PLUGIN_WORKSPACE")):
        print("Operation unavailable", file=sys.stderr)
        return 1
    return import_module("." + module, __package__).main()


code_view = partial(_run, "code_view")
data_peek = partial(_run, "data_peek")
run_compact = partial(_run, "run_compact")
ro_sql = partial(_run, "ro_sql")
safe_rm = partial(_run, "safe_rm")
doc_view = partial(_run, "doc_view")
trace_view = partial(_run, "trace_view")
trace_search = partial(_run, "trace_search")


def md_render():
    # Unlike the eight local-only tools, this validates workspace and transport
    # boundaries itself. The host registry still decides operation permissions.
    return import_module(".md_render", __package__).main()
