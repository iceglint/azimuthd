"""Console interfaces for trusted local use, not bridge or public tool endpoints."""
from azimuthd.tools.environment import env_value
from importlib import import_module
import os
import sys
from functools import partial


def _run(module):
    if (env_value("AZIMUTH_PUBLIC_SESSION") == "1"
            or env_value("AZIMUTH_SEMI_PUBLIC_SESSION") == "1"
            or env_value("AZIMUTH_PLUGIN_WORKSPACE")):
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
history = partial(_run, "history.cli")


def md_render():
    # Unlike the eight local-only tools, this validates workspace and transport
    # boundaries itself. The host registry still decides operation permissions.
    return import_module(".md_render", __package__).main()
