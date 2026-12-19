"""Bind Slack runtime data locations without legacy module aliases."""
import os,sys
from pathlib import Path
def prepare(path):
    from azimuthd.surfaces.slack.product import runtime_paths
    path=Path(path);os.environ['SLACK_RUNTIME_ROOT']=str(path.parent)
    runtime_paths.RUNTIME_ROOT=path.parent
    from azimuthd.core.runtime.sessions.generation import MemoryFinder
    for finder in sys.meta_path:
        if isinstance(finder,MemoryFinder):runtime_paths._image=finder.image
