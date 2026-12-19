"""Slack-owned data locations; code identity is the pinned Cortex generation."""
from azimuthd.core.edge.ports.paths import setting as deployment_setting
from azimuthd.core.edge.ports import paths
import os
from pathlib import Path
SOURCE_ROOT=Path(__file__).resolve().parent
RUNTIME_ROOT=Path(deployment_setting('SLACK_RUNTIME_ROOT',str(paths.resolve_state_dir() / 'slack-adapter')))
PROJECT_DATA=Path(deployment_setting('SLACK_PROJECT_DATA',str(paths.resolve_state_dir() / 'slack')))
_image=None
def release_identity():
    image=_image
    if image is None:
        import sys
        from azimuthd.core.runtime.sessions.generation import MemoryFinder
        image=next((finder.image for finder in sys.meta_path if isinstance(finder,MemoryFinder)),None)
    generation=image.generation if image else None
    return {'release_id':'cortex-'+generation[:12] if generation else None,'git_commit':generation,'source_root':str(SOURCE_ROOT)}
