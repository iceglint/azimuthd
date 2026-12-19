"""Core daemon logging with lifecycle visibility and quiet HTTP polling."""
import logging
import os

from azimuthd.core import __version__


def configure_logging(role):
    logging.basicConfig(level=logging.INFO,
                        format='%(asctime)s %(levelname)s [%(name)s] %(message)s')
    for name in ('httpx', 'httpcore'):
        logging.getLogger(name).setLevel(logging.WARNING)
    logging.getLogger(__name__).info('Core starting role=%s version=%s pid=%s',
                                    role, __version__, os.getpid())
