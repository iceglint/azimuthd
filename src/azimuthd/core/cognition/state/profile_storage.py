from contextlib import contextmanager
from pathlib import Path
from azimuthd.core.authority.grants.files import atomic_write_json
from azimuthd.core.policy.routes.hot_document import document_lock

def write_json(path,value):
    atomic_write_json(path,value,sort_keys=True)

@contextmanager
def config_lock(path):
    with document_lock(path, lock_style='append'):
        yield
