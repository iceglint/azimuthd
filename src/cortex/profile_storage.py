from contextlib import contextmanager
from pathlib import Path
from cortex.files import atomic_write_json
from cortex.hot_document import document_lock

def write_json(path,value):
    atomic_write_json(path,value,sort_keys=True)

@contextmanager
def config_lock(path):
    with document_lock(path, lock_style='append'):
        yield
