"""Replace JSON configuration without changing the service's file access.

Callers hold their existing configuration lock for the entire read/update/write.
"""
import json
import os
from pathlib import Path
import stat
import tempfile
from azimuthd.tools.process.config_guard import require_service_user, check_file


def write_json(path, data, *, mode=None, exclusive=False):
    path = Path(path)
    uid = require_service_user(path.parent)
    try:
        metadata = check_file(path, uid)
        mode = mode if mode is not None else stat.S_IMODE(metadata.st_mode)
    except FileNotFoundError:
        # New files belong to the service account's configuration directory.
        metadata = path.parent.stat()
        mode = mode if mode is not None else 0o600
    fd, temporary = tempfile.mkstemp(prefix=path.name + '.', dir=path.parent)
    try:
        with os.fdopen(fd, 'w') as output:
            json.dump(data, output, ensure_ascii=False, indent=2)
            output.write('\n')
            output.flush()
            current = os.fstat(output.fileno())
            if (current.st_uid, current.st_gid) != (metadata.st_uid, metadata.st_gid):
                os.fchown(output.fileno(), metadata.st_uid, metadata.st_gid)
            os.fchmod(output.fileno(), mode)
            os.fsync(output.fileno())
        # Validate the staged bytes as the real service account before activation.
        check_file(temporary, uid)
        if json.loads(Path(temporary).read_text()) != data:
            raise ValueError('configuration readback mismatch')
        # If ownership, permissions or readback fail, keep the old file.
        if exclusive:
            # Publish already validated bytes in one no-clobber operation.
            os.link(temporary, path)
        else:
            os.replace(temporary, path)
        directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)
