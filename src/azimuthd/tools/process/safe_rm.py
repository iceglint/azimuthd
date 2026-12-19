"""Delete only explicitly named scratch paths, never following symlinks."""
import argparse
from contextlib import contextmanager, ExitStack
import os
from pathlib import Path
import secrets
import stat
import sys

from azimuthd.tools.inspection.compact_output import add_output, write
from azimuthd.tools.process.local_config import data_dir


TEMP_ROOT = Path(os.environ.get("TMPDIR") or "/tmp").resolve()
CACHE_DIRS = ("data-workspace", "__pycache__", ".pytest_cache", ".mypy_cache")
DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
SQLITE_HEADER = b"SQLite format 3\x00"
DB_SUFFIXES = (".db", ".sqlite3", ".sqlite", ".db-wal", ".db-shm", ".db-journal",
               ".sqlite3-wal", ".sqlite3-shm", ".sqlite3-journal",
               ".sqlite-wal", ".sqlite-shm", ".sqlite-journal")


def workspace_root(explicit):
    if explicit is not None:
        root = explicit.resolve(strict=True)
        if not root.is_dir() or root in (Path("/"), TEMP_ROOT):
            raise ValueError("invalid --workspace directory")
        return root
    cwd = Path.cwd()
    for path in (cwd, *cwd.parents):
        if os.path.lexists(path / ".git"):
            return path
    return cwd


def allowed_roots(workspace, state):
    roots = [*(workspace / d for d in CACHE_DIRS)]
    if TEMP_ROOT != Path("/"):
        roots.append(TEMP_ROOT)
    roots.append(state / "tmp")
    return tuple(roots)


def protect(name):
    if name.casefold() == ".git" or name.casefold().endswith(DB_SUFFIXES):
        raise ValueError(f"protected entry {name!r}")


def classify(raw, roots, workspace, state):
    logical = Path(os.path.abspath(raw))
    if logical == workspace or logical in roots:
        raise ValueError("workspace/allowlist root itself is protected")
    for part in (*Path(raw).parts, *logical.parts):
        protect(part)
    if state.is_relative_to(logical):
        raise ValueError("cannot delete the data directory or its ancestor")
    if logical.is_relative_to(state) and not logical.is_relative_to(state / "tmp"):
        raise ValueError("use the data directory's dedicated tmp directory")
    for root in sorted(roots, key=lambda p: -len(p.parts)):
        if not logical.is_relative_to(root):
            continue
        relative = logical.relative_to(root)
        if workspace.is_relative_to(logical):
            raise ValueError("cannot delete a workspace root or its ancestor")
        if any(os.path.lexists(parent / ".git") for parent in logical.parents
               if parent.is_relative_to(root) and parent != TEMP_ROOT):
            raise ValueError("protected Git worktree or repository")
        if Path(os.path.realpath(raw)) != logical:
            raise ValueError("symbolic link or ambiguous path changes the canonical target")
        # Workspace files don't become scratch simply by living under TMPDIR.
        if root == TEMP_ROOT and logical.is_relative_to(workspace):
            raise ValueError("use the workspace scratch directory")
        return root, relative.parts
    raise ValueError("outside scratch allowlist")


@contextmanager
def directory(path, *, parent=None):
    fd = os.open(path, DIR_FLAGS, dir_fd=parent)
    try:
        yield fd
    finally:
        os.close(fd)


def within_device(fd, device):
    if os.fstat(fd).st_dev != device:
        raise ValueError("refusing to cross a filesystem boundary")


def reject_worktree(fd, name, *, system_temp=False):
    try:
        marker = os.stat(".git", dir_fd=fd, follow_symlinks=False)
    except FileNotFoundError:
        return
    if system_temp and stat.S_ISDIR(marker.st_mode):
        with directory(".git", parent=fd) as git:
            try:
                os.stat("HEAD", dir_fd=git, follow_symlinks=False)
            except FileNotFoundError:
                return
    raise ValueError(f"protected Git worktree or repository {name!r}")


@contextmanager
def locate(root, parts):
    with ExitStack() as stack:
        try:
            fd = stack.enter_context(directory("/"))
            for part in root.parts[1:]:
                fd = stack.enter_context(directory(part, parent=fd))
            device = os.fstat(fd).st_dev
            reject_worktree(fd, str(root), system_temp=root == TEMP_ROOT)
            for part in parts[:-1]:
                fd = stack.enter_context(directory(part, parent=fd))
                within_device(fd, device)
                reject_worktree(fd, part)
        except FileNotFoundError:
            yield None, parts[-1], None
            return
        yield fd, parts[-1], device


def inspect_file(parent, name, status):
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    try:
        opened = os.fstat(fd)
        if not stat.S_ISREG(opened.st_mode) or not os.path.samestat(status, opened):
            raise ValueError(f"entry changed during inspection: {name!r}")
        if os.pread(fd, len(SQLITE_HEADER), 0) == SQLITE_HEADER:
            raise ValueError(f"protected SQLite database {name!r}")
    finally:
        os.close(fd)


def visit(fd, name, device, *, recursive, apply, top=True):
    if fd is None:
        return False
    protect(name)
    try:
        status = os.stat(name, dir_fd=fd, follow_symlinks=False)
    except FileNotFoundError:
        return False
    if status.st_dev != device:
        raise ValueError(f"refusing to cross a filesystem boundary at {name!r}")
    if stat.S_ISLNK(status.st_mode):
        if top:
            raise ValueError(f"symbolic link target {name!r} is not allowed")
        # Unlink only the recursive descendant's directory entry, not its target.
        if apply:
            os.unlink(name, dir_fd=fd)
    elif stat.S_ISDIR(status.st_mode):
        if not recursive:
            raise ValueError("directory requires --recursive")
        with directory(name, parent=fd) as child:
            within_device(child, device)
            reject_worktree(child, name)
            for entry in os.listdir(child):
                if apply:
                    isolate_and_remove(child, entry, device, recursive=True, top=False)
                else:
                    visit(child, entry, device, recursive=True, apply=False, top=False)
        if apply:
            os.rmdir(name, dir_fd=fd)
    elif stat.S_ISREG(status.st_mode):
        inspect_file(fd, name, status)
        if apply:
            os.unlink(name, dir_fd=fd)
    else:
        raise ValueError(f"refusing non-regular entry {name!r}")
    return True



def isolate_and_remove(parent, name, device, *, recursive, top=True):
    """Quarantine the entry before validating/deleting it, even inside a tree."""
    stage = ".safe-rm-" + secrets.token_hex(12)
    os.mkdir(stage, 0o700, dir_fd=parent)
    retained = False
    try:
        with directory(stage, parent=parent) as private:
            within_device(private, device)
            status = os.fstat(private)
            if status.st_uid != os.geteuid() or stat.S_IMODE(status.st_mode) != 0o700:
                raise ValueError("staging directory is not private")
            try:
                os.rename(name, name, src_dir_fd=parent, dst_dir_fd=private)
            except FileNotFoundError:
                return False
            retained = True
            # Walk the entire quarantined target before deleting any of it.
            if top:
                visit(private, name, device, recursive=recursive, apply=False)
            present = visit(private, name, device, recursive=recursive, apply=True, top=top)
            retained = False
            return present
    except (OSError, ValueError, RecursionError) as exc:
        if retained:
            # Do not overwrite a new entry that may already occupy the old name.
            raise ValueError(f"{exc}; retained in {stage}/{name}") from exc
        raise
    finally:
        if not retained:
            os.rmdir(stage, dir_fd=parent)

def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--recursive", action="store_true")
    parser.add_argument("--workspace", type=Path, help="explicit workspace base")
    add_output(parser, json=False)
    parser.add_argument("paths", nargs="+")
    args = parser.parse_args(argv)
    budget = args.max_bytes

    def report(line, *, stderr=False):
        nonlocal budget
        if not args.max_bytes:
            write(line + "\n", stream=sys.stderr if stderr else sys.stdout)
            return
        if budget:
            write(line + "\n", budget, stream=sys.stderr if stderr else sys.stdout)
            budget = max(0, budget - len((line + "\n").encode("utf-8", errors="backslashreplace")))

    try:
        workspace = workspace_root(args.workspace)
        state = data_dir(strict=True)
        roots = allowed_roots(workspace, state)
    except (OSError, ValueError, RuntimeError) as exc:
        report(f"refused: {exc}", stderr=True)
        return 2
    plans = []
    for raw in args.paths:
        try:
            root, parts = classify(raw, roots, workspace, state)
            with locate(root, parts) as (fd, name, device):
                present = visit(fd, name, device, recursive=args.recursive, apply=False)
            plans.append((raw, root, parts, present))
        except (OSError, ValueError, RecursionError) as exc:
            report(f"refused {raw!r}: {exc}", stderr=True)
            return 2
    for raw, root, parts, present in plans:
        try:
            if args.dry_run or not present:
                report(f"{'would remove' if present else 'absent'}: {raw!r}")
                continue
            root, parts = classify(raw, roots, workspace, state)
            with locate(root, parts) as (fd, name, device):
                present = (fd is not None and isolate_and_remove(
                    fd, name, device, recursive=args.recursive
                ))
            report(f"{'removed' if present else 'absent'}: {raw!r}")
        except (OSError, ValueError, RecursionError) as exc:
            report(f"stopped at {raw!r}: {exc}", stderr=True)
            return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
