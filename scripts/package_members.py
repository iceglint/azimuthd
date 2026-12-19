"""Read the source manifest and derive the wheel's package subset."""
from pathlib import Path, PurePosixPath


def declared_members(root, target):
    return parse_manifest((Path(root)/'scripts/public-members.txt').read_text(encoding='utf-8'), target)


def parse_manifest(text,target):
    names = tuple(text.splitlines())
    if names != tuple(sorted(set(names))) or not names or any(
        not name or PurePosixPath(name).is_absolute()
        or PurePosixPath(name).as_posix() != name
        or '..' in PurePosixPath(name).parts
        or any(c in name for c in ('*','?','[','\\'))
        for name in names
    ):
        raise ValueError('expected a sorted list of exact relative paths')
    if target == 'wheel':
        return tuple(name for name in names if name.startswith('src/'))
    if target == 'sdist':
        return names
    raise ValueError(f'unknown package target: {target}')
