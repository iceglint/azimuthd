"""One checkout; old executors keep Python source and package data in memory.

The memory importer covers deferred imports too. Direct ``Path(__file__)``
resource reads must use ``GenerationImage.read_bytes`` instead; the importer is
not a filesystem snapshot and intentionally does not pretend to intercept I/O.
"""
from __future__ import annotations

import ast
import asyncio
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
import fcntl
import importlib.abc
import importlib.machinery
import importlib.util
from importlib.resources.abc import Traversable, TraversableResources
import io
import json
import marshal
import os
import posixpath
from pathlib import Path, PurePosixPath
import subprocess
import sys
import time
import tomllib
import zlib
from functools import lru_cache
from typing import Iterator


class UpdateError(RuntimeError):
    pass


class DirtyCheckout(UpdateError):
    pass


class DependencyGraph:
    """Imports in a Git tree, not a manually curated list of source paths.

    Both trees contribute to a comparison: removing an import must not hide a
    changed/deleted old dependency. Entrypoints are modules; package initializers
    and package data are derived from the tree. Dynamic platform factories are
    supplied from the same config that launches them.
    """
    def __init__(self, checkout, commit):
        self.checkout = checkout
        self.commit = checkout.git('rev-parse', '--verify', commit + '^{commit}').stdout.strip()
        names = checkout.git('ls-tree', '-r', '--name-only', self.commit, '--', 'src').stdout.splitlines()
        self.paths = set(names)
        self.modules = {}
        for path in names:
            if path.endswith('.py'):
                relative = path[4:-3].replace('/', '.')
                self.modules[relative.removesuffix('.__init__')] = path
        specs = [self.commit + ':' + path for path in self.modules.values()]
        proc = subprocess.run(['git', '-C', str(checkout.root), 'cat-file', '--batch'],
                              input=('\n'.join(specs) + '\n').encode(), capture_output=True, check=True)
        stream = io.BytesIO(proc.stdout)
        self.edges, self.resources = {}, {}
        self.sources = {}
        for module, path in self.modules.items():
            header = stream.readline().split()
            source = stream.read(int(header[-1])); stream.read(1)
            self.sources[module] = source

    def parse_module(self, module):
        if module in self.edges:
            return
        path = self.modules[module]
        tree = ast.parse(self.sources[module], filename=path)
        package = module if path.endswith('/__init__.py') else module.rpartition('.')[0]
        edges = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                edges.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                if node.level:
                    parent = package.split('.')
                    base = '.'.join(parent[:len(parent) - node.level + 1])
                    base = '.'.join(filter(None, (base, node.module)))
                else:
                    base = node.module or ''
                edges.add(base)
                edges.update(base + '.' + alias.name for alias in node.names)
        # Importing a.b runs a/__init__.py as well.
        expanded = set()
        for edge in edges:
            bits = edge.split('.')
            expanded.update('.'.join(bits[:n]) for n in range(1, len(bits) + 1))
        self.edges[module] = expanded & self.modules.keys()
        directory = path.rsplit('/', 1)[0] + '/'
        self.resources[module] = set()
        # importlib.resources.files('package') may address another package.
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and node.args:
                value = node.args[0].value if isinstance(node.args[0], ast.Constant) else None
                name = node.func.id if isinstance(node.func, ast.Name) else getattr(node.func, 'attr', '')
                if (name in {'package', 'forward'} and len(node.args) == 2
                        and isinstance(node.args[0], ast.Name) and node.args[0].id == '__name__'
                        and isinstance(node.args[1], ast.Constant)):
                    target = node.args[1].value
                    if isinstance(target, str) and target.startswith('azimuthd.'):
                        self.edges[module].add(target)
                if name in {'files', 'admitted_text'} and isinstance(value, str):
                    prefix = 'src/' + value.replace('.', '/') + '/'
                    self.resources[module].update(p for p in self.paths if p.startswith(prefix) and not p.endswith('.py'))
                elif name == 'files' and isinstance(node.args[0], ast.Name) and node.args[0].id == '__package__':
                    self.resources[module].update(p for p in self.paths if p.startswith(directory) and not p.endswith('.py'))
                elif name in {'joinpath', 'read_bytes', 'read_text'} and isinstance(value, str):
                    if directory + value in self.paths:self.resources[module].add(directory + value)

    def closure(self, entries):
        pending = list(entries); seen = set(); paths = set()
        while pending:
            module = pending.pop()
            if module in seen or module not in self.modules:
                continue
            self.parse_module(module)
            seen.add(module); paths.add(self.modules[module]); paths.update(self.resources[module])
            pending.extend(self.edges[module])
            bits = module.split('.')
            pending.extend('.'.join(bits[:n]) for n in range(1, len(bits)))
        return frozenset(paths)

    @lru_cache(maxsize=8)
    def harness_entries(self):
        from azimuthd.core.edge.ports.harness_registry import source_entries
        document = self.checkout.git('show', self.commit + ':pyproject.toml', check=False)
        return source_entries(document.stdout.encode()) if document.returncode == 0 else {}

    @lru_cache(maxsize=8)
    def platform_entries(self):
        document = self.checkout.git('show', self.commit + ':pyproject.toml', check=False)
        from azimuthd.core.edge.ports.entrypoints import declared
        return (declared('platforms', tomllib.loads(document.stdout).get('project', {}).get('entry-points', {}))
                if document.returncode == 0 else {})

    @lru_cache(maxsize=8)
    def runtime_ports(self):
        document = self.checkout.git('show', self.commit + ':pyproject.toml', check=False)
        if document.returncode != 0:
            return {}
        entries = tomllib.loads(document.stdout).get('project', {}).get('entry-points', {})
        return entries.get('azimuthd.harness_runtime', {})

    @lru_cache(maxsize=8)
    def image_profiles(self):
        document = self.checkout.git('show', self.commit + ':pyproject.toml', check=False)
        return (tomllib.loads(document.stdout).get('tool', {}).get('azimuthd', {}).get('generation-exclude', {})
                if document.returncode == 0 else {})

    def worker_entries(self):
        adapters = tuple(value.partition(':')[0] for value in self.harness_entries().values())
        ports = tuple(value.partition(':')[0] for value in self.runtime_ports().values())
        core = 'azimuthd.core' if 'azimuthd.core' in self.modules else 'cortex'
        common = tuple(canonical if canonical in self.modules else f'{core}.{old}'
                       for canonical, old in (
            ('azimuthd.core.host.lifecycle.bootstrap', 'runtime.bootstrap'),
            ('azimuthd.core.host.composition.worker', 'runner'),
            ('azimuthd.core.edge.ports.contracts', 'contracts'),
            ('azimuthd.core.edge.ports.control', 'runtime.control'),
            ('azimuthd.core.runtime.sessions.store', 'store'),
            ('azimuthd.core.capabilities.media.audio', 'audio'),
            ('azimuthd.core.runtime.sessions.resources', 'resources'),
        ))
        return (*common,
                *adapters, *ports,
                *(name for name in self.modules if name.startswith(('azimuthd.harnesses.', 'cortex_harness.'))))


@lru_cache(maxsize=4)
def dependency_graph(root, state_dir, commit):
    return DependencyGraph(Checkout(root, state_dir), commit)


@lru_cache(maxsize=256)
def dependencies_changed(root, state_dir, old, new, entries=(), worker=False):
    if old == new:
        return False
    checkout = Checkout(root, state_dir)
    try:
        before = dependency_graph(root, state_dir, old)
        after = dependency_graph(root, state_dir, new)
        if not worker:
            from azimuthd.core.edge.ports.platform_registry import lifecycle
            transitions = lifecycle('dependency_transition', before, after, entries)
            if transitions:
                return closure_changed(checkout, old, new, frozenset().union(*transitions))
        paths = before.closure((*before.worker_entries(), *entries) if worker else entries)
        paths |= after.closure((*after.worker_entries(), *entries) if worker else entries)
        if worker and (before.harness_entries() != after.harness_entries()
                       or before.platform_entries() != after.platform_entries()
                       or before.runtime_ports() != after.runtime_ports()
                       or before.image_profiles() != after.image_profiles()):
            return True
        return closure_changed(checkout, old, new, paths)
    except (UpdateError, subprocess.SubprocessError):
        return True  # An unavailable old tree cannot prove equivalence.


def closure_changed(checkout, old_commit, new_commit, closure_paths):
    if not closure_paths:
        return False
    result = checkout.git('diff', '--quiet', old_commit, new_commit, '--', *sorted(closure_paths), check=False)
    if result.returncode not in (0, 1):
        raise UpdateError(result.stderr)
    return result.returncode == 1


@dataclass(frozen=True)
class ChangeAssessment:
    route: str
    changed: tuple[str, ...]
    reasons: tuple[str, ...]
    # This is routing evidence, not a semantic compatibility certificate.


class Checkout:
    def __init__(self, root, state_dir):
        self.root, self.state_dir = Path(root).resolve(), Path(state_dir).resolve()
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.lock_path = self.state_dir / 'checkout.lock'
        self.journal_path = self.state_dir / 'checkout-transition.json'

    def git(self, *args, check=True):
        result = subprocess.run(['git', '-C', str(self.root), *args], capture_output=True,
                                text=True, timeout=30)
        if check and result.returncode:
            raise UpdateError(result.stderr.strip() or result.stdout.strip() or 'git operation failed')
        return result

    def generation(self):
        return self.git('rev-parse', '--verify', 'HEAD^{commit}').stdout.strip()

    @contextmanager
    def locked(self, *, exclusive=False) -> Iterator[None]:
        with self.lock_path.open('a+b') as handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    @asynccontextmanager
    async def async_locked(self, *, exclusive=False):
        """Wait for the same checkout lock without stopping the event loop."""
        with self.lock_path.open('a+b') as handle:
            operation = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
            while True:
                try:
                    fcntl.flock(handle.fileno(), operation | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    await asyncio.sleep(.05)
            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    def _record(self, value):
        temp = self.journal_path.with_suffix('.tmp')
        with temp.open('w') as stream:
            json.dump(value, stream)
            stream.flush(); os.fsync(stream.fileno())
        os.replace(temp, self.journal_path)

    def assess(self, target):
        target = self.git('rev-parse', '--verify', target + '^{commit}').stdout.strip()
        paths = tuple(self.git('diff', '--name-only', 'HEAD', target, '--').stdout.splitlines())
        reasons = []
        handoff = full_drain = False
        for path in paths:
            if not path.endswith('.py'):
                if path.startswith('src/'):
                    reasons.append(path + ': resource/configuration change needs consumer compatibility review')
                    handoff = True
                continue
            old = self.git('show', 'HEAD:' + path, check=False)
            new = self.git('show', target + ':' + path, check=False)
            try:
                old_contract = self._public_signatures(old.stdout) if not old.returncode else None
                new_contract = self._public_signatures(new.stdout) if not new.returncode else None
            except SyntaxError as exc:
                raise UpdateError(f'{path}: invalid Python source: {exc}') from exc
            if old_contract != new_contract:
                handoff = True
                reasons.append(path + ': public Python shape changed')
            if path.endswith('/store.py') or '/migration' in path:
                full_drain = True
                reasons.append(path + ': persistence compatibility requires explicit assessment')
        route = 'full_drain' if full_drain else 'core_handoff' if handoff else 'independent_execution'
        return ChangeAssessment(route, paths, tuple(reasons))

    @staticmethod
    def _public_signatures(source):
        result = []
        for node in ast.parse(source).body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and not node.name.startswith('_'):
                result.append((node.name, ast.dump(node.args), ast.dump(node.returns) if node.returns else None))
            elif isinstance(node, ast.ClassDef) and not node.name.startswith('_'):
                methods = [(n.name, ast.dump(n.args)) for n in node.body if
                           isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and not n.name.startswith('_')]
                result.append((node.name, tuple(ast.dump(b) for b in node.bases), tuple(methods)))
        return tuple(result)

    def switch(self, target, *, expected=None, compatibility=None):
        """Switch a managed clean checkout without interrupting old processes.

        ``compatibility`` is a caller-supplied semantic verdict/runbook label.
        AST assessment is returned for review but never silently authorizes or
        blocks an operation. This method itself does not grant deployment rights.
        """
        with self.locked(exclusive=True):
            if self.journal_path.exists():
                raise UpdateError('unfinished checkout transition; call recover() first')
            before = self.generation()
            if expected is not None and before != expected:
                raise UpdateError('checkout generation changed before switch')
            if self.git('status', '--porcelain', '--untracked-files=normal').stdout:
                raise DirtyCheckout('managed checkout has uncommitted work; no files changed')
            target = self.git('rev-parse', '--verify', target + '^{commit}').stdout.strip()
            assessment = self.assess(target)
            if before == target:
                return {'before': before, 'generation': target, 'assessment': assessment,
                        'compatibility': compatibility}
            self._record({'before': before, 'target': target, 'started': time.time(),
                          'compatibility': compatibility})
            try:
                self.git('checkout', '--detach', target)
                if self.generation() != target:
                    raise UpdateError('checkout did not load the requested commit')
                if self.git('diff', '--name-only', 'HEAD', '--').stdout:
                    raise UpdateError('checkout is incomplete')
            except BaseException:
                self._restore(before)
                self.journal_path.unlink(missing_ok=True)
                raise
            self.journal_path.unlink()
            return {'before': before, 'generation': target, 'assessment': assessment,
                    'compatibility': compatibility}

    def _restore(self, before):
        # Only the interrupted transition's tracked checkout is restored. No
        # clean/reset -fd and no deletion of unrelated untracked files.
        self.git('restore', '--source=' + before, '--staged', '--worktree', '--', '.')
        self.git('checkout', '--detach', before)
        if self.generation() != before or self.git('diff', '--name-only', before, '--').stdout:
            raise UpdateError('checkout recovery did not restore the prior generation')

    def recover(self):
        with self.locked(exclusive=True):
            if not self.journal_path.exists():
                return {'recovered': False, 'generation': self.generation()}
            value = json.loads(self.journal_path.read_text())
            # A crash can occur before, during or after checkout. Restore the
            # recorded pre-switch generation, even if HEAD already moved.
            before = self.git('rev-parse', '--verify', value['before'] + '^{commit}').stdout.strip()
            self._restore(before)
            self.journal_path.unlink()
            return {'recovered': True, 'generation': before, 'attempted': value['target']}


class MemoryPath(Traversable):
    def __init__(self, image, relative):
        self.image, self.relative = image, PurePosixPath(relative)

    @property
    def name(self):
        return self.relative.name

    def is_file(self):
        return str(self.relative) in self.image.files

    def is_dir(self):
        prefix = str(self.relative).rstrip('/') + '/'
        return any(path.startswith(prefix) for path in self.image.files)

    def iterdir(self):
        prefix = str(self.relative).rstrip('/') + '/'
        names = sorted({path[len(prefix):].split('/', 1)[0] for path in self.image.files if path.startswith(prefix)})
        return iter(MemoryPath(self.image, self.relative / name) for name in names)

    def joinpath(self, *descendants):
        return MemoryPath(self.image, self.relative.joinpath(*descendants))

    def __truediv__(self, child):
        return self.joinpath(child)

    def open(self, mode='r', *args, **kwargs):
        data = self.image.read_bytes(str(self.relative))
        if mode == 'rb':
            return io.BytesIO(data)
        if mode == 'r':
            return io.TextIOWrapper(io.BytesIO(data), *args, **kwargs)
        raise ValueError('generation resources are read-only')


class MemoryResources(TraversableResources):
    def __init__(self, image, package_dir):
        self.image, self.package_dir = image, package_dir

    def files(self):
        return MemoryPath(self.image, self.package_dir)


class MemoryLoader(importlib.abc.SourceLoader):
    def __init__(self, image, fullname):
        self.image, self.fullname = image, fullname

    def get_filename(self, fullname):
        return str(self.image.source_root / self.image.modules[fullname][0])

    def get_data(self, path):
        try:
            relative = Path(path).relative_to(self.image.source_root).as_posix()
        except ValueError as exc:
            raise FileNotFoundError(path) from exc
        return self.image.read_bytes(relative)

    def is_package(self, fullname):
        return self.image.modules[fullname][1]

    def get_source(self, fullname):
        return importlib.util.decode_source(self.get_data(self.get_filename(fullname)))

    def get_code(self, fullname):
        # Never read/write .pyc in the mutable checkout.
        filename = self.get_filename(fullname)
        if self.image.role:
            # The checkout may now contain another version at __file__. Give
            # linecache a generation-specific key so it uses get_source().
            filename += '@' + self.image.generation
        return compile(self.get_source(fullname), filename, 'exec', dont_inherit=True)

    def exec_module(self, module):
        super().exec_module(module)
        if self.is_package(self.fullname):
            self.image.pin_package_paths(module)

    def get_resource_reader(self, fullname):
        if self.is_package(fullname):
            return MemoryResources(self.image, str(PurePosixPath(self.image.modules[fullname][0]).parent))
        return None


class MemoryFinder(importlib.abc.MetaPathFinder):
    def __init__(self, image):
        self.image = image

    def find_spec(self, fullname, path=None, target=None):
        if fullname not in self.image.modules:
            if fullname in self.image.excluded:
                raise ModuleNotFoundError(f'{fullname} is owned by another Cortex process role', name=fullname)
            return None
        loader = MemoryLoader(self.image, fullname)
        spec = importlib.util.spec_from_loader(fullname, loader, is_package=loader.is_package(fullname))
        if spec.submodule_search_locations is not None:
            spec.submodule_search_locations.clear()
        return spec


# Trusted, inherited memfd data only; this is not a network deserializer.
HELPER_BOOTSTRAP = """import marshal,sys,types,runpy
fd=int(sys.argv[1]);module=sys.argv[2];args=sys.argv[3:]
with open(fd,'rb',closefd=True) as stream: root,generation,files,excluded=marshal.load(stream)
name='_cortex_generation_bootstrap'
path=next(p for p in ('azimuthd/core/runtime/sessions/generation.py','azimuthd/core/host/lifecycle/generation.py','azimuthd/core/runtime/generation.py','cortex/runtime/generation.py') if p in files)
boot=types.ModuleType(name);boot.__file__=root+'/'+path;sys.modules[name]=boot
exec(compile(files[path],boot.__file__,'exec'),boot.__dict__)
image=boot.GenerationImage(root,generation,files,excluded=excluded).install()
sys.argv=[module,*args]
runpy.run_module(module,run_name='__main__',alter_sys=True)
"""


def _excluded(path, prefixes):
    return path in prefixes or any(p.endswith('/') and path.startswith(p) for p in prefixes)


class GenerationImage:
    """Generation-pinned source and resource closure; no directory copies."""
    def __init__(self, source_root, generation, files, *, role=None, excluded=(), packed=False):
        self.source_root, self.generation = Path(source_root).resolve(), generation
        self.role = role
        self.excluded = frozenset(excluded)
        self.files = dict(files) if packed or not role else {name: zlib.compress(data, 1) for name, data in files.items()}
        self.modules = {}
        for name in list(self.files):
            if not name.endswith('.py'):
                continue
            parts = PurePosixPath(name).parts
            if parts[-1] == '__init__.py':
                module, package = '.'.join(parts[:-1]), True
            else:
                module, package = '.'.join(parts[:-1] + (parts[-1][:-3],)), False
            self.modules[module] = (name, package)
            # Preserve namespace packages that lack an __init__.py.
            for i in range(1, len(parts)):
                parent = '.'.join(parts[:i])
                virtual = '/'.join(parts[:i]) + '/__init__.py'
                self.modules.setdefault(parent, (virtual, True))
                self.files.setdefault(virtual, zlib.compress(b'') if role else b'')
        self.finder = MemoryFinder(self)
        self._removed_paths = ()
        self._bootstrap_modules = []

    @classmethod
    def capture(cls, checkout: Checkout, *, source_dir='src', expected=None, role=None):
        """Caller holds checkout.lock; capture includes deferred source imports."""
        if checkout.journal_path.exists():
            raise UpdateError('unfinished checkout transition; recover before starting a worker')
        generation = checkout.generation()
        if expected is not None and expected != generation:
            raise UpdateError('worker generation changed before source capture')
        source = checkout.root / source_dir
        files = {}
        excluded = set()
        project = checkout.root / 'pyproject.toml'
        project_data = project.read_bytes() if project.is_file() else None
        exclusions = (tomllib.loads(project_data.decode()).get('tool', {}).get('azimuthd', {})
                      .get('generation-exclude', {}).get(role, ())) if project_data and role else ()
        for path in source.rglob('*'):
            if path.is_file() and not any(p in {'__pycache__', '.git'} for p in path.relative_to(source).parts):
                if path.suffix not in {'.pyc', '.pyo'}:
                    relative = path.relative_to(source).as_posix()
                    if _excluded(relative, exclusions):
                        if relative.endswith('.py'):
                            excluded.add(relative[:-3].replace('/', '.').removesuffix('.__init__'))
                    else:
                        data = path.read_bytes()
                        files[relative] = zlib.compress(data, 1) if role else data
        if project_data is not None:
            files["_cortex_source_project.toml"] = zlib.compress(project_data, 1) if role else project_data
        return cls(source, generation, files, role=role, excluded=excluded, packed=bool(role))

    def checkout_path(self, path):
        try:
            return Path(path or '.').resolve().is_relative_to(self.source_root)
        except (OSError, TypeError, ValueError, RuntimeError):
            return False

    def pin_package_paths(self, module):
        # Namespace paths outside the mutable source root are legitimate plugin
        # locations. Real __file__ remains available for path-based metadata.
        locations = [path for path in module.__path__ if not self.checkout_path(path)]
        module.__path__ = locations
        if module.__spec__:
            module.__spec__.submodule_search_locations = locations

    def install(self):
        if self.finder in sys.meta_path:
            return self
        # Take the source root off ordinary import search, including top-level
        # modules added by a subsequent checkout and inherited helper PYTHONPATH.
        self._removed_paths = tuple((i, path) for i, path in enumerate(sys.path) if self.checkout_path(path))
        sys.path[:] = [path for path in sys.path if not self.checkout_path(path)]
        sys.meta_path.insert(0, self.finder)
        for name, module in list(sys.modules.items()):
            filename = getattr(module, '__file__', None)
            if name in self.modules and filename and self.checkout_path(filename):
                spec = module.__spec__
                paths = getattr(module, '__path__', None)
                self._bootstrap_modules.append(
                    (module, module.__loader__, spec.loader if spec else None,
                     paths, spec.submodule_search_locations if spec else None))
                loader = MemoryLoader(self, name)
                module.__loader__ = loader
                if spec:
                    spec.loader = loader
                if paths is not None:
                    self.pin_package_paths(module)
        return self

    def uninstall(self):
        if self.finder not in sys.meta_path:
            return
        sys.meta_path.remove(self.finder)
        for module, loader, spec_loader, paths, spec_paths in self._bootstrap_modules:
            if getattr(module.__loader__, 'image', None) is not self:
                continue
            module.__loader__ = loader
            if module.__spec__:
                module.__spec__.loader = spec_loader
                module.__spec__.submodule_search_locations = spec_paths
            if paths is not None:
                module.__path__ = paths
        self._bootstrap_modules.clear()
        for position, path in self._removed_paths:
            sys.path.insert(position, path)
        self._removed_paths = ()

    def read_bytes(self, relative):
        name = PurePosixPath(posixpath.normpath(str(relative)))
        try:
            data = self.files[str(name)]
            return zlib.decompress(data) if self.role else data
        except KeyError as exc:
            raise FileNotFoundError(relative) from exc

    @contextmanager
    def helper_argv(self, python, module, *args):
        """Run a Python helper from this generation, even after disk checkout.

        The caller uses create_subprocess_exec(*argv, pass_fds=pass_fds).
        Source travels through a short-lived memfd, never a release directory.
        Native executables outside the checkout do not need this wrapper.
        """
        fd = os.memfd_create('cortex-generation', flags=0)
        try:
            with os.fdopen(os.dup(fd), 'wb') as stream:
                marshal.dump((str(self.source_root), self.generation,
                              {name: self.read_bytes(name) for name in self.files}, self.excluded), stream)
                stream.flush()
            os.lseek(fd, 0, os.SEEK_SET)
            yield ([str(python), '-u', '-c', HELPER_BOOTSTRAP, str(fd), module, *map(str, args)], (fd,))
        finally:
            os.close(fd)

    @property
    def memory_bytes(self):
        return sum(map(len, self.files.values()))
