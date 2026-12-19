"""Hatch adapter for Azimuthd's shared exact public manifest."""
from pathlib import Path
from runpy import run_path

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

declared_members = run_path(str(Path(__file__).with_name('package_members.py')))['declared_members']


class CustomBuildHook(BuildHookInterface):
    def initialize(self, version, build_data):
        root = Path(self.root)
        for name in declared_members(root, self.target_name):
            source = root/name
            if not source.is_file() or any(
                    p.is_symlink() for p in (source,*source.parents)
                    if p != root and p.is_relative_to(root)):
                raise ValueError(f'public member is missing or not a regular file: {name}')
            destination = name.removeprefix('src/') if self.target_name == 'wheel' else name
            build_data['force_include'][str(source)] = destination
