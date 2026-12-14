"""Recognize proven leaf extractions for a still-running legacy listener.

Only needed while a pre-extraction Socket Mode process remains alive. Do not
ignore a changed path just because a listener was healthy before deployment.
"""
import ast
from copy import copy

LISTENER = 'azimuthd.surfaces.slack.listener'


def equivalent_extraction(before, after, entries):
    """Return comparison paths, or None to use the conservative normal planner."""
    if set(entries) != {'azimuthd.surfaces.listener_cli', LISTENER}:
        return None
    old, new = 'azimuthd.core.configuration', 'azimuthd.core.credentials'
    original, moved = b'from azimuthd.core.configuration import credentials\n', b'from azimuthd.core.credentials import credentials\n'
    names, imports = {'credentials', '_strip_outer_quotes'}, {'from pathlib import Path', 'import json'}
    if new in before.modules:
        old, new = 'azimuthd.surfaces.slack.settings', 'azimuthd.surfaces.slack.config_path'
        original, moved = b'from .settings import config_path\n', b'from .config_path import config_path\n'
        names, imports = {'config_path'}, {'from pathlib import Path'}
    if new in before.modules or new not in after.modules or old not in before.sources:
        return None
    old_listener = before.sources.get(LISTENER, b'')
    if old_listener.count(original) != 1 or old_listener.replace(original, moved) != after.sources.get(LISTENER):
        return None

    # The entire leaf must match the old definitions and standard-library imports.
    old_tree = ast.parse(before.sources[old])
    leaf = [n for n in old_tree.body if
            (isinstance(n, ast.FunctionDef) and n.name in names) or
            ast.unparse(n) in imports]
    if (len(leaf) != len(names) + len(imports) or
            ast.dump(ast.Module(body=leaf, type_ignores=[])) != ast.dump(ast.parse(after.sources[new]))):
        return None

    # Recompute the OLD graph with just that proven move. An alternative path
    # into configuration/Store still counts, as do old-only/deleted dependencies.
    normalized = copy(before)
    normalized.modules = {**before.modules, new: after.modules[new]}
    normalized.sources = {**before.sources, LISTENER: after.sources[LISTENER], new: after.sources[new]}
    normalized.edges, normalized.resources = {}, {}
    paths = normalized.closure(entries) | after.closure(entries)
    return paths - {before.modules[LISTENER], after.modules[new]}
