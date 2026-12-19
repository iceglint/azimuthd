"""Packaging-only changes compatible with already running source listeners."""
import ast


def source_package_paths(before, after, paths):
    """Keep listener code checks while accepting the inert namespace initializer.

    Source listeners use Core leaf modules and do not read its version or path.
    Any additional initializer statement remains a normal dependency change.
    """
    namespace = ast.parse('from pkgutil import extend_path\n'
                          '__path__ = extend_path(__path__, __name__)').body

    def passive(source):
        body = ast.parse(source).body
        if body and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant):
            body = body[1:]
        versions = [node for node in body if isinstance(node, ast.Assign)
                    and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name)
                    and node.targets[0].id == '__version__'
                    and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str)]
        remainder = [node for node in body if node not in versions]
        return len(versions) == 1 and (not remainder or
            ast.dump(ast.Module(body=remainder, type_ignores=[])) ==
            ast.dump(ast.Module(body=namespace, type_ignores=[])))

    if passive(before.sources.get('azimuthd.core', b'')) and passive(after.sources.get('azimuthd.core', b'')):
        return paths - {'src/azimuthd/core/__init__.py'}
    return paths


def listener_entry_groups(before, after, entries, platform):
    """Resolve the requested listener root in each selected checkout."""
    canonical = f'azimuthd.surfaces.{platform}.source.listener'
    historical = f'azimuthd.surfaces.{platform}.listener'
    cli = 'azimuthd.surfaces.listener_cli'
    if set(entries) not in ({cli, canonical}, {cli, historical}):
        return None

    def pick(graph):
        return (cli, canonical if canonical in graph.modules else historical)

    return pick(before), pick(after)
