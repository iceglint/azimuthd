"""Explicit, process-local component bindings from an operator deployment."""
from packaging.version import InvalidVersion, Version

from azimuthd.core import __version__
from azimuthd.core.edge.ports.components import import_component

from azimuthd.core.edge.ports.components import ExtensionError


def _version_release(value, name, field):
    if not isinstance(value, str) or not value or value.strip() != value:
        raise ExtensionError(f'{name}: {field} is invalid')
    try:
        release = Version(value).release
    except InvalidVersion as exc:
        raise ExtensionError(f'{name}: {field} is invalid') from exc
    if len(release) < 2:
        raise ExtensionError(f'{name}: {field} is invalid')
    return release


def _compatible_release(candidate_release, core_release):
    if core_release[0] == 0:
        return candidate_release[:2] == core_release[:2]
    return candidate_release[0] == core_release[0]


def configured_bindings(config):
    """Select explicit binding versions for the Core generation in this process.

    During a rolling upgrade the default bindings remain readable by the old
    generation, including after rollback.
    """
    bindings = config.get('extensions', {})
    if not isinstance(bindings, dict):
        raise ExtensionError('extensions must be a mapping')
    by_core = config.get('extension_versions_by_core', {})
    if not isinstance(by_core, dict):
        raise ExtensionError('extension_versions_by_core must be a mapping')
    core = _version_release(__version__, 'extensions', 'Core version')
    series = f'{core[0]}.{core[1]}' if core[0] == 0 else str(core[0])
    versions = by_core.get(series, {})
    if not isinstance(versions, dict) or versions.keys() - bindings.keys():
        raise ExtensionError(f'extensions: invalid binding versions for Core {series}')
    result = dict(bindings)
    for name, value in versions.items():
        spec = bindings[name]
        if not isinstance(spec, dict) or set(spec) != {'module', 'version'}:
            raise ExtensionError(f'{name}: expected an explicit module and version')
        result[name] = {**spec, 'version': value}
    return result


def component(config, name):
    """Load only the module explicitly bound to this hook; no entry-point scan.

    Configured bindings are required. An absent key means the feature was not
    requested; callers which accept legacy feature flags must pass required=True
    through require_component rather than silently dropping the old feature.
    """
    bindings = configured_bindings(config)
    if name not in bindings:
        return None
    spec = bindings[name]
    if (not isinstance(spec, dict) or set(spec) != {'module', 'version'}
            or not isinstance(spec.get('module'), str) or not spec['module']):
        raise ExtensionError(f'{name}: expected an explicit module and version')
    binding_release = _version_release(spec['version'], name, 'binding version')
    core_release = _version_release(__version__, name, 'Core version')
    if not _compatible_release(binding_release, core_release):
        raise ExtensionError(f'{name}: binding version must be compatible with Core {__version__}')
    try:
        module = import_component(spec['module'])
    except (ImportError, OSError) as exc:
        raise ExtensionError(f'{name}: configured extension could not be loaded') from exc
    versions = getattr(module, 'CORE_VERSIONS', None)
    if versions is None:
        versions = (getattr(module, 'CORE_VERSION', None),)
    if not isinstance(versions, (list, tuple)) or not versions:
        raise ExtensionError(f'{name}: extension versions are invalid')
    if not any(_compatible_release(_version_release(value, name, 'extension version'), core_release)
               for value in versions):
        raise ExtensionError(f'{name}: extension does not match Core {__version__}')
    return module


def require_component(config, name, *, required):
    module = component(config, name)
    if required and module is None:
        raise ExtensionError(f'{name}: explicit extension binding required')
    return module


def hook(module, name, method):
    callback = getattr(module, method, None)
    if not callable(callback):
        raise ExtensionError(f'{name}: extension does not implement {method}')
    return callback
