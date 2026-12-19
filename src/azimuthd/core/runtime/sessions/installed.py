"""Version identity for a restart-managed Python installation."""
from importlib.metadata import PackageNotFoundError, version


def package_version():
    try:
        return version('azimuthd')
    except PackageNotFoundError:
        from azimuthd.core import __version__
        return __version__


def installed_generation():
    return 'package:' + package_version()
