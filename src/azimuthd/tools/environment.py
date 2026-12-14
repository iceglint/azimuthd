"""The 0.8 environment spelling: canonical first, including an empty value."""
import os


def legacy_env_name(key):
    """Normalize both spellings for filtering a credential or reserved key."""
    return 'CORTEX_' + key[len('AZIMUTH_'):] if key.startswith('AZIMUTH_') else key


def mirror_env(environ, key, value):
    """Write a trusted generated value to both names for 0.7/0.8 readers."""
    legacy = legacy_env_name(key)
    environ[legacy] = environ['AZIMUTH_' + legacy[len('CORTEX_'):]] = value


def discard_env(environ, key):
    legacy = legacy_env_name(key)
    environ.pop(legacy, None)
    environ.pop('AZIMUTH_' + legacy[len('CORTEX_'):], None)


def env_value(key, default=None, *, environ=None):
    values = os.environ if environ is None else environ
    if key.startswith('AZIMUTH_'):
        canonical, legacy = key, 'CORTEX_' + key[len('AZIMUTH_'):]
    elif key.startswith('CORTEX_'):
        canonical, legacy = 'AZIMUTH_' + key[len('CORTEX_'):], key
    else:
        return values.get(key, default)
    return values[canonical] if canonical in values else values.get(legacy, default)


def is_control_plane_environment(key):
    key = legacy_env_name(key.upper())
    return (key.startswith(('CORTEX_ADMIN_', 'CORTEX_SERVICE_', 'STATION_', 'QQ_AGENT_')) or key == 'CORTEX_TASK_TOKEN' or
            key.startswith(('SLACK_', 'QQ_', 'ONEBOT_')) and
            any(marker in key for marker in ('TOKEN', 'SECRET', 'PASSWORD', 'KEY', 'CREDENTIAL')))
