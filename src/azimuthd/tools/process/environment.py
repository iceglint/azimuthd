"""Host process environment. Task credentials use only the canonical name."""
import os


def legacy_env_name(key):
    """Normalize both spellings for filtering a credential or reserved key."""
    return 'CORTEX_' + key[len('AZIMUTH_'):] if key.startswith('AZIMUTH_') else key


def _canonical(key):
    return 'AZIMUTH_' + key[len('CORTEX_'):] if key.startswith('CORTEX_') else key


def mirror_env(environ, key, value):
    """Mirror ordinary settings only. A task credential has one spelling."""
    legacy = legacy_env_name(key)
    if _canonical(key) == 'AZIMUTH_TASK_TOKEN':
        environ.pop(legacy, None)
        environ['AZIMUTH_TASK_TOKEN'] = value
        return
    environ[legacy] = environ['AZIMUTH_' + legacy[len('CORTEX_'):]] = value


def discard_env(environ, key):
    legacy = legacy_env_name(key)
    environ.pop(legacy, None)
    environ.pop('AZIMUTH_' + legacy[len('CORTEX_'):], None)


def env_value(key, default=None, *, environ=None):
    values = os.environ if environ is None else environ
    canonical = _canonical(key)
    if canonical == 'AZIMUTH_TASK_TOKEN':
        return values.get(canonical, default) if key == canonical else default
    return values[canonical] if canonical in values else values.get(legacy_env_name(key), default)


def host_tools_available():
    """Discovery hint only. Process isolation and the Task API enforce the grant."""
    return os.environ.get('AZIMUTH_HOST_OPS', '1') == '1'


def is_control_plane_environment(key):
    key = _canonical(key.upper())
    return (key.startswith(('AZIMUTH_ADMIN_', 'AZIMUTH_SERVICE_', 'STATION_', 'QQ_AGENT_')) or key == 'AZIMUTH_TASK_TOKEN' or
            key.startswith(('SLACK_', 'QQ_', 'ONEBOT_')) and
            any(marker in key for marker in ('TOKEN', 'SECRET', 'PASSWORD', 'KEY', 'CREDENTIAL')))
