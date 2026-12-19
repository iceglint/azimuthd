from pathlib import Path


def config_path(provider):
    path = provider.get('config_file') or provider.get('legacy_config')
    if not path:
        raise ValueError('Slack configuration missing; run azimuthctl init --platform slack')
    return Path(path)
