"""Standalone QQ health targets, frozen into the installed Core watchdog."""


def units():
    return ('cortex-qq-private.service', 'cortex-qq-public.service')


def health_targets(config):
    return tuple((f'cortex-qq-{scope}.service', 'http://' +
                  config.get(f'qq_{scope}_bind', f'127.0.0.1:{port}') + '/health')
                 for scope, port in (('private', 18185), ('public', 18186)))
