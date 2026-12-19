"""Validation and defaults of live worker spin policy."""

DEFAULTS = dict(mode='steer', repeated=4, consecutive=8, context_percent=85,
                errors=6, warning_errors=2, interrupt_repeats=12)


def validate(config):
    if not isinstance(config, dict) or config.keys() - DEFAULTS.keys():
        raise ValueError('invalid worker_spin_guard')
    for key, value in config.items():
        if key == 'mode':
            if value not in ('off', 'observe', 'steer', 'steer_and_interrupt'):
                raise ValueError('invalid spin mode')
        elif type(value) is not int or value < (3 if key == 'interrupt_repeats' else 1):
            raise ValueError('invalid spin threshold')
    if config.get('context_percent', 0) > 100 or config.get('errors', 0) > 16:
        raise ValueError('invalid spin window')
