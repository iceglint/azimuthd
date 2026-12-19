"""Report native memory capability without inferring it from intent."""

POLICIES = ('azimuthd_managed', 'coexist', 'harness_only')


def report(harness, config):
    requested = config.get('native_memory_policy', 'azimuthd_managed')
    if requested not in POLICIES:
        raise ValueError('invalid native_memory_policy')
    managed = requested == 'azimuthd_managed' and harness == 'claude'
    return {'requested_policy': requested,
            'effective_rw_capability': {'read': 'unverified', 'auto_write': 'disabled' if managed else 'unverified'},
            'isolation_scope': 'claude_process' if managed else 'unverified'}
