"""Historical executable adapter for recording host service incidents."""


def service_report_argv(setting, *, override=None, arguments=()):
    executable = setting('CORTEX_SLACKCTL', 'slackctl')
    if override:
        executable = setting(override, executable)
    return [executable, 'incidents', 'service-report', *arguments]
