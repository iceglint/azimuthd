"""Platform bridge for an operator-installed Slack job scheduler."""
if __name__ == '__main__' and not __package__:
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[5]))
    from azimuthd.core.host.lifecycle.cli_entry import run
    run('azimuthd.surfaces.slack.product.automation.scheduled_tasks')

from azimuthd.core.capabilities.plugins.plugin_registry import resolve
from azimuthd.surfaces.slack.transport.state import SCHEDULE_EVENT_PREFIX


def tick(*, runtime, state=None, now=None, cron=False, config=None):
    handler = resolve(config, 'slack_schedule_tick')
    if handler is None:
        return {'scheduler_ready': False, 'last_error': 'Slack scheduler plugin is not configured'}
    return handler(runtime=runtime, now=now, cron=cron,
                   **({'state': state} if state is not None else {}))


def bind_task(task, cfg):
    task = {k: v for k, v in task.items() if k != '_scheduled_system_input'}
    handler = resolve(cfg, 'slack_schedule_bind')
    if handler is not None:
        return handler(task, cfg)
    if task['event_id'].startswith(SCHEDULE_EVENT_PREFIX):
        raise ValueError('Slack scheduler plugin is not configured')
    return task


def main():
    handler = resolve(None, 'slack_schedule_cli')
    if handler is None:
        raise SystemExit('Slack scheduler plugin is not configured')
    return handler()


if __name__ == '__main__':
    main()
