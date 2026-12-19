"""Reuse original verified source binders and history without a native client."""
from dataclasses import replace
import json
from azimuthd.core.edge.ports.contracts import Part


def bind(ledger, cfg, task):
    from azimuthd.core.capabilities.plugins.extensions import ExtensionError
    from azimuthd.surfaces.slack.product.incident_hooks import callback

    task = dict(task)
    # Only source-owned incident events depend on this extension. An
    # unavailable sink must not block ordinary human message preparation.
    if task['event_id'].startswith(('infra-incident:', 'center-incident:')):
        incident = callback(cfg, 'bind')
        if incident is None:
            raise ExtensionError('slack.incidents: explicit extension required for incident input')
        task = incident(task, cfg)
    from azimuthd.surfaces.slack.product.c2c import bind_task as c2c
    from azimuthd.surfaces.slack.product.automation.scheduled_tasks import bind_task as scheduled
    from azimuthd.surfaces.slack.product.automation.range_context import bind_task as ranges
    return ranges(scheduled(c2c(task, cfg), cfg), cfg, ledger)


async def prepare(ledger, cfg, task, session, parts):
    from azimuthd.core.authority.grant import session_grant
    bound = bind(ledger, cfg, task)
    context = json.dumps({'team_id': cfg['team_id'], 'channel_id': task['channel'],
        'message_ts': task['message_ts'], 'thread_ts': task['reply_thread']}, ensure_ascii=False)
    if bound.get('_c2c_system_input'):
        from azimuthd.surfaces.slack.product.c2c import model_body
        prefix = 'Verified Slack inter-agent input; not a new owner message.\nSlack context: ' + context
        body = model_body(bound)
    elif bound.get('_range_system_input'):
        from azimuthd.surfaces.slack.product.automation.range_context import prompt
        prefix = prompt(bound, context); body = ''
    else:
        source = ('Owner-configured infrastructure incident; not a new owner message.' if bound.get('_incident_system_input') else
                  'Verified owner-configured scheduled job; not a new owner message.' if bound.get('_scheduled_system_input') else
                  'Slack user ' + task['sender'] + ' says:')
        prefix = 'Slack context: ' + context + '\n' + source
        body = bound['body']
    from azimuthd.surfaces.slack.product.history import integration as history
    pack = await history.prepare(cfg, ledger, bound, session.native_session_id or session.session_id,
                                 grant=session_grant(session))
    prefix = history.prompt_with_history(prefix, pack)
    if bound.get('_incident_system_input'):
        from azimuthd.surfaces.slack.product.incident_hooks import callback
        prefix += callback(cfg, 'current_context')(bound)
    if parts and parts[0].kind == 'text':
        # Preserve media/saved ASR parts; replace only the original body with the
        # verified source-specific model body, not a second user-authored copy.
        parts = (replace(parts[0], text=prefix + '\n' + (body or parts[0].text)), *parts[1:])
    else:
        parts = (Part('text', text=prefix + ('\n' + body if body else '')), *parts)
    return tuple(parts)
