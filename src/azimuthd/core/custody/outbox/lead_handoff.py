"""Lead handoff entry points that compose state changes with Outbox admission."""
from dataclasses import asdict

from azimuthd.core.edge.ports.contracts import CortexError, Part
from azimuthd.core.runtime.sessions.lead_state import LeadRouteBusy, existing_delivery, guidance, historical_leads, link, pin_delivery, retired_session, root_session_id, successor
from azimuthd.core.runtime.sessions import lead_state
from azimuthd.core.authority.identity.lead_role import private_thread_role, restore_historical_lead


def commit(store, old_sid, new_sid, target, request_key):

    return lead_state.commit(store, old_sid, new_sid, target, request_key, send=store.submit_output)


def redirect_input(store, old, source_key):

    return lead_state.redirect_input(store, old, source_key, send=store.submit_output)


def enqueue(store, source, target, request_key, title, brief, *, template, choice,
            channel_binding=False, source_turn_id=None, caller_service=None, stage=None,
            hide_handoff_brief=False):
    key = 'lead-handoff:' + request_key
    with store.tx():
        source = store.session(source.session_id)
        old = existing_delivery(store, source.session_id, request_key, stage=stage)
        if old is not None:
            return old
        if source.config.get('superseded_by'):
            raise CortexError('already_superseded', link(successor(store, source).target), category='routing')
        if store.db.execute(
            """SELECT 1 FROM deliveries WHERE source_session=?
               AND json_extract(request,'$.lead_handoff')=1
               AND (state NOT IN ('delivery_failed','resolved','delivered')
                    OR json_extract(request,'$.thread_bound')=1)""",
            (source.session_id,),
        ).fetchone():
            raise CortexError('lead_handoff_pending', category='routing')
        binding = ({'channel_binding': {'target': asdict(template.target), 'workspace': template.workspace}}
                   if channel_binding else {'template_session': template.session_id})
        if hide_handoff_brief:
            binding['hide_handoff_brief'] = True
        return store.submit_output(source.session_id, key, target,
                                  (Part('markdown', text=brief),), mode='c2c',
                                  request={'destination': 'new_thread', 'title': title, 'lead_handoff': True,
                                           'source_turn_id': source_turn_id, 'caller_service': caller_service, 'stage': stage,
                                           **binding, 'model_choice': choice})


def allow_handoff_root(delivery, request, target, config, live):
    """Only the neutral same-channel root may be displayed, never the C2C payload."""
    from azimuthd.core.policy.routes.route_view import configured_field_access
    from azimuthd.core.edge.ports.platform_registry import supports

    source = delivery['source_target']
    return (request.get('lead_handoff') and request.get('destination') == 'new_thread'
            and request.get('task_authority_id')
            and supports(target.platform, 'lead_handoff')
            and (target.platform, target.channel) == (source['platform'], source['channel'])
            and all(configured_field_access(cfg) != 'public' for cfg in (config, live))
            and not any(cfg.get('hidden_c2c') for cfg in (config, live)))
