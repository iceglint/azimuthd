"""Platform-neutral projections and dispatch choices for Surface clients."""


def work_thread(project, *, parallel=False, multi_stage=False, explore=False, fresh_review=False):
    """Fields for an existing send client, not a second scheduler or a role grant.

    Only coordinated fan-out needs a transient lead. Independent work calls
    this separately. A review starts fresh; the author thread is not forked.
    """
    if not project:
        raise ValueError('missing_project')
    mission = not fresh_review and (parallel or multi_stage)
    fields = dict(mode='c2c', destination='new_thread', mission_id=project,
                  session_role='mission' if mission else 'worker')
    if fresh_review:
        fields['role'] = 'review'
    if explore:
        fields['explore'] = True
    elif fresh_review:
        fields['execution_phase'] = 'review'
    elif mission:
        fields['execution_phase'] = 'coordinate'
    else:
        fields['execution_phase'] = 'execute'
    return fields


def project_feed(project, *, batch_digest=False):
    """Optional standing display subscription; never a blocking wait.

    Register on the intended audience's own session. Only a verifier's
    explicit delivered milestone participates; settled is not verification.
    """
    if not batch_digest:
        return None
    if not project:
        raise ValueError('missing_project')
    return dict(type='mission.milestone', source='run_progress', subject=project,
                filters={'status': 'delivered'}, sink='surface_display', coalesce='merge')


def alignment_view(related, *, board=(), facts=(), private=False):
    """Combine authorized related-session results with local board/memo overlays.

    The shared view never consumes caller text or repository coordinates.
    Clients supply assessed (card, verdict) pairs, not raw source files.
    """
    tracks = []
    for session in related['sessions']:
        slot = session.get('run_progress') or {}
        track = {'active': bool(session.get('active_turn')), 'version': slot.get('version')}
        if private:
            track.update(role=session.get('session_role'), phase=slot.get('phase') or session.get('execution_phase'),
                         summary=slot.get('summary'), updated_at=slot.get('updated_at'))
        tracks.append(track)
    view = {'tracks': tracks}
    if private:
        view['board'] = list(board)
        view['facts'] = [dict(key=card.key, status=result['status'],
                              **({'fact': card.fact} if result['status'] == 'fresh' else {}))
                         for card, result in facts]
    return view
