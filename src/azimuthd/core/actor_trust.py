"""Forward-only lineage from host admission metadata, not conversation text."""


C2C_PROVENANCES = ('owner', 'collaborator', 'service', 'unverified')


def service_lineage(service):
    return ('service:' + service if isinstance(service, str) and service
            and all(c.isascii() and (c.isalnum() or c in '._-') for c in service) else 'external')


def direct_owner(session, actor, context):
    if not actor or context.get('actor_role') not in (None, 'owner'):
        return False
    from .platform_registry import activate
    surface = activate(session.target.platform)
    if surface and surface.owner_matches:
        return bool(surface.owner_matches(session.config, actor))
    return actor == session.config.get('owner_user_id')


def stamp(session, kind, actor, context, *, db=None):
    if session.config.get('public') or session.config.get('semi_public'):
        return 'external', False
    if kind == 'user':
        owner = direct_owner(session, actor, context)
        return ('owner' if owner else 'external'), owner
    if kind == 'c2c':
        provenance = context.get('c2c_provenance')
        if provenance == 'service':
            service = context.get('caller_service')
            if delivery_id := context.get('delivery_id'):
                row = db.execute("""SELECT source_session, json_extract(request,'$.caller_service'),
                    json_extract(request,'$.c2c_provenance') FROM deliveries WHERE delivery_id=? AND mode='c2c'""",
                                 (delivery_id,)).fetchone() if db is not None else None
                if not row or tuple(row) != (context.get('source_session'), service, 'service'):
                    return 'external', False
            elif context.get('source_session') != 'companion:' + str(service):
                return 'external', False
            return service_lineage(service), False
        return ('owner' if provenance == 'owner' and not context.get('caller_service')
                else 'external'), False
    # Runtime continuations may preserve a bound lineage but never establish one.
    if kind in {'automatic', 'delivery_recovery', 'wakeup'}:
        return None, False
    return 'external', False


def merge(previous, incoming):
    if incoming is None:
        return previous
    if previous is None or previous == incoming:
        return incoming
    return 'external'


def session_lineage(store, session_id):
    row = store.db.execute('''SELECT trust_lineage,
        json_extract(data,'$.config.public'),json_extract(data,'$.config.semi_public')
        FROM sessions WHERE session_id=?''', (session_id,)).fetchone()
    if row is None or row[1] or row[2]:
        return 'external'
    return row[0]


def turn_lineage(store, session_id, turn_id):
    row = store.db.execute('SELECT trust_lineage FROM turns WHERE turn_id=? AND session_id=?',
                           (turn_id, session_id)).fetchone()
    return merge(row[0], session_lineage(store, session_id)) if row and row[0] else 'external'


def classify_c2c_provenance_detail(store, source_session_id, *, source_turn_id=None,
                                   caller_service=None, system_notice=None, max_depth=None, as_of=None,
                                   current_only=False):
    if caller_service and source_session_id == 'companion:' + caller_service:
        lineage = service_lineage(caller_service)
    else:
        lineage = (turn_lineage(store, source_session_id, source_turn_id)
                   if source_turn_id else session_lineage(store, source_session_id))
    role = ('owner' if lineage == 'owner' else 'service' if (lineage or '').startswith('service:')
            else 'collaborator' if lineage == 'external' else 'unverified')
    return role, None, 0


def classify_c2c_provenance(store, source_session_id, **kwargs):
    return classify_c2c_provenance_detail(store, source_session_id, **kwargs)[0]


def delivery_provenance(store, source_session_id, request, *, as_of=None):
    return classify_c2c_provenance(store, source_session_id,
                                  source_turn_id=request.get('source_turn_id'),
                                  caller_service=request.get('caller_service'))


def integration_turn_authority(store, session, turn_id):
    lineage = turn_lineage(store, session.session_id, turn_id)
    from .grants import allows
    if lineage == 'owner':
        return lineage if allows(store, session.session_id, turn_id, 'integration') else None
    if lineage.startswith('service:'):
        if allows(store, session.session_id, turn_id, 'integration', required=True):
            return lineage
    return None


def owner_integration_turn(store, session, turn_id):
    return integration_turn_authority(store, session, turn_id) == 'owner'


def legacy_c2c_reader(db):
    # Legacy unstamped envelopes cannot recover trust by inspecting old routes.
    return lambda ctx, created: 'unverified'


def identity(actor, owner_user_id, *, human):
    """Nonhuman workflow inputs are neither owner nor collaborator."""
    return {
        'owner_user_id': owner_user_id,
        'actor_role': (('owner' if actor == owner_user_id else 'collaborator')
                       if human and actor else None),
    }


def is_owner_input(actor, owner_user_id, context):
    """Match a persisted Slack actor against host identity, including legacy rows."""
    return (bool(owner_user_id) and actor == owner_user_id
            and context.get('owner_user_id') in (None, owner_user_id)
            and context.get('actor_role') in (None, 'owner'))


def collaborator_input(session, item):
    if item.kind == 'c2c':
        return item.source_context.get('c2c_provenance') == 'collaborator'
    from .platform_registry import activate
    target = item.target or session.target
    surface = activate(target.platform)
    return bool(surface and surface.collaborator_input and surface.collaborator_input(session, item))


def admitted_thread_starter(store, target):
    from .platform_registry import activate
    surface = activate(target.platform)
    return surface.admitted_thread_starter(store, target) if surface and surface.admitted_thread_starter else None


def may_interrupt(store, session, actor, turn_id, *, verified_starter=None):
    from .platform_registry import activate
    surface = activate(session.target.platform)
    return bool(surface and surface.may_interrupt and
                surface.may_interrupt(store, session, actor, turn_id, verified_starter=verified_starter))
