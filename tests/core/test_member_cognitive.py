from types import SimpleNamespace
from threading import Event
import json

import pytest

from azimuthd.core.edge.ports.contracts import AuthorInput, Part, Session, Target
from azimuthd.core.cognition.state.cognitive_store import CognitiveStore
from azimuthd.core.policy.routes.live_policy import LivePolicy
from azimuthd.core.authority.grants.managed_identity import make_lease
from azimuthd.core.authority.grants.managed_actions import ManagedActions
from azimuthd.core.cognition.state.member_cognitive import reconcile, shared_axes
from azimuthd.core.cognition.state.member_preferences import MemberAxisSpec, MemberPreferenceBinding, member_operations
from azimuthd.core.host.composition.ledger import Store
from azimuthd.tools.history import conversation, event, writer


def test_current_author_evidence_and_qa_settlement(tmp_path):
    ledger = CognitiveStore(tmp_path)
    ledger.initialize()
    db_path = tmp_path / 'core.sqlite3'
    core = Store(db_path)
    target = Target('qq', 'room')
    name = 'member_preferences.set'
    session = Session('s', target, str(tmp_path), config={
        'access': 'semi_public', 'managed_capabilities': {'collaborator': [name]},
    })
    core.put_session(session)
    item = core.ingest('s', 'qq:room:1', (Part('text', text='quoted! brief'),),
                       kind='user', actor='me', target=target, author_input=AuthorInput('brief', 'quoted!'))
    box = core.take_box('s')
    core.consumed(box.turn_id, [item])
    policy_path = tmp_path / 'policy.json'
    policy_path.write_text(json.dumps({'version': 1, 'groups': {
        'qq:room': {'capabilities': {'collaborator': {'me': [name], 'other': [name]}}}
    }}))
    actions = ManagedActions(core, LivePolicy(policy_path), SimpleNamespace(wake=Event()))
    def request_ctx(turn):
        grant_ceiling = make_lease(core, session, turn)
        token = core.issue_lease('s', turn, context={'origin_lease': grant_ceiling.encode()})
        return core.lease(token)

    row = request_ctx(box.turn_id)
    axes = (MemberAxisSpec('length', {'type': 'string', 'enum': ['brief', 'long']}),)
    binding = MemberPreferenceBinding(None, 'room', axes, tmp_path, trust_tier='semi_public')
    operations = member_operations(binding)
    payload = {'axis': 'length', 'source_item_id': item, 'quote': 'brief',
               'expected_revision': 0, 'value': 'brief'}
    with pytest.raises(PermissionError):
        actions.invoke(row, session, name, {**payload, 'quote': 'quoted!'}, operations)
    assert actions.invoke(row, session, name, payload, operations)['revision'] == 1
    assert shared_axes(tmp_path, [('qq:room','me')], axes, tier='semi_public') == []
    core.db.execute("UPDATE inbox SET state='completed' WHERE item_id=?", (item,))
    core.db.execute("UPDATE turns SET state='completed' WHERE turn_id=?", (box.turn_id,))
    other = core.ingest('s', 'qq:room:2', (Part('text', text='brief'),), kind='user',
                        actor='other', target=target, author_input=AuthorInput('brief'))
    next_box = core.take_box('s')
    core.consumed(next_box.turn_id, [other])
    with pytest.raises(PermissionError, match='member_author_evidence_required'):
        actions.invoke(request_ctx(next_box.turn_id), session, name, payload, operations)
    with pytest.raises(PermissionError):
        actions.invoke(row, session, name, payload, operations)
    qa_path = tmp_path / 'qa.sqlite3'
    with writer(qa_path) as qa:
        conversation(qa, 's', origin='core_im', source_kind='qq', channel_id='room', trust_scope='restricted')
        event(qa, 's', f'inbox:{item}', 'user', 'quoted! brief', 1, actor='me')
    assert reconcile(tmp_path, db_path, qa_path) == {'verified': 1, 'quarantined': 0}
    assert shared_axes(tmp_path, [('qq:room','me')], axes, tier='semi_public') == [
        {'axis': 'length', 'situation': '', 'status': 'confirmed', 'value': 'brief'}]
    with ledger.connect() as db:
        assert db.execute('SELECT status FROM member_evidence').fetchone()[0] == 'verified'
        own = json.loads(db.execute('SELECT record FROM member_self').fetchone()[0])
        assert own['value'] == 'brief'
    core.close()
