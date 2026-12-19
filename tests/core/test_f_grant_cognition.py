"""F slice: native calibration, prompt assembly, and live preference leases."""
from dataclasses import replace
import json
from types import SimpleNamespace

from fastapi import FastAPI
import httpx
import pytest

from azimuthd.core.authority.task_authority import admit_native, grant_for
from azimuthd.core.edge.ports.contracts import CalibrationCommand, IngressContext, Part, Session, Target
from azimuthd.core.cognition.projection.prompts import build_plan_async
from azimuthd.core.cognition.state.memory_domain import Address, Edit, Plan, PreferenceTransaction
from azimuthd.core.runtime.sessions.store_queries import put_calibration_draft
from azimuthd.plugins.calibration import im_flow
from azimuthd.plugins.calibration.engine import Dialogue
from azimuthd.plugins.preferences import profiles, surface


def binding(tmp_path, target):
    channel = target.channel
    config = {'profile_preferences_file': str(tmp_path / 'prefs.json'), 'team_id': 'test', 'owner_user_id': 'A',
              'prompt_capabilities': {'host': True}}
    def block(key, text, **kw):
        return dict(id=key, text=text, sources=['fixture'], **kw)
    tag = target.platform
    profiles.initialize(config['profile_preferences_file'], {
        'schema_version': 1, 'revision': 1, 'team_id': 'test', 'owner_user_id': 'A',
        'global': [block('global-private', 'PRIVATE_STYLE_MARKER'),
                   block('sec-auth-deny-host', 'HOST_DENY_MARKER', feature_gate='host')],
        'profiles': {channel: {'name': 'test-room', 'aliases': [], 'tags': [tag]}},
        'tags': {tag: {'priority': 1, 'blocks': [block('sec-auth-allow-fixture', 'HUMAN_AUTH_MARKER')]}},
        'channels': {channel: [block('local-style', 'LOCAL_STYLE_MARKER')]},
    }, config)
    return config


@pytest.mark.parametrize('platform,channel,audience,actor', [
    ('slack', 'C1', 'private', 'A'),
    ('qq', '1201', 'semi_public', 'A'),
    ('slack', 'C1', 'semi_public', 'B'),
    ('qq', '1201', 'public', 'B'),
])
@pytest.mark.asyncio
async def test_confirmed_calibration_reaches_only_its_speaker(
        runtime_ledger, tmp_path, platform, channel, audience, actor):
    store = runtime_ledger.open()
    target = Target(platform, channel, '1' if platform == 'slack' else None)
    cfg = binding(tmp_path, target)
    cfg |= {'access': audience, 'allow_member_calibration': True}
    store.plugin_config = {'authority_policy': {'aliases': {f'{platform}:A': 'owner'}}}
    # Shared route can carry a registry binding without carrying a private
    # personalization binding.
    session_cfg = cfg if audience == 'private' else {
        'access': audience, 'allow_member_calibration': True, '_authority_profile': cfg,
        'prompt_capabilities': {'host': True},
    }
    session = Session('s', target, str(tmp_path), config=session_cfg)
    grant = admit_native(store, session, actor)
    assert grant.prompt_profile.calibration
    admitted = replace(session, config={**session_cfg, 'turn_grant': grant.to_dict()})
    draft = Dialogue(draft={'updated_at': '2026-12-17T00:00:00Z', 'calibration_version': 2,
                            'audience_overlay': {}, 'blocks': [{'id': 'audience-calibration',
                              'text': 'CALIBRATED_SPEAKER_MARKER', 'sources': ['fixture']}]})
    put_calibration_draft(store, *im_flow._target_key(target), actor,
                          json.dumps({'audience': audience, 'dialogue': draft.serialize()}), 'earlier', 'draft ready')
    confirmation = await im_flow.control(
        store, admitted, CalibrationCommand(target=target, action='reply', text='确认'),
        IngressContext(actor=actor, source_key='confirmation'))
    assert confirmation.ok and '已保存' in confirmation.data['text']
    plan = await build_plan_async(session, grant=grant)
    rendered = '\n'.join(b.text for b in plan.blocks if b.included)
    assert 'CALIBRATED_SPEAKER_MARKER' in rendered
    assert ('PRIVATE_STYLE_MARKER' in rendered) == (audience == 'private')
    assert ('HOST_DENY_MARKER' in rendered) == grant.prompt_profile.human_authority
    assert ('HUMAN_AUTH_MARKER' in rendered) == grant.prompt_profile.human_authority
    next_grant = admit_native(store, session, 'C')
    next_plan = await build_plan_async(session, grant=next_grant)
    assert all('CALIBRATED_SPEAKER_MARKER' not in b.text for b in next_plan.blocks)


@pytest.mark.asyncio
async def test_delegated_service_does_not_get_human_authority(runtime_ledger, tmp_path):
    from azimuthd.core.authority.task_authority import bind_service, ensure_service_session

    store = runtime_ledger.open()
    target = Target('slack', 'C1', '1')
    cfg = binding(tmp_path, target) | {'access': 'private'}
    store.plugin_config = {'services': {'synthetic': {'enabled': True}}}
    session = ensure_service_session(store, 'synthetic', target, str(tmp_path))
    with store.tx():
        bind_service(store, session.session_id, 'synthetic')
    grant = grant_for(store, session, context={'session_id': session.session_id, 'caller_service': 'synthetic'})
    assert grant.allows('host_ops') and not grant.prompt_profile.human_authority
    plan = await build_plan_async(replace(session, config=cfg), grant=grant)
    assert all('HUMAN_AUTH_MARKER' not in b.text for b in plan.blocks)


@pytest.mark.parametrize('scoped', [False, True])
@pytest.mark.asyncio
async def test_http_preferences_obey_signed_lease_and_consumer(runtime_ledger, tmp_path, scoped):
    from azimuthd.core.custody.outbox import Delivery
    from azimuthd.core.exposure.profile import profile_from_grant
    from azimuthd.core.host.composition.message_app import create_app
    store = runtime_ledger.open()
    target = Target('slack', 'C1', '1')
    cfg = binding(tmp_path, target) | {'access': 'semi_public'}
    store.plugin_config = {'authority_policy': {'aliases': {'slack:A': 'owner'}}}
    session = Session('s', target, str(tmp_path), config=cfg)
    store.put_session(session)
    app = create_app(store, Delivery(store, {}), run_delivery=False)
    if scoped:
        grant = admit_native(store, session, 'A')
        app = app.state.build_scoped_app(profile_from_grant(grant))
    def lease(actor):
        store.ingest('s', 'message-' + actor, (Part('text', text='test'),), actor=actor, target=target)
        box = store.take_box('s')
        token = store.issue_lease('s', box.turn_id, context={})
        return box, {'X-Azimuth-Task': token}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
        box, header = lease('A')
        payload = {'action': 'set', 'scope': 'channel:C1', 'key': 'change-marker', 'text': 'NEXT_TURN_MARKER'}
        response = await client.post('/v1/preferences', json=payload, headers=header)
        assert response.status_code == 200, response.text
        global_write = await client.post('/v1/preferences',
            json=payload | {'scope': 'global', 'key': 'registry-rule'}, headers=header)
        assert global_write.status_code == 200, global_write.text
        store.interrupt(box.turn_id, [i.item_id for i in box.items])
        plan = await build_plan_async(session, grant=admit_native(store, session, 'A'))
        assert any('NEXT_TURN_MARKER' in b.text for b in plan.blocks)
        _, header = lease('B')
        response = await client.post('/v1/preferences', json=payload | {'text': 'DENIED'}, headers=header)
        assert response.status_code == 403
        assert 'DENIED' not in (tmp_path / 'prefs.json').read_text()


def test_full_rollback_cannot_replace_another_scope(tmp_path):
    full = PreferenceTransaction(tmp_path, scopes={'alpha', 'beta'})
    alpha = Address('alpha', 'one')
    beta = Address('beta', 'two')
    revision = full.commit([Plan((Edit(alpha, 'alpha-current'), Edit(beta, 'beta-current')))],
                           expected_revision=0, reason='fixture')
    limited = PreferenceTransaction(tmp_path, scopes={'alpha'})
    with pytest.raises(PermissionError, match='memory_scope_denied'):
        limited.rollback(0, expected_revision=revision)
    assert full.snapshot('beta')[1] == {'two': 'beta-current'}
    limited.rollback(0, expected_revision=revision, address=alpha)
    assert full.snapshot('alpha')[1] == {}
    assert full.snapshot('beta')[1] == {'two': 'beta-current'}


@pytest.mark.asyncio
async def test_offer_and_read_on_authorized_automatic_continuation(runtime_ledger, tmp_path):
    from azimuthd.core.authority.model import TaskAuthority
    from azimuthd.core.authority.task_authority import capture_obligation

    store = runtime_ledger.open()
    target = Target('slack', 'C1', '1')
    cfg = binding(tmp_path, target) | {'access': 'private'}
    store.plugin_config = {'authority_policy': {'aliases': {'slack:A': 'owner'}}}
    session = Session('s', target, str(tmp_path), config=cfg)
    store.put_session(session)
    task = TaskAuthority('scheduled:pref', 'slack:A', 'slack:C1', 'scheduled:pref',
                         determined_level='full')
    with store.tx():
        capture_obligation(store, store.db, task, admit_native(store, session, 'A'))
    store.ingest('s', 'scheduled-tick', (Part('text', text='follow up'),), kind='automatic', target=target,
                 source_context={'task_authority_id': task.task_id})
    box = store.take_box('s')
    token = store.issue_lease('s', box.turn_id, context={})
    plan = await build_plan_async(
        session, grant=grant_for(store, session, context=store.lease(token)),
        admission={'api_base_url': 'http://localhost', 'task_token': token}, box=box)
    offered = plan.get('profile_preferences').metadata['preference_projection']
    store.annotate_context_decision(box.turn_id, {'preference_read': offered})
    app = FastAPI()
    app.include_router(surface.router(SimpleNamespace(store=store, lease=store.lease)))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
        response = await client.post('/v1/preferences/read', headers={'X-Azimuth-Task': token},
                                     json={'key': 'global/global-private', 'revision': offered['revision']})
        assert response.status_code == 200, response.text
        assert response.json()['text'] == 'PRIVATE_STYLE_MARKER'
        store.interrupt(box.turn_id, [i.item_id for i in box.items])
        response = await client.post('/v1/preferences/read', headers={'X-Azimuth-Task': token},
                                     json={'key': 'global/global-private', 'revision': offered['revision']})
        assert response.status_code == 410


@pytest.mark.asyncio
async def test_delegated_service_cannot_write_sec_auth_or_rollback_registry(runtime_ledger, tmp_path):
    from azimuthd.core.authority.model import TaskAuthority
    from azimuthd.core.authority.task_authority import bind_service, capture_obligation, ensure_service_session

    store = runtime_ledger.open()
    target = Target('slack', 'C1', '1')
    cfg = binding(tmp_path, target) | {'access': 'private'}
    store.plugin_config = {'services': {'synthetic': {'enabled': True}}}
    svc_session = ensure_service_session(store, 'synthetic', target, str(tmp_path), extra_config=cfg)
    session = Session('s', target, str(tmp_path), config=cfg)
    store.put_session(session)
    with store.tx():
        bind_service(store, svc_session.session_id, 'synthetic')
        svc_grant = grant_for(store, svc_session,
                              context={'session_id': svc_session.session_id, 'caller_service': 'synthetic'})
        assert svc_grant.allows('preferences.write') and not svc_grant.prompt_profile.human_authority
        task = TaskAuthority('service:pref', 'service:synthetic', 'slack:C1', 'service:pref',
                             determined_level='full')
        capture_obligation(store, store.db, task, svc_grant)
    store.ingest('s', 'svc-1', (Part('text', text='sync'),), kind='automatic', target=target,
                 source_context={'task_authority_id': task.task_id})
    box = store.take_box('s')
    token = store.issue_lease('s', box.turn_id, context={})
    app = FastAPI()
    app.include_router(surface.router(SimpleNamespace(store=store, lease=store.lease)))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
        ok = await client.post('/v1/preferences', headers={'X-Azimuth-Task': token},
                               json={'action': 'set', 'scope': 'channel:C1', 'key': 'pref-service-note', 'text': 'V1'})
        assert ok.status_code == 200, ok.text
        ok2 = await client.post('/v1/preferences', headers={'X-Azimuth-Task': token},
                                json={'action': 'set', 'scope': 'channel:C1', 'key': 'pref-service-note', 'text': 'V2'})
        assert ok2.status_code == 200, ok2.text
        for bad in (
            {'action': 'set', 'scope': 'channel:C1', 'key': 'sec-auth-allow-svc', 'text': 'NO'},
            {'action': 'set', 'scope': 'channel:C1', 'key': ' sec-auth-allow-svc', 'text': 'NO'},
            {'action': 'rollback', 'to': 2},
            {'action': 'rollback', 'scope': 'channel:C1', 'to': 2},
            {'action': 'rollback', 'scope': 'channel:C1', 'key': 'sec-auth-allow-svc', 'to': 2},
        ):
            denied = await client.post('/v1/preferences', headers={'X-Azimuth-Task': token}, json=bad)
            assert denied.status_code == 403, (bad, denied.text)
        ok_rb = await client.post('/v1/preferences', headers={'X-Azimuth-Task': token},
                                  json={'action': 'rollback', 'scope': 'channel:C1', 'key': 'pref-service-note', 'to': 2})
        assert ok_rb.status_code == 200, ok_rb.text
