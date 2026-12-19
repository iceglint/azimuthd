"""Isolation-only tests for the Stage 2A × 2B and distribution seams."""
from types import SimpleNamespace

import httpx
import pytest

from azimuthd.core import __version__
from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.edge.ports.contracts import Part, Session, Target, TurnResult
from azimuthd.core.custody.outbox import Delivery, Egress
from azimuthd.core.capabilities.plugins.extensions import ExtensionError
from azimuthd.core.authority.grants.files import atomic_write_json
from azimuthd.core.policy.routes.live_policy import LivePolicy, PolicyWriter
from azimuthd.core.authority.grants.managed_identity import make_lease
from azimuthd.core.host.composition.route_bindings import RouteTable
from azimuthd.core.host.composition.ledger import Store


@pytest.mark.asyncio
async def test_managed_qq_add_revoked_at_route_commit(tmp_path, monkeypatch):
    from azimuthd.surfaces.qq.product import task_controls
    from azimuthd.surfaces.qq.product.bindings import build_session

    routes = tmp_path / 'routes.json'
    root = {'state_dir': str(tmp_path), 'providers': {'qq': {'owner_user_id': '99', 'bot_user_id': '98'}}}
    capabilities = ['qq.groups', 'qq.groups.create']
    route = {'access': 'private', 'qq_thread_mode': 'direct',
             'managed_capabilities': {'owner': capabilities}}
    atomic_write_json(routes, {'schema_version': 3, 'model_roles': {'default': 'codex/default'},
                              'platforms': {'qq': {'groups': {'11': route}}}})
    store = Store(tmp_path / 'core.sqlite3')
    table = RouteTable(routes, store=store, root=root)
    policy = LivePolicy(tmp_path / 'policy.json')
    writer = PolicyWriter(policy, store.db)
    grant = {'qq:11': {'capabilities': {'owner': {'99': capabilities}}}}
    writer.publish(grant, expected_version=0)
    app = create_app(store, Delivery(store, {}, live_policy=policy), route_table=table, run_delivery=False)
    monkeypatch.setattr('azimuthd.surfaces.qq.product.adapter.discover_routes', lambda _: {'12': {'group_name': '文档小组'}})
    checks = []
    async def check(_root, current):
        checks.append(current['group_id'])
        return 'mounted'
    monkeypatch.setattr('azimuthd.surfaces.qq.product.group_routes.check_runtime', check)

    def turn(index, text):
        from azimuthd.core.authority.task_authority import grant_for
        from azimuthd.surfaces.qq.product.configuration import parse_route
        current = table.qq_group('11')
        session = build_session(store, current, parse_route(current, root), root, request_key=f'qq:11:{index}')
        item = store.ingest(session.session_id, f'qq:11:{index}', [Part('text', text=text)],
                            target=session.target, actor='99', source_context={'source_message_id': str(index)})
        box = store.take_box(session.session_id)
        store.consumed(box.turn_id, [item])
        signed = grant_for(store, session, turn_id=box.turn_id)
        assert (signed.managed_origin, signed.managed_subject) == ('owner', '99')
        assert signed.allowed_actions == frozenset(capabilities) and not signed.allows('host_ops')
        identity = make_lease(store, session, box.turn_id)
        return box, {'X-Azimuth-Task': store.issue_lease(
            session.session_id, box.turn_id, context={'origin_lease': identity.encode()})}

    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://fixture') as client:
            async def op(name, payload=None):
                return await client.post('/v1/operation', headers=headers,
                                         json={'operation': name, 'payload': payload or {}})

            draft_turn, headers = turn(1, '请添加文档小组')
            catalog = await op('catalog')
            assert catalog.status_code == 200, catalog.text
            preview = {'action': 'add-group', 'group_name': '文档小组'}
            assert (await client.post('/v1/qq/groups/preview', headers=headers,
                                      json=preview)).status_code == 403
            response = await op('qq.groups.preview', preview)
            assert response.status_code == 200, (response.text, catalog.text)
            assert {x['operation'] for x in catalog.json()['operations']} >= {
                'qq.groups.list', 'qq.groups.preview', 'qq.groups.apply'}, catalog.text
            draft = response.json()
            Egress(store).finish(draft_turn.turn_id, TurnResult(disposition='no_reply'))
            _, headers = turn(2, draft['confirmation_phrase'])
            before = routes.read_bytes()
            original = task_controls.edit_routes
            def revoke_then_edit(path, config, callback):
                writer.publish({}, expected_version=1)
                return original(path, config, callback)
            monkeypatch.setattr(task_controls, 'edit_routes', revoke_then_edit)
            payload = {'preview_id': draft['preview_id']}
            assert (await op('qq.groups.apply', payload)).status_code == 403
            assert routes.read_bytes() == before and not checks and table.qq_group('12') is None
            writer.publish(grant, expected_version=2)
            monkeypatch.setattr(task_controls, 'edit_routes', original)
            response = await op('qq.groups.apply', payload)
            assert response.status_code == 200, response.text
            assert table.qq_group('12')['name'] == '文档小组' and checks == ['12']
    finally:
        store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('state', ['public', 'bound', 'missing', 'mismatch'])
async def test_distribution_extension_matrix(tmp_path, monkeypatch, state):
    from azimuthd.surfaces.qq.product.domains import SourceDomain
    from azimuthd.surfaces.qq.product.context import synchronous_sections
    from azimuthd.surfaces.slack.product.audio.integration import _report_audio_incident

    monkeypatch.syspath_prepend(str(tmp_path))
    (tmp_path / 'sample_stage3a_hooks.py').write_text(f"""
CORE_VERSION = {(__version__ if state != 'mismatch' else '0.0.1')!r}
events = []
def source_work(domain): return 'registered-source'
def sections(session, **kwargs): return ['live-section']
def audio_enabled(): return True
def report(*args, **kw): events.append((args, kw))
""")
    name = 'missing_stage3a_module' if state == 'missing' else 'sample_stage3a_hooks'
    manifest = {} if state == 'public' else {
        k: {'module': name, 'version': __version__} for k in ('qq.source', 'qq.context', 'slack.incidents')}
    config = {'extensions': manifest}
    core = Store(tmp_path / 'core.sqlite3')
    session = Session('qq:11', Target('qq', '11'), str(tmp_path), config=config)
    args = (SimpleNamespace(core=core, root=config), 'demo',
            SimpleNamespace(schedule_poll_interval_seconds=1, pr_workflow=None))
    audit = []
    ledger = SimpleNamespace(db=core.db, audit=lambda *x: audit.append(x))
    monkeypatch.setattr('azimuthd.surfaces.slack.product.runtime_paths.RUNTIME_ROOT', tmp_path)
    try:
        await _report_audio_incident(config, ledger, {'event_id': 'fake'}, 'f', {'error': 'fake'}, 'test')
        if state in {'missing', 'mismatch'}:
            domain = SourceDomain(*args)
            assert domain.source_work is None and domain.source_error.startswith('qq.source:')
            assert domain.schedules is not None
            with pytest.raises(ExtensionError, match='qq.context'):
                synchronous_sections(session)
            assert audit == [('audio.incident_intake_error', {'event_id': 'fake', 'file_id': 'f',
                                                            'error': 'ExtensionError', 'component': 'slack.incidents'})]
            assert SourceDomain(SimpleNamespace(core=core, root={}), *args[1:]).source_work is None
        else:
            assert not audit
            assert SourceDomain(*args).source_work == ('registered-source' if state == 'bound' else None)
            assert synchronous_sections(session) == (['live-section'] if state == 'bound' else [])
            if state == 'bound':
                import sample_stage3a_hooks
                assert sample_stage3a_hooks.events[0][0][0] == 'slack-audio-ingestion'
    finally:
        core.close()
        import sys
        sys.modules.pop('sample_stage3a_hooks', None)
