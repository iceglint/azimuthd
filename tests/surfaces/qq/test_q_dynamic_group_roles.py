"""Actual QQ ingress and authoritative OneBot role lookup; no live transport."""
from contextlib import closing
import json
import time

import httpx
import pytest

from azimuthd.core.authority.task_authority import grant_for, transfer_steer_compatible
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.policy.routes.routes import RouteTable
from azimuthd.surfaces.qq.product.bindings import resolved_route
from azimuthd.surfaces.qq.product.configuration import parse_route
from azimuthd.surfaces.qq.source.ingress import QQIngress
from azimuthd.surfaces.qq.source.role_facts import ROLE_FACT
from route_test_support import route_config


@pytest.mark.asyncio
async def test_authoritative_qq_group_owner_bound_to_original_admission(config, tmp_path, monkeypatch):
    route, _, root = route_config(config, tmp_path, public=True, agent='codex')
    group = route['group_id']
    route.update(access='public', qq_public_reply_reuse_seconds=0, qq_public_unquoted_reuse_seconds=0)
    route['configuration']['napcat_base_url'] = 'http://127.0.0.1:9709'
    routes = tmp_path / 'routes.json'
    routes.write_text(json.dumps({'schema_version': 2, 'qq': {'groups': {group: route}}}))
    seen, member_roles = [], {101: 'owner', 202: 'member'}
    client = httpx.AsyncClient

    def respond(req):
        assert req.url == 'http://127.0.0.1:9709/get_group_member_info'
        body = json.loads(req.content)
        assert body['no_cache'] is True and body['group_id'] == int(group)
        actor = body['user_id']
        seen.append(actor)
        if actor == 303:
            raise httpx.ReadTimeout('isolated response unavailable', request=req)
        if actor == 404:
            actor = 101  # A mismatched response must not lend the real owner's role.
        return httpx.Response(200, json={'status': 'ok', 'retcode': 0, 'data': {
            'group_id': int(group), 'user_id': actor, 'role': member_roles[actor]}})

    monkeypatch.setattr(httpx, 'AsyncClient', lambda *a, **kw: client(*a, **kw, transport=httpx.MockTransport(respond)))
    with closing(Store(root["db_path"])) as store:
        table = RouteTable(routes, store=store, root=root)
        route = resolved_route(table, group)
        ingress = QQIngress(store, route=route, config=parse_route(route, root), root=root, prepare_immediately=False)

        async def receive(mid, actor, presented_role, *, into=None):
            forged = {'actor': str(actor), 'field': f'qq:{group}', 'source_key': f'qq:{group}:{mid}',
                      'roles': ['group_owner'], 'checked_at': time.time()}
            item = await ingress.receive({'group_id': group, 'message_id': mid, 'sender_id': str(actor),
                'text': f'request {mid}', 'metadata': {'sender_role': presented_role, ROLE_FACT: forged},
                ROLE_FACT: forged}, session=into, mode='steer' if into else None)
            assert item
            row = store.db.execute('SELECT * FROM inbox WHERE item_id=?', (item,)).fetchone()
            return row, json.loads(row['source_context'])

        row, ctx = await receive('11', 101, 'member')
        assert (ctx[ROLE_FACT]['actor'], ctx[ROLE_FACT]['field'], ctx[ROLE_FACT]['source_key']) == (
            '101', f'qq:{group}', f'qq:{group}:11')
        assert ctx[ROLE_FACT]['roles'] == ['group_owner']
        box = store.take_box(row['session_id'])
        session = store.session(row['session_id'])
        owner = grant_for(store, session, turn_id=box.turn_id)
        assert owner.allows('qq.governance') and not owner.allows('host_ops')
        assert owner.prompt_profile.actor == 'qq:101'

        for mid, actor in [('12',202), ('13',303), ('14',404)]:
            ordinary, ctx = await receive(mid, actor, 'owner')
            assert 'group_owner' not in ctx.get(ROLE_FACT, {}).get('roles', ())
            other = store.take_box(ordinary['session_id'])
            grant = grant_for(store, store.session(ordinary['session_id']), turn_id=other.turn_id)
            assert not grant.allows('qq.governance')
        # The next message from the same account must recheck OneBot rather
        # than borrow the verified role from its running conversation.
        member_roles[101] = 'member'
        now_member, _ = await receive('15', 101, 'owner', into=session)
        assert not transfer_steer_compatible(store, session, box.turn_id, now_member)
        assert seen == [101, 202, 303, 404, 101]


@pytest.mark.asyncio
async def test_normalized_group_model_rebinding_respects_public_and_hidden_sessions(config, tmp_path):
    from azimuthd.core.edge.ports.contracts import Session, Target
    from azimuthd.surfaces.qq.product.bindings import sync_group_dialogues

    route, _, root = route_config(config, tmp_path, public=False, agent='codex')
    gid = route['group_id']
    route['access'] = 'semi_public'
    routes = tmp_path / 'routes.json'
    routes.write_text(json.dumps({'schema_version': 2, 'qq': {'groups': {gid: route}}}))
    with closing(Store(root['db_path'])) as store:
        table = RouteTable(routes, store=store, root=root)
        effective = resolved_route(table, gid)
        assert effective['access'] == 'semi_public' and effective['scope'] == 'private'
        assert 'semi_public' not in effective and 'public' not in effective

        def session(thread=None, *, access='semi_public', hidden=False):
            key = f'qq:{gid}' if thread is None else f'qq:{gid}:s:{thread}'
            current = Session(key, Target('qq', gid, thread), route['workspace'], 'codex',
                              config={'access': access, 'hidden_c2c': hidden, 'model': 'old-model'})
            store.put_session(current)
            return current

        root_session = session()
        shared = session('shared')
        public = session('public', access='public')
        hidden = session('hidden', hidden=True)
        assert sync_group_dialogues(store, root_session, {'backend': 'codex', 'model': 'new-model'})
        assert store.session(shared.session_id).config['model'] == 'new-model'
        assert store.session(public.session_id).config['model'] == 'old-model'
        assert store.session(hidden.session_id).config['model'] == 'old-model'
