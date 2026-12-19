"""A native channel switch is not a grant to write arbitrary model choices."""
from contextlib import closing
from dataclasses import replace

import pytest

from azimuthd.core.authority.task_authority import admit_native
from azimuthd.core.edge.ports.contracts import (
    CortexError, IngressContext, ModelCommand, SetModelChoice, SpawnSession, Target,
)
from azimuthd.core.host.composition.control_actions import ControlExecutor
from azimuthd.core.host.composition.ledger import Store
from azimuthd.surfaces.qq.product.bindings import build_session
from route_test_support import install_routes, route_config


@pytest.mark.asyncio
async def test_native_channel_model_grant_rechecked_after_discovery(config, tmp_path):
    route, cfg, root = route_config(config, tmp_path)
    gid = route['group_id']
    route['channel_model_switch'] = True
    with closing(Store(root['db_path'])) as store:
        store.plugin_config = {'qq_owner_user_id': '74022'}
        routes = install_routes(store, tmp_path, qq={gid: {**route, 'access': 'public'}},
                                defaults={'qq': {'model': 'agy/gemini-4-hydrogen-high'}})
        session = build_session(store, route, cfg, root, request_key='control')
        context = IngressContext(source_key='native', actor='74022')
        grant = admit_native(store, session, context.actor)
        assert grant.allows('control.model.channel', 'qq:' + gid)
        assert not grant.allows('control.model')
        before = routes.path.read_bytes()
        selected = {'backend': 'agy', 'model': 'gemini-4-neon-xhigh'}
        command = ModelCommand(target=session.target, session_id=session.session_id,
                               argument='4nxh', scope='channel')
        reads = []

        async def revoke(current):
            reads.append(current.session_id)
            store.plugin_config = {'qq_owner_user_id': '74021'}
            return {selected['model']: selected}, []

        executor = ControlExecutor(store, context=context, catalog=revoke)
        direct = SetModelChoice(target=session.target, session_id=session.session_id,
                                scope='channel', choice=selected)
        for request in (direct, replace(direct, choice=None, reset=True),
                        replace(command, scope='session'),
                        SpawnSession(target=session.target, base_session_id=session.session_id,
                                     model_override=selected, new_session_id='other')):
            assert (await executor.execute(request)).code == 'control_forbidden'
        with pytest.raises(CortexError, match='session_target_mismatch'):
            await executor.execute(replace(command, target=Target('qq', '74024')))
        assert not reads
        assert (await executor.execute(command)).code == 'control_forbidden'
        assert reads == [session.session_id]
        assert routes.path.read_bytes() == before
        assert store.session(session.session_id).config['model'] != selected['model']
        assert not store.db.execute("SELECT 1 FROM sessions WHERE session_id='other'").fetchone()
