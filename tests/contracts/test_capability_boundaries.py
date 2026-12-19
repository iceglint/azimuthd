"""Three access domains share decisions at entry and actual attempt boundaries."""
from dataclasses import replace

import pytest

from azimuthd.core.authority.grant import Audience, FileSystem, Network, TurnGrant
from azimuthd.core.edge.ports.contracts import Session, Target, InputBox, InputItem, Part, TurnResult, CortexError
from azimuthd.core.edge.ports.harness_registry import HarnessRegistration, assess_capabilities, require_session_capabilities
from azimuthd.harnesses import FallbackHarness


@pytest.mark.parametrize('access', tuple(Audience))
@pytest.mark.parametrize('native', [None, 'reused-native'])
async def test_attempt_and_reuse_never_submit_missing_required_feature(monkeypatch, access, native):
    from azimuthd.core.edge.ports import harness_registry
    calls = []
    class Executor:
        async def run(self, session, box, emit):
            calls.append(session)
            return TurnResult()
        async def close(self):
            pass
    def capabilities(spec, level):
        return {'hard_sandbox': True, 'secret_isolated': True, 'semi_public_context': True, 'mcp': False}
    monkeypatch.setattr(harness_registry, 'get', lambda _: HarnessRegistration(Executor, capabilities=capabilities))
    grant = (TurnGrant(audience=access, fs=FileSystem('host_unrestricted'), network=Network('direct'))
             if access == Audience.PRIVATE else TurnGrant(audience=access))
    session = Session('s',Target('mock','room'),'/tmp','legacy',native,
                      {'turn_grant': grant.to_dict(),
                       'fallback_harnesses': [], 'required_features': ['mcp']})
    harness = FallbackHarness(session, factories={'legacy': Executor})
    box = InputBox('box','turn','s',(InputItem('input','user','queue',(Part('text',text='hello'),)),))
    async def emit(event):
        pass
    with pytest.raises(CortexError) as error:
        await harness.run(session, box, emit)
    assert error.value.code == 'harness_capability_denied'
    assert error.value.detail == 'mcp_unsupported'
    assert calls == []


@pytest.mark.parametrize('harness', ['codex', 'agy', 'dsh'])
def test_verified_semi_public_persistent_paths_remain_available(harness):
    decision = assess_capabilities({'harness': harness, 'sandbox': 'danger-full-access'}, 'semi_public')
    assert decision.status == 'support'


def test_legacy_unknown_and_invalid_effort(monkeypatch):
    from azimuthd.core.edge.ports import harness_registry
    legacy = HarnessRegistration(lambda: None)
    monkeypatch.setattr(harness_registry, 'get', lambda _: legacy)
    session = Session('s',Target('mock','room'),'/tmp','old',None,{})
    assert require_session_capabilities(session).status == 'unknown'
    for audience in Audience:
        # A restricted admitted turn cannot run an undeclared adapter even in private.
        restricted = replace(session, config={'turn_grant': TurnGrant(audience=audience).to_dict()})
        with pytest.raises(CortexError) as error:
            require_session_capabilities(restricted)
        assert error.value.code == 'harness_capability_denied'
        assert error.value.detail == 'harness_capabilities_undeclared'
    monkeypatch.undo()
    assert assess_capabilities({'harness':'codex','effort':'invalid'},'private').status == 'deny'


@pytest.mark.parametrize('scope', ['session', 'channel'])
async def test_model_precheck_uses_prospective_backend_config(tmp_path, scope):
    from azimuthd.core.edge.ports.contracts import IngressContext, SetModelChoice
    from azimuthd.core.host.composition.control_actions import ControlExecutor
    from azimuthd.core.host.composition.ledger import Store
    from route_test_support import install_routes
    store = Store(tmp_path/'core.db')
    actor = '24680'
    store.plugin_config = {'providers': {'qq': {'owner_user_id': actor}}}
    target = Target('qq', '12345')
    session = Session('s', target, str(tmp_path), config={
        'access': 'semi_public', 'model': 'code-model', 'effort': 'invalid',
        'harnesses': {'codex': {'effort': 'invalid'}, 'agy': {'sandbox': 'workspace-write'}}})
    store.put_session(session)
    install_routes(store, tmp_path, qq={'12345': {'access': 'semi_public', 'workspace': str(tmp_path)}},
                   defaults={'qq': {'model': 'codex/code-model'}})
    choice = {'backend': 'agy', 'model': 'gemini-model'}
    executor = ControlExecutor(store, catalog=lambda _: ({'gemini-model': choice}, []),
                               context=IngressContext(source_key='qq:12345:101', actor=actor))
    try:
        result = await executor.execute(SetModelChoice(target=target, scope=scope, choice=choice))
        assert result.ok
        if scope == 'session':
            changed = store.session('s')
            assert changed.harness == 'agy' and 'effort' not in changed.config
            assert changed.config['sandbox'] == 'workspace-write'
    finally:
        store.close()


@pytest.mark.parametrize('native_options', ['missing', 'unsupported', 'unconfirmed'])
async def test_dsh_native_negotiation_cannot_silently_drop_requested_effort(tmp_path, native_options, monkeypatch):
    from azimuthd.harnesses.dsh.dsh_driver import DshDriver, DshError
    driver = DshDriver(cwd=tmp_path, effort='high', env={})
    option = {'id': 'reasoning_effort', 'currentValue': 'low',
              'options': [{'value': 'low'}, {'value': 'high'}]}
    if native_options == 'unsupported':
        option['options'] = [{'value': 'low'}]
    result = {'configOptions': [] if native_options == 'missing' else [option]}
    async def request(*args, **kwargs):
        return result
    monkeypatch.setattr(driver, '_request', request)
    with pytest.raises(DshError) as error:
        await driver._negotiate_effort(result, 'native')
    assert error.value.code == 'unsupported_effort'
