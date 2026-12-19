from itertools import product
from pathlib import Path

import pytest

from azimuthd.core.cognition.projection.instructions.policy_packs import (
    IDS, inherited_selection, list_policy_packs, prompt_selection, resolve_policy_packs, render_policy_packs,
)
from azimuthd.core.cognition.projection.instruction_admission import validate_manifest_path


def test_pack_admission_manifest_for_distribution():
    root = Path(__file__).resolve().parents[2] / 'src/azimuthd/core/cognition/projection/instructions/packs'
    assert validate_manifest_path(root, root / 'admission.json')['status'] == 'valid'
    assert [pack.id for pack in list_policy_packs()] == list(IDS)
    for key, locale in product(IDS, ('en', 'zh')):
        file = root / (key + ('.zh' if locale == 'zh' else '') + '.md')
        assert render_policy_packs([key], locale) == file.read_text().strip()


@pytest.mark.parametrize('role,audience,dev,shared,multi', list(product(
    ('solo', 'lead', 'worker', 'review'), ('private', 'public', 'semi_public'), (False, True),
    (False, True), (False, True))))
def test_automatic_matrix(role, audience, dev, shared, multi):
    gates = {name for name, enabled in [('dev', dev), ('public-groups', shared), ('multi-agent', multi)] if enabled}
    ids, locale = prompt_selection({}, False, [], 'en', audience=audience, capabilities=gates, role=role)
    expected = ['general']
    if dev:
        expected.append('developer')
    if multi:
        expected += ['role-lead', 'role-worker'] if role == 'solo' else ['role-' + role]
    if shared:
        expected += ['public-group-ops' if audience == 'private' else 'public-group-runtime']
    assert ids == expected and locale == 'en'


def test_legacy_selection_preserves_locale_and_respects_final_gate():
    from azimuthd.core.cognition.projection.instructions.policy_packs import LEGACY
    layers = [{'scope': 'global', 'blocks': [
        {'id': 'policy-pack-selection', 'text': 'zh: ' + ' '.join(LEGACY)},
    ]}]
    locale, old_ids = inherited_selection(layers)
    assert prompt_selection({}, False, old_ids, locale) == (['general'], 'zh')
    assert prompt_selection({}, False, old_ids, locale, audience='public') == (['general'], 'en')
    assert prompt_selection({'policy_packs': 'none'}, False, old_ids, locale) == ([], 'zh')
    assert prompt_selection({'policy_packs': {'disable': ['execution-closure', 'delivery-readability']}},
                            False, [], 'en', capabilities={'dev', 'multi-agent'}) == (['general', 'developer'], 'en')
    assert resolve_policy_packs({'policy_packs': ['constraint-hierarchy']}) == [
        'general', 'developer', 'role-review', 'public-group-runtime', 'public-group-ops']
    with pytest.raises(ValueError):
        resolve_policy_packs({'policy_packs': ['unknown']})
    assert prompt_selection({'policy_packs': ['unknown']}, False, [], 'en') == (['general'], 'en')


@pytest.mark.parametrize('driver', ['codex', 'agy', 'claude', 'dsh', 'opencode'])
def test_codex_file_stays_in_its_own_transport(tmp_path, driver):
    import json
    from azimuthd.core.edge.ports.contracts import Session, Target
    from azimuthd.core.cognition.projection.instruction_sources import refresh_base
    from azimuthd.core.cognition.projection.prompts import build_plan_sync
    from azimuthd.harnesses.common.common import static_system_prompt

    base = tmp_path / 'base.md'
    base.write_text('CODEX ONLY\n' * 3500)
    cfg_path = tmp_path / 'base.json'
    cfg_path.write_text(json.dumps({'base_instructions_file': str(base), 'team_id': 'T', 'owner_user_id': 'U'}))
    s = Session('s', Target('slack', 'C1'), str(tmp_path), driver, config={
        'codex_home': str(tmp_path), 'base_instructions_config': str(cfg_path),
        'base_instructions': base.read_text(), 'team_id': 'T', 'owner_user_id': 'U',
    })
    plan = build_plan_sync(refresh_base(s))
    assert plan.get('base_instructions').included is (driver == 'codex')
    assert 'CODEX ONLY' not in plan.render_context()
    assert ('CODEX ONLY' in static_system_prompt(s)) is (driver == 'codex')
    assert plan.get('policy_packs').role == 'user'


def test_route_refresh_merges_capabilities_and_resolves_roles(tmp_path):
    import json
    import pytest
    from dataclasses import replace
    from azimuthd.core.custody.outbox.lead_handoff import restore_historical_lead
    from azimuthd.core.edge.ports.platform_registry import activate
    from azimuthd.core.cognition.projection.prompts import effective_role
    from azimuthd.core.policy.routes.routes import RouteTable, validate_routes_payload
    from azimuthd.core.cognition.projection.instructions.policy_packs import capability_facts, sync_prompt_policy

    activate('slack')
    activate('qq')
    payload = {
        'schema_version': 3,
        'defaults': {'prompt_capabilities': {'dev': True},
                     'slack': {'prompt_capabilities': {'cloud-gpu': True}, 'default_session_role': 'lead'}},
        'platforms': {'slack': {'channels': {'C1': {'workspace': str(tmp_path),
                         'prompt_capabilities': {'dev': False, 'shared_management': True}}}}}
    }
    for bad in (None, 'worker', 0, {}, []):
        with pytest.raises(ValueError, match='default_session_role'):
            validate_routes_payload({**payload, 'defaults': {'slack': {'default_session_role': bad}}})
    routes = tmp_path / 'routes.json'
    routes.write_text(json.dumps(payload))
    table = RouteTable(routes)
    assert table.session_policy('slack', 'C1')['prompt_capabilities'] == {
        'dev': False, 'cloud-gpu': True, 'shared_management': True,
    }
    from azimuthd.core.authority.grant import Audience, TurnGrant
    from azimuthd.core.edge.ports.contracts import Session, Target

    host = TurnGrant(Audience.PRIVATE, allowed_actions={'host_ops'}, target_fields={'slack:C1'})
    member = TurnGrant(Audience.PRIVATE, target_fields={'slack:C1'})
    before = Session('s', Target('slack', 'C1', '1.0'), str(tmp_path),
                     config={'prompt_capabilities': {'dev': True, 'host': True}, 'turn_grant': host.to_dict()})
    session = sync_prompt_policy(before, table)
    assert effective_role(session) == 'lead'
    assert capability_facts(session) == {'multi-agent', 'host', 'cloud-gpu'}
    assert capability_facts(replace(session, config={**session.config, 'turn_grant': member.to_dict()})) == {'multi-agent', 'cloud-gpu'}
    child = replace(session, config={**session.config, 'c2c_parent_session_id': 'parent'})
    assert effective_role(child) == 'worker'
    assert effective_role(replace(child, session_role='solo')) == 'solo'
    for audience in ('public', 'semi_public', 'isolated_context'):
        config = {**session.config}
        if audience == 'isolated_context':
            config['isolated_context'] = True
        else:
            config.update(access=audience, turn_grant=TurnGrant(Audience(audience)).to_dict())
        limited = replace(session, config=config)
        assert effective_role(limited) is None
        assert restore_historical_lead(limited, lambda _: True) == limited
    assert restore_historical_lead(before, lambda _: True).session_role == 'lead'
    qq = replace(session, target=Target('qq', '123'), session_role='lead')
    assert 'multi-agent' not in capability_facts(qq)
    payload['defaults']['slack'].pop('default_session_role')
    routes.write_text(json.dumps(payload))
    assert table.reload(force=True)
    assert effective_role(sync_prompt_policy(session, table)) is None
