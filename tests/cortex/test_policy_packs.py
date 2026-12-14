from itertools import product
from pathlib import Path

import pytest

from azimuthd.core.instructions.policy_packs import (
    IDS, inherited_selection, list_policy_packs, prompt_selection, resolve_policy_packs, render_policy_packs,
)
from azimuthd.core.instruction_admission import validate_manifest_path


def test_pack_admission_manifest_for_distribution():
    root = Path(__file__).resolve().parents[2] / 'src/azimuthd/core/instructions/packs'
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
    from azimuthd.core.instructions.policy_packs import LEGACY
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
    from azimuthd.core.contracts import Session, Target
    from azimuthd.core.instruction_sources import refresh_base
    from azimuthd.core.prompts import build_plan_sync
    from azimuthd.harnesses.common import static_system_prompt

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
