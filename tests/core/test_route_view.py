"""Baton 2C offline equivalence probe against the pre-Surface query semantics."""
import json
from types import SimpleNamespace

import pytest

from azimuthd.core.edge.ports.platform_registry import PlatformAdapter, register
from azimuthd.core.policy.routes.route_view import RouteView, compile_routes
from azimuthd.core.host.composition.route_bindings import RouteTable
from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.core.policy.routes.routes import validate_routes_payload


class LegacyQueries:
    """Frozen reference for 412a5c6 route/session/context query behavior."""
    def __init__(self, data):
        self.data = data

    def route(self, platform, channel):
        key = {'slack': 'channels', 'qq': 'groups'}.get(platform, 'routes')
        section = self.data['platforms'].get(platform, {})
        entries = section.get(key) or {}
        entry = entries.get(str(channel))
        if entry is not None:
            return dict(entry) if entry.get('enabled', True) else None
        default = section.get('default_workspace') if platform == 'slack' else None
        return dict(default) if isinstance(default, dict) else None

    def session_policy(self, platform, channel):
        defaults = self.data.get('defaults') or {}
        sources = (self.route(platform, channel) or {}, defaults.get(platform) or {}, defaults)
        keys = ('policy_packs', 'context_profile', 'turn_diff', 'announce_tool_reuse', 'access')
        if platform == 'slack':
            keys += ('allow_member_calibration', 'dreaming_point_reads')
        result = {}
        for source in reversed(sources):
            if isinstance(source, dict):
                result.update({key: source[key] for key in keys if key in source})
        if platform in ('qq', 'slack'):
            key = 'groups' if platform == 'qq' else 'channels'
            explicit = self.data[platform].get(key, {}).get(str(channel), {})
            if sources[0] and 'preferred_agy_account' in explicit:
                result['preferred_agy_account'] = explicit['preferred_agy_account']
        for flag in ('announce_tool_reuse', 'allow_member_calibration', 'dreaming_point_reads'):
            if flag in result and type(result[flag]) is not bool:
                raise ValueError(f'{flag} must be boolean')
        return result

    def context_policy(self, platform, channel):
        if platform != 'slack':
            return {}
        section = self.data['slack']
        entry = section['channels'].get(str(channel), section.get('default_workspace')) or {}
        defaults = self.data.get('defaults') or {}
        policy, settings = {}, {}
        for source in (defaults, defaults.get('slack') or {}, entry):
            if isinstance(source.get('context_rebuild'), dict):
                settings.update(source['context_rebuild'])
            for key in ('context_profile', 'access', 'observation', 'ephemeral'):
                if key in source:
                    policy[key] = source[key]
        return {**policy, 'settings': settings, 'disabled': not entry.get('enabled', True),
                'excluded': str(channel) in section.get('context_rebuild_excluded_channels', [])}


def result(call):
    try:
        return call()
    except ValueError as exc:
        return type(exc), str(exc)


def fixture(tmp_path):
    return {'schema_version': 3,
            'defaults': {'policy_packs': ['base'], 'announce_tool_reuse': True,
                         'slack': {'preferred_agy_account': 'primary', 'public': True,
                                   'context_rebuild': {'enabled': True, 'idle_tokens': 123}}},
            'platforms': {'slack': {
                'default_workspace': {'workspace': str(tmp_path), 'preferred_agy_account': 'primary'},
                'context_rebuild_excluded_channels': ['blocked', 'missing-excluded'],
                'channels': {
                    'enabled': {'workspace': str(tmp_path), 'public': False, 'policy_packs': [],
                                'announce_tool_reuse': False},
                    'blocked': {'workspace': str(tmp_path), 'enabled': False, 'public': False,
                                'context_rebuild': {'enabled': False}},
                    'account': {'workspace': str(tmp_path), 'preferred_agy_account': 'secondary'},
                    'inherited': {'workspace': str(tmp_path)}}},
                'qq': {'groups': {'123': {'access': 'private', 'workspace': str(tmp_path / 'qq')}}},
                'panel': {'routes': {'document': {'workspace': str(tmp_path / 'document'), 'policy_packs': []}}}}}


def test_route_view_equivalence_reload_and_isolation(tmp_path, monkeypatch):
    from azimuthd.core.edge.ports import platform_registry
    monkeypatch.setattr(platform_registry, '_registry', dict(platform_registry._registry))
    register(PlatformAdapter('panel', compile_routes=lambda section, defaults:
                             compile_routes(section, defaults, 'panel')))
    path = tmp_path / 'routes.json'
    raw = fixture(tmp_path)
    path.write_text(json.dumps(raw))
    table = RouteTable(path, root={'data_dir': str(tmp_path)})

    def compare():
        legacy = LegacyQueries(table.data)
        view = table._view
        for platform, targets in {'slack': ['enabled', 'blocked', 'account', 'missing', 'missing-excluded', 'inherited'],
                                  'qq': ['123', '456'], 'panel': ['document', 'missing']}.items():
            for target in targets:
                for query in ('route', 'session_policy', 'context_policy'):
                    assert result(lambda: getattr(view, query)(platform, target)) == result(
                        lambda: getattr(legacy, query)(platform, target)), (platform, target, query)
        return view

    first = compare()
    assert first.session_policy('slack', 'enabled')['policy_packs'] == []
    assert 'preferred_agy_account' not in first.session_policy('slack', 'missing')
    assert first.context_policy('slack', 'blocked')['disabled']
    assert first.context_policy('slack', 'missing-excluded')['excluded']
    assert table.slack_channel('blocked') is None
    assert table.slack_channel('blocked', enabled_only=False)['enabled'] is False
    assert table.slack_channel('missing') == first.route('slack', 'missing')
    assert 'missing-excluded' not in table.entries('slack', enabled_only=False)
    with pytest.raises(TypeError):
        first.surfaces['slack'].entries['enabled'].policy['access'] = 'public'
    copy = first.route('slack', 'enabled')
    copy['policy_packs'].append('mutation')
    assert first.route('slack', 'enabled')['policy_packs'] == []
    path.write_text('{broken')
    assert not table.reload(force=True)
    assert table._view is first
    assert table.last_error
    compare()
    raw['platforms']['slack']['channels']['enabled']['enabled'] = False
    path.write_text(json.dumps(raw))
    assert table.reload(force=True)
    assert table._view is not first
    assert table._view.route('slack', 'enabled') is None
    assert table._view.context_policy('slack', 'enabled')['disabled']
    compare()
    assert json.loads(path.read_text()) == raw


def test_invalid_initial_routes_keep_error_behavior(tmp_path):
    path = tmp_path / 'routes.json'
    path.write_text('{broken')
    with pytest.raises(json.JSONDecodeError):
        RouteTable(path)
    data = fixture(tmp_path)
    data['platforms']['slack']['channels']['enabled']['public'] = 'invalid'
    path.write_text(json.dumps(data))
    with pytest.raises(ValueError, match='public must be boolean'):
        RouteTable(path)


@pytest.mark.parametrize('invalid', ['unknown', True, [], {}])
def test_audience_schema_rejects_invalid_values(tmp_path, invalid):
    with pytest.raises(ValueError, match='channel_audience'):
        validate_routes_payload({'slack': {'channels': {'C1': {
            'workspace': str(tmp_path), 'channel_audience': invalid}}}})


@pytest.mark.asyncio
@pytest.mark.parametrize('platform,cfg,request_body,hidden', [
    ('slack', {}, {}, False),
    ('slack', {'access': 'public'}, {}, True),
    ('slack', {'access': 'semi_public'}, {}, True),
    ('slack', {'hidden_c2c': True}, {}, True),
    ('slack', {'access': 'semi_public'}, {'wake': 'next_turn', 'display': True}, True),
    ('slack', {}, {'wake': 'next_turn', 'display': True}, False),
    ('slack', {'access': 'semi_public'}, {'authority': {'origin': {'subject': 'legacy'}}}, True),
    ('slack', {}, {'guard_buffered': True}, True),
    ('qq', {'qq_thread_mode': 'coordinator'}, {}, True),
])
async def test_private_audience_never_overrides_hard_hide_boundaries(platform, cfg, request_body, hidden):
    from azimuthd.core.custody.outbox import Delivery

    target = Target(platform, 'C1' if platform == 'slack' else '12345')
    session = SimpleNamespace(config={'access': 'private', **cfg})
    route = {'channel_audience': 'private', 'access': 'private'}
    delivery = Delivery(SimpleNamespace(event_route_table=SimpleNamespace(route=lambda *_: route)), {})
    record = {'mode': 'c2c', 'request': json.dumps(request_body), 'target_item': None}
    assert await delivery._should_hide_c2c_push(record, target, None, session) is hidden
    route['channel_audience'] = 'shared'
    session.config['channel_audience'] = 'private'  # stale session is not a live route override
    assert await delivery._should_hide_c2c_push(record, target, None, session)


@pytest.mark.parametrize("heading", [" ## 冷卡", "  ## Cold Card", "   ## Fact Locations",
                                      "    ## Cold Card", "## Notes / Cold Card", "**冷卡**"])
def test_cold_profile_sections_never_fall_back_to_hot_text(heading):
    from azimuthd.surfaces.qq.gateway.protocol.profile_store import split_profile_layers

    layers = split_profile_layers("legacy preamble\n" + heading + "\nsecret material\n")
    assert layers.is_layered
    assert layers.hot_card == "legacy preamble"
    assert split_profile_layers("legacy without section markers /foo/").hot_card.endswith("/foo/")


def test_c2c_relations_require_explicit_field_expansion_and_never_target_public():
    from azimuthd.core.authority.field_policy import FieldPolicy
    from azimuthd.core.policy.routes.route_view import relation_targets

    endpoints = [('slack', 'src', {}), ('slack', 'one', {}), ('qq', 'two', {}),
                 ('qq', 'public', {'access': 'public'})]
    view = SimpleNamespace(effective_targets=lambda: endpoints)
    policy = FieldPolicy(field_aliases={'slack:one': 'field:sibling', 'qq:two': 'field:sibling',
                                      'qq:public': 'field:sibling'})
    edge = {'from': 'slack:src', 'to': 'slack:one'}
    doc = {'c2c_relations': {'edges': [edge]}}
    assert relation_targets(doc, view, 'slack:src', policy) == {'slack:one'}
    assert relation_targets(doc, view, 'slack:one', policy) == set()
    edge.update(to='field:sibling', bidirectional=True)
    assert relation_targets(doc, view, 'slack:src', policy) == {'slack:one', 'qq:two'}
    assert relation_targets(doc, view, 'qq:two', policy) == {'slack:src'}
    assert relation_targets({}, view, 'qq:two', policy) is None


def test_public_route_rejects_management_surface_even_if_exposure_says_it_is_allowed(tmp_path):
    data = {'platforms': {'slack': {'channels': {'CSEED': {
        'workspace': str(tmp_path), 'access': 'public',
        'exposure': {'allowed_management_fields': ['slack:CWORK']},
    }}}}}
    with pytest.raises(ValueError, match='invalid exposure configuration'):
        validate_routes_payload(data)
