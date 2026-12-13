"""Baton 2C offline equivalence probe against the pre-Surface query semantics."""
import json

import pytest

from cortex.platform_registry import PlatformAdapter, register
from cortex.route_view import RouteView, compile_routes
from cortex.routes import RouteTable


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
        keys = ('policy_packs', 'context_profile', 'turn_diff', 'announce_tool_reuse')
        if platform == 'slack':
            keys += ('public', 'semi_public', 'allow_member_calibration', 'dreaming_point_reads')
        result = {}
        for source in reversed(sources):
            if isinstance(source, dict):
                result.update({key: source[key] for key in keys if key in source})
        if platform in ('qq', 'slack'):
            key = 'groups' if platform == 'qq' else 'channels'
            explicit = self.data[platform].get(key, {}).get(str(channel), {})
            if sources[0] and 'preferred_agy_account' in explicit:
                result['preferred_agy_account'] = explicit['preferred_agy_account']
        for flag in ('public', 'semi_public', 'announce_tool_reuse', 'allow_member_calibration', 'dreaming_point_reads'):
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
            for key in ('context_profile', 'public', 'semi_public', 'observation', 'ephemeral'):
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
                    'bad-flag': {'workspace': str(tmp_path), 'public': 'invalid'}}},
                'qq': {'groups': {'123': {'access': 'private', 'workspace': str(tmp_path / 'qq')}}},
                'panel': {'routes': {'document': {'workspace': str(tmp_path / 'document'), 'policy_packs': []}}}}}


def test_route_view_equivalence_reload_and_isolation(tmp_path, monkeypatch):
    from cortex import platform_registry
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
        for platform, targets in {'slack': ['enabled', 'blocked', 'account', 'missing', 'missing-excluded', 'bad-flag'],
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
        first.surfaces['slack'].entries['enabled'].policy['public'] = True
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
