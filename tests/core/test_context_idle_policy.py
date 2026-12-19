"""Portable idle defaults, configuration and the installed-plugin contract."""
from dataclasses import replace

import pytest

from azimuthd.core.cognition.projection.context_rebuild import policy
from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.core.capabilities.plugins import plugin_registry


@pytest.mark.parametrize('harness,model,provider,family,seconds', [
    ('codex', 'gpt-example', None, 'openai', 21600),
    ('codex', 'o3', None, 'openai', 21600),
    ('agy', 'gpt-example', 'openai', 'openai', 21600),
    ('codex', 'gpt-example', 'custom', None, None),
    ('agy', 'gpt-oss', None, None, None),
    ('dsh', 'deepseek-chat', None, 'deepseek', 86400),
    ('agy', 'gemini-3.8-flash', None, 'gemini-flash', 300),
    ('agy', 'unknown', None, None, None),
])
def test_portable_idle_defaults(harness, model, provider, family, seconds):
    session = Session('s', Target('cli', 'local'), '.', harness, config={
        'model': model, 'provider': provider, 'plugins_enabled': False})
    assert policy(session) == (family, seconds, True)
    if family:
        configured = replace(session, config={**session.config, 'context_rebuild': {
            'enabled': False, 'idle_seconds': {family: 123}}})
        assert policy(configured) == (family, 123, False)


def test_plugin_receives_prior_context_and_configuration_wins(monkeypatch):
    seen = []
    def idle(session, *, context_input_tokens=None):
        seen.append((session, context_input_tokens))
        return 'custom', 600 if context_input_tokens is None else 900
    monkeypatch.setattr(plugin_registry, 'enabled', lambda config: (
        plugin_registry.Plugin(hooks={'context_idle_policy': idle}),))
    session = Session('s', Target('cli', 'local'), '.', 'mock', config={})
    assert policy(session) == ('custom', 600, True)
    assert policy(session, context_input_tokens=42) == ('custom', 900, True)
    configured = replace(session, config={'context_rebuild': {
        'enabled': False, 'idle_seconds': {'custom': 123}}})
    assert policy(configured, context_input_tokens=42) == ('custom', 123, False)
    assert seen == [(session, None), (session, 42), (configured, 42)]
