"""Canvas publication uses the current Slack workspace's native links."""
from contextlib import nullcontext

import pytest

from azimuthd.surfaces.slack.product.automation import thread_goal_canvas as canvas
from azimuthd.surfaces.slack.product.automation.thread_goals import Store
from azimuthd.surfaces.slack.product.ops.slack_actions import ActionError


class Slack:
    def __init__(self, site, team, *, native):
        self.origin = f'https://{site}.slack.com'
        self.team = team
        self.native = native
        self.markdown = ''

    def require(self, *scopes):
        pass

    def resolve(self, channel):
        return {'name': 'demo', 'is_private': True, 'is_member': True}

    def call(self, method, *, api_method=None, json=None, **kw):
        if method == 'auth_test':
            return {'team_id': self.team, 'url': self.origin + '/'}
        if method == 'chat_getPermalink':
            if self.native:
                return {'permalink': self.origin + '/archives/C1/p1200?native=1'}
            raise ActionError('message_not_found')
        if method == 'files_info':
            return {'file': {'permalink': self.origin + '/docs/native'} if self.native else {}}
        if method == 'conversations_members':
            return {'members': ['U1', 'B1']}
        if api_method == 'canvases.create':
            return {'canvas_id': 'F1'}
        if api_method == 'canvases.getContent':
            return {'content': self.markdown}
        if api_method == 'canvases.edit':
            self.markdown += json['changes'][0]['document_content']['markdown']
            return {}
        if api_method == 'canvases.sections.lookup':
            return {'sections': [{'id': 'entry' if 'section_types' in json['criteria'] else 'control'}]}
        raise AssertionError((method, api_method))


@pytest.mark.parametrize('site,team,native', [('example-north', 'T1', True), ('example-south', 'T2', False)])
def test_create_and_backfill_workspace_links(tmp_path, monkeypatch, site, team, native):
    monkeypatch.setattr(canvas, 'require_service_user', lambda *_: None)
    monkeypatch.setattr(canvas.Canvas, 'lock', lambda *_: nullcontext())
    cfg = {'team_id': team, 'owner_user_id': 'U1', 'bot_user_id': 'B1'}
    api = Slack(site, team, native=native)
    store = Store(tmp_path/'goals.json')
    key = team + ':C1:1.200'
    task = {'sender': 'U1', 'event_id': 'E1'}
    goal = canvas.ensure_entry(cfg, store, key, task, api=api, base=tmp_path/'journal')
    assert goal['thread_url'] == api.origin + '/archives/C1/p1200' + ('?native=1' if native else '')
    assert goal['thread_url'] in api.markdown
    expected = api.origin + ('/docs/native' if native else f'/docs/{team}/F1')
    assert goal['canvas_url'] == expected
    store.mutate(key, lambda row: {**row, 'canvas_url': None})
    assert canvas.ensure_entry(cfg, store, key, task, api=api)['canvas_url'] == expected


def test_unknown_workspace_must_not_guess():
    api = Slack('example-other', 'T2', native=False)
    with pytest.raises(ValueError, match='workspace identity mismatch'):
        canvas.canvas_url(api, 'T1', 'F1')
