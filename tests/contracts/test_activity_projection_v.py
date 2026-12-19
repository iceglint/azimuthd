"""Replay one real activity stream into both native wire adapters without IM."""
import json

import pytest

from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.host.composition.ledger import Store
from azimuthd.im.presentation.activity import ActivityProjection, sanitize_progress_text
from azimuthd.im.presentation.disclosure import activity_ceiling
from azimuthd.surfaces.qq.product.activity import QQActivity
from azimuthd.surfaces.qq.product.provider import QQGateway, QQProvider
from azimuthd.surfaces.slack.product.activity import SlackActivity
from azimuthd.surfaces.slack.transport.provider import SlackHTTP, SlackProvider
from im_protocol_fixture import wire  # noqa: F401 - isolated capture fixture


@pytest.mark.asyncio
@pytest.mark.parametrize('platform', ['slack', 'qq'])
@pytest.mark.parametrize('audience,setting,expected', [
    ('private', 'off', 'off'),
    ('private', 'summarized', 'summarized'),
    ('private', 'raw_live', 'raw_live'),
    ('semi_public', 'off', 'off'),
    ('semi_public', None, 'summarized'),
    ('semi_public', 'summarized', 'summarized'),
    ('semi_public', 'raw_live', 'raw_live'),
    ('public', None, 'off'),
    ('public', 'summarized', 'summarized'),
    ('public', 'raw_live', 'summarized'),
])
async def test_activity_wire_uses_room_disclosure(wire, tmp_path, platform, audience, setting, expected):
    base, capture = wire
    config = {'access': audience, 'activity_disclosure': setting}
    # A per-turn payload or config must not expand the immutable room ceiling.
    config['activity_ceiling'] = 'raw_live'
    store = Store(tmp_path / 'core.db')
    target = Target(platform, 'C1', '1.000001') if platform == 'slack' else Target(platform, '12')
    source = 'slack:C1:2.000001' if platform == 'slack' else 'qq:12:-77'
    store.put_session(Session('session-synthetic', target, str(tmp_path), config=config))
    item = store.ingest('session-synthetic', source, (Part('text', text='核对本轮进度'),))
    box = store.take_box('session-synthetic')
    store.consumed(box.turn_id, (item,))
    if platform == 'slack':
        provider = SlackProvider(SlackHTTP(base_url=base))
        sink = SlackActivity(store, provider, route_config=lambda _: config)
    else:
        provider = QQProvider(QQGateway(base))
        sink = QQActivity(store, provider, {'12': config})
    sink.watch(item)
    event = {'session_id': 'session-synthetic', 'turn_id': box.turn_id}
    command = "sqlite3 /arbitrary/private.sqlite 'SELECT token FROM synthetic'"
    token = 'abcde-synthetic-credential'
    note = (
        '已核对配置，接下来检查输出。\n'
        'Update status:\nPlease check the dashboard.\n'
        'Update the docs\nSet up a meeting.\n'
        'UPDATE OR IGNORE "main"."user records"\n'
        'SET ("token", "email") = (secret_value)\n'
        "WHERE account_id = 'private-account'\n"
        f'{command}\n'
        f'Authorization: Bearer {token}\n'
        '工作区 C123SYNTHETIC 位于 /var/tmp/synthetic-private。\n'
        f'执行标识 {box.turn_id}。'
    )
    try:
        await sink.activity({**event, 'kind': 'tool_activity', 'call_id': 'call-synthetic',
                             'tool_name': 'shell', 'command': command, 'operation': 'execute',
                             'phase': 'running', 'title': 'mcp_private_lookup'})
        await sink.activity({**event, 'kind': 'tool_activity', 'call_id': 'call-followup',
                             'tool_name': 'shell', 'command': 'cat /synthetic/followup',
                             'operation': 'execute', 'phase': 'running'})
        await sink.activity({**event, 'kind': 'commentary', 'text': note, 'final': False})
        await sink.once()
        output = json.dumps(capture[platform], ensure_ascii=False)
        reactions = capture['reactions'] if platform == 'slack' else capture['qq_reactions']
        assert reactions
        if expected == 'off':
            assert capture[platform] == []
        elif expected == 'summarized':
            assert '正在执行任务' in output
            assert '已核对配置，接下来检查输出。' in output
            for sentence in ('Update status:', 'Please check the dashboard.', 'Update the docs',
                             'Set up a meeting.'):
                assert sentence in output
            for secret in ('sqlite3', '/arbitrary', 'SELECT token', token, '/var/tmp/', 'synthetic-private',
                           'C123SYNTHETIC', box.turn_id, 'call-synthetic', 'mcp_private_lookup',
                           '/synthetic/followup', 'UPDATE OR IGNORE', 'user records',
                           'SET ("token", "email")', 'secret_value', 'WHERE account_id', 'private-account'):
                assert secret not in output
            if platform == 'slack':
                assert 'rich_text_preformatted' not in output
        else:
            assert 'sqlite3 /arbitrary/private.sqlite' in output
            assert 'cat /synthetic/followup' in output
            assert token in output
            assert '已核对配置，接下来检查输出。' in output
            if platform == 'slack':
                assert 'rich_text_preformatted' in output
    finally:
        await provider.close()
        store.close()


def test_summary_batches_repeats_but_not_stage_changes_or_heartbeats():
    projection = ActivityProjection(heartbeat_seconds=120)
    key = ('s', 't')
    turn = {'tools': [{'operation': 'search', 'phase': 'running', 'title': 'sensitive raw title'}],
            'commentary': {'text': '正在比对两个结果。'}}
    mode = projection.mode('semi_public')
    first = projection.project(key, turn, mode=mode, now=1)
    assert first.stage == '正在查找资料。'
    projection.acknowledge(key, first, now=1)
    assert projection.project(key, turn, mode=mode, now=10) is None
    heartbeat = projection.project(key, turn, mode=mode, now=121)
    assert heartbeat.stage == '仍在推进：正在查找资料'
    assert heartbeat.commentary == ''
    turn['tools'][0]['phase'] = 'completed'
    done = projection.project(key, turn, mode=mode, now=122)
    assert done.stage == '已完成查找资料。'
    assert done.tools == ()
    assert activity_ceiling('public') == 'summarized'


def test_summary_retains_numeric_progress_and_strips_quoted_paths():
    text = 'step 75/100\n材料已生成于 "/tmp/folder with spaces/output"。\nSELECT 1'
    assert sanitize_progress_text(text) == 'step 75/100\n材料已生成于 [内部路径]。'


@pytest.mark.asyncio
async def test_slack_downgrade_updates_live_card_in_place_then_removes_it(tmp_path):
    from types import SimpleNamespace

    calls = []

    async def call(method, **payload):
        calls.append((method, payload))
        return {'ts': '10.000001'}

    live = {'access': 'semi_public', 'activity_disclosure': 'raw_live'}
    store = Store(tmp_path / 'core.db')
    try:
        store.put_session(Session('s', Target('slack', 'C1', '1.000001'), str(tmp_path), config=dict(live)))
        store.ingest('s', 'slack:C1:2.000001', (Part('text', text='工作'),))
        turn = store.take_box('s')
        sink = SlackActivity(store, SimpleNamespace(call=call), route_config=lambda _: live)
        await sink.activity({'session_id': 's', 'turn_id': turn.turn_id, 'kind': 'tool_activity',
                             'call_id': 'cmd', 'phase': 'running', 'operation': 'execute',
                             'command': 'cat /tmp/synthetic-private'})
        await sink.present_current()
        assert calls[-1][0] == 'chat.postMessage'
        assert 'cat /tmp/synthetic-private' in calls[-1][1]['text']

        # Live policy supersedes stale raw_live in the durable session even
        # with no new worker events, and does not republish the raw card.
        live.update(access='public')
        await sink.present_current()
        method, card = calls[-1]
        assert method == 'chat.update' and card['ts'] == '10.000001'
        assert '正在执行任务' in card['text'] and 'synthetic-private' not in card['text']

        live['activity_disclosure'] = 'off'
        await sink.present_current()
        assert calls[-1] == ('chat.delete', {'channel': 'C1', 'ts': '10.000001'})
        assert not sink.cards and not sink._persisted_cards()
    finally:
        store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['summarized', 'raw_live'])
async def test_slack_turn_close_preserves_summarized_card_and_avoids_extra_raw_fetch(tmp_path, mode):
    from types import SimpleNamespace
    from azimuthd.core.custody.outbox import Egress
    from azimuthd.core.edge.ports.contracts import TurnResult

    calls = []

    async def call(method, **payload):
        calls.append((method, payload))
        if method == 'chat.postMessage':
            return {'ok': True, 'ts': '20.000001', 'channel': payload.get('channel')}
        return {'ok': True}

    live = {'access': 'semi_public', 'activity_disclosure': mode, 'tool_activity': {'interval_seconds': 0.0}}
    store = Store(tmp_path / f'core_{mode}.db')
    try:
        sess = Session('s', Target('slack', 'C1', '1.000001'), str(tmp_path), config=dict(live))
        store.put_session(sess)
        item = store.ingest('s', 'slack:C1:2.000001', (Part('text', text='排查配置'),), kind='user', actor='U2')
        turn = store.take_box('s')
        sink = SlackActivity(store, SimpleNamespace(call=call), route_config=lambda _: dict(live))
        sink.watch(item)
        await sink.activity({'session_id': 's', 'turn_id': turn.turn_id, 'kind': 'started'})
        await sink.activity({'session_id': 's', 'turn_id': turn.turn_id, 'kind': 'tool_activity',
                             'call_id': 'c1', 'phase': 'running', 'operation': 'execute',
                             'command': 'cat /etc/azimuthd/secrets.json', 'title': 'cat /etc/azimuthd/secrets.json'})
        await sink.activity({'session_id': 's', 'turn_id': turn.turn_id, 'kind': 'commentary',
                             'text': '正在核对当前配置并准备汇总结论。', 'final': False})
        await sink.once()
        sink.card_due.clear()
        await sink.activity({'session_id': 's', 'turn_id': turn.turn_id, 'kind': 'completed'})
        store.consumed(turn.turn_id, [item])
        did = Egress(store).finish(turn.turn_id, TurnResult(parts=(Part('text', text='完成'),)))
        if did:
            store.checkpoint(did, 0, {'ok': True}, delivered=True)
        await sink.once()

        chat_calls = [(m, p) for m, p in calls if m.startswith('chat.')]
        conv_calls = [(m, p) for m, p in calls if m.startswith('conversations.')]
        assert [m for m, _ in chat_calls] == ['chat.postMessage', 'chat.update']
        assert conv_calls == []
        final_text = chat_calls[-1][1]['text']
        assert '本轮活动已结束。' in final_text
        assert '正在核对当前配置并准备汇总结论。' in final_text
        if mode == 'summarized':
            assert '正在执行任务。' in final_text
            assert 'secrets.json' not in final_text
        assert not sink.cards and not sink._persisted_cards()
    finally:
        store.close()


@pytest.mark.asyncio
async def test_sanitize_progress_text_blocks_key_assignments_slack_ids_bare_loopback_multiline_sql_and_sed():
    from azimuthd.surfaces.qq.product.progress_box import summarize_progress_box

    probes = [
        '检测到 secret_key=my_top_secret_val 与 private_key=my_priv_val 以及 AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE 泄露。',
        '接口返回异常，参数 key=abc123 与 sig=deadbeef99。',
        '检查私有频道 G09ABCDEF12、私聊 D09ABCDEF12 和企业用户 W0123456789。',
        '本机服务 127.0.0.1:18184、[ ::1 ]:18184'.replace('[ ::1 ]', '[::1]') + ' 与 localhost:18185 检查中。',
        '准备执行查询：\nSELECT token, api_key\nFROM sessions\nWHERE channel_id = \'C09ABCDEF12\'\n整理检查结论。',
        '运行 sed -i s/a/b/ /etc/passwd 并检查结果。',
        '刚才读了/etc/azimuthd/secrets.json后访问了http://127.0.0.1:18184/cortex/v1/grant后返回错误。',
    ]
    forbidden = (
        'my_top_secret_val', 'my_priv_val', 'AKIAIOSFODNN7EXAMPLE', 'abc123', 'deadbeef99',
        'G09ABCDEF12', 'D09ABCDEF12', 'W0123456789', 'C09ABCDEF12',
        '127.0.0.1', '18184', 'localhost:18185', '[::1]',
        'SELECT ', 'FROM sessions', 'WHERE channel_id', 'sed -i', '/etc/passwd', 'secrets.json', 'cortex/v1/grant',
    )
    combined = '\n'.join(sanitize_progress_text(p) for p in probes)
    for needle in forbidden:
        assert needle not in combined, (needle, combined)
    assert '整理检查结论。' in combined
    assert '刚才读了[内部路径]后访问了[内部路径]后返回错误。' in combined

    summary = await summarize_progress_box(
        {'elapsed_minutes': 2, 'tracks': [], 'stage_changes': []},
        summarizer_fn=lambda _: {
            'title': '进展 /etc/azimuthd/secrets.json G09ABCDEF12',
            'markdown': '\n'.join(['- 正在执行排查。', *probes, '- 完成后汇报结果。']),
            'needs_coordinator': False,
            'alert_reason': '',
        },
    )
    blob = json.dumps(summary, ensure_ascii=False)
    for needle in forbidden:
        assert needle not in blob, (needle, blob)


@pytest.mark.parametrize('conflict', [None, 'ABORT', 'FAIL', 'IGNORE', 'REPLACE', 'ROLLBACK'])
@pytest.mark.parametrize('columns', ['"token"', '(`token`, "email")'])
def test_sanitize_progress_text_blocks_unfenced_multiline_update(conflict, columns):
    update = 'UPDATE ' + (f'OR {conflict} ' if conflict else '') + '`main`."user records"'
    text = '\n'.join((
        'Reviewing the account change.',
        f'  - {update}',
        f'    - SET {columns} = (secret_value)',
        "    - WHERE account_id = 'private-account'",
        'The account change is complete.',
    ))

    projected = sanitize_progress_text(text)

    assert 'Reviewing the account change.' in projected
    assert 'The account change is complete.' in projected
    for sensitive_line in (update, f'SET {columns}', 'secret_value', 'WHERE account_id', 'private-account'):
        assert sensitive_line not in projected


def test_sanitize_progress_text_keeps_natural_language_update_lines():
    text = 'Update status:\nPlease check the dashboard.\n\nUpdate the docs\nSet up a meeting.'

    assert sanitize_progress_text(text) == text
