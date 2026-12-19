"""Use native Slack ingress with a disposable Core DB and no Slack transport."""
import json
from types import SimpleNamespace

import pytest

from azimuthd.core.authority.task_authority import admit_native, grant_for_task
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.host.composition.ledger import Store
from azimuthd.im.interaction.commands import access
from azimuthd.surfaces.slack.source.ingress import SlackIngress
from azimuthd.surfaces.slack.source.socket import update_slash


@pytest.fixture
def surface(tmp_path):
    config = tmp_path / 'config.json'
    config.write_text(json.dumps({'state_dir': str(tmp_path), 'auto_update': False}))
    config.chmod(0o600)
    store = Store(tmp_path / 'core.sqlite3')
    store.plugin_config = {'authority_policy': {'aliases': {
        'slack:ULEAD1': 'owner', 'slack:ULEAD2': 'owner',
    }}}
    access_by_channel = {'CPUBLIC': 'public', 'CSHARED': 'semi_public', 'CPRIVATE': 'private'}

    class Bindings:
        def route_policy(self, channel, cfg, *, register=False):
            return {'scope': 'thread'}, 'all', True

        def resolve(self, target):
            return Session('test:' + target.channel + ':' + str(target.thread), target, str(tmp_path),
                           config={'access': access_by_channel[target.channel]})

        template = resolve

    bindings = Bindings()
    class Web:
        def conversations_info(self, *, channel):
            return {'ok': True, 'channel': {'id': channel, 'is_channel': True,
                    'is_private': channel != 'CPUBLIC', 'is_member': True}}

        def conversations_members(self, **kwargs):
            return {'ok': True, 'members': ['BTEST', 'ULEAD1', 'ULEAD2', 'UMEMBER']}

    transport_config = {'team_id': 'TTEST', 'bot_user_id': 'BTEST', 'owner_user_id': 'ULEAD1',
                        'allow_joined_channels': True, 'channel_members_enabled': True}
    ingress = SlackIngress(store, bindings, transport_config, Web(), prepare_immediately=False)
    ingress.update_config_path = str(config)

    async def receive(channel, text, actor='ULEAD2', *, ts='1.1', slash=False, thread=None):
        if slash:
            payload = update_slash({'team_id': 'TTEST', 'channel_id': channel, 'user_id': actor,
                'command': '/update', 'text': text.removeprefix('/update '), 'trigger_id': ts + '.fixture'})
        else:
            event = {'type': 'message', 'channel': channel, 'user': actor, 'ts': ts, 'text': text,
                     'channel_type': 'channel'}
            if thread is not None:
                event['thread_ts'] = thread
            payload = {'team_id': 'TTEST', 'event_id': 'E' + ts, 'event': event}
        item = await ingress.receive(payload)
        row = store.db.execute('SELECT control,actor FROM inbox WHERE item_id=?', (item,)).fetchone()
        assert row and row['actor'] == actor
        output = store.db.execute('SELECT parts FROM deliveries WHERE request_key=?', ('control:' + item,)).fetchone()
        assert output
        return json.loads(row['control']), json.loads(output['parts'])[0]['text']

    yield store, bindings, config, receive
    store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('text', ['!m reset', '!stop', '!goal start Sample', '!login', '!update every 2d', '!calibrate'])
async def test_public_high_subject_gets_only_denial_and_no_action(surface, text):
    store, _, config, receive = surface
    before = config.read_bytes()
    command, reply = await receive('CPUBLIC', text)
    assert command['operation'] == 'notice'
    assert command['result']['code'] == 'adapter_reply'
    assert '权限' in reply
    assert config.read_bytes() == before
    assert store.db.execute('SELECT count(*) FROM turns').fetchone()[0] == 0


@pytest.mark.asyncio
async def test_shared_update_native_slash_mutates_for_both_policy_subjects_only(surface):
    _, _, config, receive = surface

    for actor, hours in [('ULEAD1', 12), ('ULEAD2', 36)]:
        command, reply = await receive('CSHARED', f'/update every {hours}h', actor, ts=f'2.{hours}', slash=True)
        assert command['result']['code'] == 'adapter_reply'
        assert f'每 {hours} 小时' in reply
        assert json.loads(config.read_text())['auto_update']['check_interval_hours'] == hours
    before = config.read_bytes()
    denied, reply = await receive('CSHARED', '/update every 24h', 'UMEMBER', ts='2.99', slash=True)
    assert denied['operation'] == 'notice'
    assert '权限' in reply
    assert config.read_bytes() == before


def test_help_uses_permissions_of_the_given_subject_not_room_or_previous_grant(surface):
    store, bindings, _, _ = surface
    for channel, actor, can_switch in [('CSHARED', 'ULEAD2', True), ('CSHARED', 'UMEMBER', False),
                                       ('CPRIVATE', 'UMEMBER', False), ('CPUBLIC', 'ULEAD2', False)]:
        session = bindings.resolve(Target('slack', channel, '1.1'))
        grant = admit_native(store, session, actor)
        rights = access(session, store=store, grant=grant)
        assert rights['switch'] is can_switch
        assert rights['model_read']


@pytest.mark.asyncio
async def test_member_can_stop_own_turn_but_not_another_speakers_turn(surface):
    store, bindings, _, receive = surface
    for root, author in [('7.1', 'ULEAD2'), ('7.2', 'UMEMBER')]:
        target = Target('slack', 'CSHARED', root)
        session = bindings.resolve(target)
        store.put_session(session)
        store.ingest(session.session_id, 'slack:CSHARED:' + root, (Part('text', text='sample'),),
                     target=target, actor=author)
        active = store.take_box(session.session_id)

        command, reply = await receive('CSHARED', '!stop', 'UMEMBER', ts=root + '99', thread=root)
        if author == 'UMEMBER':
            assert command['result']['code'] == 'force_stopped' and '已强制停止' in reply
            assert not store.active_turn(session.session_id)
        else:
            assert command['operation'] == 'notice' and '自己的任务' in reply
            assert store.active_turn(session.session_id)['turn_id'] == active.turn_id


def test_range_capture_limits_destination_and_rechecks_reactor(surface):
    from azimuthd.core.storage.task_authority import get
    from azimuthd.surfaces.slack.product.automation.range_intake import Intake

    store, bindings, _, _ = surface
    channels = {channel: bindings.template(Target('slack', channel)).config for channel in
                ('CSHARED', 'CPRIVATE', 'CPUBLIC')}
    store.event_route_table = SimpleNamespace(root={}, data={'platforms': {'slack': {'channels': channels}}},
        route=lambda _platform, channel: channels.get(channel))
    service = Intake(SimpleNamespace(core=store, bindings=bindings), {}, None)
    row = {'id': 'range:test', 'source': 'TTEST:CSHARED:4.1', 'channel': 'CSHARED', 'actor': 'ULEAD2'}
    assert service.authorization(row, 'CPRIVATE') == 'range:test:obligation'
    task = get(store.db, 'range:test:obligation')
    assert task.origin_actor == 'slack:ULEAD2' and task.source_message_refs == ('TTEST:CSHARED:4.1',)
    grant = grant_for_task(store, bindings.template(Target('slack', 'CPRIVATE')), task)
    assert grant.target_fields == {'slack:CPRIVATE'}
    assert not grant.prompt_profile.human_authority
    assert service.authorization(row, 'CPUBLIC') is None
    assert service.authorization({**row, 'actor': 'UMEMBER'}, 'CPRIVATE') is None
    store.plugin_config['authority_policy']['aliases'].pop('slack:ULEAD2')
    assert service.authorization(row, 'CPRIVATE') is None


def test_standalone_binding_registers_its_installation_subject_without_enterprise_config(tmp_path):
    from azimuthd.core.policy.routes.routes import RouteTable
    from azimuthd.surfaces.slack.product.bindings import SlackBindings

    config = tmp_path / 'slack.json'
    config.write_text(json.dumps({'team_id': 'TTEST', 'bot_user_id': 'BTEST',
        'owner_user_id': 'UNATIVE', 'workspace': str(tmp_path), 'codex_home': str(tmp_path)}))
    route_path = tmp_path / 'routes.json'
    route_path.write_text(json.dumps({'schema_version': 2, 'platforms': {'slack': {'channels': {
        'CSHARED': {'workspace': str(tmp_path), 'codex_home': str(tmp_path), 'access': 'semi_public',
                    'activity_disclosure': 'summarized'},
    }}}}))
    store = Store(tmp_path / 'core.sqlite3')
    try:
        bindings = SlackBindings(store, config, routes=RouteTable(route_path, store=store))
        target = Target('slack', 'CSHARED')
        session = bindings.template(target)
        grant = admit_native(store, session, 'UNATIVE')
        assert grant.fs.mode == 'host_unrestricted' and grant.allows('control.model', 'slack:CSHARED')
        assert bindings.activity_route(target)['activity_disclosure'] == 'summarized'
    finally:
        store.close()
