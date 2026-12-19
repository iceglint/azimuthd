"""Exercise plan writes and due Inbox admission in an isolated Core database."""
from contextlib import closing
from dataclasses import replace
from types import SimpleNamespace
from pathlib import Path

import pytest

from azimuthd.core.authority.grant import FileSystem
from azimuthd.core.authority.model import TaskAuthority
from azimuthd.core.authority.task_authority import admit_native, grant_for
from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.core.events.scheduling import ScheduleSpec
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.storage import task_authority as ledger
from azimuthd.surfaces.qq.product.business_store import BusinessStore, SCHEMA
from azimuthd.surfaces.qq.product.domains import SourceDomain
from azimuthd.surfaces.qq.product.plan_authority import PlanCaller, obligation_key

GROUP = '42'
FIELD = 'qq:42'
WHEN = ScheduleSpec('once', 'UTC', once_at=100)
SCHEDULE = dict(title='reminder', spec=WHEN, now=1)


def domain_for(core, dirpath, audience='semi_public', group=GROUP, origin='archive'):
    watched = []
    route = {'access': audience, 'session_mode': 'per_request'}
    def session(key, *, source_context=None, persist=True):
        dest = Session(key, Target('qq', group), str(dirpath), config={
            'access': audience, 'authorized_senders': ['30']})
        if persist:
            core.put_session(dest)
        return dest
    host = SimpleNamespace(core=core, root={}, runtimes={
        group: SimpleNamespace(route=route, ingress=SimpleNamespace(session=session))},
        watch=watched.append)
    domain = SourceDomain.__new__(SourceDomain)
    domain.origin, domain.host = origin, host
    domain.store = BusinessStore(core.path, origin, original=Path(dirpath) / 'no-archive')
    return domain, session('source', persist=False), watched


@pytest.fixture
def host(tmp_path):
    with closing(Store(tmp_path / 'core.db')) as core:
        core.db.executescript(SCHEMA)
        core.plugin_config = {'qq_owner_user_id': '10', 'authority_policy': {'aliases': {'qq:10': 'owner', 'qq:20': 'owner'}}}
        yield core, *domain_for(core, tmp_path)


def caller(core, basis, actor):
    return PlanCaller(task_id=f'input-{actor}', scope_id=basis.target.channel, principal_id=actor,
                      source_ref=f'message-{actor}', core=core, session=basis,
                      grant=admit_native(core, basis, actor), management_scope='group')


@pytest.mark.asyncio
async def test_equal_subject_edit_resigns_and_group_member_cannot_bank_higher_grant(host):
    core, domain, basis, watched = host
    store = domain.store
    high, peer, low = (caller(core, basis, n) for n in ('10', '20', '30'))
    assert low.grant.allows('self_schedule', FIELD)
    plan_id = store.create_schedule_draft(caller=high, body='original', **SCHEDULE)['plan_id']
    store.activate_schedule(caller=high, plan_id=plan_id, now=2)
    snapshot = store.get_schedule(plan_id)
    assert store.list_schedules(caller=low) == []
    for edit in (
        lambda: store.create_schedule_draft(caller=low, body='overwritten', plan_id=plan_id,
                                            **{**SCHEDULE, 'spec': replace(WHEN, once_at=500)}),
        lambda: store.activate_schedule(caller=low, plan_id=plan_id, now=3),
        lambda: store.change_schedule_state(caller=low, plan_id=plan_id, action='cancel', now=3),
    ):
        with pytest.raises(PermissionError, match='schedule_authority_below_bound_version'):
            edit()
        assert store.get_schedule(plan_id) == snapshot
    assert len(store.rows('scheduled_taskbooks')) == 1
    wake, = store.claim_due_wakeups(now=100)
    next_book = store.create_schedule_draft(caller=peer, body='approved edit', plan_id=plan_id,
                                          **{**SCHEDULE, 'spec': replace(WHEN, once_at=500)})
    store.activate_schedule(caller=peer, plan_id=plan_id, version=next_book['version'], now=101)

    assert (await domain.dispatch(replace(wake, body='wrong wake payload'))).status == 'accepted'
    assert (await domain.dispatch(wake)).status == 'accepted'
    item, = watched
    target_id = core.db.execute('SELECT session_id FROM inbox WHERE item_id=?', (item,)).fetchone()[0]
    box = core.take_box(target_id)
    assert 'original' in box.items[0].parts[0].text
    assert 'wrong wake payload' not in box.items[0].parts[0].text
    effective = grant_for(core, core.session(target_id), turn_id=box.turn_id)
    assert effective.prompt_profile.actor == 'qq:10'
    assert effective.fs == FileSystem('host_unrestricted')
    assert ledger.get(core.db, obligation_key(domain.origin, plan_id, 2)).origin_actor == 'qq:20'


@pytest.mark.asyncio
@pytest.mark.parametrize(('audience', 'valid'), [
    ('private', True), ('semi_public', True), ('semi_public', False),
])
async def test_legacy_version_validated_then_replays_without_legacy_role_stamp(host, tmp_path, audience, valid):
    core, _, _, _ = host
    domain, _, watched = domain_for(core, tmp_path, audience)
    plan_id, version, actor = 'legacy-plan', 4, '10'
    ref = 'original-confirmation'
    source_ref = ref if valid else 'unknown-alternate-author'
    with core.tx():
        core.db.execute("""INSERT INTO qq_scheduled_tasks
            VALUES (?,?,?,?,?,'active',?,NULL,100,1,2)""", (domain.origin, plan_id, GROUP, actor, '', version))
        core.db.execute("""INSERT INTO qq_scheduled_taskbooks
            (origin_source,plan_id,version,title,body,schedule_kind,timezone,once_at,status,
             source_message_id,confirmed_message_id,created_at,confirmed_at)
            VALUES (?,?,?,?,?,'once','UTC',100,'confirmed',?,?,1,2)""",
            (domain.origin, plan_id, version, 'title', 'legacy payload', source_ref, ref))
        if audience == 'semi_public':
            key = obligation_key(domain.origin, plan_id)
            ledger.create(core.db, TaskAuthority(key, 'owner', FIELD, key,
                                                  determined_level='full', source_message_refs=(ref,)))
    wake, = domain.store.claim_due_wakeups(now=100)
    if not valid:
        assert (await domain.dispatch(wake)).status == 'denied'
        assert not watched
        assert core.db.execute("SELECT count(*) FROM inbox").fetchone()[0] == 0
        return
    assert (await domain.dispatch(wake)).status == 'accepted'
    assert (await domain.dispatch(wake)).status == 'accepted'
    item, = watched
    sid = core.db.execute('SELECT session_id FROM inbox WHERE item_id=?', (item,)).fetchone()[0]
    box = core.take_box(sid)
    assert 'legacy payload' in box.items[0].parts[0].text
    effective = grant_for(core, core.session(sid), turn_id=box.turn_id)
    assert effective.prompt_profile.actor == 'qq:10'
    assert effective.fs == FileSystem('host_unrestricted')


@pytest.mark.asyncio
async def test_replay_projected_plan_metadata(tmp_path):
    """Optional replay of verified source metadata; never reads a live ledger."""
    import json
    import os

    if not (path := os.environ.get('AZIMUTH_QQ_PLAN_REPLAY_FIXTURE')):
        pytest.skip('not given a projected QQ plan metadata fixture')
    cases = json.loads(Path(path).read_text())
    assert cases
    observed = []
    for n, case in enumerate(cases):
        with closing(Store(tmp_path / f'core-{n}.db')) as core:
            core.db.executescript(SCHEMA)
            scope, creator, origin = case['group'], case['creator'], case['origin']
            field = f'qq:{scope}'
            core.plugin_config = {'qq_owner_user_id': creator}
            domain, _, watched = domain_for(core, tmp_path, case['access'], scope, origin)
            key, version = case['plan'], case['version']
            with core.tx():
                core.db.execute("""INSERT INTO qq_scheduled_tasks
                    VALUES (?,?,?,?,?,'active',?,NULL,100,1,2)""", (origin, key, scope, creator, '', version))
                core.db.execute("""INSERT INTO qq_scheduled_taskbooks
                    (origin_source,plan_id,version,title,body,schedule_kind,timezone,once_at,status,
                     source_message_id,confirmed_message_id,created_at,confirmed_at)
                    VALUES (?,?,?,?,?,'once','UTC',100,'confirmed',?,?,1,?)""",
                    (origin, key, version, 'safe replay', f'fixture payload {n}', case['source_ref'],
                     case['confirmed_ref'], case['confirmed_at']))
                if case.get('predecessor'):
                    task_key = obligation_key(origin, key)
                    ledger.create(core.db, TaskAuthority(task_key, case['predecessor'], field, task_key,
                        determined_level=case['level'], source_message_refs=tuple(case['authority_refs']),
                        allowed_target_fields=case['targets']))
            wake, = domain.store.claim_due_wakeups(now=100)
            result = await domain.dispatch(wake)
            if result.status != 'accepted':
                observed.append((case['route'], version, result.status))
                continue
            assert (await domain.dispatch(wake)).status == 'accepted'
            item, = watched
            sid = core.db.execute('SELECT session_id FROM inbox WHERE item_id=?', (item,)).fetchone()[0]
            box = core.take_box(sid)
            effective = grant_for(core, core.session(sid), turn_id=box.turn_id)
            assert effective.prompt_profile.actor == f'qq:{creator}'
            assert f'fixture payload {n}' in box.items[0].parts[0].text
            observed.append((case['route'], version, effective.fs.mode))
    print('Metadata replay:', observed)
    assert all(row[2] == 'host_unrestricted' for row in observed), observed


@pytest.mark.asyncio
async def test_due_time_rechecks_creator_after_permission_revocation(host):
    core, domain, basis, watched = host
    high = caller(core, basis, '10')
    store = domain.store
    pid = store.create_schedule_draft(caller=high, body='not after revoke', **SCHEDULE)['plan_id']
    store.activate_schedule(caller=high, plan_id=pid, now=2)
    wake, = store.claim_due_wakeups(now=100)
    # No installation alias, plus a route in which the former high actor is
    # no longer an accepted subject or an eligible plan creator.
    core.plugin_config = {'qq_owner_user_id': '999'}
    def revoked(*args, **kwargs):
        return replace(basis, config={'access': 'private'})
    domain.host.runtimes[GROUP].ingress.session = revoked
    assert (await domain.dispatch(wake)).status == 'denied'
    assert not watched
    assert core.db.execute("SELECT count(*) FROM inbox").fetchone()[0] == 0


def test_random_series_continuation_keeps_signed_version_owner(host, tmp_path):
    from datetime import datetime, timezone
    from azimuthd.surfaces.qq.product.random_schedule_manager import RandomScheduleManager

    class Samples:
        def gauss(self, *_):
            return 0

    core, domain, basis, _ = host
    high = caller(core, basis, '10')
    store = domain.store
    plans = {}
    for kind in ('morning', 'evening', 'chat'):
        book = store.create_schedule_draft(caller=high, body='startup', **SCHEDULE)
        plans[kind] = book['plan_id']
    cfg = {'timezone': 'UTC', 'group_id': GROUP, 'actor': '10', 'source_ref': 'series-approval',
           'plans': plans, 'recipient_id': '300', 'recipient_name': 'friend',
           'greetings': {'morning': {'center': '08:30', 'sigma_minutes': 45},
                         'evening': {'center': '23:30', 'sigma_minutes': 45}}, 'poll_seconds': 60}
    now = datetime(2026, 1, 1, 7, tzinfo=timezone.utc)
    path = tmp_path / 'series.json'
    manager = RandomScheduleManager(cfg, path, store=store, clock=now, rng=Samples())
    manager.tick(wake_now=True)
    assert [store.get_schedule(pid)['state'] for pid in plans.values()] == ['active'] * 3
    for pid in plans.values():
        assert ledger.get(core.db, obligation_key(domain.origin, pid, 2)).origin_actor == 'qq:10'
    before = store.rows('scheduled_taskbooks')
    RandomScheduleManager(cfg, path, store=store, clock=now, rng=Samples()).tick()
    assert store.rows('scheduled_taskbooks') == before
    with pytest.raises(PermissionError, match='continuation_binding_mismatch'):
        store.continuation_caller(plans['morning'], group=GROUP, actor='30', source_ref='other')


@pytest.mark.asyncio
async def test_native_qq_operation_denies_lower_subject_before_changing_taskbook(config, tmp_path):
    """Actual inbound QQ identity -> signed task lease -> mounted HTTP operation."""
    import json
    import sqlite3
    import httpx

    from legacy_sources import SCHEMA as OLD_SCHEMA
    from route_test_support import route_config
    from azimuthd.surfaces.qq.product.native_host import NativeHost

    route, _, root = route_config(config, tmp_path, public=False, agent='codex')
    gid = route['group_id']
    route.update(access='semi_public', session_mode='per_request')
    route['configuration']['authorized_senders'] = ['74022', '74024']
    route['configuration']['bindings'][gid].update(access='semi_public', schedule_management_scope='group',
                                                     schedules_enabled=True)
    original = Path(route['archive_source'])
    original.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(original)) as db:
        db.executescript(OLD_SCHEMA)
    routes = tmp_path / 'routes.json'
    root.update(routes_file=str(routes), qq_owner_user_id='74022')
    routes.write_text(json.dumps({'schema_version': 2, 'qq': {'groups': {gid: route}}}))
    host = NativeHost(root, 'private')
    try:
        await host.configure()
        runtime = host.runtimes[gid]
        async def headers(actor, message_id):
            item = await runtime.ingress.receive({'group_id': gid, 'sender_id': actor,
                                                   'message_id': message_id, 'text': '处理群计划'})
            sid = host.core.db.execute('SELECT session_id FROM inbox WHERE item_id=?', (item,)).fetchone()[0]
            box = host.core.take_box(sid)
            host.core.consumed(box.turn_id, [item])
            token = host.core.issue_lease(sid, box.turn_id, ttl=100)
            return {'X-Azimuth-Task': token}
        draft = {'title': '原计划', 'taskbook': '原确认正文', 'schedule_kind': 'daily',
                 'timezone': 'Asia/Shanghai', 'local_time': '07:30'}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=host.app),
                                     base_url='http://fixture') as client:
            async def call(action, user, payload):
                return await client.post('/internal/operations', headers=user,
                    json={'operation': 'schedules.' + action, 'payload': payload})
            high = await headers('74022', '101')
            authorized = await call('draft', high, draft)
            assert authorized.status_code == 200, authorized.text
            pid = authorized.json()['schedule']['plan_id']
            assert (await call('activate', high, {'plan_id': pid})).status_code == 200
            low = await headers('74024', '102')
            denied = await call('draft', low, {**draft, 'plan_id': pid, 'taskbook': '覆盖正文', 'local_time': '23:00'})
            assert denied.status_code == 403 and 'schedule_authority_below_bound_version' in denied.text
            book = host.domains[str(original)].store.get_schedule(pid)
            assert (book['body'], book['local_time'], book['version']) == ('原确认正文', '07:30', 1)
    finally:
        await host.stop()
