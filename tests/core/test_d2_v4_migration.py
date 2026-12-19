"""20 -> 21 only restores authority proven by private schema-20 lineage."""
from contextlib import closing
import json

from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.core.events.bus.subscriptions import change
from azimuthd.core.host.composition.ledger import Store


def test_schema25_keeps_session_documents_and_imports_exact_native_identity(tmp_path):
    from azimuthd.core.authority.model import TaskAuthority
    from azimuthd.core.edge.ports.contracts import Part
    from azimuthd.core.storage import task_authority, turn_grants

    with closing(Store(tmp_path / 'migration.sqlite3')) as store:
        cases = [
            ({'public': True}, {'access': 'public'}),
            ({'semi_public': True}, {'access': 'semi_public'}),
            ({'public': False}, {}),
            ({'scope': 'public'}, {'scope': 'public', 'access': 'public'}),
            ({'turn_grant': {'stale': True}, 'trust_tier': 'private'}, {'access': 'private'}),
            ({'untouched': True}, {'untouched': True}),
        ]
        originals = {}
        for index, (legacy, expected) in enumerate(cases):
            sid = 'session-' + str(index)
            session = Session(sid, Target('slack', 'ROOM'), str(tmp_path))
            store.put_session(session)
            document = json.loads(store.db.execute('SELECT data FROM sessions WHERE session_id=?', (sid,)).fetchone()[0])
            document.update(config={**legacy, 'keep': {'nested': ['中文', 7]}}, extra={'preserved': True})
            store.db.execute('UPDATE sessions SET data=? WHERE session_id=?', (json.dumps(document), sid))
            originals[sid] = (document, expected)
        for ref, actor in [('native-one', 'U_OWNER'), ('native-two', 'U_OTHER')]:
            store.ingest('session-0', ref, (Part('text', text='source'),), actor=actor,
                         target=Target('slack', 'ROOM'))
        with store.tx():
            for name, refs in [('proven', ('native-one',)), ('ambiguous', ('native-one', 'native-two'))]:
                task_authority.create(store.db, TaskAuthority(name, 'owner', 'slack:ROOM',
                                      'session-0', source_message_refs=refs))
            turn_grants.migrate(store.db)
        assert task_authority.get(store.db, 'proven').origin_actor == 'slack:U_OWNER'
        assert task_authority.get(store.db, 'ambiguous').origin_actor == 'owner'
        for sid, (original, expected) in originals.items():
            document = json.loads(store.db.execute('SELECT data FROM sessions WHERE session_id=?', (sid,)).fetchone()[0])
            assert {key: value for key, value in document.items() if key != 'config'} == {
                key: value for key, value in original.items() if key != 'config'}
            assert document['config'] == {**expected, 'keep': {'nested': ['中文', 7]}}


def test_migration_uses_private_creator_not_recipient(tmp_path):
    db = tmp_path / 'legacy.sqlite3'
    with closing(Store(db)) as old:
        bounded = {
            'owner': ('owner', {}),
            'service': ('service:fixture', {}),
            'external': ('external', {}),
            'unknown': (None, {}),
            'public': ('owner', {'public': True}),
            'semi': ('owner', {'semi_public': True}),
        }
        for sid, (lineage, cfg) in bounded.items():
            sess = Session(sid, Target('slack', sid), str(tmp_path), config=cfg)
            old.put_session(sess)
            old.db.execute('UPDATE sessions SET trust_lineage=? WHERE session_id=?', (lineage, sid))
            for state in ('armed','fired'):
                old.db.execute('''INSERT INTO wakeups(wakeup_id,session_id,request_key,kind,state,spec,
                    runtime_state, due_at,created_at,updated_at)
                    VALUES (?,?,?,'timer',?,'{}','{"probe":123}',10,1,1)''',
                    (sid + state, sid, sid + state, state))
            change(old, sess, sess, {'type': 'fixture.ready'})
        # Authority comes from the creator, not the private recipient.
        old.db.execute("UPDATE event_subscriptions SET session_id='owner' WHERE manager='external'")
        old.db.execute("UPDATE event_subscriptions SET manager_public=1 WHERE manager='unknown'")
        old.db.execute('DELETE FROM cortex_schema WHERE version>=21')
        for table in ('turn_task_authority', 'subscription_task_authority', 'wakeup_task_authority', 'task_authority'):
            old.db.execute(f'DROP TABLE {table}')
        for column in ('armed_principal', 'armed_grant_id', 'authority_scopes'):
            old.db.execute(f'ALTER TABLE event_subscriptions DROP COLUMN {column}')

    from azimuthd.core.storage import task_authority
    for _ in range(2):  # Reopen is idempotent.
        with closing(Store(db)) as migrated:
            assert migrated._has_schema_version(task_authority.VERSION)
            assert max(row[0] for row in migrated.db.execute('SELECT version FROM cortex_schema')) == Store.schema_version
            assert dict(migrated.db.execute('SELECT manager,armed_principal FROM event_subscriptions')) == {
                'owner':'owner', 'service':'service:fixture', 'external':'external',
                'unknown':'external', 'public':'external', 'semi':'external',
            }
            for state, sid, raw in migrated.db.execute('SELECT state,session_id,runtime_state FROM wakeups'):
                expected = {'probe':123}
                if state == 'armed' and sid in ('owner','service'):
                    expected['armed_principal'] = bounded[sid][0]
                assert json.loads(raw) == expected
                task_id = task_authority.wakeup(migrated.db, sid + state)
                if state == 'armed' and sid in ('owner','service'):
                    assert task_authority.get(migrated.db, task_id).origin_actor == bounded[sid][0]
                else:
                    assert task_id is None


def test_migrated_v21_owner_obligations_compile_full_host_grant_without_promoting_forged_inputs(tmp_path):
    import time
    from azimuthd.core.authority.model import TaskAuthority
    from azimuthd.core.authority.task_authority import admitted, grant_for, grant_for_task
    from azimuthd.core.edge.ports.contracts import Part
    from azimuthd.core.events.ownership import capture, same_creator
    from azimuthd.core.events.scheduling.wakeups import wakeup_by_key
    from azimuthd.core.policy.routes.routes import RouteTable
    from azimuthd.core.storage import task_authority as ledger

    ws = tmp_path / 'ws_priv'
    ws.mkdir()
    db_path = tmp_path / 'v21_cutover.sqlite3'
    now = time.time()
    routes_path = tmp_path / 'routes.json'
    routes_path.write_text(json.dumps({
        'schema_version': 2,
        'defaults': {'workspace': str(ws)},
        'platforms': {'slack': {'owner_user_id': 'U_OWNER', 'channels': {
            'CPRIV01': {'access': 'private', 'workspace': str(ws), 'enabled': True},
            'CPUB01': {'access': 'public', 'workspace': str(ws), 'enabled': True},
        }}},
    }))
    cfg = {'slack_owner_user_id': 'U_OWNER', 'providers': {'slack': {'owner_user_id': 'U_OWNER'}}}
    table = RouteTable(routes_path, root=cfg)

    s_priv = Session('slack:CPRIV01:100.1', Target('slack', 'CPRIV01', '100.1'), str(ws), config={'access': 'private'})
    s_priv_running = Session('slack:CPRIV01:100.2', Target('slack', 'CPRIV01', '100.2'), str(ws), config={'access': 'private'})
    s_pub = Session('slack:CPUB01:200.1', Target('slack', 'CPUB01', '200.1'), str(ws), config={'access': 'public'})
    with closing(Store(db_path)) as old:
        old.put_session(s_priv)
        old.put_session(s_priv_running)
        old.put_session(s_pub)
        with old.tx():
            old.db.execute("UPDATE sessions SET trust_lineage='owner' WHERE session_id IN (?,?)",
                           (s_priv.session_id, s_priv_running.session_id))
            old.db.execute(
                """INSERT INTO wakeups(wakeup_id,session_id,request_key,kind,state,spec,runtime_state,due_at,created_at,updated_at)
                   VALUES('w-v21-owner',?,'rk-1','timer','armed','{"message":"owner timer"}',?,?,?,?)""",
                (s_priv.session_id, json.dumps({'armed_principal': 'owner'}), now + 60, now - 10, now - 10),
            )
            # Forged v21 owner stamp on a public session must never be imported.
            old.db.execute(
                """INSERT INTO wakeups(wakeup_id,session_id,request_key,kind,state,spec,runtime_state,due_at,created_at,updated_at)
                   VALUES('w-v21-forged-pub',?,'rk-pub','timer','armed','{"message":"pub timer"}',?,?,?,?)""",
                (s_pub.session_id, json.dumps({'armed_principal': 'owner'}), now + 60, now - 10, now - 10),
            )
            sub_id = change(old, s_priv, s_priv, {'type': 'deploy.done', 'subject': 'prod'})['id']
            old.db.execute("UPDATE event_subscriptions SET armed_principal='owner' WHERE id=?", (sub_id,))
            old.open_worker_turn(s_priv_running, 'turn-v21-running', 'turn-v21-running',
                                 json.dumps({'platform': 'slack', 'channel': 'CPRIV01', 'thread': '100.2'}))
            old.db.execute("UPDATE turns SET trust_lineage='owner' WHERE turn_id='turn-v21-running'")
            old.db.execute(
                """INSERT INTO deliveries(delivery_id,source_session,request_key,mode,target,parts,request,state,due,created,updated,source_target)
                   VALUES('d-v21-owner',?,'rk-c2c','c2c',?,?,?,'pending',?,?,?,?)""",
                (
                    s_priv.session_id,
                    json.dumps({'platform': 'slack', 'channel': 'CPRIV01', 'thread': '100.1'}),
                    json.dumps([{'kind': 'text', 'text': 'c2c body'}]),
                    json.dumps({'c2c_provenance': 'owner'}),
                    now - 10, now - 10, now - 10,
                    json.dumps({'platform': 'slack', 'channel': 'CPRIV01', 'thread': '100.1'}),
                ),
            )
            old.db.execute('DELETE FROM cortex_schema WHERE version>=22')
            for tbl in ('turn_grants', 'obligation_grants', 'turn_task_authority',
                        'subscription_task_authority', 'wakeup_task_authority', 'task_authority'):
                old.db.execute(f'DROP TABLE IF EXISTS {tbl}')

    with closing(Store(db_path)) as upgraded:
        upgraded.event_route_table = table
        upgraded.plugin_config = cfg

        assert ledger.wakeup(upgraded.db, 'w-v21-forged-pub') is None
        t_w = ledger.get(upgraded.db, ledger.wakeup(upgraded.db, 'w-v21-owner'))
        t_s = ledger.get(upgraded.db, ledger.subscription(upgraded.db, sub_id))
        t_d = ledger.get(upgraded.db, 'v21:delivery:d-v21-owner')

        g_running = grant_for(upgraded, s_priv_running, turn_id='turn-v21-running')
        item_id = upgraded.ingest(
            s_priv.session_id, 'wakeup:w-v21-owner:fire1',
            (Part('text', text='owner timer fired'),),
            kind='automatic', actor='cortex:wakeup', target=s_priv.target,
            source_context={'wakeup_id': 'w-v21-owner'},
        )
        row = upgraded.db.execute('SELECT * FROM inbox WHERE item_id=?', (item_id,)).fetchone()
        with upgraded.tx():
            upgraded.open_worker_turn(s_priv, 'turn-v21-fire', 'turn-v21-fire',
                                      json.dumps({'platform': 'slack', 'channel': 'CPRIV01', 'thread': '100.1'}))
            admitted(upgraded, s_priv, 'turn-v21-fire', [row], routes=table)
        g_fired = grant_for(upgraded, s_priv, turn_id='turn-v21-fire')
        g_sub = grant_for_task(upgraded, s_priv, t_s, routes=table)
        g_c2c = grant_for_task(upgraded, s_priv, t_d, routes=table)

        for grant in (g_running, g_fired, g_sub, g_c2c):
            assert grant.fs.mode == 'host_unrestricted'
            assert grant.allows('host_ops')
            assert grant.prompt_profile.human_authority is True
            assert grant.prompt_profile.actor == 'slack:U_OWNER'

        # Post-cutover native Owner turn matches migrated v21 wakeup creator and continuation mints native actor.
        modern_owner = TaskAuthority('modern-turn', 'slack:U_OWNER', 'slack:CPRIV01', s_priv.session_id,
                                     determined_level='full', source_message_refs=('slack:CPRIV01:300.1',))
        assert same_creator(upgraded, s_priv, modern_owner, t_w)
        assert wakeup_by_key(upgraded, s_priv, 'rk-1', caller=modern_owner)['wakeup_id'] == 'w-v21-owner'
        with upgraded.tx():
            child_ref = capture(upgraded, t_w.task_id, g_fired)
        assert ledger.get(upgraded.db, child_ref).origin_actor == 'slack:U_OWNER'

        # Unlinked or non-v21 bare 'owner' tasks must never be promoted.
        forged_non_v21 = TaskAuthority('custom:forged', 'owner', 'slack:CPRIV01', s_priv.session_id, determined_level='full')
        forged_unlinked = TaskAuthority('v21:wakeup:missing', 'owner', 'slack:CPRIV01', 'v21:wakeup:missing', determined_level='full')
        for forged in (forged_non_v21, forged_unlinked):
            g_forged = grant_for_task(upgraded, s_priv, forged, routes=table)
            assert g_forged.fs.mode == 'bwrap_rw'
            assert not g_forged.allows('host_ops')
            assert g_forged.prompt_profile.human_authority is False
