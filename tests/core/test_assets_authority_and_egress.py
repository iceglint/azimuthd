"""Assets and native-media delivery over the grant protocol (offline)."""

import base64
from contextlib import closing, contextmanager
from dataclasses import replace
from io import BytesIO
import json
import sqlite3
import sys
import time
from types import ModuleType, SimpleNamespace

from fastapi import FastAPI, HTTPException, Request
import httpx
from PIL import Image
import pytest

from azimuthd.core.authority.assets import AssetInfo, AssetRef, AssetService, AssetStream
from azimuthd.core.authority.grant import Audience, FileSystem, TurnGrant
from azimuthd.core.authority.grants.assets import asset_response, mount
from azimuthd.core.authority.grants.files.authority import MediaAuthority, media_authority, source_file
from azimuthd.core.authority.grants.files.media_transport import MediaBoundary, media_boundary, source, source_size
from azimuthd.core.edge.ports.contracts import CortexError, Part, Session, Target
from azimuthd.core.edge.ports.media_errors import FileError

PRIVATE = 'slack:A'
SHARED = 'qq:12'
EXTERNAL = 'qq:13'


def grant(audience=Audience.SEMI_PUBLIC, *, scopes=('corp',), fields=(SHARED,), actions=(), fs=None):
    return TurnGrant(audience=audience, asset_scopes=scopes, target_fields=fields,
                     allowed_actions=actions, fs=fs or FileSystem('bwrap_ro'))


class Remote:
    """Object service with no local backing path and target-specific publications."""

    def __init__(self, payload):
        self.rows = {('spec', 'v1'): (payload, None)}
        self.opened = self.closed = self.issues = 0

    def list(self, namespace, *, field):
        for name, version in tuple(self.rows):
            try:
                yield self.stat(AssetRef(namespace, name, version), field=field)
            except FileError as exc:
                assert exc.status == 404

    def stat(self, ref, *, field):
        version = ref.version or 'v1'
        item = self.rows.get((ref.id, version))
        if item is None or item[1] not in (None, field):
            raise FileError('asset_not_found', 404)
        return AssetInfo(AssetRef(ref.namespace, ref.id, version), 'spec.png', 'image/png', len(item[0]))

    @contextmanager
    def open_stream(self, ref, *, field):
        info = self.stat(ref, field=field)
        self.opened += 1
        try:
            with BytesIO(self.rows[info.ref.id, info.ref.version][0]) as data:
                yield AssetStream(info, data)
        finally:
            self.closed += 1

    def issue(self, request, content):
        self.issues += 1
        self.rows['publication', str(self.issues)] = (b''.join(content.chunks()), request.target_field)
        return AssetRef(request.namespace, 'publication', str(self.issues))

    def revoke(self, ref, *, field):
        self.stat(ref, field=field)
        assert self.rows[ref.id, ref.version][1] == field
        self.rows.pop((ref.id, ref.version))


@pytest.fixture
def remote():
    with BytesIO() as out:
        Image.new('RGB', (3, 2), (230, 60, 1)).save(out, 'PNG')
        png = out.getvalue()
    backend = Remote(png)
    return AssetService({'corp': backend}, {'corp': backend}), backend, png


@pytest.mark.asyncio
async def test_http_remote_stream_publish_and_revoke(remote):
    assets, backend, png = remote
    elevated = grant(Audience.PRIVATE, fields=(PRIVATE, SHARED), actions=('assets.issue', 'assets.revoke'))
    shared = grant()
    # Deliberately give the public synthetic grant the action too, to verify
    # the protocol's physical ceiling independently of the personal compiler.
    public = grant(Audience.PUBLIC, fields=(EXTERNAL, SHARED), actions=('assets.issue',))
    unrelated = grant(fields=(EXTERNAL,), scopes=())
    grants = {'high': (elevated, PRIVATE), 'shared': (shared, SHARED),
              'public': (public, EXTERNAL), 'unrelated': (unrelated, EXTERNAL)}
    app = FastAPI()
    # A real Core lease read runs on the connection's owning thread.
    lease_db = sqlite3.connect(':memory:')

    def authorize(request):
        assert lease_db.execute('SELECT 1').fetchone() == (1,)
        token = request.headers.get('x-azimuth-task')
        if token not in grants:
            raise HTTPException(401)
        return grants[token]

    mount(app, assets, authorize)

    @app.get('/v1/media')
    async def media(reference: str, request: Request):
        bound, field = authorize(request)
        return asset_response(assets, bound, field, reference)

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://isolated') as http:
        async def post(token, op, body):
            return await http.post(f'/v1/assets/{op}', json=body, headers={'X-Azimuth-Task': token})

        async def read(token, handle):
            return await http.get('/v1/media', params={'reference': handle}, headers={'X-Azimuth-Task': token})

        original = 'asset://corp/spec@v1'
        items = (await post('shared', 'search', {'query': 'spec'})).json()['items']
        assert [item['handle'] for item in items] == [original]
        assert (await post('unrelated', 'search', {})).json()['items'] == []
        assert (await post('shared', 'inspect', {'handle': original})).content == png
        form = dict(namespace='corp', source=original, target_field=SHARED)
        assert (await post('public', 'issue', form)).status_code == 403
        assert (await post('high', 'issue', {**form, 'target_field': EXTERNAL})).status_code == 403
        assert backend.issues == 0
        issued = await post('high', 'issue', form)
        assert issued.status_code == 200
        handle = issued.json()['handle']
        assert handle == 'asset://corp/publication@1'
        assert (await read('high', handle)).status_code == 404
        result = await read('shared', handle)
        assert result.content == png
        assert result.headers['content-type'] == 'image/png'
        assert result.headers['content-length'] == str(len(png))
        from azimuthd.core.capabilities.media.managed_media import asset_image_result
        managed = asset_image_result(assets, shared, SHARED, handle, len(png))
        assert base64.b64decode(managed['parts'][0]['data']) == png
        assert (await read('unrelated', handle)).status_code == 403
        assert (await post('high', 'revoke', {'handle': handle, 'target_field': SHARED})).json() == {'revoked': True}
        assert (await read('shared', handle)).status_code == 404
        assert (await post('shared', 'inspect', {'handle': 'asset://corp/%2E%2E'})).status_code == 400
    assert backend.opened == backend.closed == 4
    assert backend.issues == 1
    lease_db.close()


@pytest.mark.asyncio
async def test_remote_bytes_reach_native_qq_and_slack_and_staged_send_rechecks(tmp_path, remote):
    from azimuthd.surfaces.qq.product.provider import QQProvider
    from azimuthd.surfaces.slack.transport.provider import SlackProvider

    assets, backend, png = remote
    elevated = grant(Audience.PRIVATE, fields=(PRIVATE, SHARED),
                     actions=('assets.issue', 'assets.revoke'))
    ref = assets.issue(elevated, PRIVATE, namespace='corp', source='asset://corp/spec', target_field=SHARED)
    bound = grant(fields=(SHARED, PRIVATE))
    local = MediaAuthority(tmp_path)
    part, = assets.prepare(bound, SHARED, (Part('image', path=str(ref)),))
    assert part.path == str(ref) and part.name == 'spec.png'
    puts = []

    class QQ:
        async def send_canonical_group(self, target, segments):
            puts.append((target, base64.b64decode(segments[0]['data'])))
            return {'message_id': '19'}

    qq = QQProvider(QQ())
    token = media_boundary.set(MediaBoundary(local, assets, bound, SHARED))
    try:
        assert source_size(part.path) == len(png)
        await qq._canonical_image(Target('qq', '12'), part, 'key', {}, lambda _: None)
        assert puts == [('12', png)]
    finally:
        media_boundary.reset(token)

    captured = []
    calls = []

    async def web(method, **kwargs):
        calls.append(method)
        return {'files.getUploadURLExternal': {'ok': True, 'file_id': 'F', 'upload_url': 'https://example.test/upload'},
                'files.completeUploadExternal': {'ok': True},
                'files.info': {'ok': True, 'file': {'shares': {'private': {'A': [{'ts': '1'}]}}}}}[method]

    async def capture(req):
        captured.append(await req.aread())
        return httpx.Response(200)

    slack = SlackProvider(web)
    slack.files._upload_client = httpx.AsyncClient(transport=httpx.MockTransport(capture))
    outgoing, = assets.prepare(bound, PRIVATE, (Part('image', path='asset://corp/spec'),))
    token = media_boundary.set(MediaBoundary(local, assets, bound, PRIVATE))
    try:
        await slack.send_managed(Target('slack', 'A'), outgoing, 'key', {}, lambda _: None,
                                 lambda: assets.prepare(bound, PRIVATE, (outgoing,)))
        assert captured == [png]
        assert calls == ['files.getUploadURLExternal', 'files.completeUploadExternal', 'files.info']

        # Revoke after allocating but before any file bytes or sharing request.
        calls.clear()
        captured.clear()
        released = assets.issue(elevated, PRIVATE, namespace='corp', source='asset://corp/spec', target_field=PRIVATE)

        def recheck():
            if calls:
                assets.revoke(elevated, PRIVATE, handle=str(released), target_field=PRIVATE)
            assets.prepare(bound, PRIVATE, (Part('image', path=str(released)),))

        with pytest.raises(CortexError, match='asset_not_found'):
            await slack.send_managed(Target('slack', 'A'), Part('image', path=str(released)), 'two', {}, lambda _: None, recheck)
        assert not captured
        assert calls == ['files.getUploadURLExternal']
    finally:
        media_boundary.reset(token)
        await slack.close()

    token = media_boundary.set(MediaBoundary(local, assets, bound, SHARED))
    try:
        assets.revoke(elevated, PRIVATE, handle=str(ref), target_field=SHARED)
        with pytest.raises(FileError, match='asset_not_found'), source(str(ref)):
            pytest.fail('revoked reference unexpectedly sent')
    finally:
        media_boundary.reset(token)
    assert backend.closed == backend.opened
    assert list(tmp_path.iterdir()) == []


def test_catalog_search_keeps_descriptions_separate_from_upload_names(tmp_path):
    photo = tmp_path / 'cat.png'
    photo.write_bytes(b'picture')
    (tmp_path / 'alias.png').symlink_to(photo)
    caption = 'In the garden, ' * 24 + 'sleeping in a chair'
    config = {'asset_catalogs': {'pictures': str(tmp_path)}, 'asset_descriptions': {'pictures': {
        'cat.png': caption, 'absent.png': 'sleeping', 'alias.png': 'sleeping'}}}
    assets = AssetService.from_config(config)
    bound = grant(scopes=('pictures',))
    item, = assets.search(bound, SHARED, 'SLEEPING')
    assert item['description'] == caption
    assert item['display_name'] == photo.name
    assert item['handle'].startswith('asset://pictures/cat.png@')
    assert assets.stat(bound, SHARED, item['handle']).to_dict() == item
    part, = assets.prepare(bound, SHARED, (Part('image', path=item['handle']),))
    assert part.name == photo.name and part.path == item['handle']
    assert not assets.search(grant(), SHARED, 'sleeping')
    with pytest.raises(FileError, match='asset_denied'):
        assets.search(bound, PRIVATE, 'sleeping')
    photo.unlink()
    assert not assets.search(bound, SHARED, 'sleeping')
    with pytest.raises(ValueError, match='descriptions'):
        AssetService.from_config({**config, 'asset_descriptions': {'pictures': {'../x': caption}}})


def test_one_line_catalog_and_bound_file_grants(tmp_path):
    work = tmp_path / 'workspace'
    catalog = tmp_path / 'catalog'
    outside = tmp_path / 'outside'
    for directory in (work, catalog, outside):
        directory.mkdir()
    art = catalog / '土豆 cat.png'
    art.write_bytes(b'potato')
    secret = outside / 'private.png'
    secret.write_bytes(b'not public')
    (catalog / 'alias.png').symlink_to(secret)
    assets = AssetService.from_config({'asset_catalogs': {'memes': str(catalog)}})
    private = grant(Audience.PRIVATE, fields=(PRIVATE,), scopes=('memes',), fs=FileSystem('host_unrestricted'))
    half = replace(private, audience=Audience.SEMI_PUBLIC)
    exposed = grant(Audience.PUBLIC, scopes=('memes',), fs=FileSystem(ro_roots=(str(catalog),)))
    protected = grant(Audience.PRIVATE, scopes=())
    session = Session('media', Target('qq', '12'), str(work))
    for bound, field in ((private, PRIVATE), (half, PRIVATE), (exposed, SHARED)):
        found = assets.search(bound, field, 'cat')
        assert len(found) == 1 and found[0]['display_name'] == art.name
        handle = found[0]['handle']
        assert handle.startswith('asset://memes/%E5%9C%9F%E8%B1%86%20cat.png@')
        with assets.open_stream(bound, field, handle) as opened:
            assert b''.join(opened.chunks()) == b'potato'
        with source_file(media_authority(session, bound), str(art)) as (fd, _, _):
            assert fd.read_bytes() == b'potato'
    assert assets.search(protected, SHARED) == []
    with pytest.raises(FileError, match='asset_denied'):
        assets.stat(protected, SHARED, handle)
    with pytest.raises(FileError, match='file_path_outside_grant'), source_file(media_authority(session, protected), secret):
        pytest.fail('restricted private turn read outside its grant')
    with pytest.raises(FileError), source_file(media_authority(session, exposed), catalog / 'alias.png'):
        pytest.fail('catalog symlink escaped')
    with source_file(media_authority(session, half), secret) as (fd, _, _):
        assert fd.read_bytes() == b'not public'
    art.write_bytes(b'new revision of potato')
    with pytest.raises(FileError, match='asset_version_unavailable'):
        assets.stat(exposed, SHARED, handle)


def test_host_workspace_parent_alias_and_nofollow_descendants(tmp_path):
    host = tmp_path / 'host'
    host.mkdir()
    workspace = host / 'workspace'
    workspace.mkdir()
    configured = tmp_path / 'configured'
    configured.symlink_to(host)
    source = workspace / 'report'
    source.write_bytes(b'bound report')
    (workspace / 'link').symlink_to(source)
    session = Session('media', Target('qq', '12'), str(configured / workspace.name))
    authority = media_authority(session, grant())
    for value in ('report', str(source), str(configured / 'workspace' / 'report')):
        with source_file(authority, value) as (fd, _, _):
            assert fd.read_bytes() == b'bound report'
    for value in ('link', str(workspace / 'link'), str(configured / 'workspace' / 'link')):
        with pytest.raises(FileError), source_file(authority, value):
            pytest.fail('caller-controlled child link was followed')


def test_data_workspace_alias_does_not_grant_its_destination(tmp_path):
    work = tmp_path / 'workspace'
    peer = tmp_path / 'data'
    another = tmp_path / 'unrelated'
    for p in (work, peer, another):
        p.mkdir()
    (peer / 'file').write_bytes(b'granted')
    (another / 'file').write_bytes(b'private')
    alias = work / 'data-workspace'
    alias.symlink_to(peer)
    session = Session('media', Target('qq', '12'), str(work))
    limited = media_authority(session, grant(fs=FileSystem('bwrap_rw', rw_roots=(str(peer),))))
    spelling = alias / 'file'
    with source_file(limited, spelling) as (fd, _, _):
        assert fd.read_bytes() == b'granted'
    alias.unlink()
    alias.symlink_to(another)
    with pytest.raises(FileError), source_file(limited, spelling):
        pytest.fail('changed alias enlarged grant')
    with source_file(limited, peer / 'file') as (fd, _, _):
        assert fd.read_bytes() == b'granted'


def test_remote_asset_backend_installs_through_host_extension(monkeypatch, remote):
    from azimuthd.core import __version__

    _, backend, png = remote
    extension = ModuleType('asset_example')
    extension.CORE_VERSION = __version__
    extension.asset_backends = lambda _: ({'corp': backend}, {'corp': backend})
    monkeypatch.setitem(sys.modules, 'asset_example', extension)
    assets = AssetService.from_config({
        'extensions': {'core.assets': {'module': 'asset_example', 'version': __version__}},
    })
    assert assets.stat(grant(), SHARED, 'asset://corp/spec').size_bytes == len(png)


@pytest.mark.asyncio
async def test_qq_forward_bundle_uses_versioned_remote_bytes(tmp_path, remote):
    from azimuthd.surfaces.qq.product.presentation import pack_forward_bundle
    from azimuthd.surfaces.qq.product.provider import QQProvider

    assets, _, png = remote
    bound = grant()
    image, = assets.prepare(bound, SHARED, (Part('image', path='asset://corp/spec'),))
    bundle = pack_forward_bundle((Part('text', text='one image'), image))
    sent = []

    def wire(req):
        name = req.url.path.rsplit('/', 1)[-1]
        body = json.loads(req.content)
        if name == 'get_group_msg_history':
            data = {'messages': []}
        elif name == 'get_login_info':
            data = {'user_id': 9, 'nickname': 'capture'}
        elif name == 'send_group_forward_msg':
            assert body['group_id'] == 12
            sent.extend(body['messages'])
            data = {'message_id': -19}
        elif name == 'get_msg':
            assert body['message_id'] == -19
            data = {'group_id': 12, 'message_id': -19, 'message_seq': 1,
                    'time': time.time(), 'user_id': 9,
                    'message': [{'type': 'forward', 'data': {'id': 'bundle'}}]}
        elif name == 'get_forward_msg':
            data = {'messages': [{'user_id': 9, 'message': node['data']['content']} for node in sent]}
        else:
            pytest.fail(name)
        return httpx.Response(200, json={'status': 'ok', 'retcode': 0, 'data': data})

    async with httpx.AsyncClient(transport=httpx.MockTransport(wire)) as client:
        qq = QQProvider(SimpleNamespace(client=client), file_backend=object(),
                        napcat_base_url='http://capture.test', bot_user_id='9')
        token = media_boundary.set(MediaBoundary(MediaAuthority(tmp_path), assets, bound, SHARED))
        try:
            receipt = await qq.send_managed(Target('qq', '12'), bundle, 'key', {}, lambda _: None,
                                            lambda: assets.prepare(bound, SHARED, (bundle,)))
        finally:
            media_boundary.reset(token)
    assert receipt['confirmed'] and receipt['message_id'] == '-19'
    assert sent[0]['data']['content'][0]['data']['text'] == 'one image'
    encoded = sent[1]['data']['content'][0]['data']['file']
    assert encoded.startswith('base64://') and base64.b64decode(encoded.removeprefix('base64://')) == png


@pytest.mark.asyncio
async def test_live_task_api_reads_and_enqueues_logical_asset(tmp_path, remote):
    from azimuthd.core.custody.outbox import Delivery
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.host.composition.message_app import create_app

    assets, _, png = remote
    target = Target('slack', 'A')
    session = Session('media', target, str(tmp_path), config={'access': 'semi_public'})
    captured = []

    class Transport:
        async def inspect(self, *_):
            return None

        async def send(self, outbound, part, key, receipt, checkpoint):
            with source(part.path) as (fd, _):
                captured.append((outbound, part.path, fd.read_bytes()))
            return {'message_id': '1', 'confirmed': True}

    with closing(Store(':memory:')) as store:
        store.put_session(session)
        delivery = Delivery(store, {'slack': Transport()}, assets=assets)
        app = create_app(store, delivery, run_delivery=False,
                         service_config={'providers': {'slack': {'owner_user_id': 'U1'}}})
        store.ingest('media', 'native', (Part('text', text='send the asset'),), actor='U1')
        turn = store.take_box('media')
        token = store.issue_lease('media', turn.turn_id)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                     base_url='http://capture.test',
                                     headers={'X-Azimuth-Task': token}) as http:
            handle = 'asset://corp/spec'
            search = await http.post('/v1/assets/search', json={'query': 'spec'})
            assert search.status_code == 200, search.text
            assert search.json()['items'][0]['handle'] == handle + '@v1'
            read = await http.get('/v1/media', params={'reference': handle})
            assert read.status_code == 200 and read.content == png
            queued = await http.post('/v1/send', json={'request_key': 'send',
                                      'parts': [{'kind': 'image', 'path': handle}]})
            assert queued.status_code == 202, queued.text
            await delivery.once()
            state = store.delivery(queued.json()['delivery_id'])
            assert state['state'] == 'delivered', state['error']
            assert captured == [(target, handle + '@v1', png)]


def test_asset_tables_retire_without_breaking_event_schema(tmp_path):
    from azimuthd.core.host.composition.ledger import Store

    dbfile = tmp_path / 'store.sqlite'
    tables = {'asset_versions', 'asset_projections', 'artifacts', 'asset_audit_log'}
    store = Store(dbfile)
    try:
        with store.tx():
            for name in tables:
                store.db.execute(f'CREATE TABLE {name}(legacy_data TEXT)')
            store.db.execute('DROP TRIGGER event_capture_turns_update')
            store.db.execute('DELETE FROM cortex_schema WHERE version IN (19, 25)')
    finally:
        store.close()
    for _ in range(2):
        store = Store(dbfile)
        try:
            assert not tables & {r[0] for r in store.db.execute(
                "SELECT name FROM sqlite_schema WHERE type='table'")}
            assert store.db.execute("SELECT count(*) FROM sqlite_schema WHERE type='trigger' AND name GLOB 'event_*'").fetchone()[0] == 16
            assert {19, 25} <= {r[0] for r in store.db.execute('SELECT version FROM cortex_schema')}
        finally:
            store.close()
@pytest.mark.asyncio
async def test_slack_revoked_after_allocation(tmp_path):
    from azimuthd.surfaces.slack.transport.provider import SlackProvider
    calls = []
    async def web(method, **kwargs):
        calls.append(method)
        return {'ok':True,'file_id':'F','upload_url':'https://invalid.invalid'}
    provider = SlackProvider(web)
    file = tmp_path/'f'
    file.write_bytes(b'contents')
    def guard():
        if calls:
            raise CortexError('asset_denied',category='authorization')
    with pytest.raises(CortexError):
        await provider.send_managed(Target('slack','A'),Part('file',path=str(file)),'key',{},lambda _:None,guard)
    assert calls == ['files.getUploadURLExternal']
    await provider.close()


@pytest.mark.parametrize('codec', ['JPEG', 'PNG', 'WEBP', 'GIF', 'BMP', 'TIFF'])
def test_generated_image_decodes_pinned_file_without_seeking(tmp_path, codec):
    from PIL import Image
    from azimuthd.core.authority.grants.files.authority import generated_image

    path = tmp_path / 'image'
    Image.new('RGB', (5, 3), 'green').save(path, format=codec)
    with path.open('rb', buffering=0) as stream:
        stream.seek(2)
        path.rename(tmp_path / 'pinned')
        path.write_bytes(b'not the opened image')
        assert generated_image(stream.fileno())
        assert stream.tell() == 2


def test_generated_image_bounds_and_decode_failure(tmp_path):
    from PIL import Image
    from azimuthd.core.authority.grants.files.authority import generated_image

    path = tmp_path / 'result.jpg'
    Image.new('RGB', (8, 8)).save(path)
    with path.open('r+b') as stream:
        stream.truncate(32 * 1024 * 1024 + 1)
        assert not generated_image(stream.fileno())
    # A syntactically valid GIF screen header above the pixel budget.
    Image.new('P', (1, 1)).save(path, format='GIF')
    gif = path.read_bytes()
    for data in (gif[:6] + (7000).to_bytes(2, 'little') * 2 + gif[10:], b'\xff\xd8\xffpayload'):
        path.write_bytes(data)
        with path.open('rb') as stream:
            assert not generated_image(stream.fileno())
