"""Cold-start contracts shared by installed and checkout deployments."""
from contextlib import closing
import json
from types import ModuleType

import pytest

from azimuthd.core.capabilities.plugins.extensions import ExtensionError, require_component
from azimuthd.core.host.lifecycle.daemon import load_config
from azimuthd.core.runtime.sessions.installed import package_version
from azimuthd.core.host.composition.ledger import Store
from azimuthd.surfaces.qq.product.business_migration import BusinessMigration


def test_installed_config_does_not_open_checkout(tmp_path):
    config = tmp_path / 'config.json'
    config.write_text(json.dumps({'state_dir': str(tmp_path), 'db_path': str(tmp_path / 'core.sqlite3')}))
    assert load_config(config)['_loaded_generation'] == {'package_version': package_version()}
    assert not (tmp_path / 'checkout.lock').exists()


def test_incident_reporting_requires_explicit_binding():
    assert require_component({}, 'core.incidents', required=False) is None
    with pytest.raises(ExtensionError, match='core.incidents: explicit extension binding required'):
        require_component({}, 'core.incidents', required=True)


@pytest.mark.parametrize('core_version,compatible_version', [
    ('0.4.1', '0.4'),
    ('0.4.1', '0.4.0'),
    ('0.4.1', '0.4.2a1'),
    ('0.4.1', '0.4.2b1'),
    ('0.4.1', '0.4.2.dev2'),
    ('0.4.1', '0.4.1rc1'),
    ('1.2.3', '1.9'),
    ('1.2.3', '1.9.0'),
    ('1.2.3', '1.0.0rc1'),
])
@pytest.mark.parametrize('version_field', ['binding', 'module'])
def test_extension_compatible_release_segment_loads(monkeypatch, core_version,
                                                   compatible_version, version_field):
    import azimuthd.core.capabilities.plugins.extensions as extensions

    monkeypatch.setattr(extensions, '__version__', core_version)
    module = ModuleType('sample_extension')
    module.CORE_VERSION = core_version if version_field == 'binding' else compatible_version
    monkeypatch.setattr(extensions, 'import_component', lambda _: module)
    binding_version = compatible_version if version_field == 'binding' else core_version
    config = {'extensions': {'sample': {'module': module.__name__, 'version': binding_version}}}

    assert extensions.component(config, 'sample') is module


@pytest.mark.parametrize('version_field', ['binding', 'module'])
@pytest.mark.parametrize('candidate_version', [
    '0.0.1', '0.3.9', '0.5.0', '1.0.0', 'not-a-version', '', None, 4,
])
def test_extension_rejects_invalid_or_incompatible_release_segment(
        monkeypatch, version_field, candidate_version):
    import azimuthd.core.capabilities.plugins.extensions as extensions

    monkeypatch.setattr(extensions, '__version__', '0.4.1')
    module = ModuleType('sample_extension')
    module.CORE_VERSION = candidate_version if version_field == 'module' else '0.4.1'
    monkeypatch.setattr(extensions, 'import_component', lambda _: module)
    binding_version = candidate_version if version_field == 'binding' else '0.4.1'
    config = {'extensions': {'sample': {'module': module.__name__, 'version': binding_version}}}

    with pytest.raises(ExtensionError, match='sample:'):
        extensions.component(config, 'sample')


@pytest.mark.parametrize('candidate_version', ['0.9.9', '2.0.0'])
@pytest.mark.parametrize('version_field', ['binding', 'module'])
def test_extension_rejects_cross_major_for_core_one_plus(monkeypatch, candidate_version,
                                                         version_field):
    import azimuthd.core.capabilities.plugins.extensions as extensions

    monkeypatch.setattr(extensions, '__version__', '1.2.3')
    module = ModuleType('sample_extension')
    module.CORE_VERSION = candidate_version if version_field == 'module' else '1.2.3'
    monkeypatch.setattr(extensions, 'import_component', lambda _: module)
    binding_version = candidate_version if version_field == 'binding' else '1.2.3'
    config = {'extensions': {'sample': {'module': module.__name__, 'version': binding_version}}}

    with pytest.raises(ExtensionError, match='sample:'):
        extensions.component(config, 'sample')


async def test_public_core_health_without_incident_extension(tmp_path):
    import httpx

    from azimuthd.core.host.composition.message_app import create_app
    from azimuthd.core.custody.outbox import Delivery

    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        app = create_app(store, Delivery(store, {}), run_delivery=False)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://core') as client:
            health = (await client.get('/health')).json()
        assert health['ok'] is True
        assert health['incident_bridge']['configured'] is False


async def test_missing_new_qq_history_needs_no_legacy_source(tmp_path):
    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        migration = BusinessMigration(store)
        path = tmp_path / 'new-group' / 'history.sqlite3'
        assert (await migration.source_on_host(path, '123'))['tables'] == {}
        assert not path.exists()
        with pytest.raises(FileNotFoundError):
            migration.source(path, '123')
