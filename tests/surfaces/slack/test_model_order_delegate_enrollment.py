"""The model catalog producer is enrolled as a regular scoped service."""
import json
from pathlib import Path

import pytest

from azimuthd.core.authority.grant import Audience, GrantContext, Principal, compile_grant
from azimuthd.surfaces.slack.product.models.model_order import enroll


def test_catalog_enrollment_stages_scoped_policy_then_provisions_key(tmp_path):
    path = tmp_path / 'config.json'
    path.write_text('{}')
    path.chmod(0o600)
    preview = enroll(path, 'C123')
    assert path.read_text() == '{}'
    staged = enroll(path, 'C123', apply=True, prepare_only=True)
    assert preview['delegate'] == staged['delegate'] == 'automation:model-catalog-watch'
    token = Path(staged['credential_file'])
    assert not token.parent.exists()
    config = json.loads(path.read_text())
    name = staged['service']
    assert 'operations' not in config['services'][name]
    context = GrantContext(services=config['services'], subjects=config['authority_policy']['subjects'])
    principal = Principal('service:' + name, caller_service=name)
    grant = compile_grant(principal, 'slack:C123', Audience.PRIVATE, context)
    for action in ('c2c_send', 'service.receipts', 'status'):
        assert grant.allows(action, 'slack:C123')
        assert not grant.allows(action, 'slack:C999')
    assert not grant.allows('service.status', 'slack:C123')
    assert not grant.allows('display', 'slack:C123')
    assert not grant.allows('recovery', 'slack:C123')
    assert not grant.allows('send_retry', 'slack:C123')
    for address in ('new_thread', 'thread'):
        assert grant.allows_text_send('slack:C123', 'c2c', address, 'catalog-rev')
        assert not grant.allows_text_send('slack:C123', 'display', address, 'catalog-rev')
    assert not grant.allows_text_send('slack:C123', 'c2c', 'channel', 'catalog-rev')
    assert not grant.allows('host_ops') and not grant.manages('slack:C123')
    assert not compile_grant(principal, 'slack:C123', Audience.PUBLIC, context).allows('c2c_send')
    before = path.read_bytes()
    enroll(path, 'C123', apply=True)
    assert token.is_file() and token.stat().st_mode & 0o777 == 0o600
    assert path.read_bytes() == before


def test_existing_registry_is_preserved_and_legacy_unbound_service_is_not_enabled(tmp_path):
    path = tmp_path / 'config.json'
    target = {'platform': 'slack', 'channel': 'C123'}
    name = 'model-catalog-watch'
    custom = {'default_target': target, 'delegate': 'automation:custom', 'credential': 'fixture-only'}
    path.write_text(json.dumps({'services': {name: custom}}))
    path.chmod(0o600)
    before = path.read_bytes()
    result = enroll(path, 'C123', apply=True)
    assert result['delegate'] == 'automation:custom' and 'credential' not in result
    assert path.read_bytes() == before and not (tmp_path / 'companion-credentials').exists()
    with pytest.raises(ValueError, match='refusing to replace'):
        enroll(path, 'C999', apply=True)
    path.write_text(json.dumps({'services': {name: {'default_target': target, 'operations': ['POST /v1/send']}}}))
    before = path.read_bytes()
    with pytest.raises(ValueError, match='explicit delegation'):
        enroll(path, 'C123', apply=True)
    assert path.read_bytes() == before and not (tmp_path / 'companion-credentials').exists()
