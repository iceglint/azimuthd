"""Shared document contracts including old/new cooperative writer races."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import json
import os

import pytest

from azimuthd.core.policy.routes.hot_document import HotDocument, DocumentConflictError, DocumentUnavailableError


def test_snapshot_and_unchanged_poll(tmp_path):
    path = tmp_path/'config.json'
    path.write_bytes(b'{"items":[1]}')
    reads = []
    document = HotDocument(path, parse=lambda raw: (reads.append(raw), json.loads(raw))[1])
    snapshot, current, error = document.read_state()
    assert current and error is None
    with pytest.raises(TypeError):
        snapshot.value['items'].append(2)
    assert deepcopy(snapshot.value) == {'items': [1]}
    assert document.load_candidate(last_signature=snapshot.signature) == (None, False, None)
    assert len(reads) == 1


@pytest.mark.parametrize('style,suffix', [('append', 'config.json.lock'), ('suffix', 'config.lock')])
def test_historical_lock_name_and_symlink_rejection(tmp_path, style, suffix):
    document = HotDocument(tmp_path/'config.json', parse=json.loads, lock_style=style)
    with document.locked():
        assert (tmp_path/suffix).is_file()
    (tmp_path/suffix).unlink()
    (tmp_path/suffix).symlink_to(tmp_path/'elsewhere')
    with pytest.raises((OSError, DocumentUnavailableError)):
        with document.locked():
            pass


def test_same_version_race_only_one_publication(tmp_path):
    path = tmp_path/'config.json'
    path.write_text('{"version":1,"value":0}')
    def writer(value):
        document = HotDocument(path, parse=json.loads, version_of=lambda data: data['version'], monotonic_version=True)
        try:
            document.publish(lambda _: json.dumps({'version': 2, 'value': value}).encode(), expected_version=1)
            return 'applied'
        except DocumentConflictError:
            return 'conflict'
    with ThreadPoolExecutor(2) as pool:
        assert sorted(pool.map(writer, (1, 2))) == ['applied', 'conflict']


def test_inplace_signature_collision_forces_commit_read(tmp_path, monkeypatch):
    from azimuthd.core.policy.routes import hot_document
    path = tmp_path/'config.json'
    path.write_text('{"v":1}')
    document = HotDocument(path, parse=json.loads)
    first, _, _ = document.read_state()
    monkeypatch.setattr(hot_document, '_signature', lambda _: first.signature)
    with path.open('r+b') as stream:
        stream.write(b'{"v":2}')
    assert document.read_state()[0].digest == first.digest
    current, valid, _ = document.read_state(bypass_cache=True)
    assert valid and current.digest != first.digest
    with pytest.raises(DocumentConflictError):
        document.publish(lambda _: b'{"v":3}', expected_digest=first.digest)
    assert json.loads(path.read_bytes()) == {'v': 2}


def test_dry_run_and_last_good(tmp_path):
    path = tmp_path/'config.json'
    document = HotDocument(path, parse=json.loads)
    document.publish(lambda _: b'{"v":1}', dry_run=True)
    assert not path.exists()
    document.publish(lambda _: b'{"v":1}')
    path.write_bytes(b'bad')
    snapshot, current, error = document.read_state()
    assert snapshot.value == {'v': 1} and not current and error
