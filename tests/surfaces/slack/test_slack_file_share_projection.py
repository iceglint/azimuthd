"""Slack files.info transport evidence is independent of Core audience policy."""
from types import SimpleNamespace

import pytest

from azimuthd.core.edge.ports.contracts import CortexError, Target
from azimuthd.surfaces.slack.product.media import MediaAdapter
from azimuthd.surfaces.slack.transport.file_transport import SlackFiles


@pytest.mark.asyncio
@pytest.mark.parametrize('bucket', ['public', 'private'])
async def test_share_metadata_binds_native_file_and_receipt_to_destination(tmp_path, bucket):
    root = '1.000001'
    raw = {'id': 'F123', 'shares': {bucket: {'C1': [{'ts': '1.000002', 'thread_ts': root}]}},
           'channels': ['CLEGACY']}
    web = SimpleNamespace(files_info=lambda **args: {'ok': True, 'file': raw})
    media = MediaAdapter('slack', tmp_path, slack=web)
    refs = await media.references(SimpleNamespace(target=Target('slack', 'C1')), 'F123')
    assert refs[0]['_verified_slack_info'] is raw
    assert await media.references(SimpleNamespace(target=Target('slack', 'CLEGACY')), 'F123')
    with pytest.raises(CortexError, match='slack_media_not_found'):
        await media.references(SimpleNamespace(target=Target('slack', 'C2')), 'F123')

    upload = SlackFiles(web)
    receipt = {'file_id': 'F123', 'target': {'channel': 'C1', 'thread_ts': root}}
    confirmed, unshared = await upload.readback(receipt)
    assert confirmed['share_ts'] == '1.000002' and not unshared
    assert await upload.readback({**receipt, 'target': {'channel': 'C1', 'thread_ts': '2.000001'}}) == (None, False)
    assert await upload.readback({**receipt, 'target': {'channel': 'CLEGACY'}}) == (None, False)
    raw.clear()
    raw['id'] = 'F123'
    assert await upload.readback(receipt) == (None, False)  # Incomplete response.
    raw['shares'] = {}
    assert await upload.readback(receipt) == (None, True)   # Explicitly unshared.
