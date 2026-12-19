import json
from pathlib import Path
import runpy

import pytest


verify_native_outputs = runpy.run_path(
    str(Path(__file__).resolve().parents[2] / 'scripts' / 'smoke_upgrade.py')
)['verify_native_outputs']


@pytest.fixture
def output_evidence():
    bodies = ('queued-first\nqueued-next', 'unsubmitted-first', 'lost-next', 'live-first', 'live-next')
    records = []
    deliveries = []
    for index, body in enumerate(bodies):
        delivery_id = f'business-{index}'
        records.append({'key': delivery_id + ':0', 'text': 'Mock: ' + body,
                        'message_id': f'native-{index}'})
        deliveries.append({'delivery_id': delivery_id, 'source_session': body.split('-')[0],
                           'request_key': f'turn:turn-{index}',
                           'request': json.dumps({'source_turn_id': f'turn-{index}'})})
    records.append({'key': 'notice:0', 'text': 'worker_lost', 'message_id': 'native-notice'})
    deliveries.append({'delivery_id': 'notice', 'source_session': 'lost',
                       'request_key': 'worker-lost:lost-turn', 'request': None})
    return records, deliveries


def test_normal_upgrade_counts_business_and_notices_separately(output_evidence):
    records, deliveries = output_evidence
    evidence = verify_native_outputs([], records, deliveries, restored=False)
    assert evidence['native_write_counts']['new'] == {
        'business_reply': 5, 'exception_notice': 1, 'partial_output': 0,
    }
    assert evidence['business_body_counts']['queued-first\nqueued-next'] == {
        'existing': 0, 'new': 1, 'total': 1,
    }


def test_normal_upgrade_rejects_repeated_body_on_distinct_turns(output_evidence):
    records, deliveries = output_evidence
    records.append({'key': 'extra:0', 'text': 'Mock: queued-first\nqueued-next',
                    'message_id': 'native-extra'})
    deliveries.append({'delivery_id': 'extra', 'source_session': 'queued',
                       'request_key': 'turn:extra-turn',
                       'request': json.dumps({'source_turn_id': 'extra-turn'})})
    with pytest.raises(AssertionError, match='normal upgrade produced multiple business replies'):
        verify_native_outputs([], records, deliveries, restored=False)


@pytest.mark.parametrize('replayed', [False, True])
def test_restore_accepts_existing_output_with_or_without_replay(output_evidence, replayed):
    records, deliveries = output_evidence
    existing = list(records)
    if replayed:
        records.append({'key': 'replay:0', 'text': 'Mock: queued-first\nqueued-next',
                        'message_id': 'native-replay'})
        deliveries.append({'delivery_id': 'replay', 'source_session': 'queued',
                           'request_key': 'turn:new-turn',
                           'request': json.dumps({'source_turn_id': 'new-turn'})})
    evidence = verify_native_outputs(existing, records, deliveries, restored=True)
    assert [row['key'] for row in evidence['existing_native_outputs']] == [
        row['key'] for row in existing
    ]
    assert len(evidence['existing_native_outputs']) == len(existing)
    assert evidence['native_write_counts']['new']['business_reply'] == int(replayed)
    assert evidence['business_body_counts']['queued-first\nqueued-next'] == {
        'existing': 1, 'new': int(replayed), 'total': 1 + int(replayed),
    }


@pytest.mark.parametrize('restored', [False, True])
def test_distinct_deliveries_cannot_send_one_turn_twice(output_evidence, restored):
    records, deliveries = output_evidence
    existing = list(records) if restored else []
    records.append({'key': 'duplicate:0', 'text': 'another body', 'message_id': 'native-duplicate'})
    deliveries.append({**deliveries[0], 'delivery_id': 'duplicate', 'request_key': 'another-request'})
    with pytest.raises(AssertionError, match='multiple business replies for one Mock turn'):
        verify_native_outputs(existing, records, deliveries, restored=restored)


def test_restore_rejects_multiple_new_copies_across_turns(output_evidence):
    records, deliveries = output_evidence
    existing = list(records)
    for index in range(2):
        records.append({'key': f'replay-{index}:0', 'text': 'Mock: queued-first\nqueued-next',
                        'message_id': f'native-replay-{index}'})
        deliveries.append({'delivery_id': f'replay-{index}', 'source_session': 'queued',
                           'request_key': f'turn:replay-{index}',
                           'request': json.dumps({'source_turn_id': f'replay-{index}'})})
    with pytest.raises(AssertionError, match='multiple new business replies'):
        verify_native_outputs(existing, records, deliveries, restored=True)


def test_notice_cannot_substitute_for_missing_business_output(output_evidence):
    records, deliveries = output_evidence
    records.pop(0)
    records[-1]['text'] = 'queued-first\nqueued-next'
    with pytest.raises(AssertionError, match='business input did not reach output'):
        verify_native_outputs(records, records, deliveries, restored=True)


def test_restore_rejects_multiple_new_notices_for_one_turn(output_evidence):
    records, deliveries = output_evidence
    existing = list(records)
    for index in range(2):
        records.append({'key': f'notice-{index}:0', 'text': 'worker_lost',
                        'message_id': f'native-notice-{index}'})
        deliveries.append({**deliveries[-1], 'delivery_id': f'notice-{index}'})
    with pytest.raises(AssertionError, match='multiple new exception notices for one turn'):
        verify_native_outputs(existing, records, deliveries, restored=True)
