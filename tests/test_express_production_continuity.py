from datetime import timedelta
from unittest.mock import Mock
from types import SimpleNamespace

import pytest

from app import express_empty, restore_slack
from test_express_admission import AT, observation


def test_settled_standard_requires_same_completed_receipt():
    lease = SimpleNamespace(source_id=1, wave_id=154, object_id=23, size_bytes=100)
    evidence = dict(t='TRANSFERRED', d='OCI_ACCEPTED', k='STANDARD', p=100, x=AT)
    row = SimpleNamespace(id=23, source_id=1, wave_id=154, size_bytes=100,
        is_current_revision=True, storage_class='STANDARD', state='TRANSFERRED',
        restore_expires_at=None, transfer_progress_bytes=100, transferred_at=AT,
        delivery_integrity_status='OCI_ACCEPTED', delivery_integrity_verified_at=AT)
    assert restore_slack.settled_standard(evidence, lease, set(), row)
    assert not restore_slack.settled_standard(evidence, lease, {23}, row)
    assert not restore_slack.settled_standard(dict(evidence, k='GLACIER'), lease, set(), row)
    assert not restore_slack.settled_standard(dict(evidence, p=99), lease, set(), row)
    row.wave_id = 153
    assert not restore_slack.settled_standard(evidence, lease, set(), row)


def test_peer_is_charged_to_restore_but_not_issue_clock():
    peer, part = 50_000_000_000, 64 * 1024**2
    budget = observation()
    def fits():
        return restore_slack.checkpoint_fits(budget, part + peer, AT, AT + timedelta(seconds=15),
                                             5, competing_bytes=peer)
    assert fits()
    budget['minimum_slack_seconds'] = 300
    assert not fits()
    assert not restore_slack.checkpoint_fits(budget, part, AT, AT + timedelta(seconds=15), 5,
                                             competing_bytes=peer)


def test_empty_delivery_is_conditional_and_bound_to_source():
    gate, client = Mock(), Mock()
    meta = {'raijin-object-id': '23', 'raijin-source-etag': 'abc'}
    headers = {'content-length': '0', 'etag': 'receipt',
               **{'opc-meta-' + k: v for k, v in meta.items()}}
    client.head_object.return_value.headers = headers
    args = gate, client, 'ns', 'bucket', 'key', meta, None, 'checksum', (None, None, None)
    express_empty.deliver(*args)
    assert client.put_object.call_args.kwargs['if_none_match'] == '*'
    assert gate.check_unresolved.call_count == 2
    headers['opc-meta-raijin-object-id'] = 'different'
    with pytest.raises(RuntimeError, match='evidence mismatch'):
        express_empty.deliver(*args)
