from datetime import timedelta
from unittest.mock import Mock

import pytest

from app import express_empty, restore_slack
from test_express_admission import AT, observation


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
