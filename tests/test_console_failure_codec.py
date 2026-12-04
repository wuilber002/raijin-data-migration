"""Independent legacy signatures, bounded output, never a prefix group key."""

import hashlib
import json
import random

import pytest

from app import console_failure_codec as codec


def original(item):
    try: details = json.loads(item['priority_details_json'] or '{}')
    except (ValueError, TypeError): details = {}
    evidence = details.get('last_transfer_error') if isinstance(details, dict) else None
    return evidence if isinstance(evidence, dict) else {'message': item['decision_reason'] or 'Permanent transfer failure'}


@pytest.mark.parametrize('raw,reason', [(None, None), ('', ''), ('[]', 'fallback'), ('{bad', 'fallback'),
    ('{"last_transfer_error":[]}', 'fallback'), ('{"last_transfer_error":{}}', None),
    ('{"last_transfer_error":{"message":null,"aws":{"http_status":403}}}', None)])
def test_fallback_and_valid_shapes_keep_complete_legacy_signature(raw, reason):
    item = dict(priority_details_json=raw, decision_reason=reason)
    expected = json.dumps(original(item), sort_keys=True, default=str)
    result = codec.encode(item, check=lambda: None)
    assert result['canonical'] == expected
    assert result['signature'] == hashlib.sha256(expected.encode('ascii')).hexdigest()
    assert json.loads(result['preview'])['complete']


def test_unknown_nested_fields_unicode_and_tail_survive_while_preview_is_explicitly_partial():
    evidence = {'message': '😀'*9000+'tail', 'aws': {'provider_message': 'detail'*2000},
        'not_in_old_cards': {'deep': [dict(value=identity) for identity in range(100)]}}
    item = dict(priority_details_json=json.dumps({'last_transfer_error': evidence}), decision_reason='unused')
    result = codec.encode(item, check=lambda: None)
    assert json.loads(result['canonical']) == evidence
    value = json.loads(result['preview'])
    assert value['evidence']['message'] == '😀'*codec.MAX_STRING
    assert not value['complete'] and value['details']
    assert len(value['evidence']['not_in_old_cards']['deep']) == 10
    assert len(result['preview']) <= codec.MAX_PACKET


def test_preview_budgets_and_marker_paths_do_not_copy_growing_member_sets_or_long_names():
    evidence = {'message': 'visible', 'aws': {'error_code': 'Denied'}}
    evidence.update({f'field-{identity}': {'nested': '😀'*30} for identity in range(2000)})
    evidence['name'*1000] = 'value'
    result = codec.encode(dict(priority_details_json=json.dumps({'last_transfer_error': evidence}), decision_reason=None), check=lambda: None)
    value = json.loads(result['preview'])
    assert value['evidence']['message'] == 'visible' and value['evidence']['aws']['error_code'] == 'Denied'
    assert not value['complete'] and len(value['details']) <= codec.MAX_MARKERS
    assert all(len(codec.dumps(entry['path'])) <= 512 for entry in value['details'])
    assert len(result['preview']) <= codec.MAX_PACKET and json.loads(result['canonical']) == evidence


def test_many_omitted_long_members_have_bounded_explicit_markers():
    evidence = {'message': 'visible'}
    evidence.update({f'field-{identity}-'+'x'*130: list(range(11)) for identity in range(70)})
    result = codec.encode(dict(priority_details_json=json.dumps({'last_transfer_error': evidence}), decision_reason=None), check=lambda: None)
    value = json.loads(result['preview'])
    assert not value['complete'] and value['additional_details']
    assert len(value['details']) == codec.MAX_MARKERS
    assert any(entry['reason'] == 'MEMBER_NAME_PREVIEW' for entry in value['details'])
    assert all(len(codec.dumps(entry['path'])) <= 512 for entry in value['details'])


def test_randomized_valid_evidence_matches_an_independent_signature_not_the_preview():
    randomizer = random.Random(64100)
    def value(depth):
        if depth and randomizer.randrange(3) == 0:
            return [value(depth-1) for _ in range(randomizer.randrange(5))]
        if depth and randomizer.randrange(3) == 0:
            return {f'key-{index}': value(depth-1) for index in range(randomizer.randrange(5))}
        return randomizer.choice([None, True, False, 2**60+3, 1.0, '😀\\"\n', 'x'*2000])
    for _ in range(100):
        evidence = {'message': value(3), 'extra': value(3)}
        item = dict(priority_details_json=json.dumps({'last_transfer_error': evidence}), decision_reason=None)
        result = codec.encode(item, check=lambda: None)
        expected = json.dumps(original(item), sort_keys=True, default=str)
        assert result['canonical'] == expected and result['signature'] == hashlib.sha256(expected.encode('ascii')).hexdigest()
        assert len(result['preview']) <= codec.MAX_PACKET


def test_nonfinite_invalid_unicode_and_expired_budget_are_not_silently_sanitized_into_other_groups():
    for value in (float('nan'), float('inf'), '\ud800'):
        item = dict(priority_details_json=json.dumps({'last_transfer_error': {'message': value}}), decision_reason=None)
        with pytest.raises((ValueError, UnicodeError)): codec.encode(item, check=lambda: None)
    calls = []
    def expired(): calls.append(1); raise TimeoutError('admitted budget ended')
    with pytest.raises(TimeoutError): codec.encode({'priority_details_json': '{unread'}, check=expired)
    assert len(calls) == 1
