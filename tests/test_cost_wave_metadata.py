"""A reversible wave price policy, without copying arbitrary domain metadata."""

from copy import deepcopy
import json

import pytest

from app import cost_wave_metadata as metadata, console_cost_inputs as inputs


def encoded(**changes):
    row = dict(source_id=34, restore_tier='BULK', restore_days=4,
        name='must-not-be-copied', manifest_key='private manifest', batch_job_id='private job') | changes
    return dict(s=row['source_id'], **inputs.encode('waves', row), **metadata.encode(row))


def test_packet_is_reversible_minimal_and_does_not_retain_freeform_fields():
    value = encoded()
    before = deepcopy(value)
    packet = metadata.packet(value)
    assert set(packet) == metadata.PACKET_FIELDS
    assert packet['source_id'] == 34 and packet['restore_tier'] == 'BULK' and packet['restore_days'] == 4
    assert metadata.validate(json.loads(json.dumps(packet))) == packet
    assert not any(term in json.dumps(packet) for term in ('manifest', 'private', 'must-not'))
    assert value == before


@pytest.mark.parametrize('changes', [dict(source_id=35), dict(restore_tier='STANDARD'), dict(restore_days=7)])
def test_financial_identity_matches_the_existing_input_signature(changes):
    original = metadata.packet(encoded())
    changed = metadata.packet(encoded(**changes))
    assert changed['signature'] != original['signature']
    assert metadata.packet(encoded(name='another public name')) == original


@pytest.mark.parametrize('changes', [dict(source_id=True), dict(source_id=0), dict(restore_days=True),
    dict(restore_days=-1), dict(restore_days='4'), dict(restore_tier=''), dict(restore_tier='x'*17)])
def test_invalid_values_are_not_coerced_into_usable_price_inputs(changes):
    payload = encoded(**changes)
    assert payload['cost_wave_version'] == metadata.VERSION
    assert 'cost_wave_days' not in payload
    with pytest.raises(ValueError):
        metadata.packet(payload)


@pytest.mark.parametrize('value', [None, {}, {'cost_wave_version':0}])
def test_unupgraded_metadata_requires_replay_instead_of_live_fallback(value):
    with pytest.raises(metadata.WaveMetadataUpgradePending):
        metadata.packet(value)


def test_tampering_fields_or_the_signature_is_not_a_valid_frozen_policy():
    value = encoded()
    value['cost_wave_days'] = 9
    with pytest.raises(ValueError):
        metadata.packet(value)
    packet = metadata.packet(encoded())
    for change in (dict(signature='a'*64), dict(restore_tier='STANDARD'), dict(version=2), dict(secret='no')):
        with pytest.raises(ValueError):
            metadata.validate(packet | change)


@pytest.mark.parametrize('field', ['cost_wave_version', 'cost_input_version'])
@pytest.mark.parametrize('value', [True, 1.0, '1', None])
def test_version_identifiers_are_not_coerced_and_can_be_repaired_by_replay(field, value):
    payload = encoded()
    payload[field] = value
    assert metadata.needs_replay(payload)
    with pytest.raises(metadata.WaveMetadataUpgradePending):
        metadata.packet(payload)
