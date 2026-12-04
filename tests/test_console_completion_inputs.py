"""Exact temporal inputs, captured before legacy epoch/conditional aliases."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json

import pytest
from sqlalchemy import create_engine, event, select, update
from sqlalchemy.orm import Session

from app import main, console_completion_inputs as inputs, console_read_models as rm
from test_console_cost_adapter import cost_model
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import settle

AT = datetime(2026, 12, 4, 10, 20, 30, 123456, tzinfo=timezone.utc)


def row(kind):
    result = {}
    for field, spec in inputs.FIELDS[kind].items():
        result[field] = (None if spec.endswith('?') else AT if spec == 'time'
            else 1 if spec == 'id' else 0 if spec == 'count' else True if spec == 'bool'
            else 0.0 if spec == 'number' else 'DISCOVERED')
    return result


@pytest.mark.parametrize('kind', inputs.KINDS)
def test_fixed_packet_allowlist_has_no_credentials_or_unrelated_bodies(kind):
    values = row(kind)
    packet = inputs.encode(kind, dict(values, par_url='SECRET', object_key='SECRET', secret_ocid='SECRET',
        aws_endpoint_snapshot_json='SECRET', metadata_json='SECRET', error='SECRET'))
    assert set(packet) == {'completion_input_version', 'completion_input'}
    assert set(packet['completion_input']) == set(inputs.FIELDS[kind])
    assert 'SECRET' not in json.dumps(packet)
    assert inputs.packet(kind, json.loads(json.dumps(packet))) == packet['completion_input']
    assert inputs.encode('restore_attempts', {}) == {}  # Outside the completion context packet contract.


def test_requested_and_available_are_independent_exact_utc_inputs_not_epoch_aliases():
    values = dict(row('objects'), restored_at=AT, restore_requested_at=None,
        transfer_elapsed_seconds=.000001, size_bytes=2**60+3)
    packet = inputs.encode('objects', values)
    assert inputs.packet('objects', packet) == dict(values, restored_at=AT.isoformat())
    original = AT.astimezone(timezone(timedelta(hours=-3)))
    values['restored_at'] = original.isoformat()
    assert inputs.encode('objects', values) == packet
    values['restore_requested_at'] = AT.replace(tzinfo=None)
    expected = inputs.packet('objects', inputs.encode('objects', values))
    assert expected['restore_requested_at'] == expected['restored_at'] == AT.isoformat()
    assert expected['size_bytes'] == 2**60+3


def test_null_and_zero_frozen_settings_and_estimates_remain_distinct():
    packet = inputs.encode('runtime_settings', dict(row('runtime_settings'), max_throughput_mbps=0,
        continuous_transfer_min_marginal_gain_mbps=0))
    assert inputs.packet('runtime_settings', packet)['max_throughput_mbps'] == 0
    source = dict(row('sources'), completion_estimate_json=json.dumps(dict(schema=3, link_mbps=0,
        planning_mbps=900.25, restore_forecast={'bulk': {'first_seconds': 0, 'complete_seconds': 123.456}})))
    packet = inputs.encode('sources', source)
    before = deepcopy(packet)
    value = inputs.packet('sources', packet)
    assert value['completion_estimate_json']['link_mbps'] == 0
    assert value['completion_estimated_transfer_seconds'] is None
    value['completion_estimate_json']['restore_forecast']['bulk']['first_seconds'] = 7
    assert packet == before  # No shared nested mutable state.
    source['completion_estimated_transfer_seconds'] = 0
    assert inputs.packet('sources', inputs.encode('sources', source))['completion_estimated_transfer_seconds'] == 0
    source['completion_estimate_json'] = '{"schema":1,"link_mbps":null,"planning_mbps":null}'
    assert inputs.packet('sources', inputs.encode('sources', source))['completion_estimate_json']['link_mbps'] is None


@pytest.mark.parametrize('kind,field,invalid', [
    ('objects', 'source_id', True), ('objects', 'wave_id', 0), ('objects', 'source_id', 2**63),
    ('objects', 'restored_at', 123456), ('objects', 'is_current_revision', 2),
    ('objects', 'size_bytes', -1), ('objects', 'transfer_elapsed_seconds', float('inf')),
    ('waves', 'planned_restore_at', 'not-a-date'), ('sources', 'status', 'x'*33),
    ('runtime_settings', 'max_throughput_mbps', 1.5),
    ('transfer_lane_measurements', 'aggregate_mbps', float('nan')),
    ('transfer_queue_items', 'attempts', True),
    ('sources', 'completion_estimate_json', '[]'), ('sources', 'completion_estimate_json', '{"x":NaN}'),
    ('sources', 'completion_estimate_json', '{"x":'+ '['*30+'0'+']'*30+'}'),
    ('sources', 'completion_estimate_json', '{"x":['+','.join('0' for _ in range(4096))+']}'),
])
def test_invalid_metadata_is_known_invalid_and_not_an_infinite_replay_hole(kind, field, invalid):
    packet = inputs.encode(kind, dict(row(kind), **{field: invalid}))
    assert packet == dict(completion_input_version=1, completion_input=None)
    with pytest.raises(ValueError, match='Invalid applied'):
        inputs.packet(kind, packet)


@pytest.mark.parametrize('kind', inputs.KINDS)
def test_missing_and_future_packets_are_not_accepted_as_zero_or_rewritten(kind):
    for version in (None, 0, 2, True):
        packet = dict(completion_input_version=version, completion_input=row(kind))
        original = deepcopy(packet)
        with pytest.raises(inputs.InputUpgradePending):
            inputs.packet(kind, packet)
        assert packet == original
    values = row(kind)
    values.pop(next(iter(values)))
    assert inputs.encode(kind, values)['completion_input'] is None


def test_bounded_complete_basis_never_becomes_silent_preview_or_default():
    source = dict(row('sources'), completion_estimate_json='{"restore_confidence":"'+'😀'*65000+'"}')
    packet = inputs.encode('sources', source)
    assert packet['completion_input']['completion_estimate_json']['restore_confidence'] == '😀'*65000
    assert len(rm.dumps(packet)) < inputs.MAX_PACKET
    source['completion_estimate_json'] += ' ' * 1000
    assert inputs.encode('sources', source)['completion_input'] is None
    assert inputs.encode('sources', dict(row('sources'), completion_basis_oversized=True))['completion_input'] is None


@pytest.mark.parametrize('basis', [{'par_url': 'SECRET'}, {'schema': 4}, {'planner': {'endpoint': 'SECRET'}},
    {'restore_forecast': {'bucket': 'SECRET'}}, {'restore_forecast': {'bulk': {'par_url': 'SECRET'}}},
    {'link_mbps': {'secret': 'SECRET'}}])
def test_unknown_estimate_contract_is_quarantined_without_persisting_unknown_settings(basis):
    packet = inputs.encode('sources', dict(row('sources'), completion_estimate_json=json.dumps(basis)))
    assert packet['completion_input'] is None and 'SECRET' not in rm.dumps(packet)


def test_applied_packets_are_canonical_not_type_coercion_of_unknown_data():
    packet = inputs.encode('objects', row('objects'))
    packet['completion_input']['is_current_revision'] = 1
    with pytest.raises(ValueError, match='Invalid applied'):
        inputs.packet('objects', packet)
    packet = inputs.encode('objects', row('objects'))
    packet['completion_input']['unexpected'] = 'not retained'
    with pytest.raises(ValueError, match='Invalid applied'):
        inputs.packet('objects', packet)


@pytest.fixture(params=['sqlite', 'postgres'])
def input_model(request):
    engine = create_engine('sqlite+pysqlite:///:memory:') if request.param == 'sqlite' else request.getfixturevalue('pricing_postgres')
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        session.add(main.MigrationProject(id=1, name='Input project'))
        session.add(main.RuntimeSettings(id=1, max_throughput_mbps=0))
        session.add(main.Source(id=1, name='Input source', s3_bucket='bucket', aws_region='sa-east-1',
            destination_bucket='dest', completion_estimate_json='{"schema":3,"link_mbps":0}',
            completion_estimate_created_at=AT, completion_estimated_transfer_seconds=.123456))
        session.flush()
        session.add(main.Wave(id=1, source_id=1, name='Input wave', max_bytes=2**60+3, restore_days=4,
            restore_tier='BULK', planned_restore_at=AT, predicted_restore_complete_seconds=.123456,
            transfer_observed_completed_at=AT+timedelta(microseconds=17)))
        session.flush()
        session.add(main.ObjectRecord(id=1, source_id=1, wave_id=1, object_key='private-key',
            size_bytes=2**60+3, storage_class='GLACIER', restored_at=AT, restore_requested_at=None,
            transfer_elapsed_seconds=.123456))
        session.flush()
        session.add(main.TransferQueueItem(id=1, source_id=1, wave_id=1, project_id=1, object_id=1,
            state='READY', size_bytes=2**60+3, available_at=AT, attempts=2))
        session.add(main.TransferLaneMeasurement(id=1, source_id=1, observed_at=AT,
            aggregate_mbps=1000.125, active_workers=7))
        session.flush()
        session.add(main.TransferLaneSegment(id=1, source_id=1, wave_id=1, queue_item_id=1,
            started_at=AT, completed_at=None, bytes_transferred=0))
        session.add(main.TransferDispatchBatch(id=1, source_id=1, wave_id=None, started_at=AT,
            observed_lane_mbps=123.456, observed_per_raiju_mbps=61.728, host_capacity_factor=0,
            worker_target=2, autoscale_reason='ordinary dispatch', host_capacity_reason=None))
        session.commit()
    yield engine
    if request.param == 'sqlite': engine.dispose()


def test_real_fixed_pk_queries_preserve_context_without_select_star_or_provider_text(input_model):
    statements = []
    def record(_c, _cu, sql, *_args): statements.append(' '.join(sql.lower().split()))
    event.listen(input_model, 'before_cursor_execute', record)
    try:
        with input_model.connect() as connection:
            payloads = rm._payloads(connection, [dict(entity_type=kind, entity_id=1) for kind in inputs.KINDS])
    finally:
        event.remove(input_model, 'before_cursor_execute', record)
    packets = {kind: inputs.packet(kind, payloads[(kind, 1)]) for kind in inputs.KINDS}
    assert packets['objects']['restored_at'] == AT.isoformat()
    assert packets['objects']['restore_requested_at'] is None
    assert 'fact_restored_at' not in payloads[('objects', 1)]  # Existing restore timing remains conditional.
    assert payloads[('objects', 1)]['r'] == int(AT.timestamp())  # Legacy alias unchanged.
    assert packets['objects']['transfer_elapsed_seconds'] == .123456
    assert packets['waves']['transfer_observed_completed_at'] == (AT+timedelta(microseconds=17)).isoformat()
    assert packets['sources']['completion_estimate_created_at'] == AT.isoformat()
    assert packets['runtime_settings']['max_throughput_mbps'] == 0
    assert packets['transfer_queue_items']['available_at'] == AT.isoformat()
    assert packets['transfer_queue_items']['attempts'] == 2
    assert packets['transfer_lane_measurements']['active_workers'] == 7
    assert packets['transfer_dispatch_batches']['wave_id'] is None  # Source-only decisions remain part of the report.
    assert packets['transfer_dispatch_batches']['observed_lane_mbps'] == 123.456
    assert packets['transfer_dispatch_batches']['host_capacity_factor'] == 0.0
    assert not any(token in statement for statement in statements for token in (
        'select *', 'count(', 'sum(', 'completion_estimate_json from', 'metadata_json', 'aws_endpoint_snapshot_json'))
    source_query = next(statement for statement in statements if ' from sources ' in statement)
    assert 'case when length(completion_estimate_json)<=65536' in source_query
    assert ' where id in ' in source_query
    assert not any(statement.startswith(('insert ', 'update ', 'delete ')) for statement in statements)


def test_sql_boundary_quarantines_oversized_basis_without_fetching_it(input_model):
    with input_model.begin() as connection:
        connection.execute(update(main.Source).where(main.Source.id == 1).values(completion_estimate_json='x'*70000))
    with input_model.connect() as connection:
        payload = rm._payloads(connection, [dict(entity_type='sources', entity_id=1)])[('sources', 1)]
    assert payload['completion_input'] is None
    assert len(rm.dumps(payload)) < 3000 and 'x'*100 not in rm.dumps(payload)


@pytest.mark.parametrize('reasons', [('x'*10000+' THROTTLED', '', 'ordinary'),
    (None, 'normal', 'x'*10000+' retry'), ('marginal', '', 'gain'),
    ('marginal', None, 'gain'), ('marginal', ' ', 'gain'), (None, None, '')])
def test_full_reason_flags_match_legacy_classifier_even_beyond_preview(input_model, reasons):
    fields = dict(zip(inputs.REASONS, reasons))
    with input_model.begin() as connection:
        connection.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1).values(**fields))
    with input_model.connect() as connection:
        payload = rm._payloads(connection, [dict(entity_type='transfer_dispatch_batches', entity_id=1)])[
            ('transfer_dispatch_batches', 1)]
    packet = inputs.packet('transfer_dispatch_batches', payload)
    text = ' '.join(filter(None, reasons)).lower()
    assert packet['completion_throttle_retry'] == ('throttl' in text or 'retry' in text)
    assert packet['completion_marginal_gain'] == ('marginal gain' in text)
    assert not any(field in packet for field in inputs.REASONS)
    assert len(rm.dumps(payload)) < 10000  # Full long texts never cross the SQL driver.


def test_real_root_updates_subsecond_evidence_even_when_legacy_second_alias_is_equal(cost_model):
    def applied():
        with cost_model.connect() as connection:
            return json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(
                rm.ledger.c.entity_type == 'objects', rm.ledger.c.entity_id == 3)))
    before = applied()
    exact = inputs.packet('objects', before)
    requested = datetime.fromisoformat(exact['restore_requested_at'])+timedelta(microseconds=7)
    with cost_model.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 3).values(
            restore_requested_at=requested, transfer_elapsed_seconds=.234567))
    settle(cost_model)
    after = applied()
    assert after['q'] == before['q']
    assert inputs.packet('objects', after)['restore_requested_at'] == requested.isoformat()
    assert inputs.packet('objects', after)['transfer_elapsed_seconds'] == .234567
