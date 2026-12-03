"""Report history counters share Root compensation, replay and namespaces."""

import json

import pytest
from sqlalchemy import delete, event, select, update
from sqlalchemy.orm import Session

from app import main, console_read_models as rm, console_report_statistics as reports
from test_console_cost_adapter import cost_model
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import settle


@pytest.mark.parametrize('kind', reports.KINDS)
def test_packets_are_numeric_allowlisted_and_do_not_capture_report_bodies(kind):
    packet = reports.encode(kind, dict(secret_ocid='not-retained', manifest_key='not-retained',
        failure_summary='not-retained', job_id='not-retained', **{field: 3 for field in reports.FIELDS[kind]}))
    assert packet['report_statistics_version'] == reports.VERSION
    assert packet['report_statistics_values'] == {'objects': 1, **{field: 3 for field in reports.FIELDS[kind]}}
    assert 'not-retained' not in json.dumps(packet)
    assert reports.contributions(kind, packet) == {}
    packet.update(s=1, w=2)
    assert set(reports.contributions(kind, packet)) == {(scope, 1 if scope == 'source' else 2, 'report:'+kind)
        for scope in reports.SCOPES[kind]}


@pytest.mark.parametrize('invalid', [-1, True, 1.5, 'broken'])
def test_invalid_counter_is_quarantined_instead_of_breaking_other_consolidation(invalid):
    packet = reports.encode('transfer_lane_segments', {'bytes_transferred': invalid})
    assert packet['report_statistics_values'] == {'objects': 1, 'invalid_objects': 1}


def test_legacy_unknown_packets_do_not_subtract_counters_never_accounted():
    assert reports.contributions('restore_attempts', {'s': 1, 'w': 1}) == {}
    assert reports.encode('objects', {}) == {}


def test_missing_field_is_unknown_but_explicit_null_keeps_sql_sum_semantics():
    assert reports.encode('transfer_lane_segments', {})['report_statistics_values']['invalid_objects'] == 1
    assert reports.encode('transfer_lane_segments', {'bytes_transferred': None})['report_statistics_values'] == {'objects': 1}


def test_attempt_source_ownership_is_not_invented_from_a_mutable_wave_parent():
    # Attempts have wave_id, not a source_id column. A source-level report
    # must fold its current waves in its paged producer, not trust a stale
    # denormalized child owner after moving a wave.
    packet = reports.encode('restore_attempts', {field: 0 for field in reports.FIELDS['restore_attempts']})
    assert set(reports.contributions('restore_attempts', dict(packet, s=99, w=1))) == {('wave', 1, 'report:restore_attempts')}
    with pytest.raises(ValueError, match='scope'):
        reports.totals(None, {}, 'restore_attempts', 'source', 99)


@pytest.fixture
def report_model(cost_model):
    with Session(cost_model) as session:
        session.add(main.TransferQueueItem(id=1, project_id=1, source_id=1, wave_id=1,
            object_id=1, size_bytes=1, state='TRANSFERRED'))
        session.flush()
        session.add_all([
            main.TransferLaneSegment(id=1, source_id=1, wave_id=1, queue_item_id=1, bytes_transferred=2**60+3),
            main.TransferLaneSegment(id=2, source_id=1, wave_id=1, queue_item_id=1, bytes_transferred=0),
            main.TransferDispatchBatch(id=1, source_id=1, wave_id=1),
            main.TransferDispatchBatch(id=2, source_id=1, wave_id=2),
            main.RestoreAttempt(id=1, wave_id=1, aws_region='sa-east-1', batch_describe_requests=2,
                completion_report_list_requests=3, completion_report_get_requests=4),
            main.RestoreAttempt(id=2, wave_id=1, aws_region='sa-east-1', batch_describe_requests=5,
                completion_report_get_requests=7),
        ])
        session.commit()
    settle(cost_model)
    return cost_model


def totals(engine, kind, scope='wave', identity=1):
    with engine.connect() as connection:
        return reports.totals(connection, rm.state(connection), kind, scope, identity)


def test_counts_include_empty_segments_and_keep_large_integer_bytes(report_model):
    assert totals(report_model, 'transfer_lane_segments') == {'objects': 2, 'bytes_transferred': 2**60+3}
    assert totals(report_model, 'transfer_dispatch_batches') == {'objects': 1}
    assert totals(report_model, 'transfer_dispatch_batches', 'source') == {'objects': 2}
    assert totals(report_model, 'restore_attempts') == {'objects': 2, 'batch_describe_requests': 7,
        'completion_report_list_requests': 3, 'completion_report_get_requests': 11}
    assert totals(report_model, 'transfer_lane_segments', identity=3) == {'objects': 0, 'bytes_transferred': 0}


def test_corrections_repeated_delivery_deletion_and_reparenting_compensate(report_model):
    with report_model.begin() as connection:
        for _ in range(3):
            connection.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 1)
                .values(bytes_transferred=100))
        connection.execute(delete(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 2))
        connection.execute(delete(main.RestoreAttempt).where(main.RestoreAttempt.id == 1))
    settle(report_model)
    assert totals(report_model, 'transfer_lane_segments') == {'objects': 1, 'bytes_transferred': 100}
    assert totals(report_model, 'restore_attempts') == {'objects': 1, 'batch_describe_requests': 5,
        'completion_report_list_requests': 0, 'completion_report_get_requests': 7}
    with report_model.begin() as connection:
        connection.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 1).values(wave_id=2))
    settle(report_model)
    assert totals(report_model, 'transfer_lane_segments') == {'objects': 0, 'bytes_transferred': 0}
    assert totals(report_model, 'transfer_lane_segments', identity=2) == {'objects': 1, 'bytes_transferred': 100}
    assert totals(report_model, 'transfer_lane_segments', 'source') == {'objects': 1, 'bytes_transferred': 100}


def test_invalid_row_blocks_only_report_read_and_repair_is_compensated(report_model):
    with report_model.begin() as connection:
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id == 1).values(batch_describe_requests=-1))
    settle(report_model)
    with pytest.raises(rm.ProjectionUnavailable, match='indisponíveis'):
        totals(report_model, 'restore_attempts')
    assert totals(report_model, 'transfer_lane_segments')['objects'] == 2
    with report_model.begin() as connection:
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id == 1).values(batch_describe_requests=10))
    settle(report_model)
    assert totals(report_model, 'restore_attempts')['batch_describe_requests'] == 15


def test_legacy_upgrade_replays_only_metadata_and_never_reads_inventory(report_model):
    with report_model.begin() as connection:
        current = rm.state(connection)
        rows = connection.execute(select(rm.ledger.c.entity_type, rm.ledger.c.entity_id, rm.ledger.c.payload_json)
            .where(rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type.in_(reports.KINDS))).all()
        for kind, identity, raw in rows:
            packet = json.loads(raw)
            packet.pop('report_statistics_version'); packet.pop('report_statistics_values')
            connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id == current['tenant_id'],
                rm.ledger.c.entity_type == kind, rm.ledger.c.entity_id == identity).values(payload_json=rm.dumps(packet)))
        connection.execute(delete(rm.cells).where(rm.cells.c.tenant_id == current['tenant_id'],
            rm.cells.c.dimension.in_(['report:'+kind for kind in reports.KINDS])))
        reports.prepare_upgrade(connection)
        assert not reports.ready(connection, current)
    with pytest.raises(rm.ProjectionUnavailable, match='aguardando'):
        totals(report_model, 'restore_attempts')
    statements = []
    def capture(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(report_model, 'before_cursor_execute', capture)
    try:
        for _ in range(300):
            value = rm.consume(report_model, batch_size=1)
            assert value['processed']+value.get('inventory_processed', 0) <= 1
            with report_model.connect() as connection:
                if reports.ready(connection, rm.state(connection)):
                    break
        else:
            pytest.fail('Metadata replay did not complete')
    finally:
        event.remove(report_model, 'before_cursor_execute', capture)
    assert not any('from objects' in sql or 'join objects' in sql or 'from transfer_queue_items' in sql for sql in statements)
    assert totals(report_model, 'restore_attempts')['completion_report_get_requests'] == 11
    assert totals(report_model, 'transfer_lane_segments')['bytes_transferred'] == 2**60+3


def test_totals_use_only_select_and_reject_another_namespace(report_model):
    statements = []
    def capture(_c, _cu, sql, *_):
        statements.append(sql.lower())
    with report_model.connect() as connection:
        transaction = connection.begin()
        if connection.dialect.name == 'postgresql':
            connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            current = rm.state(connection)
            assert reports.totals(connection, current, 'transfer_lane_segments', 'wave', 1)['objects'] == 2
            with pytest.raises(rm.ProjectionUnavailable):
                reports.totals(connection, dict(current, tenant_id='another-namespace'), 'restore_attempts', 'wave', 1)
        finally:
            event.remove(connection, 'before_cursor_execute', capture)
            transaction.rollback()
    assert statements and all(sql.lstrip().startswith('select ') for sql in statements)
    assert not any('from objects' in sql or 'from restore_attempts' in sql or 'from transfer_lane_segments' in sql
        or 'count(' in sql or 'sum(' in sql for sql in statements)


def test_corrupt_or_oversized_counter_cell_is_not_reported_as_known_zero(report_model):
    with report_model.begin() as connection:
        current = rm.state(connection)
        predicate = (rm.cells.c.tenant_id == current['tenant_id']) & (rm.cells.c.scope_type == 'wave') & (
            rm.cells.c.scope_id == 1) & (rm.cells.c.dimension == 'report:transfer_lane_segments')
        for raw in ('{}', 'null', 'NaN', '{"objects":false}', '{"objects":1,"unexpected":3}', ' '*5000):
            connection.execute(update(rm.cells).where(predicate).values(metrics_json=raw))
            with pytest.raises(rm.ProjectionUnavailable, match='indisponíveis'):
                reports.totals(connection, current, 'transfer_lane_segments', 'wave', 1)


def test_rolled_back_domain_write_does_not_change_report_counters(report_model):
    with pytest.raises(RuntimeError, match='rollback'):
        with report_model.begin() as connection:
            connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id == 1).values(batch_describe_requests=90))
            raise RuntimeError('rollback')
    settle(report_model)
    assert totals(report_model, 'restore_attempts')['batch_describe_requests'] == 7
