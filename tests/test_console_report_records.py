"""Applied report histories: bounded seeks, compensation and upgrade coverage."""

from datetime import timedelta
import json

import pytest
from sqlalchemy import delete, event, insert, select, text, update
from sqlalchemy.orm import Session

from app import main, console_read_models as rm, console_read_facts as facts
from app import console_report_records as records
from test_console_report_statistics import report_model
from test_console_cost_adapter import cost_model, AT
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import settle
from test_console_wave_report_header import prepared, normalized


def page(engine, kind, wave=1, **options):
    with engine.connect() as connection:
        return records.page(connection, rm.state(connection), wave, kind, **options)


def test_history_preserves_zero_byte_segments_large_numbers_and_metadata(report_model):
    result = page(report_model, 'transfer_lane_segments', limit=1)
    assert len(result['items']) == 1 and result['next']
    following = page(report_model, 'transfer_lane_segments', after=result['next'], limit=1)
    assert following['next'] is None
    assert sorted(row.bytes_transferred for row in result['items']+following['items']) == [0, 2**60+3]
    attempts = page(report_model, 'restore_attempts')
    assert [row.id for row in attempts['items']] == [2, 1]
    assert attempts['items'][1].batch_describe_requests == 2


def test_packet_keeps_only_allowlisted_public_fields_and_digest_ledger_reference():
    packet = records.encode('tasks', dict(kind='POLL_RESTORE', state='READY', attempts=2,
        error='public diagnostic', secret_ocid='private', credentials='private', provider_response='private'))
    assert packet['report_record']['fields'] == dict(kind='POLL_RESTORE', state='READY', attempts=2, error='public diagnostic')
    ledger = records.ledger_payload(packet)
    assert set(ledger) == {'report_record_version', 'report_record_digest'}
    assert 'public diagnostic' not in rm.dumps(ledger) and 'private' not in rm.dumps(packet)
    assert records.encode('objects', {}) == {}
    assert records.encode('tasks', {'kind': 'POLL_RESTORE'})['report_record'] is None
    assert records.encode('tasks', dict(kind='POLL_RESTORE', state='READY', attempts=-1, error=None))['report_record'] is None


def test_maximum_astral_unicode_previews_fit_the_bounded_read_packet():
    kind = 'restore_attempts'
    fields = {key: ('😀'*records.TEXT_LIMITS.get(key, records.TEXT_LIMIT) if key in records.TEXT_FIELDS
        else 0 if key in records.NUMERIC_FIELDS else None) for key in records.FIELDS[kind]}
    record = records.encode(kind, fields)['report_record']
    raw = rm.dumps(record)
    assert len(raw) <= records.MAX_PACKET
    value = records._decode(kind, dict(entity_id=1, wave_id=1, order_at=AT, body=raw))
    assert value.failure_summary == fields['failure_summary'] and not value.report_text_lengths


def test_record_and_applied_ledger_rollback_together_without_acknowledging_the_outbox(report_model):
    with report_model.connect() as connection:
        tenant = rm.state(connection)['tenant_id']
        before = list(connection.execute(select(records.records).where(records.records.c.tenant_id == tenant)))
        ledger = list(connection.execute(select(rm.ledger).where(rm.ledger.c.tenant_id == tenant)))
    with report_model.begin() as connection:
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id == 2).values(failure_summary='corrected'))
    with pytest.raises(RuntimeError, match='crash'):
        with report_model.begin() as connection:
            payload = rm._payloads(connection, [dict(entity_type='restore_attempts', entity_id=2)])[('restore_attempts', 2)]
            rm._apply(connection, rm.state(connection), 'restore_attempts', 2, payload)
            raise RuntimeError('crash after record and ledger')
    with report_model.connect() as connection:
        assert list(connection.execute(select(records.records).where(records.records.c.tenant_id == tenant))) == before
        assert list(connection.execute(select(rm.ledger).where(rm.ledger.c.tenant_id == tenant))) == ledger
        assert connection.execute(select(rm.changes).where(rm.changes.c.entity_type == 'restore_attempts', rm.changes.c.entity_id == 2)).first()
    settle(report_model)
    assert page(report_model, 'restore_attempts')['items'][0].failure_summary == 'corrected'


def test_corrections_reparent_and_delete_are_atomic_with_root_compensation(report_model):
    with report_model.begin() as connection:
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id == 2)
            .values(wave_id=2, failure_summary='changed'))
        connection.execute(delete(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 1))
    # Readers retain the last applied revision until Root advances.
    assert [row.id for row in page(report_model, 'restore_attempts')['items']] == [2, 1]
    settle(report_model)
    assert [row.id for row in page(report_model, 'restore_attempts')['items']] == [1]
    assert page(report_model, 'restore_attempts', wave=2)['items'][0].failure_summary == 'changed'
    assert [row.id for row in page(report_model, 'transfer_lane_segments')['items']] == [2]


def test_temporal_keyset_preserves_ties_and_non_id_order(report_model):
    with report_model.begin() as connection:
        for identity, offset in ((1, 1), (2, 0)):
            connection.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id == identity)
                .values(started_at=AT+timedelta(seconds=offset)))
        connection.execute(insert(main.TransferLaneSegment).values(id=3, source_id=1, wave_id=1,
            queue_item_id=1, started_at=AT+timedelta(seconds=1), bytes_transferred=0))
    settle(report_model)
    found, cursor = [], None
    while True:
        result = page(report_model, 'transfer_lane_segments', after=cursor, limit=1)
        found.extend(row.id for row in result['items'])
        cursor = result['next']
        if cursor is None:
            break
    assert found == [3, 1, 2]


def test_task_head_uses_kind_index_not_last_page_filter(report_model):
    with Session(report_model) as session:
        session.add_all([main.Task(id=i, wave_id=1, kind='POLL_RESTORE' if i == 1 else 'OTHER') for i in range(1, 62)])
        session.commit()
    settle(report_model)
    assert len(page(report_model, 'tasks')['items']) == records.PAGE_SIZE
    assert page(report_model, 'tasks', record_kind='POLL_RESTORE', limit=1)['items'][0].id == 1


def test_long_provider_text_is_explicitly_bounded_before_driver_and_not_duplicated_in_ledger(report_model):
    with report_model.begin() as connection:
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id == 2)
            .values(failure_summary='😀'*10000))
    statements = []
    def capture(_c, _cu, sql, *_): statements.append(' '.join(sql.lower().split()))
    event.listen(report_model, 'before_cursor_execute', capture)
    try:
        settle(report_model)
    finally:
        event.remove(report_model, 'before_cursor_execute', capture)
    row = page(report_model, 'restore_attempts')['items'][0]
    assert len(row.failure_summary) == records.TEXT_LIMIT
    assert row.report_text_lengths == {'failure_summary': 10000}
    with report_model.connect() as connection:
        raw = connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.entity_type == 'restore_attempts', rm.ledger.c.entity_id == 2))
    packet = json.loads(raw)
    assert 'report_record' not in packet and len(packet['report_record_digest']) == 64
    assert len(raw) < 16384 and 'failure_summary' not in raw
    reads = [sql for sql in statements if ' from restore_attempts ' in sql and sql.startswith('select ')]
    assert reads and all('substr(failure_summary,1,2048)' in sql or 'select id from restore_attempts' in sql for sql in reads)


def test_page_is_readonly_and_never_queries_operational_history_or_aggregates(report_model):
    statements = []
    with report_model.begin() as connection:
        if connection.dialect.name == 'postgresql': connection.execute(text('SET TRANSACTION READ ONLY'))
        def capture(_c, _cu, sql, *_): statements.append(' '.join(sql.lower().split()))
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            result = records.page(connection, rm.state(connection), 1, 'restore_attempts', limit=1)
            assert len(result['items']) == 1 and result['next']
        finally: event.remove(connection, 'before_cursor_execute', capture)
    assert statements and all(sql.startswith('select ') for sql in statements)
    assert not any(' from '+kind in sql or ' join '+kind in sql for sql in statements for kind in records.KINDS)
    assert not any(token in sql for sql in statements for token in ('count(', 'sum(', 'group by'))
    detail = [sql for sql in statements if ' from console_report_records ' in sql]
    assert len(detail) == 1 and 'limit ' in detail[0] and 'substr(' in detail[0]


def test_unknown_upgrade_and_corrupt_rows_fail_closed_not_empty(report_model):
    with report_model.begin() as connection:
        records.prepare_upgrade(connection)
    with pytest.raises(rm.ProjectionUnavailable, match='consolidação completa'):
        page(report_model, 'restore_attempts')
    settle(report_model)
    with report_model.begin() as connection:
        connection.execute(update(records.records).where(records.records.c.entity_type == 'restore_attempts',
            records.records.c.entity_id == 1).values(payload_json='null'))
    # Corrupt lookahead must also fail, not issue a cursor over unknown data.
    with pytest.raises(rm.ProjectionUnavailable, match='indisponível'):
        page(report_model, 'restore_attempts', limit=1)


@pytest.mark.parametrize('options', [dict(limit=0), dict(limit=101), dict(limit=True),
    dict(after={'id': True}), dict(after={'id': 0}), dict(after={'id': 1, 'extra': 2})])
def test_invalid_cursor_and_limit_are_rejected_before_detail_queries(report_model, options):
    with pytest.raises(ValueError): page(report_model, 'restore_attempts', **options)


def test_full_private_report_uses_applied_pages_not_original_metadata_histories(prepared):
    from app import console_read_panels as panels
    with Session(prepared) as session:
        expected = main.wave_report(1, session)
    statements = []
    def capture(_c, _cu, sql, *_): statements.append(' '.join(sql.lower().split()))
    event.listen(prepared, 'before_cursor_execute', capture)
    try:
        with prepared.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view:
            actual = main.wave_report(1, view.session)
    finally: event.remove(prepared, 'before_cursor_execute', capture)
    assert actual.pop('object_sample')['total'] == expected['objects']
    assert normalized(actual) == normalized(expected)
    assert not any(' from '+kind+' ' in sql or ' join '+kind+' ' in sql for sql in statements for kind in records.KINDS)
    assert 'wave-report' in panels.READERS and 'wave-report' not in panels.FAMILIES


def test_long_task_history_does_not_change_global_failed_totals_or_polling(prepared):
    from app import console_read_panels as panels
    with Session(prepared) as session:
        session.add_all([main.Task(id=i, wave_id=1, kind='OTHER', state='FAILED') for i in range(100, 162)])
        session.get(main.Task, 90).error = 'poll diagnostic '*1000
        session.commit()
    settle(prepared)
    with prepared.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view:
        actual = main.wave_report(1, view.session)
    assert len(actual['tasks']) == records.PAGE_SIZE
    assert actual['summary']['failed_tasks'] == 63
    assert actual['polling']['state'] == 'FAILED'  # task #90, outside the visible page
    assert len(actual['polling']['error']) == records.TEXT_LIMIT
    assert actual['history_pages']['tasks']['text_previews']['90']['error'] > records.TEXT_LIMIT
    cursor = actual['history_pages']['tasks']['next']
    from app import console_report_history_pages as pages
    with prepared.connect() as connection:
        older = pages.continuation(connection, rm.state(connection), 1, 'tasks', cursor)
    assert len(older['items']) == 14 and older['next'] is None
    assert {item['id'] for item in older['items']} | {item['id'] for item in actual['tasks']} == {90, 91, *range(100, 162)}


def test_record_upgrade_replays_only_legacy_metadata_packets_through_root(report_model):
    with report_model.begin() as connection:
        tenant = rm.state(connection)['tenant_id']
        for kind, identity, raw in connection.execute(select(rm.ledger.c.entity_type, rm.ledger.c.entity_id,
                rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == tenant, rm.ledger.c.entity_type.in_(records.KINDS))).all():
            packet = {key: value for key, value in json.loads(raw).items() if not key.startswith('report_record')}
            connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id == tenant,
                rm.ledger.c.entity_type == kind, rm.ledger.c.entity_id == identity).values(payload_json=rm.dumps(packet)))
        connection.execute(delete(records.records).where(records.records.c.tenant_id == tenant))
        records.prepare_upgrade(connection)
    with pytest.raises(rm.ProjectionUnavailable): page(report_model, 'restore_attempts')
    settle(report_model)
    assert [row.id for row in page(report_model, 'restore_attempts')['items']] == [2, 1]


def test_postgres_large_history_pages_use_natural_bounded_seeks(report_model):
    if report_model.dialect.name != 'postgresql':
        pytest.skip('Natural PostgreSQL READ ONLY execution plans')
    with report_model.begin() as connection:
        current = rm.state(connection)
        original = dict(connection.execute(select(records.records).where(
            records.records.c.tenant_id == current['tenant_id'], records.records.c.entity_type == 'transfer_lane_segments')
            .limit(1)).mappings().one())
        connection.execute(insert(records.records), [dict(original, entity_id=i) for i in range(100, 20100)])
        connection.execute(text('ANALYZE console_report_records'))
    queries = []
    def capture(_c, _cu, sql, params, *_):
        if ' from console_report_records ' in ' '.join(sql.lower().split()): queries.append((sql, params))
    with report_model.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            first = records.page(connection, rm.state(connection), 1, 'transfer_lane_segments', limit=5)
            second = records.page(connection, rm.state(connection), 1, 'transfer_lane_segments', limit=5, after=first['next'])
        finally: event.remove(connection, 'before_cursor_execute', capture)
        assert len(first['items']) == len(second['items']) == 5
        assert not {item.id for item in first['items']} & {item.id for item in second['items']}
        assert len(queries) == 2
        for sql, params in queries:
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, params).scalar()[0]['Plan']
            assert plan['Node Type'] == 'Limit' and plan['Actual Rows'] == 6
            scan = plan['Plans'][0]
            assert scan['Node Type'] in {'Index Scan', 'Index Only Scan'}
            assert scan['Index Name'] == 'ix_console_report_records_wave_time'
            assert scan.get('Rows Removed by Filter', 0) == 0
            assert plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) < 40


def test_schema55_installs_empty_derived_indexes_without_history_or_startup_rebuild(report_model):
    from app import production_migrations as migrations
    with report_model.begin() as connection:
        # Reconstruct the pre-v148 schema before the first migration receipt.
        rm.flight_live_inputs.metadata.drop_all(connection)
    migrations.migrate(report_model, main.Base.metadata)
    with report_model.begin() as connection:
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=57'))
        records.records.drop(connection)
        preserved = {table.name: list(connection.execute(select(table))) for table in (rm.control, rm.ledger, rm.cells)}
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
    statements = []
    def capture(_c, _cu, sql, *_): statements.append(' '.join(sql.lower().split()))
    event.listen(report_model, 'before_cursor_execute', capture)
    try:
        assert migrations.migrate(report_model, main.Base.metadata) == migrations.PRODUCTION_SCHEMA_VERSION
        with report_model.begin() as connection:
            assert not records.ready(connection, rm.state(connection))
            connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.entity_type == 'tasks').values(cursor_id=7))
        assert migrations.migrate(report_model, main.Base.metadata) == migrations.PRODUCTION_SCHEMA_VERSION
    finally: event.remove(report_model, 'before_cursor_execute', capture)
    with report_model.connect() as connection:
        for table in (rm.control, rm.ledger, rm.cells): assert list(connection.execute(select(table))) == preserved[table.name]
        assert not connection.execute(select(records.records).limit(1)).first()
        assert connection.scalar(select(facts.checkpoint.c.cursor_id).where(facts.checkpoint.c.entity_type == 'tasks')) == 7
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<57 ORDER BY version'))) == history
    assert not any(' from '+kind+' ' in sql or ' join '+kind+' ' in sql for sql in statements
        for kind in (*records.KINDS, 'objects', 'transfer_queue_items', 'restore_object_results'))
    assert not any(sql.startswith(('insert into console_report_records ', 'insert into console_read_changes ',
        'update console_read_control ', 'update console_read_contributions ')) for sql in statements)


@pytest.mark.parametrize('offset,cursor,state,translate',[(0, '[7]', 'WORKING', True),
    (1, '["wave",7]', 'PENDING', True), (2, '[]', 'WORKING', True),
    (2, '[7]', 'WORKING', False), (3, '[7]', 'WORKING', False), (4, '[]', 'WORKING', False),
    (0, '[]', 'DONE', False), (0, '[]', 'FUTURE', False)])
def test_frozen_v12_cleanup_tail_translation_is_explicit_and_idempotent(offset, cursor, state, translate):
    from sqlalchemy import create_engine
    from app import console_generation_cleanup as cleanup
    assert cleanup.V12_TABLE_CONTRACT == '0348c577312a9ba8389b0d67903be17917a3280d8e83bc1e843d9b35ce1230e6'
    engine = create_engine('sqlite+pysqlite:///:memory:')
    try:
        with engine.begin() as connection:
            cleanup.metadata.create_all(connection)
            index = len(cleanup.NAMESPACE_TABLES_V12)+offset
            connection.execute(insert(cleanup.checkpoints).values(execution_id='test', namespace='old',
                purpose='CANCEL', state=state, table_index=index, cursor_json=cursor,
                table_contract=cleanup.V12_TABLE_CONTRACT, not_before=AT, created_at=AT, updated_at=AT))
            cleanup.migrate_v12_checkpoints(connection)
            actual = dict(connection.execute(select(cleanup.checkpoints)).mappings().one())
            assert actual['table_index'] == index+int(translate) and actual['cursor_json'] == cursor
            assert actual['table_contract'] == (cleanup.V13_TABLE_CONTRACT if translate else cleanup.V12_TABLE_CONTRACT)
            cleanup.migrate_v12_checkpoints(connection)
            assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one()) == actual
    finally: engine.dispose()
