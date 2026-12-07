"""Bounded synthetic PostgreSQL payloads, no production/cloud operations."""
from datetime import timedelta
import gc
import json
import tracemalloc

import pytest
import test_maintenance_http
from test_restored_transfer_priority import session
from sqlalchemy import event, text
from app import main


def source_wave(session):
    source = main.Source(name='memory-diag', s3_bucket='dummy', aws_region='us-east-1', destination_bucket='dummy')
    source.aws_connection = main.AwsConnection(label='local-memory-diag', secret_ocid='dummy-not-used',
        aws_account_id='123456789012', default_region='us-east-1', control_bucket='dummy')
    session.add(source); session.flush()
    wave = main.Wave(source_id=source.id, name='historical', status='SUPERSEDED', max_bytes=1024, restore_days=3, restore_tier='BULK')
    session.add(wave); session.flush()
    return source, wave


def test_wave_refresh_never_fetches_snapshot_object_lists_or_manifests(session):
    source, wave = source_wave(session)
    source_id = source.id
    run = main.DynamicPipelineRun(source_id=source_id)
    session.add(run); session.flush()
    report = json.dumps({'objects':500000, 'bytes':12345, 'summary':{'transferred_files':32, 'transferred_bytes':1024}})
    session.add(main.WaveRecoverySnapshot(wave_id=wave.id, successor_run_id=run.id, report_json=report, objects_json='[]', manifest_csv=''))
    session.commit()
    if session.bind.dialect.name == 'postgresql':
        # Allocate 32 MiB inside the isolated DB, not in the Python seed process.
        session.execute(text('UPDATE wave_recovery_snapshots SET objects_json=repeat(:c,:size),manifest_csv=repeat(:c,:size)'), {'c':'x','size':16*1024**2})
        session.commit()
    statements = []
    def capture(_conn, _cursor, sql, _parameters, _context, _many):
        if sql.lstrip().upper().startswith('SELECT') and 'wave_recovery_snapshots' in sql:
            statements.append(sql)
    event.listen(session.bind, 'before_cursor_execute', capture)
    try:
        session.expunge_all(); gc.collect(); tracemalloc.start()
        result = main.list_waves(source_id, session=session)
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        assert result[0]['objects'] == 500000 and result[0]['bytes'] == 12345
        assert result[0]['transferred_objects'] == 32 and result[0]['transferred_bytes'] == 1024
        assert result[0]['status'] == 'SUPERSEDED' and result[0]['can_delete'] is False
        assert statements and all('objects_json' not in sql and 'manifest_csv' not in sql for sql in statements)
        assert peak < 4*1024**2, f'Small visible response must not load 32 MiB of historical payloads: {peak}'
        print(f'bounded wave refresh Python peak: {peak} bytes')
    finally:
        if tracemalloc.is_tracing(): tracemalloc.stop()
        event.remove(session.bind, 'before_cursor_execute', capture)


def test_source_compact_count_is_authoritative_or_explicitly_unknown(session):
    source, _ = source_wave(session)
    source.discovery_generation = 2
    source.discovery_objects_inserted = 0
    source.discovery_inventory_objects = None
    session.commit()
    assert main.list_sources(session=session, compact=True)[0]['inventory_objects'] is None
    source.discovery_inventory_objects = 7654322
    session.commit()
    assert main.list_sources(session=session, compact=True)[0]['inventory_objects'] == 7654322


@pytest.mark.parametrize('state', [main.TaskState.RUNNING, main.TaskState.SUCCEEDED])
def test_audit_refresh_aggregates_without_hydrating_object_rows(session, state):
    source, wave = source_wave(session)
    wave_id = wave.id
    now = main.utcnow()
    session.add(main.Task(wave_id=wave_id,kind='VERIFY_WAVE',state=state))
    session.add_all([
        main.ObjectRecord(source_id=source.id,wave_id=wave_id,object_key='done',size_bytes=100,state=main.ObjectState.VERIFIED,
            integrity_verified_at=now, audit_started_at=now-timedelta(seconds=120),audit_progress_bytes=100),
        main.ObjectRecord(source_id=source.id,wave_id=wave_id,object_key='failed',size_bytes=200,state=main.ObjectState.TRANSFERRED,
            integrity_error='mismatch',audit_progress_bytes=400,audit_rate_mbps=90,audit_started_at=now),
        main.ObjectRecord(source_id=source.id,wave_id=wave_id,object_key='live',size_bytes=300,state=main.ObjectState.TRANSFERRED,
            integrity_error='',audit_progress_bytes=20,audit_rate_mbps=2.125,audit_started_at=now),
        main.ObjectRecord(source_id=source.id,wave_id=wave_id,object_key='pending',size_bytes=400,state=main.ObjectState.TRANSFERRED),
    ])
    session.commit(); session.expunge_all()
    def prevent_hydration(execute_state):
        if execute_state.is_select:
            assert not any(c.get('expr') is main.ObjectRecord for c in execute_state.statement.column_descriptions)
    event.listen(session, 'do_orm_execute', prevent_hydration)
    try:
        result = main.deep_audits(session=session)['audits'][0]
        assert result['objects_total'] == 4 and result['bytes_total'] == 1000
        assert result['objects_checked'] == 2 and result['bytes_checked'] == 320
        assert result['failed'] == 1 and result['rate_mbps'] == 2.12
        if state == main.TaskState.SUCCEEDED:
            assert result['elapsed_seconds'] == 120
        else:
            assert result['completed_at'] is None
    finally:
        event.remove(session, 'do_orm_execute', prevent_hydration)
