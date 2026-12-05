"""Restartable original capture is not a MATCH receipt or reader approval."""
from datetime import timedelta
import json
import runpy
import sys
import time

import pytest
from sqlalchemy import delete, event, func, select, text, update

from app import main, maintenance, console_read_models as rm
from app import console_source_completion_reference as reference
from app import console_source_completion_watch as watch
from app import console_source_completion_publication as publication
from test_console_source_completion_originals import db as original_db, pricing_postgres, AT

ROOT, POINT, TENANT = 'a'*32, 'b'*32, 'source-reference'


@pytest.fixture
def db(original_db, monkeypatch):
    engine, tables = original_db
    monkeypatch.setattr(rm, 'now', lambda: AT)
    with engine.begin() as connection:
        for column in ('continuous_transfer_drain_requested', 'deep_audit_queue_paused'):
            connection.execute(text('ALTER TABLE runtime_settings ADD COLUMN '+column+' BOOLEAN NOT NULL DEFAULT false'))
        for metadata in (rm.metadata, rm.scopes.metadata, watch.metadata, reference.metadata,
                publication.signing.metadata, maintenance.metadata, rm.generation_rebuild.metadata):
            metadata.create_all(connection)
        connection.execute(rm.control.insert().values(id=1, tenant_id=TENANT, generation=ROOT, version=10,
            state='SHADOW', capture_enabled=True, baseline_complete=True, updated_at=AT))
        connection.execute(publication.signing.control.insert().values(id=1, protocol=1,
            generation='c'*32, signing_key='d'*64))
        connection.execute(watch.policies.insert().values(tenant_id=TENANT, source_id=1, protocol=1,
            root_generation=ROOT, enabled=True, state='CURRENT', desired_revision=1, captured_revision=1,
            last_revision=1, last_generation=None, max_text_bytes=1024, last_served=0, failures=0))
        connection.execute(watch.dependencies.insert().values(tenant_id=TENANT, generation=POINT,
            entity_type=watch.MARKER, entity_id=0, protocol=1, root_generation=ROOT, source_id=1, input_revision=1))
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+30)
        assert publication.publish(connection, rm.state(connection), dict(source_id=1, generation=POINT,
            source_version=3, sampled_at=AT, computed_at=AT, checksum='e'*64,
            statistics=dict(available=False, reason='incomplete reference fixture')),
            frozen_series=dict(source_id=1, limit_mbps=0, samples=0, measurement_samples=0, points=[]))
        # This is the initial diagnostic parent, not a partial replacement of
        # an already completed point (which the production guard preserves).
        connection.execute(update(watch.policies).values(last_generation=POINT))
        connection.execute(update(rm.control).values(version=11))
        for row in [dict(id=10, source_id=1, wave_id=8, object_id=2, available_at=AT, attempts=2),
                dict(id=11, source_id=2, wave_id=8, object_id=4, available_at=AT, attempts=1)]:
            connection.execute(tables['transfer_queue_items'].insert().values(**row))
        for row in [dict(id=1, source_id=1, wave_id=8, queue_item_id=11, started_at=AT,
                completed_at=None, bytes_transferred=7), dict(id=2, source_id=2, wave_id=8,
                queue_item_id=10, started_at=AT+timedelta(seconds=20), completed_at=AT+timedelta(seconds=22),
                bytes_transferred=0), dict(id=3, source_id=1, wave_id=99, queue_item_id=99,
                started_at=AT, completed_at=AT+timedelta(seconds=2), bytes_transferred=0)]:
            connection.execute(tables['transfer_lane_segments'].insert().values(**row))
        connection.execute(tables['events'].insert(), [dict(id=1, source_id=1,
            kind='CONTINUOUS_TRANSFER_LEASES_RECOVERED', wave_id=None, message='PRIVATE'),
            dict(id=2, source_id=None, kind='CONTINUOUS_TRANSFER_LEASES_RECOVERED', wave_id=8, message='not direct'),
            dict(id=3, source_id=1, kind='OTHER', wave_id=None, message='PRIVATE')])
    return engine, tables


def state(engine):
    with engine.connect() as connection: return reference.status(connection, rm.state(connection), 1)


def tick(engine, *, limit=2):
    with engine.begin() as connection:
        assert rm._lock(connection)
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+30)
        current = rm.state(connection)
        used = reference.advance(connection, current, limit=limit)
        assert 0 <= used <= limit
        if used: connection.execute(update(rm.control).values(version=current['version']+1))
    return state(engine)


def finish(engine, *, until=None, limit=2):
    for _ in range(300):
        result = tick(engine, limit=limit)
        if until(result) if until else result['state'] != 'WORKING': return result
    pytest.fail('Original reference did not finish: '+str(result))


def row(engine):
    with engine.connect() as connection:
        current = rm.state(connection)
        return reference._decode(reference._row(connection, current, 1), current)


def test_request_is_metadata_only_then_paid_pages_resume_and_fold_independent_original_inputs(db):
    engine, _ = db
    sql = []
    def capture(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(engine, 'before_cursor_execute', capture)
    try: result = reference.configure(engine, 1)
    finally: event.remove(engine, 'before_cursor_execute', capture)
    assert result['phase'] == 'METADATA' and result['state'] == 'WORKING' and not result['promoted']
    assert not any(' from '+kind+' ' in query for query in sql for kind in reference.KINDS)
    assert not any(query.startswith(('insert into tasks', 'insert into console_read_routes')) for query in sql)
    finish(engine, until=lambda item:item['phase'] == 'PAGES' and item['kind_index'] == 1 and item['cursor_id'] == 4)
    if engine.dialect.name == 'postgresql': engine.dispose()
    result = finish(engine)
    assert result['state'] == 'INPUTS_CAPTURED' and result['phase'] == 'DONE'
    assert not result['matches'] and not result['readers_enabled'] and not result['original_fence_complete']
    captured = row(engine)
    assert captured['summary'] == dict(current_objects=2, current_bytes=2**60+3, verified_objects=1,
        accepted_objects=1, transferred_objects=1, waves=1, items_with_retry=1, lane_segments=2,
        empty_lane_segments=1, segment_bytes=7, lease_recovery_events=1)
    with engine.connect() as connection:
        current = rm.state(connection)
        fold = reference._stored(connection, current, captured, 'wave-objects', [8])[8]
        assert fold == dict(objects=2, requested_at=AT.isoformat(), available_at=(AT+timedelta(microseconds=123456)).isoformat())
        # Foreign dependencies and absences remain explicit. This is not a
        # second copy of the complete original object inventory.
        objects = reference._stored(connection, current, captured, 'objects', [2,4,6])
        assert set(objects) == {2,4} and objects[4]['source_id'] == 2
        assert reference._stored(connection, current, captured, 'transfer_queue_items', [99])[99] is None
        assert reference._stored(connection, current, captured, 'waves', [99])[99] is None
        assert not connection.execute(select(rm.routes)).first()
        assert reference.next_due(connection, current) is None
        assert reference.captured_metadata(connection, current, captured)['source']['id'] == 1
    assert tick(engine)['state'] == 'INPUTS_CAPTURED'


def test_all_original_reason_parts_survive_restart_including_null_empty_and_unicode_tail(db):
    engine, tables = db
    reference.configure(engine, 1)
    finish(engine, until=lambda item:item['phase'] == 'TEXTS' and item['text_offset'] > 0)
    captured = row(engine)
    if engine.dialect.name == 'postgresql': engine.dispose()
    assert finish(engine)['state'] == 'INPUTS_CAPTURED'
    with engine.connect() as connection:
        for field in reference.originals.TEXT_FIELDS:
            fragments = list(connection.scalars(select(reference.rows.c.payload_json).where(
                reference.rows.c.request_id == captured['request_id'], reference.rows.c.entity_type == 'text/'+field,
                reference.rows.c.entity_id == 1).order_by(reference.rows.c.part_id)))
            offsets = [json.loads(part)['offset'] for part in fragments]
            bodies = [reference.captured_text(connection, rm.state(connection), captured, 1, field, offset)['body'] for offset in offsets]
            expected = connection.scalar(select(tables['transfer_dispatch_batches'].c[field]).where(
                tables['transfer_dispatch_batches'].c.id == 1))
            assert bodies == [None] if expected is None else ''.join(bodies) == expected
            assert all(part is None or len(part) <= reference.originals.PART_CHARS for part in bodies)


def test_page_rows_and_cursor_roll_back_together_after_fault_then_same_page_can_resume(db, monkeypatch):
    engine, _ = db
    reference.configure(engine, 1)
    finish(engine, until=lambda item:item['phase'] == 'PAGES' and item['kind_index'] == 2)
    before = row(engine)
    original = reference._save
    def fault(connection, current, job, **values):
        if 'summary_json' in values: raise ValueError('injected after original row writes')
        return original(connection, current, job, **values)
    with monkeypatch.context() as context:
        context.setattr(reference, '_save', fault)
        tick(engine)
    failed = row(engine)
    assert failed['cursor_id'] == before['cursor_id'] and failed['kind_index'] == before['kind_index']
    with engine.connect() as connection:
        assert not reference._stored(connection, rm.state(connection), failed, 'transfer_queue_items', [10])
    with engine.begin() as connection: connection.execute(update(reference.jobs).values(retry_at=None))
    assert finish(engine)['state'] == 'INPUTS_CAPTURED'


@pytest.mark.parametrize('mutation', ['source', 'parent', 'signature', 'broadcast'])
def test_relevant_applied_input_or_parent_changes_stop_capture_without_changing_flags(db, mutation):
    engine, _ = db
    reference.configure(engine, 1)
    tick(engine)
    with engine.begin() as connection:
        if mutation == 'source': connection.execute(update(watch.policies).values(desired_revision=2, state='DIRTY'))
        elif mutation == 'parent': connection.execute(update(rm.snapshots).values(version=12))
        elif mutation == 'signature': connection.execute(update(publication.signing.control).values(generation='f'*32))
        else: connection.execute(watch.broadcasts.insert().values(tenant_id=TENANT, protocol=1, root_generation=ROOT,
            state='WORKING', target_revision=12, pending_revision=12, cursor_id=0, ceiling_id=1, last_served=0, failures=0))
    result = tick(engine)
    assert result['state'] == 'STALE' and result['error_code'] == 'REFERENCE_POINT_CHANGED'
    with engine.connect() as connection:
        assert reference.next_due(connection, rm.state(connection)) is None
        assert not connection.execute(select(rm.routes)).first()


def test_unrelated_root_versions_do_not_require_global_idle_or_invalidate_source_reference(db):
    engine, _ = db
    reference.configure(engine, 1)
    for _ in range(5):
        with engine.begin() as connection:
            connection.execute(update(rm.control).values(version=rm.control.c.version+10))
        assert tick(engine)['state'] == 'WORKING'
    assert finish(engine)['state'] == 'INPUTS_CAPTURED'


def test_byte_admission_blocks_without_body_read_and_cancel_retry_keeps_cleanup_pointer(db):
    engine, _ = db
    reference.configure(engine, 1, max_bytes=1)
    assert tick(engine)['state'] == 'BLOCKED'
    previous = row(engine)['request_id']
    assert reference.configure(engine, 1)['phase'] == 'CLEAR'
    assert reference.configure(engine, 1, cancel=True)['state'] == 'CANCELLED'
    resumed = reference.configure(engine, 1)
    assert resumed['phase'] == 'CLEAR' and row(engine)['previous_request_id'] == previous
    assert finish(engine)['state'] == 'INPUTS_CAPTURED'


def test_bounded_retirement_preserves_future_artifacts_and_never_deletes_originals(db):
    engine, tables = db
    reference.configure(engine, 1)
    finish(engine)
    old = row(engine)
    with engine.connect() as connection: count = connection.scalar(select(func.count()).select_from(tables['objects']))
    assert reference.configure(engine, 1)['phase'] == 'CLEAR'
    with engine.begin() as connection:
        connection.execute(update(reference.rows).where(reference.rows.c.request_id == old['request_id']).values(protocol=99))
    for _ in range(3):
        tick(engine, limit=1)
        with engine.begin() as connection: connection.execute(update(reference.jobs).values(retry_at=None))
    assert state(engine)['state'] == 'BLOCKED'
    with engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(reference.rows).where(reference.rows.c.request_id == old['request_id'])) > 0
        assert connection.scalar(select(func.count()).select_from(tables['objects'])) == count


def test_a_new_request_retires_only_old_derived_pages_before_capturing_again(db):
    engine, _ = db
    reference.configure(engine, 1)
    finish(engine)
    previous = row(engine)['request_id']
    assert reference.configure(engine, 1)['phase'] == 'CLEAR'
    with engine.connect() as connection:
        count = connection.scalar(select(func.count()).select_from(reference.rows).where(reference.rows.c.request_id == previous))
    tick(engine, limit=1)
    with engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(reference.rows).where(reference.rows.c.request_id == previous)) == count-1
    assert finish(engine, limit=1)['state'] == 'INPUTS_CAPTURED'
    with engine.connect() as connection:
        assert not connection.execute(select(reference.rows.c.entity_id).where(reference.rows.c.request_id == previous)).first()
        assert not connection.execute(select(reference.documents.c.request_id).where(reference.documents.c.request_id == previous)).first()
    assert row(engine)['request_id'] != previous


def test_known_faults_quarantine_without_spin_and_future_control_remains_untouched(db):
    engine, _ = db
    reference.configure(engine, 1)
    with engine.begin() as connection: connection.execute(update(reference.jobs).values(protocol=99))
    before = row_raw(engine)
    assert tick(engine)['state'] == 'INCOMPATIBLE'
    assert row_raw(engine) == before


@pytest.mark.parametrize('tamper', ['bodies', 'indexes'])
def test_frozen_original_journal_rejects_metadata_numeric_and_text_tampering_without_live_fallback(db, tamper):
    engine, _ = db
    reference.configure(engine, 1)
    finish(engine)
    captured = row(engine)
    if tamper == 'indexes':
        with engine.begin() as connection:
            connection.execute(update(reference.rows).where(reference.rows.c.entity_type == 'waves').values(owner_source_id=999))
        with engine.connect() as connection:
            with pytest.raises(ValueError, match='indexes'):
                reference._stored(connection, rm.state(connection), captured, 'waves', [8])
        return
    with engine.begin() as connection:
        connection.execute(update(reference.documents).values(body_json='{}'))
        connection.execute(update(reference.rows).where(reference.rows.c.entity_type == 'waves').values(payload_json='{}'))
        connection.execute(update(reference.rows).where(reference.rows.c.entity_type == 'text/reason').values(payload_json='{}'))
    with engine.connect() as connection:
        current = rm.state(connection)
        with pytest.raises(ValueError): reference.captured_metadata(connection, current, captured)
        with pytest.raises(ValueError): reference._stored(connection, current, captured, 'waves', [8])
        with pytest.raises(ValueError): reference.captured_text(connection, current, captured, 1, 'reason')


def row_raw(engine):
    with engine.connect() as connection: return dict(connection.execute(select(reference.jobs)).mappings().one())


def test_root_deadline_after_page_rolls_back_without_recording_an_input_failure_or_retry(db,monkeypatch):
    engine,_tables=db
    reference.configure(engine,1)
    before=row_raw(engine)
    advance=reference._advance
    def expired(connection,current,job,limit):
        used=advance(connection,current,job,limit)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()-1)
        return used
    with engine.begin() as connection:
        assert rm._lock(connection)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        with monkeypatch.context() as patch:
            patch.setattr(reference,'_advance',expired)
            assert reference.advance(connection,rm.state(connection),limit=1)==0
        assert connection.execute(select(reference.documents)).first() is None
    assert row_raw(engine)==before
    assert tick(engine,limit=1)['phase']=='FRONTIERS'


def test_maintenance_rejects_new_reference_and_status_is_readonly(db):
    engine, _ = db
    maintenance.enter(engine, actor='test', reason='hold')
    with pytest.raises(rm.ProjectionUnavailable, match='manutenção'): reference.configure(engine, 1)
    assert state(engine)['state'] == 'NOT_REQUESTED'


def test_cli_exposes_explicit_capture_cancel_and_readonly_status_without_promotion(db, monkeypatch, capsys):
    engine, _ = db
    monkeypatch.setattr(main, 'engine', engine)
    for action, expected in [('capture-source-completion-reference','WORKING'),
            ('source-completion-reference-status','WORKING'), ('cancel-source-completion-reference','CANCELLED')]:
        args = ['console-read-models.py', action, '--source-id', '1']
        if not action.endswith('-status'): args += ['--confirm']
        monkeypatch.setattr(sys, 'argv', args)
        with pytest.raises(SystemExit) as result: runpy.run_path('scripts/console-read-models.py', run_name='__main__')
        assert result.value.code == 0
        assert json.loads(capsys.readouterr().out)['state'] == expected
