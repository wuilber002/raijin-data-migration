"""Current report bytes freeze before grouping and publish with its exact point."""

from datetime import timedelta
import json
import time

import pytest
from sqlalchemy import delete, event, func, select, text, update

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_wave_report_frames as frames, console_wave_report_frame as policy
from app import console_failure_groups as groups
from test_console_failure_groups import (model as group_model, evidence_model, session,
    isolated_root_lock, finish as finish_groups, retry_due)
from test_console_report_vectors import finish as finish_vectors
from test_console_batch_diagnostics import model as batch_model, finish as finish_diagnostics
from test_console_batch_capture import packet


@pytest.fixture
def model(group_model):
    finish_vectors(group_model)
    finish_groups(group_model)
    frames.configure(group_model, enable=True)
    return group_model


def finish(engine):
    # Root's clock is advanced explicitly only for deterministic dependency
    # retries in these fixtures; no production repair/GET executes this.
    for _ in range(140):
        value = rm.consume(engine, batch_size=40, budget_seconds=30)
        assert value['processed']+value['inventory_processed'] <= 40
        with engine.begin() as connection:
            failed = list(connection.execute(select(groups.jobs).where(groups.jobs.c.failures > 0)).mappings())
            if failed:
                # Surface the original compositor traceback for a real defect.
                current = rm.state(connection)
                for job in failed:
                    if job['error_code'] not in ('ProjectionUnavailable',):
                        with panels.building(connection, current['tenant_id']) as view:
                            main._calculate_wave_report(job['wave_id'], view.session, _frame_policy=policy.ROOT)
                        pytest.fail(str(frames.diagnostics(connection, current))+str(job['error_code']))
                connection.execute(update(groups.jobs).values(retry_at=None))
            if not groups.pending(connection, rm.state(connection)):
                return
    pytest.fail('Frozen report did not finish')


def read(engine, wave=1):
    with engine.connect() as connection:
        return frames.read(connection, rm.state(connection), wave)


def freeze(engine):
    with engine.begin() as connection:
        groups.request(connection, rm.state(connection), 1, rm.now())
    for _ in range(120):
        rm.consume(engine, batch_size=1, budget_seconds=30)
        with engine.connect() as connection:
            row = connection.execute(select(groups.jobs).where(groups.jobs.c.wave_id == 1)).mappings().first()
            if row and row['manifest_json'] is not None:
                entry = connection.execute(select(frames.entries).where(frames.entries.c.generation == row['generation'])).mappings().one()
                assert entry['phase'] == 'CAPTURED'
                return dict(row), json.loads(entry['body_json'])
    pytest.fail('Current report frame did not freeze')


def test_actual_root_publishes_complete_parent_and_group_at_one_point(model):
    finish(model)
    body = read(model)
    assert body['objects'] == 2 and body['transfer_failure_evidence'][0]['objects'] == 2
    assert body['transfer_failure_evidence'][0]['evidence'] == {'message': 'failed', 'extra': 1}
    assert body['data_as_of']['source_version'] == body['failure_pages']['source_version']
    assert body['data_as_of']['sampled_at'] == body['failure_pages']['sampled_at']
    assert body['frame_policy'] == policy.description()
    with model.connect() as connection:
        snapshot = connection.execute(select(rm.snapshots).where(rm.snapshots.c.scope_type == 'ui/wave-report',
            rm.snapshots.c.scope_id == 1)).mappings().one()
        assert json.loads(snapshot['payload_json']) == body
        assert rm.facts.timestamp(snapshot['computed_at']).isoformat() == body['data_as_of']['sampled_at']
    assert 'wave-report' in panels.READERS and 'wave-report' not in panels.FAMILIES


def test_parent_header_never_uses_newer_values_than_its_frozen_failures(model):
    finish(model)
    job, captured = freeze(model)
    with model.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(size_bytes=9999, state='TRANSFERRED'))
        connection.execute(update(main.Wave).where(main.Wave.id == 1).values(status='TRANSFERRING'))
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1).values(
            priority_details_json='{"last_transfer_error":{"message":"a newer error"}}'))
    with model.begin() as connection:
        assert rm._lock(connection)
        deadline = time.monotonic()+30
        connection.info['console_projection_budget'] = (connection.get_transaction(), deadline)
        current = rm.state(connection)
        assert groups.advance(connection, current, rm.now(), 2, deadline=deadline) <= 2
    pinned = read(model)
    assert pinned['bytes'] == captured['bytes'] == 2
    assert pinned['status'] == captured['status']
    assert pinned['failure_pages']['generation'] == job['generation']
    assert pinned['transfer_failure_evidence'][0]['evidence']['message'] == 'failed'
    finish(model)
    latest = read(model)
    assert latest['bytes'] == 10000 and latest['status'] == 'TRANSFERRING'
    assert latest['failure_pages']['generation'] != pinned['failure_pages']['generation']


def test_missing_reads_are_pure_and_do_not_run_a_serializer(model, monkeypatch):
    monkeypatch.setattr(main, '_calculate_wave_report', lambda *_a, **_k: pytest.fail('GET-time serializer'))
    with model.connect() as connection:
        before = connection.scalar(select(func.count()).select_from(groups.jobs))
        with pytest.raises(rm.ProjectionUnavailable):
            frames.read(connection, rm.state(connection), 1)
        assert connection.scalar(select(func.count()).select_from(groups.jobs)) == before


def test_readonly_parent_reads_no_original_texts_or_group_previews(model):
    finish(model)
    statements = []
    with model.begin() as connection:
        if connection.dialect.name == 'postgresql':
            connection.execute(text('SET TRANSACTION READ ONLY'))
        def record(_c, _cu, sql, *_a):
            statements.append(' '.join(sql.lower().split()))
        event.listen(connection, 'before_cursor_execute', record)
        assert frames.read(connection, rm.state(connection), 1)['objects'] == 2
        event.remove(connection, 'before_cursor_execute', record)
    assert all(sql.startswith('select ') for sql in statements)
    assert not any(' from '+name+' ' in sql for sql in statements for name in
        ('objects', 'transfer_queue_items', 'console_failure_documents', 'console_failure_fragments', 'console_failure_groups'))
    assert all('substr(' in sql for sql in statements if ' from console_wave_report_frames ' in sql)


def test_header_changes_without_a_queue_failure_event_still_refresh_the_frame(model):
    finish(model)
    before = read(model)
    with model.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(size_bytes=99))
    finish(model)
    assert read(model)['bytes'] == 100
    assert read(model)['failure_pages']['generation'] != before['failure_pages']['generation']


def test_recovery_serializer_and_default_private_serializer_keep_original_failure_data(model):
    with model.connect() as connection:
        with panels.building(connection, rm.state(connection)['tenant_id']) as view:
            legacy = main._calculate_wave_report(1, view.session)
            frame = main._calculate_wave_report(1, view.session, _frame_policy=policy.ROOT)
    assert legacy['transfer_failure_evidence'] and 'frame_policy' not in legacy
    assert frame['transfer_failure_evidence'] == [] and frame['frame_policy']['protocol'] == policy.VERSION
    with pytest.raises(RuntimeError):
        main._calculate_wave_report(1, object(), _frame_policy=True)
    with pytest.raises(RuntimeError):
        main._calculate_wave_report(1, object(), _frame_policy=policy.ROOT)


def test_failed_parent_publication_rolls_back_group_head_and_parent_together(model, monkeypatch):
    finish(model)
    before = read(model)
    original = rm._store
    def fail(*args, **kwargs):
        original(*args, **kwargs)
        if args[2] == 'ui/wave-report':
            raise RuntimeError('injected parent write failure')
    monkeypatch.setattr(rm, '_store', fail)
    freeze(model)
    rm.consume(model, batch_size=40, budget_seconds=30)
    assert read(model)['failure_pages']['generation'] == before['failure_pages']['generation']
    with model.connect() as connection:
        assert connection.scalar(select(groups.heads.c.generation).where(groups.heads.c.wave_id == 1)) == before['failure_pages']['generation']
    monkeypatch.setattr(rm, '_store', original)
    retry_due(model); finish(model)


def test_last_valid_parent_keeps_its_group_rows_even_when_a_new_group_has_no_frame(model, monkeypatch):
    finish(model)
    before = read(model)
    original = frames.capture
    monkeypatch.setattr(frames, 'capture', lambda *_: False)
    with model.begin() as connection:
        groups.request(connection, rm.state(connection), 1, rm.now())
    finish_groups(model)
    assert read(model)['failure_pages']['generation'] == before['failure_pages']['generation']
    with model.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(groups.groups).where(
            groups.groups.c.generation == before['failure_pages']['generation'])) == 1
    monkeypatch.setattr(frames, 'capture', original)
    with model.begin() as connection:
        groups.request(connection, rm.state(connection), 1, rm.now())
    finish(model); finish_groups(model)
    assert read(model)['failure_pages']['generation'] != before['failure_pages']['generation']
    with model.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(groups.groups).where(
            groups.groups.c.generation == before['failure_pages']['generation'])) == 0


def test_long_text_policy_preserves_length_and_does_not_mutate_original_record():
    from types import SimpleNamespace
    raw = SimpleNamespace(id=1, wave_id=1, error='😀'*3000, report_text_lengths={'error': 5000})
    limited = policy.record(raw)
    assert limited.error == '😀'*512 and limited.report_text_lengths == {'error': 5000}
    assert raw.error == '😀'*3000 and raw.report_text_lengths == {'error': 5000}


def test_source_reenrollment_is_coalesced_without_resetting_an_in_progress_cursor(model):
    finish(model)
    with model.begin() as connection:
        current = rm.state(connection)
        connection.execute(update(groups.bootstrap).values(cursor_id=1, done=False))
        for value in ('new-1', 'new-2', 'new-3'):
            frames.observe(connection, current, {('sources', 1): {'report_discovery_completed_at': value}},
                {('sources', 1): '{}'}, rm.now())
            seed = groups._seed(connection, current)
            assert seed['cursor_id'] == 1 and not frames.advance_reenrollment(connection, current, seed)
        assert frames.reenrollment_pending(connection, current) and groups.pending(connection, current)
        connection.execute(update(groups.bootstrap).values(done=True))
        assert frames.advance_reenrollment(connection, current, groups._seed(connection, current))
        seed = groups._seed(connection, current)
        assert seed['cursor_id'] == 0 and not seed['done'] and not frames.reenrollment_pending(connection, current)


def test_source_only_change_wakes_an_otherwise_idle_producer(model):
    finish(model)
    before = read(model)
    with model.begin() as connection:
        connection.execute(update(main.Source).where(main.Source.id == 1).values(discovery_completed_at=rm.now()))
    finish(model)
    assert read(model)['failure_pages']['generation'] != before['failure_pages']['generation']
    with model.connect() as connection:
        assert not frames.reenrollment_pending(connection, rm.state(connection))


def test_wave_deleted_after_freeze_cannot_leave_a_permanently_blocked_parent_job(model):
    finish(model)
    freeze(model)
    with model.begin() as connection:
        connection.execute(delete(main.TransferQueueItem).where(main.TransferQueueItem.wave_id == 1))
        connection.execute(delete(main.ObjectRecord).where(main.ObjectRecord.wave_id == 1))
        connection.execute(delete(main.Wave).where(main.Wave.id == 1))
    finish(model); finish_groups(model)
    with model.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(frames.heads).where(frames.heads.c.wave_id == 1)) == 0
        assert connection.scalar(select(func.count()).select_from(groups.jobs).where(groups.jobs.c.wave_id == 1)) == 0
        assert connection.scalar(select(func.count()).select_from(rm.snapshots).where(
            rm.snapshots.c.scope_type == 'ui/wave-report', rm.snapshots.c.scope_id == 1)) == 0


def test_wave_reparented_after_freeze_restarts_at_the_new_owner_instead_of_waiting_forever(model):
    from test_console_read_models import settle
    with model.begin() as connection:
        connection.execute(main.Source.__table__.insert().values(id=2, name='new owner', s3_bucket='bucket-2',
            destination_bucket='destination-2', aws_region='us-east-1'))
    rm.expand_bootstrap(model)
    settle(model); finish(model)
    job, _ = freeze(model)
    with model.begin() as connection:
        connection.execute(update(main.Wave).where(main.Wave.id == 1).values(source_id=2))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.wave_id == 1).values(source_id=2))
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.wave_id == 1).values(source_id=2))
    finish(model); finish_groups(model)
    body = read(model)
    assert body['objects'] == 2 and body['failure_pages']['generation'] != job['generation']
    with model.connect() as connection:
        assert connection.scalar(select(frames.entries.c.source_id).where(
            frames.entries.c.generation == body['failure_pages']['generation'])) == 2


def test_future_frame_policy_is_not_disabled_overwritten_or_lost_by_rebuild(model):
    with model.begin() as connection:
        connection.execute(update(frames.control).values(protocol=999))
    with pytest.raises(rm.ProjectionUnavailable):
        frames.configure(model, enable=False)
    with pytest.raises(rm.ProjectionUnavailable):
        rm.generation_rebuild.request(model)
    with model.connect() as connection:
        assert connection.scalar(select(frames.control.c.protocol)) == 999
        assert frames.pending(connection, rm.state(connection))
        assert connection.scalar(select(rm.control.c.id).where(rm.control.c.id == 2)) is None


def test_current_frame_byte_production_stops_when_disabled_between_capture_and_publish(model):
    finish(model)
    before = read(model)
    job, _ = freeze(model)
    frames.configure(model, enable=False)
    finish_groups(model)
    with model.connect() as connection:
        assert connection.scalar(select(frames.heads.c.generation).where(frames.heads.c.wave_id == 1)) == before['failure_pages']['generation']
        assert connection.scalar(select(frames.entries.c.phase).where(frames.entries.c.generation == job['generation'])) == 'CAPTURED'
    frames.configure(model, enable=True)
    finish(model)
    assert read(model)['failure_pages']['generation'] != before['failure_pages']['generation']


def test_smaller_initial_diagnostic_page_does_not_skip_reasons_three_to_ten(batch_model):
    from app import console_batch_diagnostics, console_batch_report
    with batch_model.engine.begin() as connection:
        connection.execute(main.RestoreObjectResult.__table__.insert(), [dict(packet(identity), task_status='FAILED',
            error_code='Denied', error_message=f'reason-{identity}') for identity in range(100, 112)])
    finish_diagnostics(batch_model)
    with batch_model.engine.connect() as connection:
        current = rm.state(connection)
        published = console_batch_diagnostics.read(connection, current, 1, 1, require_fresh=True)['diagnosis']
        with panels.building(connection, current['tenant_id']) as view:
            body = policy.diagnosis(view, 1, published)
        assert len(body['reasons']) == 2 and body['summary'] == published['summary']
        following = console_batch_report.continuation(connection, current, 1, body['reason_pagination']['next'], limit=50)
        assert len(following['items']) == 10 and following['next'] is None
        assert (body['reasons']+following['items'])[:10] == published['reasons']


def test_batch_result_only_change_refreshes_parent_without_an_attempt_metadata_update(batch_model):
    engine = batch_model.engine
    rm.report_vectors.configure_producer(engine, enabled=True)
    finish_vectors(engine)
    frames.configure(engine, enable=True)
    finish(engine)
    before = read(engine)
    assert before['restore_diagnosis']['unexpected_failed'] == 0
    with engine.begin() as connection:
        connection.execute(main.RestoreObjectResult.__table__.insert().values(**dict(packet(100),
            task_status='FAILED', error_code='Denied', error_message='result correction only')))
    finish_diagnostics(batch_model)
    finish(engine)
    after = read(engine)
    assert after['restore_diagnosis']['unexpected_failed'] == 1
    assert after['failure_pages']['generation'] != before['failure_pages']['generation']


def test_unicode_initial_windows_stay_bounded_and_all_history_tails_remain_reachable(model):
    from app import console_report_history_pages as histories
    long = '😀'*3000
    with model.begin() as connection:
        connection.execute(main.ObjectRecord.__table__.insert(), [dict(id=identity, source_id=1, wave_id=1,
            object_key='😀'*1020+str(identity), size_bytes=1, state='FAILED') for identity in range(3, 21)])
        connection.execute(main.Task.__table__.insert(), [dict(id=identity, wave_id=1, kind='POLL_RESTORE',
            state='FAILED', error=long) for identity in range(1, 31)])
        connection.execute(main.RestoreAttempt.__table__.insert(), [dict(id=identity, wave_id=1,
            aws_region='us-east-1', failure_summary=long) for identity in range(1, 5)])
        connection.execute(main.TransferLaneSegment.__table__.insert(), [dict(id=identity, source_id=1,
            wave_id=1, queue_item_id=1, entry_reason=long, exit_reason=long) for identity in range(1, 16)])
        connection.execute(main.TransferDispatchBatch.__table__.insert(), [dict(id=identity, source_id=1,
            wave_id=1, reason=long) for identity in range(1, 16)])
        connection.execute(update(main.TransferQueueItem).values(priority_details_json=json.dumps(
            {'last_transfer_error': {'message': long}})))
        connection.execute(main.TransferQueueItem.__table__.insert(), [dict(id=identity, source_id=1, wave_id=1,
            object_id=identity, size_bytes=1, state='FAILED', priority_details_json=json.dumps(
                {'last_transfer_error': {'message': long+str(identity)}})) for identity in range(3, 8)])
    finish(model)
    body = read(model)
    assert len(rm.dumps(body)) <= policy.MAX_BODY
    assert len(body['tasks']) == 10 and len(body['restore_attempts']) == 2
    assert len(body['continuous_lane']['segments']) == len(body['continuous_lane']['dispatch_batches']) == 10
    assert len(body['object_sample']['items']) == 20
    assert len(body['transfer_failure_evidence']) == 5 and body['failure_pages']['next_before'] is not None
    assert body['tasks'][0]['error'] == '😀'*512
    with model.connect() as connection:
        current = rm.state(connection)
        for kind, first, expected in (('tasks', body['tasks'], 30), ('restore_attempts', body['restore_attempts'], 4),
                ('transfer_lane_segments', body['continuous_lane']['segments'], 15),
                ('transfer_dispatch_batches', body['continuous_lane']['dispatch_batches'], 15)):
            tail = histories.continuation(connection, current, 1, kind, body['history_pages'][kind]['next'], limit=100)
            assert tail['next'] is None
            assert len({item['id'] for item in first+tail['items']}) == expected
        assert all(lengths['error'] == 3000 for lengths in body['history_pages']['tasks']['text_previews'].values())
    # The operational recovery serializer still receives all tasks and Texts.
    from sqlalchemy.orm import Session
    with Session(model) as session:
        complete = main._calculate_wave_report(1, session)
        assert len(complete['tasks']) == 30 and complete['tasks'][0]['error'] == long
