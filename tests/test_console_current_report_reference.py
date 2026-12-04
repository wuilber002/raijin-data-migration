"""Original-data comparison, independent of current Root composition."""

from copy import deepcopy
from datetime import timedelta
import json
from uuid import uuid4

import pytest
from sqlalchemy import event, func, select, text, update

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_wave_report_reference as reference, console_wave_report_publication as publication
from app import console_current_report_inputs as inputs
from app import console_current_report_reference as comparison
from app import console_failure_artifacts as artifacts
from app import maintenance, console_generation_admin as admin
from test_console_wave_report_frames import (model, group_model, evidence_model, session, isolated_root_lock,
    finish, batch_model, finish_diagnostics, finish_vectors, finish_groups, frames)
from test_console_batch_driver import isolated_database_advisory_key
from test_console_batch_capture import packet


@pytest.fixture(autouse=True)
def reference_lock(monkeypatch): monkeypatch.setattr(reference, 'LOCK_ID', uuid4().int % 2**63)


def candidate(engine):
    with engine.connect() as connection: return publication.payload(connection, rm.state(connection), 1)


def compare(engine, **kwargs): return reference.compare_current(engine, 1, budget_seconds=30, **kwargs)


def test_actual_publication_matches_originals_without_reusing_root_serializer(model, monkeypatch):
    finish(model)
    original = main._calculate_wave_report
    calls = []
    def only_original(wave, session, **kwargs):
        assert panels.current(session) is None and not kwargs
        calls.append(wave)
        return original(wave, session)
    monkeypatch.setattr(main, '_calculate_wave_report', only_original)
    monkeypatch.setattr(rm, 'consume', lambda *_a, **_k: pytest.fail('Reference consolidated data'))
    result = compare(model)
    assert result['matches'] and result['state'] == 'MATCH', result
    assert result['checked_files'] == 1 and result['mode'] == 'PUBLISHED_PARENT'
    assert calls == [1] and not result['promoted'] and 'wave-report' in panels.READERS and 'wave-report' not in panels.FAMILIES


def test_genuinely_published_wrong_counter_with_valid_receipt_does_not_pass_original_reference(model, monkeypatch):
    original = main._calculate_wave_report
    def corrupt_builder(wave, session, **kwargs):
        value = original(wave, session, **kwargs)
        if panels.current(session) is not None: value['summary']['transferred_bytes'] += 1
        return value
    monkeypatch.setattr(main, '_calculate_wave_report', corrupt_builder)
    finish(model)
    monkeypatch.setattr(main, '_calculate_wave_report', original)
    # The receipt is valid: publication.payload accepts the real Root output.
    assert candidate(model)['summary']['transferred_bytes'] == 1
    result = compare(model)
    assert result['mode'] == 'PUBLISHED_PARENT' and not result['matches']
    assert result['reason_codes'] == ['REPORT_BODY_MISMATCH']


@pytest.mark.parametrize('path', [('objects',), ('summary', 'failed_objects'), ('polling', 'head_requests'),
    ('batch_evidence_polling', 'describe_requests'), ('integrity', 'pending')])
def test_changed_public_counter_never_matches_an_original_reference(model, path):
    finish(model)
    body = candidate(model); owner = body
    for name in path[:-1]: owner = owner[name]
    owner[path[-1]] += 1
    result = compare(model, candidate=body)
    assert not result['matches'] and result['state'] == 'MISMATCH'
    assert result['reason_codes'] == ['REPORT_BODY_MISMATCH']


def test_size_rejection_precedes_original_text_loading_and_changes_no_flags(model, monkeypatch):
    finish(model)
    monkeypatch.setattr(main, '_calculate_wave_report', lambda *_a, **_k: pytest.fail('Unadmitted original Text load'))
    result = compare(model, max_bytes=1)
    assert result['state'] == 'ADMISSION_REQUIRED' and result['input_bytes'] > 1 and not result['promoted']
    with model.connect() as connection:
        assert not rm.route_enabled(connection, 'wave-report', 1)


def test_failure_preview_signature_point_and_file_descriptor_are_compared(model):
    finish(model)
    before = candidate(model)
    for mutate in (lambda value: value['transfer_failure_evidence'][0]['evidence'].update(message='wrong'),
            lambda value: value['transfer_failure_evidence'][0].update(signature='f'*64),
            lambda value: value['failure_pages'].update(source_version=999999),
            lambda value: value['transfer_failure_evidence'][0]['evidence_file'].update(size_bytes='1')):
        body = deepcopy(before); mutate(body)
        result = compare(model, candidate=body)
        assert not result['matches'] and not result['promoted'], result


def test_reference_rejects_pending_original_mutations_without_recalculating(model, monkeypatch):
    finish(model)
    with model.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(size_bytes=999))
    monkeypatch.setattr(main, '_calculate_wave_report', lambda *_a, **_k: pytest.fail('Busy source loaded originals'))
    with pytest.raises(rm.ProjectionUnavailable): compare(model)


@pytest.fixture
def rich(model):
    long = '😀'*3000
    with model.begin() as connection:
        connection.execute(main.ObjectRecord.__table__.insert(), [dict(id=identity, source_id=1, wave_id=1,
            object_key=f'object-{identity}', size_bytes=2**54+identity, state='FAILED') for identity in range(3, 9)])
        connection.execute(main.Task.__table__.insert(), [dict(id=identity, wave_id=1, kind='POLL_RESTORE',
            state='FAILED', error=long) for identity in range(1, 31)])
        connection.execute(main.RestoreAttempt.__table__.insert(), [dict(id=identity, wave_id=1, aws_region='us-east-1',
            failure_summary=long) for identity in range(1, 5)])
        connection.execute(main.TransferLaneSegment.__table__.insert(), [dict(id=identity, source_id=1, wave_id=1,
            queue_item_id=1, entry_reason=long, exit_reason=long) for identity in range(1, 16)])
        connection.execute(main.TransferDispatchBatch.__table__.insert(), [dict(id=identity, source_id=1, wave_id=1,
            reason=long) for identity in range(1, 16)])
        connection.execute(main.TransferQueueItem.__table__.insert(), [dict(id=identity, source_id=1, wave_id=1,
            object_id=identity, size_bytes=2**54+identity, state='FAILED', priority_details_json=json.dumps(
                {'last_transfer_error': {'message': long+str(identity), 'unknown_array': list(range(40))}})) for identity in range(3, 9)])
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 2).values(
            priority_details_json=json.dumps({'last_transfer_error': {'message': 'large', 'unknown_tail': 'z'*131072}})))
    artifacts.normalize(model, 2, max_bytes=250000, budget_seconds=30)
    finish(model)
    return model


def test_full_histories_texts_unknown_tails_and_all_failure_groups_match(rich):
    result = compare(rich)
    assert result['matches'], result
    assert result['checked_rows'] == 64 and result['checked_pages'] >= 5
    assert result['checked_files'] == 8 and result['checked_text_chunks'] >= 60


def test_wrong_historical_tail_from_real_reader_is_not_used_as_expected_value(rich, monkeypatch):
    from app import console_report_history_pages as histories
    original = histories.continuation
    def corrupt(*args, **options):
        value = original(*args, **options)
        if args[3] == 'tasks': value['items'][-1]['error'] = 'wrong historical tail'
        return value
    monkeypatch.setattr(histories, 'continuation', corrupt)
    result = compare(rich)
    assert not result['matches'] and result['reason_codes'] == ['HISTORY_METADATA_MISMATCH']


def test_changed_canonical_tail_after_preview_is_compared_to_original_not_a_reused_codec(rich, monkeypatch):
    original = artifacts.part
    def corrupt(connection, document, ordinal):
        body, digest = original(connection, document, ordinal)
        if document['item_id'] == 2 and ordinal > 2: body = body[:-1]+('x' if body[-1] != 'x' else 'y')
        return body, digest
    monkeypatch.setattr(artifacts, 'part', corrupt)
    result = compare(rich)
    assert not result['matches'] and result['reason_codes'] == ['FAILURE_CANONICAL_MISMATCH']


def test_all_batch_reasons_including_nonvisible_historical_attempt_are_checked(batch_model):
    engine = batch_model.engine
    with engine.begin() as connection:
        connection.execute(main.RestoreAttempt.__table__.insert(), [dict(id=identity, wave_id=1, aws_region='us-east-1',
            report_manifest_key=f'report/{identity}') for identity in (3, 4)])
        connection.execute(main.RestoreObjectResult.__table__.insert(), [dict(packet(identity, attempt), object_id=1,
            task_status='FAILED', error_code='Denied', error_message=f'reason-{identity}')
            for attempt, start in ((1, 100), (3, 200), (4, 300)) for identity in range(start, start+25)])
    finish_diagnostics(batch_model)
    rm.report_vectors.configure_producer(engine, enabled=True)
    finish_vectors(engine)
    frames.configure(engine, enable=True)
    finish(engine)
    result = compare(engine)
    assert result['matches'], result
    assert result['checked_pages'] >= 4 and not result['promoted']


def test_active_transfer_duration_uses_the_persisted_reference_instant(model):
    with model.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(
            state='TRANSFERRING', transfer_started_at=main.utcnow()-timedelta(seconds=90)))
    finish(model)
    result = compare(model)
    assert result['matches'], result


def test_reapproval_uses_complete_multichunk_wave_reason_and_same_retry_hint(model):
    with model.begin() as connection:
        connection.execute(update(main.Wave).where(main.Wave.id == 1).values(restore_reapproval_required=True,
            restore_reapproval_reason='😀'*9000, batch_job_id='prior-job'))
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1).values(state='REAPPROVAL_REQUIRED'))
    finish(model)
    result = compare(model)
    assert result['matches'] and result['checked_text_chunks'] == 2, result
    assert candidate(model)['restore_diagnosis']['can_retry_evidence']


@pytest.mark.parametrize('with_prefix', [False, True])
def test_reference_database_write_is_rejected_and_administrative_token_is_released(model, monkeypatch, with_prefix):
    finish(model)
    def accidental_write(wave, session):
        if with_prefix: session.execute(text('WITH ids AS (SELECT 1) UPDATE objects SET size_bytes=9999 WHERE id=1'))
        else: session.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(size_bytes=9999))
    monkeypatch.setattr(main, '_calculate_wave_report', accidental_write)
    with pytest.raises(RuntimeError, match='attempted a database write'): compare(model)
    with model.connect() as connection:
        assert connection.scalar(select(main.ObjectRecord.size_bytes).where(main.ObjectRecord.id == 1)) == 1
        assert connection.scalar(select(func.count()).select_from(maintenance.operations)) == 0


def test_fresh_fence_sees_original_mutation_after_repeatable_read_comparison(model, monkeypatch):
    if model.dialect.name != 'postgresql': pytest.skip('Concurrent RR writer requires PostgreSQL MVCC')
    finish(model)
    original = reference.reference.Reference.compare
    def mutate_after_comparison(subject):
        value = original(subject)
        with model.begin() as connection:
            connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(size_bytes=9999))
        return value
    monkeypatch.setattr(reference.reference.Reference, 'compare', mutate_after_comparison)
    with pytest.raises(rm.ProjectionUnavailable): compare(model)
    with model.connect() as connection:
        assert not rm.route_enabled(connection, 'wave-report', 1)
        assert connection.scalar(select(func.count()).select_from(maintenance.operations)) == 0


@pytest.mark.parametrize('wave, size, seconds', [(True, 1000, 2), (0, 1000, 2), (1, True, 2), (1, 0, 2),
    (1, 2**31, 2), (1, 1000, float('nan')), (1, 1000, float('inf')), (1, 1000, 901), (1, 1000, 0)])
def test_invalid_resource_options_never_admit_a_process(wave, size, seconds, monkeypatch):
    monkeypatch.setattr(admin, 'admitted', lambda *_a, **_k: pytest.fail('Invalid options admitted a process'))
    with pytest.raises(ValueError): reference.compare_current(object(), wave, max_bytes=size, budget_seconds=seconds)


def test_only_timestamp_fields_normalize_utc_and_other_text_is_literal():
    utc, offset = '2026-12-04T03:00:00+00:00', '2026-12-04T00:00:00-03:00'
    assert comparison.same({'created_at': utc}, {'created_at': offset})
    assert not comparison.same({'created_at': utc}, {'created_at': offset}, normalize_timestamps=False)
    assert not comparison.same({'provider': [{'at': utc}]}, {'provider': [{'at': offset}]},
        normalize_timestamps=False)
    assert not comparison.same({'error': utc}, {'error': offset})
    assert not comparison.same({'key': utc}, {'key': offset})
    assert not comparison.same({'count': True}, {'count': 1})


def test_original_error_that_looks_like_date_is_not_accepted_as_different_equivalent_text(model):
    with model.begin() as connection:
        connection.execute(main.Task.__table__.insert().values(id=1, wave_id=1, kind='OTHER', state='FAILED',
            error='2026-12-04T03:00:00+00:00'))
    finish(model)
    body = candidate(model)
    body['tasks'][0]['error'] = '2026-12-04T00:00:00-03:00'
    result = compare(model, candidate=body)
    assert not result['matches'] and result['reason_codes'] == ['REPORT_BODY_MISMATCH']
