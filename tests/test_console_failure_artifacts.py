"""Exact complete failure evidence, bounded preview, no cloud/reader rollout."""

import hashlib
import json
import time
from uuid import uuid4

import pytest
from sqlalchemy import delete, event, func, select, text, update
from sqlalchemy.exc import DBAPIError

from app import main, maintenance, console_read_models as rm
from app import console_failure_artifacts as artifacts, console_failure_codec as codec
from app.console_wave_report_details import transfer_failure_groups
from test_restored_transfer_priority import session


@pytest.fixture
def model(session, monkeypatch):
    monkeypatch.setattr(artifacts, 'LOCK_ID', uuid4().int % 2**63)
    session.add(main.Source(id=1, name='failures', s3_bucket='bucket', destination_bucket='dest', aws_region='us-east-1'))
    session.flush()
    session.add_all([main.Wave(id=identity, source_id=1, name=f'wave-{identity}', max_bytes=1, restore_days=4,
        restore_tier='BULK') for identity in (1, 2)])
    session.flush()
    session.add_all([main.ObjectRecord(id=identity, source_id=1, wave_id=1, object_key=f'object-{identity}',
        size_bytes=1, state='FAILED') for identity in (1, 2)])
    session.flush()
    session.add_all([main.TransferQueueItem(id=identity, source_id=1, wave_id=1, object_id=identity,
        state='FAILED', size_bytes=1, decision_reason='fallback', priority_details_json=json.dumps(
            {'last_transfer_error': {'message': 'failed 😀 '*3000, 'at': '2026-12-04T03:00:00Z',
                'aws': {'error_code': 'AccessDenied'}, 'extra': {'not_visible_in_old_cards': list(range(30))}},
             'unrelated_scheduling_field': 'must not be copied to evidence'})) for identity in (1, 2)])
    session.commit()
    with session.bind.begin() as connection:
        assert artifacts.install(connection)
    return session.bind


def reconstruct(engine, identity=1):
    with engine.connect() as connection:
        doc = artifacts.document(connection, identity)
        chunks, checksum = [], artifacts.INITIAL_CHAIN
        for ordinal in range(doc['parts']):
            body, digest = artifacts.part(connection, doc, ordinal)
            chunks.append(body); checksum = artifacts.chain(checksum, ordinal, body, digest)
        value = ''.join(chunks)
        assert checksum == doc['checksum'] and hashlib.sha256(value.encode('ascii')).hexdigest() == doc['signature']
        return doc, value, artifacts.preview(connection, doc)


def test_complete_canonical_group_identity_unknown_fields_and_original_are_preserved(model):
    with model.connect() as connection:
        original = dict(connection.execute(select(main.TransferQueueItem.priority_details_json,
            main.TransferQueueItem.decision_reason).where(main.TransferQueueItem.id == 1)).mappings().one())
    result = artifacts.normalize(model, 1, budget_seconds=30)
    assert result['state'] == 'NORMALIZED' and result['changed']
    doc, raw, preview = reconstruct(model)
    expected = transfer_failure_groups([dict(original, id=1)])[0]['evidence']
    assert raw == json.dumps(expected, sort_keys=True, default=str)
    assert json.loads(raw) == expected and 'unrelated_scheduling_field' not in raw
    assert not preview['complete'] and preview['evidence']['message'] == expected['message'][:codec.MAX_STRING]
    assert preview['details'] and len(codec.dumps(preview)) <= codec.MAX_PACKET
    assert json.loads(raw)['extra']['not_visible_in_old_cards'] == list(range(30))
    assert doc['signature'] == hashlib.sha256(raw.encode('ascii')).hexdigest()
    with model.connect() as connection:
        assert connection.scalar(select(main.TransferQueueItem.priority_details_json).where(main.TransferQueueItem.id == 1)) == original['priority_details_json']
        assert connection.scalar(select(func.count()).select_from(maintenance.operations)) == 0
    assert 'wave-report' in rm.panels.READERS and 'wave-report' not in rm.panels.FAMILIES


def test_repeat_uses_only_metadata_and_readers_never_read_original_texts(model):
    artifacts.normalize(model, 1, budget_seconds=30)
    statements = []
    def record(_c, _cu, sql, *_a): statements.append(' '.join(sql.lower().split()))
    event.listen(model, 'before_cursor_execute', record)
    try:
        assert artifacts.normalize(model, 1, budget_seconds=30)['changed'] is False
        with model.begin() as connection:
            if connection.dialect.name == 'postgresql': connection.execute(text('SET TRANSACTION READ ONLY'))
            doc = artifacts.document(connection, 1)
            artifacts.part(connection, doc, 0); artifacts.preview(connection, doc)
    finally: event.remove(model, 'before_cursor_execute', record)
    originals = [sql for sql in statements if ' from transfer_queue_items ' in sql]
    assert originals and not any(field in sql for sql in originals for field in ('priority_details_json', 'decision_reason'))
    reads = [sql for sql in statements if ' from console_failure_fragments ' in sql]
    assert reads and all('substr(' in sql and 'part_id =' in sql for sql in reads)


def test_size_admission_rejection_does_not_read_body_and_install_never_copies_it(model):
    statements = []
    def record(_c, _cu, sql, *_a): statements.append(' '.join(sql.lower().split()))
    event.listen(model, 'before_cursor_execute', record)
    try:
        with model.begin() as connection: assert artifacts.install(connection)
        denied = artifacts.normalize(model, 1, max_bytes=1, budget_seconds=30)
    finally: event.remove(model, 'before_cursor_execute', record)
    assert denied['state'] == 'ADMISSION_REQUIRED' and denied['changed'] is False
    assert not any(sql.startswith('select transfer_queue_items.priority_details_json,') for sql in statements)
    with model.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(artifacts.documents)) == 0


def test_failed_content_change_reparent_delete_and_noop_progress_have_exact_revision_fences(model):
    artifacts.normalize(model, 1, budget_seconds=30)
    with model.begin() as connection:
        before = artifacts.stamp(connection, 1)
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1).values(priority_score=99))
        assert artifacts.stamp(connection, 1) == before
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1).values(decision_reason='new fallback'))
        assert artifacts.stamp(connection, 1) != before
        with pytest.raises(rm.ProjectionUnavailable): artifacts.document(connection, 1)
    artifacts.normalize(model, 1, budget_seconds=30)
    with model.begin() as connection:
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1).values(wave_id=2))
        assert artifacts.stamp(connection, 1)['wave_id'] == 2
        with pytest.raises(rm.ProjectionUnavailable): artifacts.document(connection, 1)
    artifacts.normalize(model, 1, budget_seconds=30)
    with model.begin() as connection:
        connection.execute(delete(main.TransferQueueItem).where(main.TransferQueueItem.id == 1))
        assert artifacts.document(connection, 1) is None
        assert connection.scalar(select(func.count()).select_from(artifacts.documents)) == 3


def test_input_revision_rollback_and_immutable_capture_guards_preserve_last_good(model):
    artifacts.normalize(model, 1, budget_seconds=30)
    with model.connect() as connection: before = artifacts.stamp(connection, 1)
    with pytest.raises(RuntimeError):
        with model.begin() as connection:
            connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1).values(state='READY'))
            assert artifacts.stamp(connection, 1) is None
            raise RuntimeError('rollback')
    with model.begin() as connection:
        assert artifacts.stamp(connection, 1) == before
        for table, values in ((artifacts.documents, dict(chars=1)), (artifacts.fragments, dict(body='changed'))):
            for mutation in (update(table).values(**values), delete(table)):
                with pytest.raises(DBAPIError):
                    with connection.begin_nested(): connection.execute(mutation)
        from app import console_generation_cleanup as cleanup
        for table in artifacts.metadata.tables.values():
            assert table.name not in cleanup.TABLES
            with pytest.raises(ValueError): cleanup._table(table.name)


def test_gap_rotates_tracking_disabled_guard_and_future_protocol_are_not_overridden(model):
    artifacts.normalize(model, 1, budget_seconds=30)
    with model.begin() as connection:
        before = artifacts.stamp(connection, 1)
        connection.execute(text('DROP TRIGGER '+artifacts.TRIGGER+'_update'+
            (' ON transfer_queue_items' if connection.dialect.name == 'postgresql' else '')))
        assert not artifacts.ready(connection)
        assert artifacts.install(connection)
        assert artifacts.stamp(connection, 1)['tracking'] != before['tracking']
        with pytest.raises(rm.ProjectionUnavailable): artifacts.document(connection, 1)
        if connection.dialect.name == 'postgresql':
            connection.execute(text('ALTER TABLE transfer_queue_items DISABLE TRIGGER '+artifacts.TRIGGER+'_update'))
            assert not artifacts.install(connection)
            assert connection.scalar(text('SELECT tgenabled FROM pg_trigger WHERE tgrelid=to_regclass(:table) AND tgname=:name'),
                dict(table='transfer_queue_items', name=artifacts.TRIGGER+'_update')) == 'D'
        connection.execute(update(artifacts.control).values(protocol=999))
        assert not artifacts.install(connection)


def test_normalization_obeys_maintenance_serialization_and_rejects_nonfailed_items(model):
    if model.dialect.name == 'postgresql':
        with model.begin() as connection:
            connection.execute(text('SELECT pg_advisory_xact_lock(:key)'), dict(key=artifacts.LOCK_ID))
            assert artifacts.normalize(model, 1, budget_seconds=30)['state'] == 'BUSY'
            with model.begin() as root:
                root.info['console_projection_budget'] = (root.get_transaction(), time.monotonic()+30)
                assert artifacts.capture_small(root, 1)['state'] == 'BUSY'
    with model.begin() as connection:
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1).values(state='LEASED'))
    with pytest.raises(rm.ProjectionUnavailable): artifacts.normalize(model, 1, budget_seconds=30)
    maintenance.enter(model, actor='fixture', reason='normalizer must stop')
    with pytest.raises(rm.ProjectionUnavailable): artifacts.normalize(model, 2, budget_seconds=30)


def test_same_canonical_signature_despite_different_json_layout_and_different_tail_cannot_merge(model):
    artifacts.normalize(model, 1, budget_seconds=30)
    with model.begin() as connection:
        body = json.loads(connection.scalar(select(main.TransferQueueItem.priority_details_json).where(main.TransferQueueItem.id == 2)))
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 2)
            .values(priority_details_json=json.dumps(body, sort_keys=True, separators=(',', ':'))))
    artifacts.normalize(model, 2, budget_seconds=30)
    first, _, _ = reconstruct(model, 1); second, _, _ = reconstruct(model, 2)
    assert first['signature'] == second['signature']
    with model.begin() as connection:
        body['last_transfer_error']['message'] += 'different tail'
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 2).values(priority_details_json=json.dumps(body)))
    artifacts.normalize(model, 2, budget_seconds=30)
    second, _, second_preview = reconstruct(model, 2)
    assert first['signature'] != second['signature']
    assert reconstruct(model, 1)[2]['evidence']['message'] == second_preview['evidence']['message']


def test_explicit_rebuild_makes_a_new_immutable_artifact_but_preserves_the_old_file(model):
    first = artifacts.normalize(model, 1, budget_seconds=30)
    with model.connect() as connection: original = artifacts.document(connection, 1)
    second = artifacts.normalize(model, 1, budget_seconds=30, rebuild=True)
    assert second['changed'] and first['artifact_id'] != second['artifact_id']
    with model.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(artifacts.documents)) == 2
        assert artifacts.part(connection, original, 0)[0]


def test_crash_after_new_document_before_head_swap_rolls_back_all_parts_and_keeps_last_good(model):
    artifacts.normalize(model, 1, budget_seconds=30)
    with model.connect() as connection:
        before = artifacts.document(connection, 1)
        parts = connection.scalar(select(func.count()).select_from(artifacts.fragments))
    def fail(_c, _cu, sql, *_a):
        if sql.lstrip().startswith('INSERT INTO console_failure_documents'):
            raise RuntimeError('simulated crash before the head swap')
    event.listen(model, 'after_cursor_execute', fail)
    try:
        with pytest.raises(RuntimeError): artifacts.normalize(model, 1, budget_seconds=30, rebuild=True)
    finally: event.remove(model, 'after_cursor_execute', fail)
    with model.connect() as connection:
        assert artifacts.document(connection, 1)['artifact_id'] == before['artifact_id']
        assert connection.scalar(select(func.count()).select_from(artifacts.fragments)) == parts
        assert connection.scalar(select(func.count()).select_from(artifacts.documents)) == 1


def test_small_capture_requires_root_transaction_rejects_expired_budget_and_large_original(model):
    with model.begin() as connection: rm.install(connection)
    with model.begin() as connection:
        with pytest.raises(RuntimeError): artifacts.capture_small(connection, 1)
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()-1)
        with pytest.raises(rm.ProjectionUnavailable): artifacts.capture_small(connection, 1)
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1)
            .values(priority_details_json=json.dumps({'last_transfer_error': {'message': 'x'*70000}})))
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+30)
        statements = []
        def record(_c, _cu, sql, *_a): statements.append(' '.join(sql.lower().split()))
        event.listen(connection, 'before_cursor_execute', record)
        try: result = artifacts.capture_small(connection, 1)
        finally: event.remove(connection, 'before_cursor_execute', record)
        assert result['state'] == 'ADMISSION_REQUIRED' and result['max_bytes'] == 65536
        assert not any(sql.startswith('select transfer_queue_items.priority_details_json,') for sql in statements)
    with model.begin() as connection:
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+30)
        assert artifacts.capture_small(connection, 2)['state'] == 'NORMALIZED'


def test_root_capture_does_not_read_original_evidence_outside_the_frozen_source_cohort(model):
    with model.begin() as connection:
        rm.install(connection)
        connection.execute(main.Source.__table__.insert().values(id=2, name='outside', s3_bucket='outside',
            destination_bucket='dest', aws_region='us-east-1'))
        connection.execute(main.Wave.__table__.insert().values(id=3, source_id=2, name='outside', max_bytes=1,
            restore_tier='BULK', restore_days=4))
        connection.execute(main.ObjectRecord.__table__.insert().values(id=3, source_id=2, wave_id=3, object_key='outside',
            size_bytes=1, state='FAILED'))
        connection.execute(main.TransferQueueItem.__table__.insert().values(id=3, source_id=2, wave_id=3, object_id=3,
            size_bytes=1, state='FAILED', priority_details_json='{"last_transfer_error":{"message":"outside"}}'))
        rm.scopes.configure(connection, rm.state(connection)['tenant_id'], source_id=1)
    with model.begin() as connection:
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+30)
        statements = []
        def record(_c, _cu, sql, *_a): statements.append(' '.join(sql.lower().split()))
        event.listen(connection, 'before_cursor_execute', record)
        try:
            with pytest.raises(rm.ProjectionUnavailable): artifacts.capture_small(connection, 3)
        finally: event.remove(connection, 'before_cursor_execute', record)
        assert not any(sql.startswith('select transfer_queue_items.priority_details_json,') for sql in statements)


def test_new_input_triggers_do_not_emit_revisions_for_ordinary_transfer_progress(model):
    with model.begin() as connection:
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1).values(state='READY'))
        before = connection.scalar(select(artifacts.epochs.c.revision).where(artifacts.epochs.c.item_id == 1))
        for state in ('LEASED', 'RETRY_WAIT', 'TRANSFERRED', 'READY'):
            connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1)
                .values(state=state, priority_details_json=json.dumps({'progress': state})))
            assert connection.scalar(select(artifacts.epochs.c.revision).where(artifacts.epochs.c.item_id == 1)) == before


@pytest.mark.parametrize('options', [dict(max_bytes=0), dict(budget_seconds=True), dict(budget_seconds=float('nan')),
    dict(rebuild=1), dict(max_bytes=artifacts.MAX_BYTES+1)])
def test_invalid_admission_never_reaches_database(options):
    with pytest.raises(ValueError): artifacts.normalize(object(), 1, **options)


def test_candidate_context_cannot_write_shared_canonical_input_or_use_root_capture():
    with rm.generation_context.candidate():
        with pytest.raises(ValueError): artifacts.normalize(object(), 1)
        with pytest.raises(ValueError): artifacts.capture_small(object(), 1)


def test_multimegabyte_evidence_is_admitted_once_and_keeps_complete_fixed_parts(model):
    raw = json.dumps({'last_transfer_error': {'message': 'b'*2100000, 'tail': 'complete'}}, separators=(',', ':'))
    with model.begin() as connection:
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1).values(priority_details_json=raw))
    statements = []
    def record(_c, _cu, sql, *_a): statements.append(' '.join(sql.lower().split()))
    event.listen(model, 'before_cursor_execute', record)
    try: result = artifacts.normalize(model, 1, max_bytes=3*1024*1024, budget_seconds=30)
    finally: event.remove(model, 'before_cursor_execute', record)
    assert result['state'] == 'NORMALIZED'
    assert sum(sql.startswith('select transfer_queue_items.priority_details_json,') for sql in statements) == 1
    doc, canonical, preview = reconstruct(model)
    assert doc['parts'] > 250  # reconstruct() checked the exact size/hash of every real part.
    assert json.loads(canonical) == json.loads(raw)['last_transfer_error'] and not preview['complete']
    assert preview['evidence']['message'] == 'b'*codec.MAX_STRING


def test_different_failed_items_in_one_wave_do_not_lock_a_shared_business_revision_row(model):
    if model.dialect.name != 'postgresql': pytest.skip('PostgreSQL concurrent row-level writers')
    # A shared per-wave epoch would make the second UPDATE wait on the first,
    # and can create a new deadlock edge in bulk retry/admin transactions.
    with model.begin() as first:
        first.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1).values(decision_reason='first'))
        with model.begin() as second:
            second.execute(text("SET LOCAL lock_timeout='200ms'"))
            second.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 2).values(decision_reason='second'))
            assert artifacts.stamp(second, 2)['revision'] != artifacts.ZERO
