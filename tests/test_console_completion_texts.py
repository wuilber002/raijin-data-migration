"""Full curve text is immutable, resource-admitted and tied to the point stamp."""
import hashlib
import importlib.util
import json
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import delete, event, func, select, text, update
from sqlalchemy.exc import DBAPIError

from app import main, maintenance, console_read_models as rm
from app import console_completion_texts as texts
from test_restored_transfer_priority import session

DEFAULT_LOCK_ID = texts.LOCK_ID


def test_normalizer_lock_namespace_is_independent_of_other_projection_writers():
    from app import console_archive_normalize, console_failure_artifacts, console_wave_report_reference
    assert texts.LOCK_ID not in {rm.LOCK_ID, console_archive_normalize.LOCK_ID,
        console_failure_artifacts.LOCK_ID, console_wave_report_reference.LOCK_ID}


@pytest.fixture
def model(session, monkeypatch):
    monkeypatch.setattr(texts, 'LOCK_ID', uuid4().int % 2**63)
    session.add_all([main.Source(id=i, name=f'source-{i}', s3_bucket=f'bucket-{i}',
        destination_bucket='dest', aws_region='us-east-1') for i in (1, 2)])
    session.flush()
    session.add_all([main.Wave(id=i, source_id=i, name=f'wave-{i}', max_bytes=1, restore_days=4,
        restore_tier='BULK') for i in (1, 2)])
    session.flush()
    session.add(main.TransferDispatchBatch(id=1, source_id=1, wave_id=1, worker_target=2,
        host_capacity_reason='capacidade 😀\n'*3000, autoscale_reason=''))
    session.commit()
    with session.bind.begin() as connection: assert texts.install(connection)
    return session.bind


def reconstruct(engine, ref):
    with engine.connect() as connection:
        ref = texts.pinned(connection, ref, batch_id=ref['batch_id'], source_id=ref['source_id'], wave_id=ref['wave_id'])
        parts, checksum = [], texts.INITIAL_CHAIN
        for ordinal in range(ref['parts']):
            body, digest = texts.part(connection, ref, ordinal)
            parts.append(body); checksum = texts.chain(checksum, ordinal, body, digest)
        raw = ''.join(parts)
        assert checksum == ref['checksum'] and hashlib.sha256(raw.encode('ascii')).hexdigest() == ref['signature']
        return json.loads(raw)


def current(engine):
    with engine.connect() as connection: return texts.reference(connection, texts.stamp(connection, 1))


def test_full_unicode_empty_null_and_original_are_preserved_with_bounded_parts(model):
    assert current(model) is None
    with model.connect() as connection:
        original = dict(connection.execute(select(*(main.TransferDispatchBatch.__table__.c[f]
            for f in texts.FIELDS)).where(main.TransferDispatchBatch.id == 1)).mappings().one())
    result = texts.normalize(model, 1, budget_seconds=30)
    assert result['state'] == 'NORMALIZED' and result['changed']
    ref = current(model)
    assert ref['parts'] > 1 and len(rm.dumps(ref)) < texts.MAX_DESCRIPTOR
    assert reconstruct(model, ref) == original
    with model.begin() as connection:
        connection.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1).values(host_capacity_reason=None))
    texts.normalize(model, 1, budget_seconds=30)
    assert reconstruct(model, current(model)) == dict(host_capacity_reason=None, autoscale_reason='')
    assert reconstruct(model, ref) == original  # Immutable, not the current operational body.


def test_normalized_repeat_and_pinned_reader_do_not_load_original_or_write(model):
    texts.normalize(model, 1, budget_seconds=30)
    ref = current(model)
    sql = []
    def record(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(model, 'before_cursor_execute', record)
    try:
        assert texts.normalize(model, 1, budget_seconds=30)['changed'] is False
        with model.begin() as connection:
            if model.dialect.name == 'postgresql': connection.execute(text('SET TRANSACTION READ ONLY'))
            texts.pinned(connection, ref, batch_id=1, source_id=1, wave_id=1)
            texts.part(connection, ref, 0)
    finally: event.remove(model, 'before_cursor_execute', record)
    original = [statement for statement in sql if ' from transfer_dispatch_batches ' in statement]
    assert original and not any(field in statement for statement in original for field in texts.FIELDS)
    reads = [statement for statement in sql if ' from console_completion_text_fragments ' in statement]
    assert reads and all('substr(' in statement and 'part_id =' in statement for statement in reads)


def test_admission_and_install_never_fetch_body_or_start_work(model):
    sql = []
    def record(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(model, 'before_cursor_execute', record)
    try:
        with model.begin() as connection: assert texts.install(connection)
        result = texts.normalize(model, 1, max_bytes=1, budget_seconds=30)
    finally: event.remove(model, 'before_cursor_execute', record)
    assert result['state'] == 'ADMISSION_REQUIRED' and not result['changed']
    assert not any(statement.startswith('select transfer_dispatch_batches.host_capacity_reason,') for statement in sql)
    with model.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(texts.documents)) == 0
        assert connection.scalar(select(func.count()).select_from(texts.fragments)) == 0


def test_old_revision_does_not_fall_back_to_later_normalization_and_survives_delete(model):
    with model.connect() as connection: before = texts.stamp(connection, 1)
    with model.begin() as connection:
        connection.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1).values(autoscale_reason='later'))
    texts.normalize(model, 1, budget_seconds=30)
    ref = current(model)
    with model.begin() as connection:
        assert texts.reference(connection, before) is None
        assert texts.packet(connection, 1, dict(source_id=1, wave_id=1,
            completion_text_protocol=texts.VERSION, completion_text_tracking=before['tracking'],
            completion_text_revision=before['revision']))['completion_text_ref'] is None
        connection.execute(delete(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1))
        assert texts.stamp(connection, 1) is None
    assert reconstruct(model, ref)['autoscale_reason'] == 'later'


def test_reparent_and_id_reuse_change_revision_but_nontext_progress_does_not(model):
    texts.normalize(model, 1, budget_seconds=30)
    ref = current(model)
    with model.begin() as connection:
        before = texts.stamp(connection, 1)
        connection.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1).values(active_workers=3))
        assert texts.stamp(connection, 1) == before
        connection.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1).values(source_id=2, wave_id=2))
        assert texts.stamp(connection, 1) != before
        assert texts.reference(connection, texts.stamp(connection, 1)) is None
    assert reconstruct(model, ref)['autoscale_reason'] == ''
    texts.normalize(model, 1, budget_seconds=30)
    with model.begin() as connection:
        with pytest.raises(rm.ProjectionUnavailable): texts.pinned(connection, ref, batch_id=1, source_id=2, wave_id=2)
        connection.execute(delete(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1))
    from sqlalchemy.orm import Session
    with Session(model) as session:
        session.add(main.TransferDispatchBatch(id=1, source_id=1, wave_id=1)); session.commit()
    assert current(model) is None
    assert reconstruct(model, ref)['autoscale_reason'] == ''


def test_guards_tracking_gap_and_future_protocol_are_fail_closed(model):
    texts.normalize(model, 1, budget_seconds=30)
    ref = current(model)
    with model.begin() as connection:
        for table, values in ((texts.documents, dict(chars=1)), (texts.fragments, dict(body='changed'))):
            for mutation in (update(table).values(**values), delete(table)):
                with pytest.raises(DBAPIError):
                    with connection.begin_nested(): connection.execute(mutation)
        connection.execute(text('DROP TRIGGER '+texts.TRIGGER+'_update'+
            (' ON transfer_dispatch_batches' if connection.dialect.name == 'postgresql' else '')))
        assert not texts.ready(connection)
        assert texts.install(connection)
        assert texts.stamp(connection, 1)['tracking'] != ref['tracking']
        assert texts.reference(connection, texts.stamp(connection, 1)) is None
        if model.dialect.name == 'postgresql':
            connection.execute(text('ALTER TABLE transfer_dispatch_batches DISABLE TRIGGER '+texts.TRIGGER+'_update'))
            assert not texts.install(connection)
        connection.execute(update(texts.control).values(protocol=999))
        assert not texts.install(connection)
    assert reconstruct(model, ref)['autoscale_reason'] == ''


def test_fragment_crash_rolls_back_all_new_bytes_and_metadata(model, monkeypatch):
    before = texts.stamp
    checks = 0
    def fail(connection, identity):
        nonlocal checks
        checks += 1
        if checks == 3: raise RuntimeError('crash after fragment insertion')
        return before(connection, identity)
    monkeypatch.setattr(texts, 'stamp', fail)
    with pytest.raises(RuntimeError, match='fragment insertion'): texts.normalize(model, 1, budget_seconds=30)
    with model.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(texts.documents)) == 0
        assert connection.scalar(select(func.count()).select_from(texts.fragments)) == 0
        assert connection.scalar(select(func.count()).select_from(maintenance.operations)) == 0


def test_canonical_inputs_are_not_namespace_garbage(model):
    from app import console_generation_cleanup as cleanup
    with model.connect() as connection:
        for table in texts.metadata.tables.values():
            assert table.name not in cleanup.TABLES
            with pytest.raises(ValueError): cleanup._table(table.name)


def test_elapsed_budget_after_parts_rolls_back_and_does_not_leave_an_operation(model, monkeypatch):
    clock = [0.]
    monkeypatch.setattr(texts, '_clock', lambda: clock[0])
    def expire(_c, _cu, statement, *_a):
        if statement.startswith('INSERT INTO console_completion_text_fragments'): clock[0] = 100.
    event.listen(model, 'after_cursor_execute', expire)
    try:
        with pytest.raises(rm.ProjectionUnavailable, match='Orçamento'): texts.normalize(model, 1, budget_seconds=30)
    finally: event.remove(model, 'after_cursor_execute', expire)
    with model.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(texts.documents)) == 0
        assert connection.scalar(select(func.count()).select_from(texts.fragments)) == 0
        assert connection.scalar(select(func.count()).select_from(maintenance.operations)) == 0


def test_nullable_wave_maintenance_serialization_and_scope_are_preserved(model):
    with model.begin() as connection:
        connection.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1).values(wave_id=None))
    texts.normalize(model, 1, budget_seconds=30)
    assert current(model)['wave_id'] is None
    assert reconstruct(model, current(model))['autoscale_reason'] == ''
    if model.dialect.name == 'postgresql':
        with model.begin() as connection:
            connection.execute(text('SELECT pg_advisory_xact_lock(:key)'), dict(key=texts.LOCK_ID))
            assert texts.normalize(model, 1, budget_seconds=30)['state'] == 'BUSY'
    from app import console_generation_context as generation
    with generation.candidate(), pytest.raises(ValueError, match='active'):
        texts.normalize(model, 1, budget_seconds=30)
    maintenance.enter(model, actor='fixture', reason='text capture must obey maintenance')
    with pytest.raises(rm.ProjectionUnavailable, match='manutenção'): texts.normalize(model, 1, budget_seconds=30)


def test_wave_report_reference_writer_does_not_block_independent_text_normalization(model, monkeypatch):
    if model.dialect.name != 'postgresql': pytest.skip('PostgreSQL advisory lock contract')
    from app import console_wave_report_reference as reports
    monkeypatch.setattr(texts, 'LOCK_ID', DEFAULT_LOCK_ID)
    with model.begin() as connection:
        connection.execute(text('SELECT pg_advisory_xact_lock(:key)'), dict(key=reports.LOCK_ID))
        assert texts.normalize(model, 1, budget_seconds=30)['state'] == 'NORMALIZED'


def test_reader_rejects_missing_truncated_or_wrong_owner_descriptor(model):
    texts.normalize(model, 1, budget_seconds=30)
    ref = current(model)
    with model.connect() as connection:
        for changed in (dict(ref, v=999), dict(ref, checksum='a'*64), dict(ref, parts=ref['parts']+1),
                dict(ref, source_id=2), dict(ref, artifact_id='a'*32)):
            with pytest.raises(rm.ProjectionUnavailable): texts.pinned(connection, changed, batch_id=1, source_id=1, wave_id=1)
        with pytest.raises(ValueError): texts.part(connection, ref, True)


@pytest.mark.parametrize('failure', ['checksum', 'missing'])
def test_missing_or_changed_fragment_cannot_be_served_as_complete_evidence(model, failure):
    texts.normalize(model, 1, budget_seconds=30)
    ref = current(model)
    with model.begin() as connection:
        operation = 'delete' if failure == 'missing' else 'update'
        name = texts.fragments.name+'_immutable'+('' if model.dialect.name == 'postgresql' else '_'+operation)
        connection.execute(text('DROP TRIGGER '+name+(' ON '+texts.fragments.name if model.dialect.name == 'postgresql' else '')))
        key = (texts.fragments.c.artifact_id == ref['artifact_id'], texts.fragments.c.part_id == 0)
        if failure == 'missing': connection.execute(delete(texts.fragments).where(*key))
        else: connection.execute(update(texts.fragments).where(*key).values(body='!'*texts.PART_CHARS))
        with pytest.raises(rm.ProjectionUnavailable): texts.part(connection, ref, 0)


def test_future_document_revision_is_not_replaced_or_reinterpreted(model):
    with model.begin() as connection:
        before = texts.stamp(connection, 1)
        connection.execute(texts.documents.insert().values(artifact_id='a'*32, batch_id=1, protocol=99,
            source_id=1, wave_id=1, tracking=before['tracking'], revision=before['revision'], chars=1, parts=1,
            checksum='b'*64, signature='c'*64, created_at=rm.now()))
        snapshot = list(connection.execute(select(texts.documents)))
    with pytest.raises(rm.ProjectionUnavailable): texts.normalize(model, 1, budget_seconds=30)
    with model.connect() as connection:
        assert list(connection.execute(select(texts.documents))) == snapshot
        assert connection.execute(select(texts.fragments)).first() is None


def test_root_packet_page_uses_one_exact_composite_seek_and_quarantines_future_metadata(model):
    texts.normalize(model, 1, budget_seconds=30)
    ref = current(model)
    with model.connect() as connection:
        point = texts.stamp(connection, 1)
        row = dict(id=1, source_id=1, wave_id=1, completion_text_protocol=texts.VERSION,
            completion_text_tracking=point['tracking'], completion_text_revision=point['revision'])
        rows = [row, dict(row, id=2), dict(row, id=3, completion_text_protocol=99)]
        sql = []
        def record(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
        event.listen(model, 'before_cursor_execute', record)
        try: result = texts.packets(connection, rows)
        finally: event.remove(model, 'before_cursor_execute', record)
        assert result[1]['completion_text_ref'] == ref
        assert result[2]['completion_text_ref'] is result[3]['completion_text_ref'] is None
        assert len(sql) == 1 and ' from console_completion_text_documents ' in sql[0]
        assert 'tracking' in sql[0] and 'revision' in sql[0] and ' limit ' in sql[0]
        assert texts.packets(connection, []) == {}
        with pytest.raises(ValueError): texts.packets(connection, [row, row])
        with pytest.raises(ValueError): texts.packets(connection, [row]*(texts.MAX_PAGE+1))


def test_one_or_ten_readers_only_fetch_the_same_two_indexed_rows(model):
    texts.normalize(model, 1, budget_seconds=30)
    ref = current(model)
    counts = []
    for readers in (1, 10):
        statements = []
        def record(_c, _cu, statement, *_a): statements.append(' '.join(statement.lower().split()))
        event.listen(model, 'before_cursor_execute', record)
        try:
            for _ in range(readers):
                with model.begin() as connection:
                    if model.dialect.name == 'postgresql': connection.execute(text('SET TRANSACTION READ ONLY'))
                    texts.pinned(connection, ref, batch_id=1, source_id=1, wave_id=1)
                    texts.part(connection, ref, 0)
        finally: event.remove(model, 'before_cursor_execute', record)
        queries = [statement for statement in statements if statement.startswith('select ')]
        assert all(' from console_completion_text_' in statement and ' where ' in statement for statement in queries)
        assert not any(statement.startswith(('insert ', 'update ', 'delete ')) for statement in statements)
        counts.append(len(queries))
    assert counts == [2, 20]


def test_natural_postgres_plans_seek_exact_revision_and_part_in_a_growing_history(model):
    if model.dialect.name != 'postgresql': pytest.skip('PostgreSQL EXPLAIN contract')
    texts.normalize(model, 1, budget_seconds=30)
    ref = current(model)
    with model.begin() as connection:
        connection.execute(text('''INSERT INTO console_completion_text_documents
            (artifact_id,batch_id,protocol,source_id,wave_id,tracking,revision,chars,parts,checksum,signature,created_at)
            SELECT md5(g::text),g,1,1,1,:tracking,:revision,1,1,:digest,:digest,CURRENT_TIMESTAMP
            FROM generate_series(2,10001) g'''), dict(tracking=ref['tracking'], revision=ref['revision'], digest='a'*64))
        connection.execute(text('''INSERT INTO console_completion_text_fragments(artifact_id,part_id,body,checksum)
            SELECT :artifact,g,'x',:digest FROM generate_series(100,10100) g'''),
            dict(artifact='f'*32, digest='a'*64))
        for table in (texts.documents, texts.fragments): connection.execute(text('ANALYZE '+table.name))
        document_plan = '\n'.join(connection.execute(text('EXPLAIN SELECT artifact_id FROM console_completion_text_documents '
            'WHERE batch_id=1 AND tracking=:tracking AND revision=:revision'),
            dict(tracking=ref['tracking'], revision=ref['revision'])).scalars())
        part_plan = '\n'.join(connection.execute(text('EXPLAIN SELECT substr(body,1,8193),checksum '
            'FROM console_completion_text_fragments WHERE artifact_id=:artifact AND part_id=0'),
            dict(artifact=ref['artifact_id'])).scalars())
        assert 'Index' in document_plan and 'uq_console_completion_text_revision' in document_plan
        assert 'Index' in part_plan and 'console_completion_text_fragments_pkey' in part_plan
        assert 'Seq Scan' not in document_plan+part_plan


@pytest.mark.parametrize('arguments', [[], ['--batch-id','0'], ['--batch-id','1','--source-id','1'],
    ['--batch-id','1','--all'], ['--batch-id','1','--max-text-bytes','0']])
def test_cli_requires_exact_identity_confirmation_and_explicit_resource_scope(monkeypatch, arguments):
    path = Path(__file__).resolve().parents[1]/'scripts'/'console-read-models.py'
    spec = importlib.util.spec_from_file_location('completion_text_cli', path)
    cli = importlib.util.module_from_spec(spec); spec.loader.exec_module(cli)
    monkeypatch.setattr('sys.argv', [str(path), 'normalize-completion-text', *arguments])
    with pytest.raises(SystemExit) as error: cli.main()
    assert error.value.code == 2


@pytest.mark.parametrize('state,exit_code', [('NORMALIZED',0), ('ADMISSION_REQUIRED',2), ('BUSY',3)])
def test_cli_dispatches_only_the_selected_batch_without_implicit_rollout(monkeypatch, state, exit_code):
    path = Path(__file__).resolve().parents[1]/'scripts'/'console-read-models.py'
    spec = importlib.util.spec_from_file_location('completion_text_cli', path)
    cli = importlib.util.module_from_spec(spec); spec.loader.exec_module(cli)
    seen = []
    def normalize(engine, identity, **options):
        seen.append((identity, options)); return dict(state=state)
    monkeypatch.setattr(cli.completion_texts, 'normalize', normalize)
    monkeypatch.setattr('sys.argv', [str(path), 'normalize-completion-text', '--batch-id','17',
        '--max-text-bytes','90000', '--budget-seconds','20', '--confirm'])
    assert cli.main() == exit_code
    assert seen == [(17, dict(max_bytes=90000, budget_seconds=20.))]


@pytest.mark.parametrize('identity,options', [(True, {}), (0, {}), (2**63, {}), (1, dict(max_bytes=True)),
    (1, dict(max_bytes=0)), (1, dict(max_bytes=texts.MAX_BYTES+1)), (1, dict(budget_seconds=float('nan'))),
    (1, dict(budget_seconds=float('inf'))), (1, dict(budget_seconds=True)), (1, dict(budget_seconds=0))])
def test_invalid_admission_is_rejected_before_any_database_or_operation(identity, options):
    with pytest.raises(ValueError): texts.normalize(object(), identity, **options)
