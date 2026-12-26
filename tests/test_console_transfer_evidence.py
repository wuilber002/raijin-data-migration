"""Copy completion survives transient inventory state, without producer counters."""

from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import MetaData, delete, event, func, select, text, update

from app import console_read_models as rm, console_transfer_evidence as evidence
from app import console_generation_context as context
from test_console_read_models import engine, obj, settle, snapshot
from test_console_read_models_postgres import postgres
from test_console_generation_context import prepare_candidate


@pytest.fixture(params=['engine', 'postgres'])
def db(request):
    return request.getfixturevalue(request.param)


def start(db, *, source=None):
    rm.start_bootstrap(db, source_id=source)
    settle(db)


def copied(connection, identity=1, source=1, instant='2026-12-02T12:34:56.987654+00:00'):
    obj(connection, identity=identity, source=source, state='TRANSFERRED', transferred=instant)


@pytest.mark.parametrize('erase', ['delete', 'clear', 'separate_commit'])
def test_transient_copy_survives_before_first_consumption(db, erase):
    start(db)
    with db.begin() as connection:
        copied(connection)
        if erase == 'delete':
            connection.execute(text('DELETE FROM objects WHERE id=1'))
        elif erase == 'clear':
            connection.execute(text("UPDATE objects SET state='DISCOVERED',transferred_at=NULL WHERE id=1"))
    if erase == 'separate_commit':
        with db.begin() as connection:
            connection.execute(text('DELETE FROM objects WHERE id=1'))
    settle(db)
    expected = int(datetime(2026, 12, 2, 12, 34, 56, tzinfo=timezone.utc).timestamp())
    assert snapshot(db)['payload']['last_transfer_unix'] == expected
    with db.connect() as connection:
        assert connection.scalar(select(evidence.history.c.last_transfer_unix)) == expected
        assert connection.scalar(select(func.count()).select_from(evidence.receipts)) == 0
        assert connection.scalar(select(func.count()).select_from(rm.ledger).where(
            rm.ledger.c.entity_type == evidence.RECEIPTS)) == 0
        assert connection.scalar(select(func.count()).select_from(rm.facts.facts).where(
            rm.facts.facts.c.entity_type == evidence.RECEIPTS)) == 0
        assert connection.execute(select(rm.changes)).first() is None


@pytest.mark.parametrize('erase', ['delete', 'clear'])
def test_copy_predating_activation_preserves_old_timestamp_before_enumeration(db, erase):
    with db.begin() as connection:
        copied(connection)
        assert connection.execute(select(evidence.receipts)).first() is None  # OFF means no capture cost.
    rm.start_bootstrap(db)
    with db.begin() as connection:
        connection.execute(text('DELETE FROM objects WHERE id=1') if erase == 'delete' else
            text("UPDATE objects SET state='DISCOVERED',transferred_at=NULL WHERE id=1"))
    settle(db)
    assert snapshot(db)['payload']['last_transfer_unix'] == 1796214896


def test_producer_rollback_cannot_create_a_completion(db):
    start(db)
    with db.connect() as connection:
        transaction = connection.begin()
        copied(connection)
        assert connection.execute(select(evidence.receipts)).first() is not None
        transaction.rollback()
    settle(db)
    with db.connect() as connection:
        assert connection.execute(select(evidence.history)).first() is None
        assert connection.execute(select(evidence.receipts)).first() is None
        assert connection.execute(select(rm.changes)).first() is None


def test_fold_rollback_preserves_receipt_inbox_and_last_published_state(db, monkeypatch):
    start(db)
    with db.begin() as connection:
        copied(connection)
        connection.execute(text('DELETE FROM objects WHERE id=1'))
    with db.connect() as connection:
        pending = list(connection.execute(select(evidence.receipts)))
    with monkeypatch.context() as patch:
        def fail(*_args, **_kwargs):
            raise RuntimeError('test after fold before ack')
        patch.setattr(rm.capture_namespace, 'acknowledge', fail)
        with pytest.raises(RuntimeError, match='after fold'):
            rm.consume(db)
    with db.connect() as connection:
        assert list(connection.execute(select(evidence.receipts))) == pending
        assert connection.execute(select(evidence.history)).first() is None
        assert connection.execute(select(rm.changes)).first() is not None
    settle(db)
    assert snapshot(db)['payload']['last_transfer_unix'] == 1796214896


def test_out_of_order_receipts_epoch_zero_and_adoption_never_invent_date(db):
    start(db)
    with db.begin() as connection:
        obj(connection, state='PRESENT_IN_DESTINATION')
    settle(db)
    assert snapshot(db)['payload']['last_transfer_unix'] is None
    with db.begin() as connection:
        copied(connection, identity=2, instant='1970-01-01T00:00:00.999999+00:00')
        connection.execute(text('DELETE FROM objects WHERE id=2'))
    settle(db)
    assert snapshot(db)['payload']['last_transfer_unix'] == 0
    for identity, instant in [(3, '2026-12-02T09:34:56.987654-03:00'),
                              (4, '2020-01-01T00:00:00+00:00')]:
        with db.begin() as connection:
            copied(connection, identity=identity, instant=instant)
            connection.execute(text('DELETE FROM objects WHERE id=:id'), {'id': identity})
        settle(db)
        assert snapshot(db)['payload']['last_transfer_unix'] == 1796214896


def test_duplicate_journal_fold_is_idempotent_and_progress_updates_do_not_append(db):
    start(db)
    with db.begin() as connection:
        copied(connection)
        connection.execute(text('UPDATE objects SET transfer_progress_bytes=42 WHERE id=1'))
        assert connection.scalar(select(func.count()).select_from(evidence.receipts)) == 1
        current = rm.state(connection)
        identity = connection.scalar(select(evidence.receipts.c.id))
        payload = rm._payloads(connection, [{'entity_type': evidence.RECEIPTS, 'entity_id': identity}])[(evidence.RECEIPTS, identity)]
        batch = {'transfer_receipts': {identity: payload}, 'history': {}}
        evidence.fold(connection, current, batch)
        evidence.fold(connection, current, batch)
        assert connection.scalar(select(evidence.history.c.last_transfer_unix)) == 1796214896
    settle(db)
    assert snapshot(db)['payload']['last_transfer_unix'] == 1796214896


def test_scoped_producer_does_not_capture_foreign_success_but_preserves_old_owner(db):
    from app import console_read_scope as scopes
    start(db)
    with db.begin() as connection:
        tenant = rm.state(connection)['tenant_id']
        connection.execute(update(scopes.activation).where(scopes.activation.c.tenant_id == tenant)
            .values(kind='SOURCE', identity=1))
        connection.execute(scopes.members.insert().values(tenant_id=tenant, source_id=1))
    with db.begin() as connection:
        rm.install(connection, entities=('objects', *evidence.KINDS))
    with db.begin() as connection:
        copied(connection, identity=2, source=2)
        assert connection.execute(select(evidence.receipts)).first() is None
        copied(connection)
        connection.execute(text('UPDATE objects SET source_id=2 WHERE id=1'))
        assert set(connection.scalars(select(evidence.receipts.c.source_id))) == {1}
    settle(db)
    assert snapshot(db)['payload']['last_transfer_unix'] == 1796214896
    with db.connect() as connection:
        assert connection.scalar(select(evidence.history.c.source_id)) == 1


def test_private_candidate_never_folds_or_deletes_shared_completion_receipts(db):
    start(db)
    tenant = prepare_candidate(db)
    with db.begin() as connection:
        copied(connection)
        connection.execute(text('DELETE FROM objects WHERE id=1'))
        pending = list(connection.execute(select(evidence.receipts)))
    with context.candidate():
        for _ in range(40):
            result = rm.consume(db)
            with db.connect() as connection:
                queued = connection.execute(select(rm.changes).where(rm.changes.c.tenant_id == tenant)).first()
            if result['state'] == 'SHADOW' and not queued and not any(result.get(key)
                    for key in ('inventory_pending', 'facts_pending', 'panels_pending')):
                break
        else:
            pytest.fail('Candidate did not settle independently of the active inbox')
    with db.connect() as connection:
        assert list(connection.execute(select(evidence.receipts))) == pending
        assert connection.execute(select(evidence.history)).first() is None
    settle(db)
    assert snapshot(db)['payload']['last_transfer_unix'] == 1796214896


def test_import_of_previously_known_history_is_bounded_resumable_and_metadata_only(db):
    start(db)
    with db.begin() as connection:
        current = rm.state(connection)
        connection.execute(delete(evidence.bootstrap))
        connection.execute(rm.history.insert(), [dict(tenant_id=current['tenant_id'],source_id=i,last_transfer_unix=i)
            for i in range(1, 8)])
        evidence.prepare(connection, current)
    statements = []
    def record(_c, _cu, sql, *_args):
        statements.append(sql.lower())
    event.listen(db, 'before_cursor_execute', record)
    try:
        for expected in [2, 4, 6, 7]:
            with db.begin() as connection:
                assert evidence.advance(connection, rm.state(connection), 2) <= 2
                assert connection.scalar(select(func.count()).select_from(evidence.history)) == expected
        with db.connect() as connection:
            assert evidence.ready(connection, rm.state(connection))
    finally:
        event.remove(db, 'before_cursor_execute', record)
    assert not any(' from objects' in sql or ' from transfer_queue_items' in sql for sql in statements)
    settle(db)
    assert snapshot(db, source=7)['payload']['last_transfer_unix'] == 7


def test_one_entity_budget_includes_transfer_history_import(db):
    rm.start_bootstrap(db)
    for _ in range(60):
        result = rm.consume(db, batch_size=1)
        assert result['processed']+result.get('inventory_processed', 0) <= 1
        with db.connect() as connection:
            if result['state'] == 'SHADOW' and evidence.ready(connection, rm.state(connection)):
                break
    else:
        pytest.fail('Small budget never completed history import')


def test_serializers_cannot_mutate_retained_completion_evidence(db):
    from app.console_read_panels import building
    start(db)
    with db.begin() as connection:
        with building(connection, rm.state(connection)['tenant_id']):
            with pytest.raises(RuntimeError, match='domain write'):
                connection.execute(delete(evidence.history))
            with pytest.raises(RuntimeError, match='domain write'):
                connection.execute(delete(evidence.receipts))


def test_schema35_upgrade_preserves_baseline_and_only_registers_metadata_jobs(db):
    from app import console_flight_live_inputs
    from app.production_migrations import MIGRATION_DESCRIPTIONS, PRODUCTION_SCHEMA_VERSION, migration_checksum, migrate
    start(db)
    with db.begin() as connection:
        before = rm.state(connection)
        # Bootstrapping today's fixture also seeds private v148 inputs.
        # They must not exist in the pre-v37 schema being replayed.
        console_flight_live_inputs.metadata.drop_all(connection)
        evidence.metadata.drop_all(connection)
        connection.execute(text('CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY, '
            'applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, description TEXT NOT NULL, checksum VARCHAR(64))'))
        for revision in range(1, 37):
            description = MIGRATION_DESCRIPTIONS[revision]
            connection.execute(text('INSERT INTO raijin_schema_revisions(version,description,checksum) VALUES(:v,:d,:c)'),
                dict(v=revision, d=description, c=migration_checksum(revision, description)))
        connection.execute(delete(rm.bootstrap).where(rm.bootstrap.c.entity_type.in_(evidence.KINDS)))
    statements = []
    def record(_c, _cu, sql, *_args):
        statements.append(sql.lower())
    event.listen(db, 'before_cursor_execute', record)
    try:
        assert migrate(db, MetaData()) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(db, 'before_cursor_execute', record)
    assert not any(' from objects' in sql or ' from console_read_source_history' in sql for sql in statements)
    with db.connect() as connection:
        assert rm.state(connection) == before
        assert not evidence.ready(connection, before)
        health = rm.projection_health(connection, before, None)
        assert health['availability'] == 'STALE'
        assert 'TRANSFER_HISTORY_UPGRADE_PENDING' in health['reason_codes']
    rm.consume(db, batch_size=1)
    with db.connect() as connection:
        assert rm.state(connection)['baseline_complete']
    settle(db)


def test_two_repeatable_read_copies_in_same_source_never_share_a_producer_counter(postgres):
    start(postgres)
    first = postgres.connect().execution_options(isolation_level='REPEATABLE READ')
    transaction = first.begin()
    try:
        copied(first)
        def second():
            with postgres.connect().execution_options(isolation_level='REPEATABLE READ') as connection:
                with connection.begin():
                    connection.execute(text("SET LOCAL statement_timeout='1000ms'"))
                    copied(connection, identity=2)
        with ThreadPoolExecutor(max_workers=1) as executor:
            executor.submit(second).result(timeout=5)
        transaction.commit()
    finally:
        if transaction.is_active:
            transaction.rollback()
        first.close()
    with postgres.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(evidence.receipts)) == 2
        assert connection.execute(select(evidence.history)).first() is None
    settle(postgres)
    assert snapshot(postgres)['payload']['last_transfer_unix'] == 1796214896


def test_late_receipt_commit_below_consumed_identity_is_not_skipped(postgres):
    start(postgres)
    delayed = postgres.connect()
    transaction = delayed.begin()
    try:
        copied(delayed, instant='2026-12-02T14:00:00+00:00')
        delayed.execute(text('DELETE FROM objects WHERE id=1'))
        with postgres.begin() as connection:
            copied(connection, identity=2)
            connection.execute(text('DELETE FROM objects WHERE id=2'))
        settle(postgres)
        assert snapshot(postgres)['payload']['last_transfer_unix'] == 1796214896
        transaction.commit()
    finally:
        if transaction.is_active:
            transaction.rollback()
        delayed.close()
    settle(postgres)
    assert snapshot(postgres)['payload']['last_transfer_unix'] == int(
        datetime(2026, 12, 2, 14, tzinfo=timezone.utc).timestamp())


def test_writer_snapshot_predating_receipt_table_installation_preserves_copy(postgres):
    start(postgres)
    with postgres.begin() as connection:
        evidence.metadata.drop_all(connection)
    older = postgres.connect().execution_options(isolation_level='REPEATABLE READ')
    transaction = older.begin()
    try:
        older.execute(select(rm.control.c.capture_enabled)).one()
        with postgres.begin() as connection:
            rm.install(connection, entities=('objects', *evidence.KINDS))
        copied(older)
        older.execute(text('DELETE FROM objects WHERE id=1'))
        transaction.commit()
    finally:
        if transaction.is_active:
            transaction.rollback()
        older.close()
    settle(postgres)
    assert snapshot(postgres)['payload']['last_transfer_unix'] == 1796214896

