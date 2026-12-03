"""Private physical capture; owner-hint consumption is a separate pending gate."""

from types import SimpleNamespace

import pytest
from sqlalchemy import delete, event, insert, select, text, update
from sqlalchemy.exc import DBAPIError

from app import main, console_batch_capture as capture, console_read_models as rm
from app import console_read_scope as scopes
from app import console_generation_context as context
from test_restored_transfer_priority import session


def prepare(session, *, scoped=True, enabled=True, project_scope=False):
    engine = session.get_bind()
    with engine.begin() as connection:
        rm.install(connection)
    if project_scope:
        session.add(main.MigrationProject(id=10, name='frozen-two-source-pilot'))
        session.flush()
    sources = [main.Source(id=identity, name=f'source-{identity}', s3_bucket=f'bucket-{identity}',
        aws_region='us-east-1', destination_bucket=f'target-{identity}',
        migration_project_id=10 if project_scope else None) for identity in (1, 2)]
    session.add_all(sources)
    session.flush()
    session.add_all([main.Wave(id=identity, source_id=identity, name=f'wave-{identity}',
        max_bytes=100, restore_days=7, restore_tier='BULK') for identity in (1, 2)])
    session.flush()
    session.add_all([main.RestoreAttempt(id=identity, wave_id=identity, aws_region='us-east-1') for identity in (1, 2)])
    session.add_all([main.ObjectRecord(id=identity, source_id=identity, wave_id=identity,
        object_key=f'private-key-{identity}', size_bytes=100) for identity in (1, 2)])
    session.commit()
    with engine.begin() as connection:
        current = rm.state(connection)
        scopes.configure(connection, current['tenant_id'],
            source_id=1 if scoped and not project_scope else None, project_id=10 if project_scope else None)
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(capture_enabled=enabled))
        capture.install_results(connection)
    return SimpleNamespace(engine=engine, tenant=current['capture_tenant_id'])


def packet(identity, attempt=1):
    return dict(id=identity, attempt_id=attempt, object_id=attempt, task_status='PENDING',
                error_code='private-error-code', error_message='private-provider-detail')


def inbox(connection):
    return list(connection.execute(select(rm.changes).where(rm.changes.c.entity_type.in_(
        (capture.RESULTS, capture.ATTEMPT_HINT, capture.WAVE_HINT))).order_by(
            rm.changes.c.entity_type, rm.changes.c.entity_id)).mappings())


def install_parent_fragments_for_test(connection):
    # Production will append these to Root's existing gated body, only after
    # owner consumption is available. Isolated wrappers test the SQL itself.
    for table in ('waves', 'restore_attempts'):
        if connection.dialect.name == 'postgresql':
            name = f'batch_parent_test_{table}'
            connection.execute(text(f'''CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $body$
              DECLARE owner_tenant text;
              BEGIN SELECT COALESCE(capture_tenant_id,tenant_id) INTO owner_tenant FROM console_read_control WHERE id=1;
                {capture.postgres_parent_body(table)} RETURN NULL; END; $body$'''))
            connection.execute(text(f'CREATE TRIGGER {name} AFTER UPDATE OR DELETE ON {table} '
                                    f'FOR EACH ROW EXECUTE FUNCTION {name}()'))
        else:
            for operation in ('UPDATE', 'DELETE'):
                connection.execute(text(f'''CREATE TRIGGER batch_parent_test_{table}_{operation}
                  AFTER {operation} ON {table} BEGIN {capture.sqlite_parent_body(table, operation)} END'''))


def test_result_capture_is_not_activated_by_root_or_schema_install(session):
    engine = session.get_bind()
    with engine.begin() as connection:
        rm.install(connection)
    assert capture.RESULTS not in rm.ENTITY_TABLES
    assert capture.ATTEMPT_HINT not in rm.ENTITY_TABLES
    with engine.connect() as connection:
        if connection.dialect.name == 'postgresql':
            assert not connection.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE "
                "tgrelid='restore_object_results'::regclass AND tgname='console_capture')"))
        else:
            assert not connection.scalar(text("SELECT name FROM sqlite_master WHERE type='trigger' "
                "AND tbl_name='restore_object_results' LIMIT 1"))


def test_scoped_outside_bulk_is_one_attempt_hint_not_thousands_of_result_identities(session):
    model = prepare(session)
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(identity, 2) for identity in range(100, 1100)])
        rows = inbox(connection)
        assert [(row['entity_type'], row['entity_id']) for row in rows] == [(capture.ATTEMPT_HINT, 2)]
        assert rows[0]['tenant_id'] == model.tenant
        assert 'private-' not in repr(rows)


def test_all_scope_captures_each_result_without_owner_lookups_or_attempt_hints(session):
    model = prepare(session, scoped=False)
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(100), packet(101, 2)])
        assert [(row['entity_type'], row['entity_id']) for row in inbox(connection)] == [
            (capture.RESULTS, 100), (capture.RESULTS, 101)]
    sql = capture.postgres_function(None)
    assert 'JOIN waves' not in sql and capture.ATTEMPT_HINT not in sql


def test_selected_mutations_coalesce_without_storing_provider_payload_or_object_keys(session):
    model = prepare(session)
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), packet(100))
        connection.execute(update(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100)
            .values(task_status='SUCCEEDED', error_message='corrected-provider-detail'))
        connection.execute(delete(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100))
        rows = inbox(connection)
        assert len(rows) == 1 and rows[0]['entity_type'] == capture.RESULTS and rows[0]['entity_id'] == 100
        assert rows[0]['source_id'] == 1
        assert 'private-' not in repr(rows) and 'corrected-provider-detail' not in repr(rows)


def test_result_reparenting_preserves_old_selected_identity_and_hints_outside_new_parent(session):
    model = prepare(session)
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), packet(100))
        connection.execute(delete(rm.changes))
        connection.execute(update(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100).values(attempt_id=2))
        rows = inbox(connection)
        by_identity = {(row['entity_type'], row['entity_id']): row for row in rows}
        assert set(by_identity) == {(capture.ATTEMPT_HINT, 2), (capture.RESULTS, 100)}
        result = by_identity[(capture.RESULTS, 100)]
        assert result['source_id'] == 2 and result['previous_source_id'] == 1
        connection.execute(delete(rm.changes))
        connection.execute(update(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100).values(attempt_id=1))
        rows = inbox(connection)
        by_identity = {(row['entity_type'], row['entity_id']): row for row in rows}
        assert set(by_identity) == {(capture.ATTEMPT_HINT, 2), (capture.RESULTS, 100)}
        result = by_identity[(capture.RESULTS, 100)]
        assert result['source_id'] == 1 and result['previous_source_id'] == 2


def test_primary_key_change_preserves_both_identities_for_compensation(session):
    model = prepare(session)
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), packet(100))
        connection.execute(delete(rm.changes))
        connection.execute(update(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100).values(id=50))
        assert [(row['entity_type'], row['entity_id']) for row in inbox(connection)] == [
            (capture.RESULTS, 50), (capture.RESULTS, 100)]


def test_capture_and_result_rollback_together_and_retry_is_idempotent(session):
    model = prepare(session)
    with model.engine.connect() as connection:
        transaction = connection.begin()
        connection.execute(insert(main.RestoreObjectResult), packet(100))
        assert len(inbox(connection)) == 1
        transaction.rollback()
        assert inbox(connection) == []
        assert connection.scalar(select(main.RestoreObjectResult.id)) is None
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), packet(100))
        connection.execute(update(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100).values(task_status='FAILED'))
        assert len(inbox(connection)) == 1


def test_off_stays_inert_and_install_never_backfills_results(session):
    model = prepare(session, enabled=False)
    with model.engine.begin() as connection:
        if connection.dialect.name == 'postgresql':
            assert connection.scalar(text("SELECT tgenabled FROM pg_trigger WHERE "
                "tgrelid='restore_object_results'::regclass AND tgname='console_capture'")) == 'D'
        connection.execute(insert(main.RestoreObjectResult), packet(100))
        assert inbox(connection) == []
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(' '.join(sql.lower().split()))
    event.listen(model.engine, 'before_cursor_execute', record)
    try:
        with model.engine.begin() as connection:
            capture.install_results(connection)
    finally:
        event.remove(model.engine, 'before_cursor_execute', record)
    assert not any(' from restore_object_results' in sql for sql in statements)
    with model.engine.begin() as connection:
        assert inbox(connection) == []
        connection.execute(update(rm.control).values(capture_enabled=True))
        capture.install_results(connection)
        connection.execute(update(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100).values(task_status='SUCCEEDED'))
        assert [(row['entity_type'], row['entity_id']) for row in inbox(connection)] == [(capture.RESULTS, 100)]


def test_live_capture_does_not_clear_preexisting_bootstrap_marker(session):
    model = prepare(session)
    with model.engine.begin() as connection:
        connection.execute(insert(rm.changes).values(tenant_id=model.tenant, entity_type=capture.RESULTS,
            entity_id=100, bootstrap=True, queued_at=rm.now(), changed_at=rm.now()))
        connection.execute(insert(main.RestoreObjectResult), packet(100))
        assert inbox(connection)[0]['bootstrap'] is True


def test_candidate_context_cannot_install_physical_capture_even_before_database_io(session):
    model = prepare(session)
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(sql)
    event.listen(model.engine, 'before_cursor_execute', record)
    try:
        with model.engine.begin() as connection, context.candidate():
            with pytest.raises(ValueError, match='active projection context'):
                capture.install_results(connection)
    finally:
        event.remove(model.engine, 'before_cursor_execute', record)
    assert statements == []


@pytest.mark.parametrize('mutation', ['insert', 'update', 'delete'])
@pytest.mark.parametrize('transition', ['into', 'out'])
def test_old_rr_writer_after_owner_move_preserves_correction_below_consumed_frontier(session, mutation, transition):
    if session.get_bind().dialect.name != 'postgresql':
        pytest.skip('PostgreSQL old-snapshot/physical-trigger invariant')
    model = prepare(session, enabled=False)
    attempt, previous_owner, current_owner = (2, 2, 1) if transition == 'into' else (1, 1, 2)
    if mutation != 'insert':
        with model.engine.begin() as connection:
            connection.execute(insert(main.RestoreObjectResult), packet(100, attempt))
    with model.engine.connect().execution_options(isolation_level='REPEATABLE READ') as writer:
        transaction = writer.begin()
        assert writer.scalar(select(rm.control.c.capture_enabled).where(rm.control.c.id == 1)) is False
        assert writer.scalar(select(main.Wave.source_id).where(main.Wave.id == attempt)) == previous_owner
        with model.engine.begin() as connection:
            connection.execute(update(rm.control).where(rm.control.c.id == 1).values(capture_enabled=True))
            capture.install_results(connection)
            connection.execute(update(main.Wave).where(main.Wave.id == attempt).values(source_id=current_owner))
            connection.execute(insert(main.RestoreObjectResult), packet(1000, attempt))
            expected_fresh = (capture.RESULTS, 1000) if transition == 'into' else (capture.ATTEMPT_HINT, attempt)
            assert expected_fresh in [(row['entity_type'], row['entity_id']) for row in inbox(connection)]
            # Model a completed current-owner scan through ID 1000/cutover.
            connection.execute(delete(rm.changes))
            connection.execute(update(rm.control).where(rm.control.c.id == 1).values(tenant_id='replacement-namespace'))
        if mutation == 'insert':
            writer.execute(insert(main.RestoreObjectResult), packet(100, attempt))
        elif mutation == 'update':
            writer.execute(update(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100).values(task_status='SUCCEEDED'))
        else:
            writer.execute(delete(main.RestoreObjectResult).where(main.RestoreObjectResult.id == 100))
        # Its snapshot still sees OFF and the previous owner. Capture must
        # preserve the commit; consumers must resolve the current owner and
        # never treat the source_id hint as an authoritative coverage proof.
        assert writer.scalar(select(rm.control.c.capture_enabled).where(rm.control.c.id == 1)) is False
        transaction.commit()
    with model.engine.connect() as connection:
        rows = inbox(connection)
        expected = (capture.ATTEMPT_HINT, attempt) if transition == 'into' else (capture.RESULTS, 100)
        assert [(row['entity_type'], row['entity_id'], row['tenant_id']) for row in rows] == [(*expected, model.tenant)]
        assert connection.scalar(select(main.Wave.source_id).where(main.Wave.id == attempt)) == current_owner


@pytest.mark.parametrize('cohort', [{True}, {-1}, {'1'}])
def test_capture_ddl_refuses_unvalidated_cohort_constants(cohort):
    with pytest.raises(ValueError):
        capture.postgres_function(cohort)


def test_parent_fragments_coalesce_reparenting_without_scanning_children_or_replaying_describejob(session):
    model = prepare(session)
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(identity, 2) for identity in range(100, 1100)])
        connection.execute(delete(rm.changes))
        install_parent_fragments_for_test(connection)
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id == 2)
            .values(job_status='Complete', batch_describe_requests=1, succeeded_objects=1000))
        assert inbox(connection) == []
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id == 2).values(wave_id=1))
        assert [(row['entity_type'], row['entity_id']) for row in inbox(connection)] == [(capture.ATTEMPT_HINT, 2)]
        connection.execute(delete(rm.changes))
        connection.execute(update(main.Wave).where(main.Wave.id == 1).values(source_id=2))
        assert [(row['entity_type'], row['entity_id']) for row in inbox(connection)] == [(capture.WAVE_HINT, 1)]
        assert 'private-' not in repr(inbox(connection))
    for table in ('waves', 'restore_attempts'):
        assert capture.RESULTS not in capture.postgres_parent_body(table)
        assert capture.RESULTS not in capture.sqlite_parent_body(table, 'UPDATE')


@pytest.mark.parametrize('table', ['waves', 'restore_attempts'])
def test_parent_deletion_preserves_a_retirement_hint_even_after_the_parent_is_gone(session, table):
    model = prepare(session)
    with model.engine.begin() as connection:
        if table == 'waves':
            connection.execute(insert(main.Wave).values(id=3, source_id=1, name='empty-parent',
                                                       max_bytes=100, restore_days=7, restore_tier='BULK'))
            target, kind = main.Wave, capture.WAVE_HINT
        else:
            connection.execute(insert(main.RestoreAttempt).values(id=3, wave_id=1, aws_region='us-east-1'))
            target, kind = main.RestoreAttempt, capture.ATTEMPT_HINT
        connection.execute(delete(rm.changes))
        install_parent_fragments_for_test(connection)
        connection.execute(delete(target).where(target.id == 3))
        assert [(row['entity_type'], row['entity_id']) for row in inbox(connection)] == [(kind, 3)]


def test_busy_old_writer_makes_activation_fail_atomically_instead_of_waiting_forever(session):
    if session.get_bind().dialect.name != 'postgresql':
        pytest.skip('PostgreSQL DDL activation-lock invariant')
    model = prepare(session, enabled=False)
    with model.engine.connect() as writer:
        transaction = writer.begin()
        writer.execute(insert(main.RestoreObjectResult), packet(100))
        with pytest.raises(DBAPIError) as blocked:
            with model.engine.begin() as connection:
                connection.execute(update(rm.control).where(rm.control.c.id == 1).values(capture_enabled=True))
                capture.install_results(connection)
        assert blocked.value.orig.sqlstate == '55P03'
        transaction.commit()
    with model.engine.connect() as connection:
        assert connection.scalar(select(rm.control.c.capture_enabled).where(rm.control.c.id == 1)) is False
        assert inbox(connection) == []
