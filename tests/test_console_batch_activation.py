"""Real Root activation/expansion with durable physical capture, no cloud."""

from types import SimpleNamespace

import pytest
from sqlalchemy import delete, event, insert, select, text, update
from sqlalchemy.exc import DBAPIError

from app import main, maintenance, console_batch_activation as activation
from app import console_batch_capture as capture, console_batch_driver as driver
from app import console_batch_recovery as recovery, console_batch_reasons as reasons
from app import console_read_models as rm, console_generation_context as context
from test_console_batch_capture import packet
from test_console_batch_driver import finish, isolated_database_advisory_key
from test_console_batch_results import counter_values
from test_restored_transfer_priority import session


def production(session, *, scoped=True):
    engine = session.bind
    with engine.begin() as connection:
        rm.install(connection)
    session.add_all([main.Source(id=i, name='source-'+str(i), s3_bucket='bucket-'+str(i),
        aws_region='us-east-1', destination_bucket='target-'+str(i)) for i in (1,2)])
    session.flush()
    session.add_all([main.Wave(id=i, source_id=i, name='wave-'+str(i), max_bytes=100,
        restore_days=7, restore_tier='BULK') for i in (1,2)])
    session.flush()
    session.add_all([main.RestoreAttempt(id=i, wave_id=i, aws_region='us-east-1') for i in (1,2)])
    session.add_all([main.ObjectRecord(id=i, source_id=i, wave_id=i, object_key='key-'+str(i),
        size_bytes=100) for i in (1,2)])
    session.commit()
    with engine.begin() as connection:
        for table, columns in (('restore_object_results','attempt_id,id'), ('restore_attempts','wave_id,id'), ('waves','source_id,id')):
            connection.execute(text('CREATE INDEX batch_activation_'+table+' ON '+table+'('+columns+')'))
    rm.start_bootstrap(engine, source_id=1 if scoped else None)
    with engine.connect() as connection:
        current = rm.state(connection)
    return SimpleNamespace(engine=engine, tenant=current['tenant_id'], current=current)


def enable(value):
    return activation.configure(value.engine, enabled=True, confirmed=True)


def test_startup_never_opts_in_and_enabling_only_prepares_metadata_without_history_scan(session):
    value = production(session)
    with value.engine.begin() as connection:
        assert activation.state(connection) is None and driver.checkpoint(connection, rm.state(connection)) is None
        connection.execute(insert(main.RestoreObjectResult), packet(100))
        assert not connection.execute(select(rm.changes).where(rm.changes.c.entity_type.in_(driver.KINDS))).first()
    statements = []
    def record(_c,_cu,sql,*_):
        statements.append(' '.join(sql.lower().split()))
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        response = enable(value)
    finally:
        event.remove(value.engine, 'before_cursor_execute', record)
    assert response['configured'] and response['capture_ready'] and not response['publication_ready']
    assert not any(' from restore_object_results' in sql or ' from objects' in sql for sql in statements)
    with value.engine.connect() as connection:
        assert counter_values(connection, value.tenant)['objects'] == 0
    finish(value, size=3)
    with value.engine.connect() as connection:
        assert counter_values(connection, value.tenant)['objects'] == 1


def test_managed_parent_and_cross_source_key_dependencies_flow_through_actual_root(session):
    value = production(session)
    enable(value)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), dict(packet(100), object_id=2,
            task_status='FAILED', error_code='AccessDenied'))
    finish(value)
    with value.engine.begin() as connection:
        assert reasons.page(connection, value.tenant, 1)['items'][0]['sample_keys'] == ['key-2']
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 2).values(object_key='changed-outside-source'))
    finish(value)
    with value.engine.begin() as connection:
        assert reasons.page(connection, value.tenant, 1)['items'][0]['sample_keys'] == ['changed-outside-source']
        connection.execute(update(main.Wave).where(main.Wave.id == 1).values(source_id=2))
        assert connection.execute(select(rm.changes).where(rm.changes.c.entity_type == capture.WAVE_HINT)).first()
    finish(value)
    with value.engine.connect() as connection:
        assert counter_values(connection, value.tenant)['objects'] == 0


def test_reinstall_and_repeat_enable_preserve_cursor_and_suspension_keeps_capture(session):
    value = production(session)
    enable(value)
    rm.consume(value.engine, batch_size=1)
    with value.engine.begin() as connection:
        before = dict(driver.checkpoint(connection, rm.state(connection)))
        rm.install(connection)
        assert dict(driver.checkpoint(connection, rm.state(connection))) == before
    enable(value)
    with value.engine.connect() as connection:
        assert dict(driver.checkpoint(connection, rm.state(connection))) == before
    rm.suspend(value.engine)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), packet(100))
        assert connection.execute(select(rm.changes).where(rm.changes.c.entity_type == capture.RESULTS)).first()
    assert rm.consume(value.engine, batch_size=3)['processed'] == 0
    rm.suspend(value.engine, resume=True)
    finish(value)
    with value.engine.connect() as connection:
        assert counter_values(connection, value.tenant)['objects'] == 1


def test_disable_keeps_applied_data_and_reenable_repairs_deleted_parent_orphans(session):
    value = production(session)
    enable(value)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), dict(packet(100), task_status='FAILED', error_code='AccessDenied'))
    finish(value)
    activation.configure(value.engine, enabled=False, confirmed=True)
    with value.engine.begin() as connection:
        assert counter_values(connection, value.tenant)['objects'] == 1
        connection.execute(delete(main.RestoreObjectResult).where(main.RestoreObjectResult.attempt_id == 1))
        connection.execute(delete(main.ObjectRecord).where(main.ObjectRecord.id == 1))
        connection.execute(delete(main.RestoreAttempt).where(main.RestoreAttempt.id == 1))
        connection.execute(delete(main.Wave).where(main.Wave.id == 1))
        assert not connection.execute(select(rm.changes).where(rm.changes.c.entity_type.in_(driver.KINDS))).first()
    enable(value)
    finish(value, size=2)
    with value.engine.connect() as connection:
        assert counter_values(connection, value.tenant)['objects'] == 0
        assert connection.execute(select(recovery.references).limit(1)).first() is None
        assert reasons.page(connection, value.tenant, 1)['items'] == []


def test_expansion_resets_bounded_checkpoints_and_captures_second_source(session):
    value = production(session)
    enable(value)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(100), packet(200,2)])
    finish(value)
    with value.engine.connect() as connection:
        assert counter_values(connection, value.tenant)['objects'] == 1
        previous = activation.state(connection)['scope_hash']
    rm.expand_bootstrap(value.engine)
    with value.engine.begin() as connection:
        current = rm.state(connection)
        assert activation.state(connection)['scope_hash'] != previous
        assert activation.ready(connection, current)
        assert not driver.checkpoint(connection, current)['references_done']
        connection.execute(insert(main.RestoreObjectResult), packet(201,2))
    finish(value)
    with value.engine.connect() as connection:
        assert counter_values(connection, value.tenant, attempt=1)['objects'] == 1
        assert counter_values(connection, value.tenant, attempt=2)['objects'] == 2


def test_missing_index_and_maintenance_refuse_without_capture_or_control_changes(session):
    value = production(session)
    with value.engine.begin() as connection:
        connection.execute(text('DROP INDEX batch_activation_restore_object_results'))
    with pytest.raises(rm.ProjectionUnavailable, match='índices Batch'):
        enable(value)
    with value.engine.connect() as connection:
        assert activation.state(connection) is None and driver.checkpoint(connection, rm.state(connection)) is None
    maintenance.enter(value.engine, actor='local-test', reason='Batch activation barrier')
    with pytest.raises(rm.ProjectionUnavailable, match='manutenção'):
        enable(value)
    with pytest.raises(rm.ProjectionUnavailable, match='manutenção'):
        rm.expand_bootstrap(value.engine)


def test_control_scope_mismatch_cannot_silently_reinstall_or_claim_physical_coverage(session):
    value = production(session)
    enable(value)
    with value.engine.begin() as connection:
        connection.execute(update(activation.control).values(scope_hash='0'*64))
    with value.engine.begin() as connection:
        assert not activation.ready(connection, rm.state(connection))
    with value.engine.begin() as connection:
        previous = dict(driver.checkpoint(connection, rm.state(connection)))
        rm.install(connection)
        assert activation.state(connection)['scope_hash'] == '0'*64
        assert not activation.ready(connection, rm.state(connection))
        assert dict(driver.checkpoint(connection, rm.state(connection))) == previous


def test_candidate_and_unconfirmed_capture_requests_refuse_before_io():
    with pytest.raises(ValueError, match='confirmation'):
        activation.configure(None, enabled=True)
    with context.candidate(), pytest.raises(ValueError, match='active projection context'):
        activation.configure(None, enabled=True, confirmed=True)


def test_fresh_checkpoint_schema_preserves_old_writer_column_contract(session):
    value = production(session)
    with value.engine.begin() as connection:
        connection.execute(text("INSERT INTO console_batch_owner_bootstrap "
            "(tenant_id,source_cursor,cursor_id,enumerated) VALUES('old-writer',0,0,false)"))
        row = connection.execute(select(recovery.bootstrap).where(recovery.bootstrap.c.tenant_id == 'old-writer')).mappings().one()
        assert row['references_cursor_id'] == 0 and not row['references_done'] and row['references_ceiling_id'] is None


def test_missing_physical_trigger_needs_explicit_reactivation_not_startup_repair(session):
    value = production(session)
    enable(value)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), dict(packet(100), object_id=2,
            task_status='FAILED', error_code='AccessDenied'))
    finish(value)
    with value.engine.begin() as connection:
        if connection.dialect.name == 'postgresql':
            connection.execute(text('ALTER TABLE objects DISABLE TRIGGER console_batch_object_capture'))
        else:
            connection.execute(text('DROP TRIGGER console_batch_object_capture_update'))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 2).values(object_key='gap-key'))
        assert not activation.ready(connection, rm.state(connection))
    with value.engine.begin() as connection:
        previous = dict(driver.checkpoint(connection, rm.state(connection)))
        rm.install(connection)
        assert not activation.ready(connection, rm.state(connection))
        assert dict(driver.checkpoint(connection, rm.state(connection))) == previous
    enable(value)
    finish(value)
    with value.engine.connect() as connection:
        assert reasons.page(connection, value.tenant, 1)['items'][0]['sample_keys'] == ['gap-key']


def test_busy_producer_rolls_back_activation_and_retry_recovers_its_uncaptured_commit(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL physical activation barrier')
    value = production(session)
    with value.engine.begin() as writer:
        writer.execute(insert(main.RestoreObjectResult), packet(100))
        with pytest.raises(DBAPIError) as error:
            enable(value)
        assert error.value.orig.sqlstate == '55P03'
    with value.engine.connect() as connection:
        assert activation.state(connection) is None and driver.checkpoint(connection, rm.state(connection)) is None
        assert connection.execute(select(maintenance.operations).limit(1)).first() is None
    enable(value)
    finish(value)
    with value.engine.connect() as connection:
        assert counter_values(connection, value.tenant)['objects'] == 1


def test_old_repeatable_read_writer_sees_physical_capture_after_activation(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL old snapshot')
    value = production(session)
    with value.engine.connect().execution_options(isolation_level='REPEATABLE READ') as writer:
        transaction = writer.begin()
        assert writer.execute(select(activation.control)).first() is None
        enable(value)
        finish(value)
        writer.execute(insert(main.RestoreObjectResult), packet(100))
        transaction.commit()
    finish(value)
    with value.engine.connect() as connection:
        assert counter_values(connection, value.tenant)['objects'] == 1


@pytest.mark.parametrize('transition', ['into','out'])
def test_old_rr_late_result_after_managed_owner_move_and_completed_root_frontier(session, transition):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL old owner snapshot')
    value = production(session)
    attempt, destination = (2,1) if transition == 'into' else (1,2)
    with value.engine.connect().execution_options(isolation_level='REPEATABLE READ') as writer:
        transaction = writer.begin()
        writer.scalar(select(main.Wave.source_id).where(main.Wave.id == attempt))
        enable(value)
        with value.engine.begin() as connection:
            connection.execute(update(main.Wave).where(main.Wave.id == attempt).values(source_id=destination))
            connection.execute(insert(main.RestoreObjectResult), packet(1000,attempt))
        finish(value)
        writer.execute(insert(main.RestoreObjectResult), packet(100,attempt))
        transaction.commit()
    finish(value)
    with value.engine.connect() as connection:
        assert counter_values(connection, value.tenant, attempt=attempt)['objects'] == (2 if transition == 'into' else 0)


def test_global_event_builder_reads_only_its_cell_despite_twenty_thousand_batch_attempts(session):
    from app import console_event_statistics as events, console_event_recovery as event_recovery
    value = production(session, scoped=False)
    # Event coverage is its own Root checkpoint; consume the ordinary empty
    # baseline first. No Batch result domain history is needed for this proof.
    for _ in range(100):
        rm.consume(value.engine, batch_size=1000, budget_seconds=30)
        with value.engine.connect() as connection:
            if rm.facts.ready(connection, value.tenant) and not event_recovery.pending(connection, value.tenant):
                break
    else:
        pytest.fail('Ordinary event baseline did not settle')
    with value.engine.begin() as connection:
        connection.execute(insert(rm.cells), [dict(tenant_id=value.tenant, scope_type='global', scope_id=0,
            dimension='batch-attempt:'+str(i), metrics_json='{"objects":1}') for i in range(1,20001)])
        connection.execute(insert(rm.cells), dict(tenant_id=value.tenant, scope_type='global', scope_id=0,
            dimension='event-window', metrics_json='{"objects":3,"events_failures_24h":3}'))
        if connection.dialect.name == 'postgresql':
            connection.execute(text('ANALYZE console_read_cells'))
    statements = []
    def record(_c,_cu,sql,params,*_):
        if sql.lstrip().upper().startswith('SELECT') and 'console_read_cells.metrics_json' in sql:
            statements.append((sql,params))
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        with value.engine.begin() as connection:
            if connection.dialect.name == 'postgresql':
                connection.execute(text('SET TRANSACTION READ ONLY'))
            with rm.panels.building(connection, value.tenant) as view:
                with pytest.raises(ValueError, match='exact cell reads'):
                    view.groups('global', 0)
                with pytest.raises(ValueError, match='exact cell reads'):
                    view.preload_groups('global', [0])
                assert events.values(view)['failures_last_24h'] == 3
                assert events.values(view)['failures_last_24h'] == 3
    finally:
        event.remove(value.engine, 'before_cursor_execute', record)
    assert len(statements) == 1 and 'dimension =' in statements[0][0]
    with value.engine.begin() as connection:
        if connection.dialect.name == 'postgresql':
            connection.execute(text('SET TRANSACTION READ ONLY'))
            query, params = statements[0]
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+query, params).scalar()[0]['Plan']
            assert plan['Node Type'] in {'Index Scan','Index Only Scan'} and plan['Actual Rows'] == 1
            assert plan.get('Rows Removed by Filter',0) == 0
            assert plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0) < 20
