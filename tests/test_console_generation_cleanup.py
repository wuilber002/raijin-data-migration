"""Cleanup scope, transaction boundaries and restartable cursor contracts."""

import json
import hashlib
from datetime import timedelta

import pytest
from sqlalchemy import delete, event, func, select, text, update

from app import console_generation_cleanup as cleanup, console_generation_rebuild as rebuild
from app import console_generation_context as context, console_read_models as rm
from app import console_transfer_evidence as evidence, maintenance
from app import console_generation_validation as validation
from app import console_completion_geometry as completion_geometry
from app import console_completion_frames as completion_frames
from app import console_completion_contexts as completion_contexts
from app import console_completion_membership as completion_membership
from app import console_source_completion_builds as completion_builds
from app import console_completion_queue_links as completion_queue_links
from app import console_completion_link_snapshots as completion_link_snapshots
from app import console_source_completion_replay as completion_replay
from app import console_source_generation as source_generation
from app import console_source_series_inputs as series_inputs
from app import console_source_series_replay as series_replay
from app import console_source_series_generation as series_generation
from app import console_source_series_validation as series_validation
from app import console_source_series as source_series
from app import console_source_completion_curve as source_curve
from app import console_completion_events as completion_events
from app import console_source_completion_document as completion_document
from test_console_generation_rebuild import db, retained, prepare, step
from test_console_read_models import engine, obj, settle
from test_console_read_models_postgres import postgres
from test_console_read_models_integration import fixture
from test_console_inventory_generations_postgres import inventory_postgres


def clean_unit(db, limit=3):
    token = maintenance.admit(db, 'console-consolidator')
    assert token
    try:
        with db.begin() as connection:
            assert rm._lock(connection)
            return cleanup.advance(connection, rm.state(connection), rebuild.current(connection), limit)
    finally:
        maintenance.finish(db, token, 'console-consolidator')


@pytest.mark.parametrize('phase,cursor,state,upgrade',[
    ('table','["source",5]','WORKING',True),
    ('pins','[5]','PENDING',True),
    ('proof','[]','WORKING',True),
    ('proof','[5]','WORKING',False),
    ('after','[]','PENDING',False),
    ('table','[]','DONE',False),
])
def test_pipeline_edge_upgrade_preserves_known_v42_cursors_and_done_receipts(db,phase,cursor,state,upgrade):
    requested=rebuild.request(db);cleanup.cancel(db,requested['execution_id'])
    count=len(cleanup.NAMESPACE_TABLES_V42)
    index={'table':0,'pins':count+1,'proof':count+2,'after':count+len(cleanup.TAIL_V42)}[phase]
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(table_contract=cleanup.V42_TABLE_CONTRACT,
            table_index=index,cursor_json=cursor,state=state))
        cleanup.migrate_v42_checkpoints(connection)
        row=connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert row['table_contract']==(cleanup.V43_TABLE_CONTRACT if upgrade else cleanup.V42_TABLE_CONTRACT)
        assert row['table_index']==index+int(upgrade and index>=count)
        assert row['cursor_json']==cursor and row['state']==state


def finish(db, *, through_worker=True, limit=20):
    for _ in range(300):
        if through_worker:
            value = rm.consume(db, batch_size=limit)
            assert value['processed']+value.get('inventory_processed', 0)+value.get('rebuild_failed_attempt_budget', 0) <= limit
        else:
            assert 0 < clean_unit(db, limit) <= limit
        with db.connect() as connection:
            if rebuild.current(connection)['state'] in ('CANCELLED', 'SUCCEEDED'):
                return
    pytest.fail('Cleanup did not finish')


def private_ready(db):
    requested = rebuild.request(db)
    prepare(db)
    for _ in range(80):
        rm.consume(db, batch_size=50)
        with db.connect() as connection, context.candidate():
            private = rm.state(connection)
            if private['baseline_complete'] and not connection.execute(select(rm.changes).where(
                    rm.changes.c.tenant_id == private['tenant_id'])).first() and not rm.inventory.pending(connection, private['tenant_id']):
                return requested
    pytest.fail('Private generation did not settle')


def test_allowlist_covers_derived_namespace_tables_but_never_domain_or_evidence():
    derived = set().union(*(set(owner.tables) for owner in (rm.metadata, rm.inventory.metadata,
        rm.facts.metadata, rm.scopes.metadata, rm.queue_index.metadata, rm.membership.metadata,
        rm.event_recovery.metadata, rm.cost_units.metadata, rm.cost_publications.metadata,
        rm.cost_parent_builds.metadata, rm.cost_frames.metadata, rm.cost_wave_frames.metadata,
        rm.cost_parents.metadata, rm.report_vectors.metadata,rm.pipeline_history.metadata,rm.observability_navigation.metadata,
        rm.batch_recovery.metadata, rm.batch_reasons.metadata, rm.batch_validation.metadata,
        rm.report_page_tokens.metadata, rm.report_records.metadata, rm.report_history_pages.metadata,
        rm.batch_diagnostics.metadata, rm.archive_index.metadata, rm.failure_groups.metadata,
            rm.wave_report_frames.metadata, completion_geometry.metadata, completion_frames.metadata, completion_contexts.metadata,
            completion_membership.metadata, completion_builds.metadata, completion_queue_links.metadata, source_series.metadata,
            source_curve.metadata, completion_events.metadata, completion_document.metadata, rm.source_completion_driver.metadata,
            rm.source_completion_driver.retention.metadata,rm.source_completion_driver.watch.metadata,
            rm.source_completion_driver.reference.metadata,completion_link_snapshots.metadata,completion_replay.metadata,source_generation.metadata,
            series_inputs.metadata,series_inputs.certificates.metadata,series_replay.metadata,series_generation.metadata,
            series_validation.metadata,rm.source_series_driver.metadata,rm.source_series_reference.metadata,
            rm.flight_lane_inputs.metadata,rm.flight_lane_builds.metadata,rm.flight_queue_frames.metadata,
            rm.flight_source_capacity.metadata,rm.flight_capacity_inputs.metadata,rm.flight_idle_builds.metadata,
            rm.flight_capacity_builds.metadata,rm.flight_retention.metadata,rm.flight_live_inputs.metadata,rm.flight_capacity_basis.metadata,
            rm.flight_capacity_hierarchy.metadata)))-{
            'console_read_control','console_report_page_control','console_report_history_control'}
    assert set(cleanup.TABLES) == derived and len(cleanup.TABLES) == len(derived)
    assert all(cleanup._table(name).name==name for name in cleanup.TABLES)
    assert next(iter(rm.cost_parents.comparisons.primary_key)).name == 'execution_id'
    assert rm.cost_parents.comparisons.name in rm.cost_parents.comparison_metadata.tables
    for name in ('objects', 'transfer_queue_items', evidence.HISTORY, evidence.RECEIPTS,
                 'console_read_control', 'console_generation_rebuild', 'console_cost_parent_comparisons'):
        with pytest.raises(ValueError, match='Unknown projection'):
            cleanup._table(name)


def test_cancel_records_only_intent_then_rejects_stale_execution(db):
    requested = rebuild.request(db)
    statements = []
    def record(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(db, 'before_cursor_execute', record)
    try:
        result = cleanup.cancel(db, requested['execution_id'])
    finally:
        event.remove(db, 'before_cursor_execute', record)
    assert result['state'] == 'CANCELLING'
    # The new administrative admission is released after its transaction.
    # Recording intent may delete ONLY that transient maintenance token, never
    # a domain row or even one candidate projection row.
    assert all(sql.lstrip().startswith('delete from maintenance_operations ')
        for sql in statements if sql.lstrip().startswith('delete '))
    with db.connect() as connection:
        assert connection.execute(select(maintenance.operations)).first() is None
    assert cleanup.cancel(db, requested['execution_id']) == result
    with pytest.raises(rm.ProjectionUnavailable, match='execução'):
        cleanup.cancel(db, 'wrong-execution')
    with pytest.raises(rm.ProjectionUnavailable, match='limpeza pendente'):
        rebuild.request(db)


@pytest.mark.parametrize('phase', ['COHORT', 'COPYING', 'BUILDING'])
def test_cancellation_at_each_phase_preserves_active_and_domain_then_allows_restart(retained, phase):
    db, source, _objects, _size = retained
    requested = rebuild.request(db)
    if phase != 'COHORT':
        step(db)
        step(db)
    if phase == 'BUILDING':
        prepare(db)
        for _ in range(25):
            rm.consume(db, batch_size=20)
    with db.connect() as connection:
        active = rm.state(connection)
        root_payload = rm.read_snapshot(connection, 'source', source)['payload']
        domain = {name: list(connection.execute(text(f'SELECT * FROM {name} ORDER BY id')))
            for name in ('objects', 'sources', 'waves', 'transfer_queue_items')}
    cleanup.cancel(db, requested['execution_id'])
    finish(db)
    with db.connect() as connection:
        assert rm.state(connection)['tenant_id'] == active['tenant_id']
        assert rm.read_snapshot(connection, 'source', source)['payload'] == root_payload
        assert connection.execute(select(rm.control).where(rm.control.c.id == 2)).first() is None
        for name in cleanup.TABLES:
            table = cleanup._table(name)
            assert connection.execute(select(table).where(table.c.tenant_id == requested['candidate_tenant']).limit(1)).first() is None
        for name, rows in domain.items():
            assert list(connection.execute(text(f'SELECT * FROM {name} ORDER BY id'))) == rows
        assert cleanup.finished(connection, requested['execution_id'])
    next_run = rebuild.request(db)
    assert next_run['execution_id'] != requested['execution_id']
    assert next_run['candidate_tenant'] != requested['candidate_tenant']


def test_gc_and_cursor_rollback_together_after_page_delete(db, monkeypatch):
    requested = rebuild.request(db)
    with db.begin() as connection:
        connection.execute(rm.snapshots.insert(), [dict(tenant_id=requested['candidate_tenant'],
            scope_type='source', scope_id=identity, contract_version=rm.CONTRACT_VERSION,
            generation='fixture', version=1, payload_json='{}', computed_at=rm.now()) for identity in range(1, 6)])
    cleanup.cancel(db, requested['execution_id'])
    original = cleanup._page
    def fail(*args):
        original(*args)
        raise RuntimeError('fault after delete')
    with monkeypatch.context() as patch:
        patch.setattr(cleanup, '_page', fail)
        with pytest.raises(RuntimeError, match='fault after delete'):
            clean_unit(db, 2)
    with db.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(rm.snapshots).where(
            rm.snapshots.c.tenant_id == requested['candidate_tenant'])) == 5
        row = connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert row['table_index'] == 0 and row['cursor_json'] == '[]'
    assert clean_unit(db, 2) == 2
    with db.connect() as connection:
        row = connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert json.loads(row['cursor_json']) == ['source', 2]
    finish(db, through_worker=False)


def test_worker_cleanup_failure_does_not_discard_active_progress(db, monkeypatch):
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    with db.begin() as connection:
        obj(connection)
    def fail(*_args):
        raise RuntimeError('private cleanup failure must not leak')
    with monkeypatch.context() as patch:
        patch.setattr(cleanup, '_page', fail)
        rm.consume(db, batch_size=8)
    with db.connect() as connection:
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['objects'] == 1
        row = rebuild.current(connection)
        assert row['state'] == 'CANCELLING' and row['error_code'] == 'RuntimeError'
        assert 'must not leak' not in str(dict(row))
        assert rm.state(connection)['last_error_code'] is None
    with db.begin() as connection:
        connection.execute(update(rebuild.jobs).values(candidate_retry_at=None))
    finish(db)


def test_active_or_canonical_alias_and_wrong_private_owner_are_rejected(db):
    requested = rebuild.request(db)
    with db.begin() as connection:
        root = rm.state(connection)
        connection.execute(update(rebuild.jobs).values(candidate_tenant=root['tenant_id']))
    with pytest.raises(RuntimeError, match='active projection'):
        cleanup.cancel(db, requested['execution_id'])
    with db.begin() as connection:
        connection.execute(update(rebuild.jobs).values(candidate_tenant='unrelated-namespace'))
    with pytest.raises(RuntimeError, match='another namespace'):
        cleanup.cancel(db, requested['execution_id'])
    with db.connect() as connection:
        assert rebuild.current(connection)['state'] == 'COHORT'
        assert rm.state(connection)['tenant_id'] == root['tenant_id']


def test_protected_copy_evidence_is_never_part_of_candidate_cleanup(db):
    requested = rebuild.request(db)
    with db.begin() as connection:
        obj(connection, state='TRANSFERRED', transferred='2026-12-02T00:00:00+00:00')
        # Protected maximum from a prior committed copy, independent from this pending receipt.
        connection.execute(evidence.history.insert().values(source_id=8, last_transfer_unix=12345))
        receipts = list(connection.execute(select(evidence.receipts)))
        history = list(connection.execute(select(evidence.history)))
        inbox = list(connection.execute(select(rm.changes).where(rm.changes.c.tenant_id == requested['active_tenant'])))
    cleanup.cancel(db, requested['execution_id'])
    finish(db, through_worker=False)
    with db.connect() as connection:
        assert list(connection.execute(select(evidence.receipts))) == receipts
        assert list(connection.execute(select(evidence.history))) == history
        assert list(connection.execute(select(rm.changes).where(rm.changes.c.tenant_id == requested['active_tenant']))) == inbox


@pytest.mark.parametrize('phase,cursor,upgrade', [
    ('table', '["source",5]', True), ('pins', '[5]', True), ('proof', '[]', True),
    ('proof', '[5]', False), ('after', '[]', False),
])
def test_v59_translates_only_known_v16_cleanup_positions(db, phase, cursor, upgrade):
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    count = len(cleanup.NAMESPACE_TABLES_V16)
    position = {'table': 0, 'pins': count+1, 'proof': count+2, 'after': count+len(cleanup.TAIL_V16)}[phase]
    assert cleanup.V16_TABLE_CONTRACT == '76254e18d49ed471b4a7683bf62590dc38a19b2863fac2be9b82bd1e773c9099'
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(table_index=position, cursor_json=cursor,
            table_contract=cleanup.V16_TABLE_CONTRACT))
        cleanup.migrate_v16_checkpoints(connection)
        row = dict(connection.execute(select(cleanup.checkpoints)).mappings().one())
        assert row['table_contract'] == (cleanup.V17_TABLE_CONTRACT if upgrade else cleanup.V16_TABLE_CONTRACT)
        assert row['table_index'] == position+(5 if upgrade and position >= count else 0)
        assert row['cursor_json'] == cursor
        cleanup.migrate_v16_checkpoints(connection)
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one()) == row
        connection.execute(update(cleanup.checkpoints).values(state='DONE', table_index=0,
            table_contract=cleanup.V16_TABLE_CONTRACT))
        cleanup.migrate_v16_checkpoints(connection)
        assert connection.scalar(select(cleanup.checkpoints.c.table_contract)) == cleanup.V16_TABLE_CONTRACT


@pytest.mark.parametrize('phase,cursor,upgrade', [
    ('table', '[7]', True), ('pins', '[7]', True), ('proof', '[]', True),
    ('proof', '[7]', False), ('after', '[]', False)])
def test_v61_translates_only_known_v17_positions_and_never_rewrites_done(db, phase, cursor, upgrade):
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    count = len(cleanup.NAMESPACE_TABLES_V17)
    position = {'table': 0, 'pins': count+1, 'proof': count+2, 'after': count+len(cleanup.TAIL_V17)}[phase]
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(table_index=position, cursor_json=cursor,
            table_contract=cleanup.V17_TABLE_CONTRACT))
        cleanup.migrate_v17_checkpoints(connection)
        row = dict(connection.execute(select(cleanup.checkpoints)).mappings().one())
        assert row['table_contract'] == (cleanup.V18_TABLE_CONTRACT if upgrade else cleanup.V17_TABLE_CONTRACT)
        assert row['table_index'] == position+(5 if upgrade and position >= count else 0)
        assert row['cursor_json'] == cursor
        cleanup.migrate_v17_checkpoints(connection)
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one()) == row
        connection.execute(update(cleanup.checkpoints).values(state='DONE', table_index=0, table_contract=cleanup.V17_TABLE_CONTRACT))
        cleanup.migrate_v17_checkpoints(connection)
        assert connection.scalar(select(cleanup.checkpoints.c.table_contract)) == cleanup.V17_TABLE_CONTRACT


@pytest.mark.parametrize('phase,cursor,upgrade', [
    ('table', '[7]', True), ('pins', '[7]', True), ('proof', '[]', True),
    ('proof', '[7]', False), ('after', '[]', False)])
def test_v62_translates_only_known_v18_positions_and_keeps_done(db, phase, cursor, upgrade):
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    count = len(cleanup.NAMESPACE_TABLES_V18)
    position = {'table': 0, 'pins': count+1, 'proof': count+2, 'after': count+len(cleanup.TAIL_V18)}[phase]
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(table_index=position, cursor_json=cursor,
            table_contract=cleanup.V18_TABLE_CONTRACT))
        cleanup.migrate_v18_checkpoints(connection)
        row = dict(connection.execute(select(cleanup.checkpoints)).mappings().one())
        assert row['table_contract'] == (cleanup.V19_TABLE_CONTRACT if upgrade else cleanup.V18_TABLE_CONTRACT)
        assert row['table_index'] == position+(3 if upgrade and position >= count else 0)
        assert row['cursor_json'] == cursor
        cleanup.migrate_v18_checkpoints(connection)
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one()) == row
        connection.execute(update(cleanup.checkpoints).values(state='DONE', table_index=0, table_contract=cleanup.V18_TABLE_CONTRACT))
        cleanup.migrate_v18_checkpoints(connection)
        assert connection.scalar(select(cleanup.checkpoints.c.table_contract)) == cleanup.V18_TABLE_CONTRACT


def test_cleanup_wait_and_maintenance_do_not_advance_checkpoint(db):
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(not_before=rm.now()+timedelta(minutes=2)))
        before = dict(connection.execute(select(cleanup.checkpoints)).mappings().one())
    assert clean_unit(db) == 0
    rm.consume(db)
    with db.connect() as connection:
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one()) == before
    with db.begin() as connection:
        connection.execute(text('CREATE TABLE runtime_settings(id INTEGER PRIMARY KEY, continuous_transfer_drain_requested BOOLEAN, deep_audit_queue_paused BOOLEAN)'))
        connection.execute(text('INSERT INTO runtime_settings VALUES(1,false,false)'))
    maintenance.enter(db, actor='test', reason='cleanup barrier')
    assert rm.consume(db)['state'] == 'PAUSED'
    with db.connect() as connection:
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one()) == before


def test_private_context_cannot_cancel_or_run_cleanup(db):
    requested = rebuild.request(db)
    with context.candidate(), pytest.raises(ValueError, match='active projection context'):
        cleanup.cancel(db, requested['execution_id'])
    cleanup.cancel(db, requested['execution_id'])
    with db.begin() as connection, context.candidate(), pytest.raises(ValueError, match='active projection context'):
        cleanup.advance(connection, {}, {}, 2)


def test_synthetic_retired_canonical_cleanup_keeps_capture_routes_and_membership(db):
    # Synthetic fixture only: the real validation/atomic cutover protocol is a
    # separate deliverable. This proves GC guards after a controlled switch.
    with db.begin() as connection:
        obj(connection)
    settle(db)
    requested = private_ready(db)
    with db.begin() as connection:
        private = dict(connection.execute(select(rm.control).where(rm.control.c.id == 2)).mappings().one())
        connection.execute(update(rm.control).where(rm.control.c.id == 1)
            .values(**{key: value for key, value in private.items() if key != 'id'}))
        connection.execute(delete(rm.control).where(rm.control.c.id == 2))
        connection.execute(update(rebuild.jobs).values(state='COLLECTING'))
        connection.execute(cleanup.checkpoints.insert().values(execution_id=requested['execution_id'],
            namespace=requested['active_tenant'], purpose='RETIRED', state='PENDING', table_index=0,
            cursor_json='[]', not_before=rm.now(), created_at=rm.now(), updated_at=rm.now()))
        connection.execute(rm.routes.insert().values(tenant_id=requested['active_tenant'], route='waves',
            scope_id=1, enabled=False, verified_version=0, verified_at=rm.now()))
        obj(connection, identity=2)
        protected = {name: list(connection.execute(select(cleanup._table(name)).where(
            cleanup._table(name).c.tenant_id == requested['active_tenant']))) for name in cleanup.CANONICAL_PROTECTED}
        new_snapshots = list(connection.execute(select(rm.snapshots).where(
            rm.snapshots.c.tenant_id == requested['candidate_tenant'])))
    assert protected['console_read_changes'] and protected['console_membership_pending']
    finish(db, through_worker=False)
    with db.connect() as connection:
        assert rm.state(connection)['tenant_id'] == requested['candidate_tenant']
        assert rm.state(connection)['capture_tenant_id'] == requested['active_tenant']
        assert list(connection.execute(select(rm.snapshots).where(
            rm.snapshots.c.tenant_id == requested['candidate_tenant']))) == new_snapshots
        for name, rows in protected.items():
            table = cleanup._table(name)
            assert list(connection.execute(select(table).where(table.c.tenant_id == requested['active_tenant']))) == rows
        assert not connection.execute(select(rm.ledger).where(rm.ledger.c.tenant_id == requested['active_tenant'])).first()
    rm.consume(db)
    with db.connect() as connection:
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['objects'] == 2


def test_cleanup_seeks_after_composite_cursor_and_retains_twenty_outcomes(db):
    requested = rebuild.request(db)
    tenant = requested['candidate_tenant']
    with db.begin() as connection:
        connection.execute(rm.cells.insert(), [dict(tenant_id=tenant, scope_type=scope, scope_id=identity,
            dimension=dimension, metrics_json='{}') for scope in ('source', 'wave')
            for identity in range(1, 5) for dimension in ('all:A', 'all:B')])
        for number in range(20):
            validation.prepare(connection, f'{number:032x}')
            connection.execute(cleanup.checkpoints.insert().values(execution_id=f'{number:032x}',
                namespace='old-fixture', purpose='CANCEL', state='DONE', table_index=len(cleanup.TABLES)+len(cleanup.TAIL)-1,
                cursor_json='[]', not_before=rm.now(), created_at=rm.now()-timedelta(days=1),
                updated_at=rm.now()-timedelta(days=1, seconds=number)))
    cleanup.cancel(db, requested['execution_id'])
    # Advance the first two empty tables, then record a one-row seek in cells.
    clean_unit(db, 1)
    clean_unit(db, 1)
    assert clean_unit(db, 1) == 1
    statements = []
    def record(_c, _cu, sql, parameters, *_args):
        statements.append((sql.lower(), parameters))
    event.listen(db, 'before_cursor_execute', record)
    try:
        assert clean_unit(db, 1) == 1
    finally:
        event.remove(db, 'before_cursor_execute', record)
    cell_reads = [(sql, parameters) for sql, parameters in statements
        if 'from console_read_cells' in sql and sql.lstrip().startswith('select')]
    assert len(cell_reads) == 1 and ') > (' in cell_reads[0][0]
    # SQLAlchemy renders a constant OFFSET 0 for SQLite LIMIT; PostgreSQL
    # must use just the composite seek and LIMIT, never a growing OFFSET.
    if db.dialect.name == 'sqlite':
        assert cell_reads[0][1][-1] == 0
    else:
        assert 'offset' not in cell_reads[0][0]
    finish(db, through_worker=False, limit=2)
    with db.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(cleanup.checkpoints)) == 20
        assert connection.scalar(select(func.count()).select_from(validation.control)) == 20
        assert connection.scalar(select(validation.control.c.execution_id).where(
            validation.control.c.execution_id == f'{19:032x}')) is None
        assert cleanup.finished(connection, requested['execution_id'])


def test_postgres_composite_gc_page_uses_namespace_primary_key_seek(postgres):
    rm.start_bootstrap(postgres)
    settle(postgres)
    requested = rebuild.request(postgres)
    cleanup.cancel(postgres, requested['execution_id'])
    with postgres.begin() as connection:
        connection.execute(text("INSERT INTO console_read_cells(tenant_id,scope_type,scope_id,dimension,metrics_json) "
            "SELECT :owner,'source',g,'all:A','{}' FROM generate_series(1,10000) g"),
            {'owner': requested['candidate_tenant']})
        connection.execute(text('ANALYZE console_read_cells'))
        connection.execute(update(cleanup.checkpoints).values(table_index=2, cursor_json='["source",7000,"all:A"]'))
    captured = []
    def record(_c, _cu, sql, parameters, *_args):
        if sql.lstrip().lower().startswith('select') and 'from console_read_cells' in sql.lower():
            captured.append((sql, parameters))
    event.listen(postgres, 'before_cursor_execute', record)
    try:
        assert clean_unit(postgres, 20) == 20
    finally:
        event.remove(postgres, 'before_cursor_execute', record)
    assert len(captured) == 1
    with postgres.connect() as connection:
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+captured[0][0], captured[0][1]).scalar_one()[0]['Plan']
    def nodes(node):
        return [node]+[child for item in node.get('Plans', []) for child in nodes(item)]
    actual = nodes(plan)
    assert any(item['Node Type'] in ('Index Scan', 'Index Only Scan') and
        'console_read_cells_pkey' in item.get('Index Name', '') for item in actual)
    assert not any(item['Node Type'] in ('Seq Scan', 'Sort', 'Aggregate') for item in actual)
    assert plan['Actual Rows'] == 20


def test_postgres_cleanup_sql_error_preserves_active_commit(postgres, monkeypatch):
    rm.start_bootstrap(postgres)
    settle(postgres)
    requested = rebuild.request(postgres)
    cleanup.cancel(postgres, requested['execution_id'])
    with postgres.begin() as connection:
        obj(connection)
    def fail(connection, *_args):
        connection.execute(text('SELECT 1/0'))
    with monkeypatch.context() as patch:
        patch.setattr(cleanup, '_page', fail)
        rm.consume(postgres, batch_size=8)
    with postgres.connect() as connection:
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['objects'] == 1
        assert rebuild.current(connection)['error_code'] == 'DataError'
        assert rm.state(connection)['last_error_code'] is None


def test_cleanup_contract_change_cannot_reinterpret_a_persisted_table_cursor(db):
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(table_contract='different-table-order'))
        before = dict(connection.execute(select(cleanup.checkpoints)).mappings().one())
    with pytest.raises(RuntimeError, match='contract changed'):
        clean_unit(db)
    with db.connect() as connection:
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one()) == before
        assert connection.scalar(select(rm.control.c.tenant_id).where(rm.control.c.id == 2)) == requested['candidate_tenant']


@pytest.mark.parametrize('index,cursor,upgraded', [
    (0, '["source",5]', True),
    (len(cleanup.NAMESPACE_TABLES_V1), '[5]', True),
    (len(cleanup.NAMESPACE_TABLES_V1)+1, '[]', True),
    (len(cleanup.NAMESPACE_TABLES_V1)+1, '[5]', False),
    (len(cleanup.NAMESPACE_TABLES_V1)+2, '[]', False),
    (-1, '[]', False),
])
def test_v38_upgrades_only_known_v1_checkpoint_positions(db, index, cursor, upgraded):
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(table_index=index,
            cursor_json=cursor, table_contract=cleanup.V1_TABLE_CONTRACT))
        cleanup.migrate_v1_checkpoints(connection)
        row = connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert row['table_contract'] == (cleanup.V2_TABLE_CONTRACT if upgraded else cleanup.V1_TABLE_CONTRACT)
        assert row['table_index'] == index and row['cursor_json'] == cursor
        cleanup.migrate_v1_checkpoints(connection)
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one()) == dict(row)


@pytest.mark.parametrize('index,cursor,upgraded', [
    (0, '["source",5]', True),
    (23, '[5]', True),
    (24, '[5]', True),
    (25, '["source",5]', True),
    (26, '[]', True),
    (27, '[]', True),
    (26, '[5]', False),
    (28, '[]', False),
    (-1, '[]', False),
])
def test_v39_preserves_namespace_cursors_and_shifts_only_known_tail_positions(db, index, cursor, upgraded):
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(table_index=index,
            cursor_json=cursor, table_contract=cleanup.V2_TABLE_CONTRACT))
        cleanup.migrate_v2_checkpoints(connection)
        row = connection.execute(select(cleanup.checkpoints)).mappings().one()
        expected_index = index+4 if upgraded and index >= 24 else index
        assert row['table_contract'] == (cleanup.V3_TABLE_CONTRACT if upgraded else cleanup.V2_TABLE_CONTRACT)
        assert row['table_index'] == expected_index and row['cursor_json'] == cursor
        cleanup.migrate_v2_checkpoints(connection)
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one()) == dict(row)


def test_historical_done_and_unknown_cleanup_contract_are_not_reinterpreted(db):
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(table_index=len(cleanup.NAMESPACE_TABLES_V1)+1,
            state='DONE', table_contract=cleanup.V1_TABLE_CONTRACT))
        cleanup.migrate_v1_checkpoints(connection)
        assert connection.scalar(select(cleanup.checkpoints.c.table_contract)) == cleanup.V1_TABLE_CONTRACT
        connection.execute(update(cleanup.checkpoints).values(state='PENDING', table_contract='unknown-order'))
        cleanup.migrate_v1_checkpoints(connection)
        assert connection.scalar(select(cleanup.checkpoints.c.table_contract)) == 'unknown-order'


@pytest.mark.parametrize('index,cursor,upgraded', [
    (0, '["source",5]', True), (27, '[5]', True), (28, '[5]', True),
    (29, '["source",5]', True), (30, '[]', True), (31, '[]', True),
    (30, '[5]', False), (32, '[]', False), (-1, '[]', False),
])
def test_v41_translates_only_known_v3_cleanup_cursors(db, index, cursor, upgraded):
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(table_index=index, cursor_json=cursor,
            table_contract=cleanup.V3_TABLE_CONTRACT))
        cleanup.migrate_v3_checkpoints(connection)
        row = connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert row['table_contract'] == (cleanup.V4_TABLE_CONTRACT if upgraded else cleanup.V3_TABLE_CONTRACT)
        assert row['table_index'] == (index+2 if upgraded and index >= 28 else index)
        assert row['cursor_json'] == cursor
        cleanup.migrate_v3_checkpoints(connection)
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one()) == dict(row)


@pytest.mark.parametrize('index,cursor,upgraded', [
    (0, '["source",5]', True), (29, '["wave",5]', True), (30, '[5]', True),
    (31, '["source",5]', True), (32, '[]', True), (33, '[]', True),
    (32, '[5]', False), (34, '[]', False), (-1, '[]', False),
])
def test_v42_translates_only_known_v4_cleanup_cursors(db, index, cursor, upgraded):
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(table_index=index, cursor_json=cursor,
            table_contract=cleanup.V4_TABLE_CONTRACT))
        cleanup.migrate_v4_checkpoints(connection)
        row = connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert row['table_contract'] == (cleanup.V5_TABLE_CONTRACT if upgraded else cleanup.V4_TABLE_CONTRACT)
        assert row['table_index'] == (index+6 if upgraded and index >= 30 else index)
        assert row['cursor_json'] == cursor
        cleanup.migrate_v4_checkpoints(connection)
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one()) == dict(row)


def test_v42_keeps_done_unknown_and_future_cleanup_policy_untouched(db, monkeypatch):
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    assert cleanup.V4_TABLE_CONTRACT == '215c59c46dbfb2b24b524b75a1390b565f045dbb357ea20ed8c9790a73f9deb3'
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(table_contract=cleanup.V4_TABLE_CONTRACT,
            state='DONE', table_index=34, cursor_json='[]'))
        cleanup.migrate_v4_checkpoints(connection)
        row = dict(connection.execute(select(cleanup.checkpoints)).mappings().one())
        assert row['table_contract'] == cleanup.V4_TABLE_CONTRACT
        connection.execute(update(cleanup.checkpoints).values(table_contract='unknown-v4', state='PENDING'))
        cleanup.migrate_v4_checkpoints(connection)
        assert connection.scalar(select(cleanup.checkpoints.c.table_contract)) == 'unknown-v4'
        connection.execute(update(cleanup.checkpoints).values(table_contract=cleanup.V4_TABLE_CONTRACT,
            table_index=len(cleanup.NAMESPACE_TABLES_V4), cursor_json='[7]'))
        monkeypatch.setattr(cleanup, 'TABLES', cleanup.TABLES+('future_table',))
        monkeypatch.setattr(cleanup, 'TABLE_CONTRACT', 'future-policy')
        cleanup.migrate_v4_checkpoints(connection)
        row = connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert row['table_contract'] == cleanup.V5_TABLE_CONTRACT
        assert row['table_index'] == len(cleanup.NAMESPACE_TABLES_V5)


@pytest.mark.parametrize('index,cursor,upgraded', [
    (0, '["source",5]', True), (35, '[]', True), (36, '[5]', True),
    (37, '["source",5]', True), (38, '[]', True), (39, '[]', True),
    (38, '[5]', False), (40, '[]', False), (-1, '[]', False),
])
def test_v43_translates_only_known_v5_cleanup_cursors(db, index, cursor, upgraded):
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(table_index=index, cursor_json=cursor,
            table_contract=cleanup.V5_TABLE_CONTRACT))
        cleanup.migrate_v5_checkpoints(connection)
        row = connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert row['table_contract'] == (cleanup.V6_TABLE_CONTRACT if upgraded else cleanup.V5_TABLE_CONTRACT)
        assert row['table_index'] == (index+1 if upgraded and index >= 36 else index)
        assert row['cursor_json'] == cursor
        cleanup.migrate_v5_checkpoints(connection)
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one()) == dict(row)


def test_v43_keeps_historical_v5_policy_and_done_or_unknown_rows_unchanged(db, monkeypatch):
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    assert cleanup.V5_TABLE_CONTRACT == 'eeff887c63273e5b1903db2294e6656703ef66a2389134dea52539ce11d8c4c8'
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(state='DONE', table_contract=cleanup.V5_TABLE_CONTRACT,
            table_index=40, cursor_json='[]'))
        cleanup.migrate_v5_checkpoints(connection)
        assert connection.scalar(select(cleanup.checkpoints.c.table_contract)) == cleanup.V5_TABLE_CONTRACT
        connection.execute(update(cleanup.checkpoints).values(state='PENDING', table_contract='unknown'))
        cleanup.migrate_v5_checkpoints(connection)
        assert connection.scalar(select(cleanup.checkpoints.c.table_contract)) == 'unknown'
        connection.execute(update(cleanup.checkpoints).values(table_contract=cleanup.V5_TABLE_CONTRACT,
            table_index=len(cleanup.NAMESPACE_TABLES_V5), cursor_json='[7]'))
        monkeypatch.setattr(cleanup, 'TABLES', cleanup.TABLES+('future_table',))
        monkeypatch.setattr(cleanup, 'TABLE_CONTRACT', 'future-policy')
        cleanup.migrate_v5_checkpoints(connection)
        assert connection.scalar(select(cleanup.checkpoints.c.table_contract)) == cleanup.V6_TABLE_CONTRACT


@pytest.mark.parametrize('phase,cursor,upgrade', [
    ('table', '["source",5]', True), ('pins', '[5]', True), ('proof', '[]', True),
    ('proof', '[5]', False), ('after', '[]', False),
])
def test_v44_translates_only_known_v6_positions_and_preserves_old_policy(db, phase, cursor, upgrade):
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    count = len(cleanup.NAMESPACE_TABLES_V6)
    index = {'table': 0, 'pins': count+1, 'proof': count+2, 'after': count+len(cleanup.TAIL_V6)}[phase]
    historical_hash = hashlib.sha256(json.dumps({'version': 6, 'tables': cleanup.NAMESPACE_TABLES_V6,
        'tail': cleanup.TAIL_V6, 'protected': sorted(cleanup.CANONICAL_PROTECTED_V6)}, sort_keys=True).encode()).hexdigest()
    assert cleanup.V6_TABLE_CONTRACT == historical_hash
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(table_index=index, cursor_json=cursor,
            table_contract=cleanup.V6_TABLE_CONTRACT))
        cleanup.migrate_v6_checkpoints(connection)
        row = connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert row['table_contract'] == (cleanup.V7_TABLE_CONTRACT if upgrade else cleanup.V6_TABLE_CONTRACT)
        assert row['table_index'] == index+(6 if upgrade and index >= count else 0)
        assert row['cursor_json'] == cursor
        cleanup.migrate_v6_checkpoints(connection)
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one()) == dict(row)
        connection.execute(update(cleanup.checkpoints).values(state='DONE', table_index=0, table_contract=cleanup.V6_TABLE_CONTRACT))
        cleanup.migrate_v6_checkpoints(connection)
        assert connection.scalar(select(cleanup.checkpoints.c.table_contract)) == cleanup.V6_TABLE_CONTRACT


def test_cleanup_paginates_validation_proofs_then_retains_small_outcome(db):
    requested = rebuild.request(db)
    with db.begin() as connection:
        validation._enroll(connection, requested['execution_id'], [('source', number) for number in range(1, 8)])
    cleanup.cancel(db, requested['execution_id'])
    with db.begin() as connection:
        # Simulate a v37 checkpoint already at its private-slot removal stage.
        connection.execute(update(cleanup.checkpoints).values(table_index=len(cleanup.NAMESPACE_TABLES_V1)+1,
            table_contract=cleanup.V1_TABLE_CONTRACT))
        cleanup.migrate_v1_checkpoints(connection)
        cleanup.migrate_v2_checkpoints(connection)
        cleanup.migrate_v3_checkpoints(connection)
        cleanup.migrate_v4_checkpoints(connection)
        cleanup.migrate_v5_checkpoints(connection)
        cleanup.migrate_v6_checkpoints(connection)
        cleanup.migrate_v7_checkpoints(connection)
        cleanup.migrate_v8_checkpoints(connection)
        cleanup.migrate_v9_checkpoints(connection)
        cleanup.migrate_v10_checkpoints(connection)
        cleanup.migrate_v11_checkpoints(connection)
        cleanup.migrate_v12_checkpoints(connection)
        cleanup.migrate_v13_checkpoints(connection)
        cleanup.migrate_v14_checkpoints(connection)
        cleanup.migrate_v15_checkpoints(connection)
        cleanup.migrate_v16_checkpoints(connection)
        cleanup.migrate_v17_checkpoints(connection)
        cleanup.migrate_v18_checkpoints(connection)
        cleanup.migrate_v19_checkpoints(connection)
        cleanup.migrate_v20_checkpoints(connection)
        cleanup.migrate_v21_checkpoints(connection)
        cleanup.migrate_v22_checkpoints(connection)
        cleanup.migrate_v23_checkpoints(connection)
        cleanup.migrate_v24_checkpoints(connection)
        cleanup.migrate_v25_checkpoints(connection)
        cleanup.migrate_v26_checkpoints(connection)
        cleanup.migrate_v27_checkpoints(connection)
        cleanup.migrate_v28_checkpoints(connection)
        cleanup.migrate_v29_checkpoints(connection)
        cleanup.migrate_v30_checkpoints(connection)
        cleanup.migrate_v31_checkpoints(connection)
        cleanup.migrate_v32_checkpoints(connection)
        cleanup.migrate_v33_checkpoints(connection)
        cleanup.migrate_v34_checkpoints(connection)
        cleanup.migrate_v35_checkpoints(connection)
        cleanup.migrate_v36_checkpoints(connection)
        cleanup.migrate_v37_checkpoints(connection)
        cleanup.migrate_v38_checkpoints(connection)
        cleanup.migrate_v39_checkpoints(connection)
        cleanup.migrate_v40_checkpoints(connection)
        cleanup.migrate_v41_checkpoints(connection)
        cleanup.migrate_v42_checkpoints(connection)
        cleanup.migrate_v43_checkpoints(connection)
        cleanup.migrate_v44_checkpoints(connection)
        cleanup.migrate_v45_checkpoints(connection)
        cleanup.migrate_v46_checkpoints(connection)
        cleanup.migrate_v47_checkpoints(connection)
        cleanup.migrate_v48_checkpoints(connection)
        cleanup.migrate_v49_checkpoints(connection)
        cleanup.migrate_v50_checkpoints(connection)
        cleanup.migrate_v51_checkpoints(connection)
        cleanup.migrate_v52_checkpoints(connection)
        cleanup.migrate_v53_checkpoints(connection)
        cleanup.migrate_v54_checkpoints(connection)
    assert clean_unit(db, 2) == 2
    with db.connect() as connection:
        assert list(connection.scalars(select(validation.checks.c.scope_id).order_by(validation.checks.c.scope_id))) == [3, 4, 5, 6, 7]
        assert connection.scalar(select(rm.control.c.tenant_id).where(rm.control.c.id == 2)) == requested['candidate_tenant']
        row = connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert row['table_index'] == len(cleanup.TABLES)+1
        assert json.loads(row['cursor_json']) == ['source', 2]
    finish(db, through_worker=False, limit=2)
    with db.connect() as connection:
        assert connection.execute(select(validation.checks)).first() is None
        assert connection.scalar(select(validation.control.c.state)) == 'CANCELLED'
        assert connection.execute(select(rm.control).where(rm.control.c.id == 2)).first() is None


def test_historical_v1_policy_hash_cannot_be_silently_redefined():
    actual = hashlib.sha256(json.dumps({'version': 1, 'tables': cleanup.NAMESPACE_TABLES_V1,
        'protected': sorted(cleanup.CANONICAL_PROTECTED_V2)}, sort_keys=True).encode()).hexdigest()
    assert actual == cleanup.V1_TABLE_CONTRACT


def test_v38_cursor_upgrade_is_independent_of_future_current_policy(db, monkeypatch):
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    with db.begin() as connection:
        index = len(cleanup.NAMESPACE_TABLES_V1)+1
        connection.execute(update(cleanup.checkpoints).values(table_contract=cleanup.V1_TABLE_CONTRACT,
            table_index=index, cursor_json='[]'))
        monkeypatch.setattr(cleanup, 'TABLES', cleanup.TABLES+('future_derived_table',))
        monkeypatch.setattr(cleanup, 'TAIL', ('a-future-stage',))
        monkeypatch.setattr(cleanup, 'TABLE_CONTRACT', 'a-future-contract')
        cleanup.migrate_v1_checkpoints(connection)
        row = connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert row['table_contract'] == cleanup.V2_TABLE_CONTRACT
        assert row['table_index'] == index and row['cursor_json'] == '[]'
