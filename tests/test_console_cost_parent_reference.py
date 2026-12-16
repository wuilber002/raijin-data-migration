"""Independent original-inventory validation outside every HTTP request."""

import json

import pytest
from fastapi import HTTPException
from sqlalchemy import delete, event, select, update
from sqlalchemy.orm import Session

from app import main, maintenance, console_read_models as rm, console_read_panels as panels
from app import console_cost_parent_state as state, console_cost_parent_reference as reference
from app import console_cost_parent_builds as builds, console_cost_parent_reads as reads
from app import console_generation_rebuild as rebuild
from test_console_cost_adapter import cost_model, AT
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_cost_parent_driver import enable, finish
from test_console_cost_parent_builds import unit
from test_console_cost_units import ready


@pytest.fixture
def prepared(cost_model):
    enable(cost_model)
    finish(cost_model, 10)
    return cost_model


def current(db, scope='source', identity=1):
    with db.connect() as connection:
        return dict(reference.get(connection, rm.state(connection)['tenant_id'], scope, identity))


def complete(db, scope='source', limit=1, identity=1):
    for _ in range(400):
        value = rm.consume(db, batch_size=limit)
        assert value['processed']+value.get('inventory_processed', 0)+value.get('rebuild_failed_attempt_budget', 0) <= limit
        row = current(db, scope, identity)
        if row['status'] != 'SCANNING':
            return row
    pytest.fail('Reference did not complete: '+str({key:row[key] for key in ('status', 'phase', 'error_code')}))


def step_until(db, phase):
    for _ in range(100):
        row = current(db)
        if row['phase'] == phase:
            return row
        assert row['status'] == 'SCANNING', row['error_code']
        rm.consume(db, batch_size=1)
    pytest.fail('Reference phase was not reached')


@pytest.mark.parametrize('scope', ['source', 'project'])
def test_requested_original_reference_is_paged_and_promotes_only_after_match(prepared, scope):
    assert scope+'-cost' in panels.READERS and scope+'-cost' not in panels.FAMILIES
    if scope == 'project':
        assert panels.configure_reader(prepared, 'project-summary', 1, promote=True)['promoted']
    statements = []
    def capture(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(prepared, 'before_cursor_execute', capture)
    try:
        requested = panels.configure_reader(prepared, scope+'-cost', 1, promote=True)
    finally:
        event.remove(prepared, 'before_cursor_execute', capture)
    assert requested['state'] == 'SCANNING' and not requested['promoted'] and not requested['matches']
    assert not any('from objects' in sql or 'join objects' in sql for sql in statements)
    with prepared.connect() as connection:
        assert not rm.route_enabled(connection, scope+'-cost', 1)
    row = complete(prepared, scope)
    assert row['status'] == 'MATCH' and row['object_count'] == 8 and row['wave_count'] == 3 and row['source_count'] == 1, row['error_code']
    with prepared.connect() as connection:
        head = rm.state(connection)
        assert rm.route_enabled(connection, scope+'-cost', 1)
        assert state.head(connection, head['tenant_id'])['comparison_id'] is None
    if scope == 'source':
        statements.clear()
        event.listen(prepared, 'before_cursor_execute', capture)
        try:
            with Session(prepared) as session:
                reads.prepare_session(session)
                value = main.get_source_cost_estimate(1, session, after_wave_id=0, limit=1)
                assert value['waves'] == 3 and len(value['wave_estimates']) == 1
        finally:
            event.remove(prepared, 'before_cursor_execute', capture)
        assert not any('from objects' in sql or 'join objects' in sql or 'count(' in sql or 'sum(' in sql
            or sql.lstrip().startswith(('insert ', 'update ', 'delete ')) for sql in statements)
    else:
        statements.clear()
        event.listen(prepared, 'before_cursor_execute', capture)
        try:
            with Session(prepared) as session:
                reads.prepare_session(session)
                value = main.migration_project_report(1, include_costs=True, operational=True, session=session)
                assert value['cost']['waves'] == 3 and value['cost_read_model']['generation'] == value['read_model']['generation']
        finally:
            event.remove(prepared, 'before_cursor_execute', capture)
        assert not any('from objects' in sql or 'join objects' in sql or 'from cost_pricing' in sql or
            sql.lstrip().startswith(('insert ', 'update ', 'delete ')) for sql in statements)


def test_changed_own_input_invalidates_reference_and_never_enables_reader(prepared):
    panels.configure_reader(prepared, 'source-cost', 1, promote=True)
    step_until(prepared, 'OBJECTS')
    with prepared.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(size_bytes=999))
    row = complete(prepared)
    assert row['status'] == 'STALE'
    with prepared.connect() as connection:
        head = rm.state(connection)
        assert not rm.route_enabled(connection, 'source-cost', 1)
        assert state.head(connection, head['tenant_id'])['comparison_id'] is None


def test_corrupt_persisted_coefficients_cannot_pass_an_original_reference(prepared):
    with prepared.begin() as connection:
        tenant = rm.state(connection)['tenant_id']
        document = connection.execute(select(state.documents).where(state.key(state.documents, tenant, 'source', 1))).mappings().one()
        table = rm.cost_frames.quantities
        condition = (table.c.tenant_id == tenant) & (table.c.generation == document['frame_generation']) & (
            table.c.scope_type == 'source') & (table.c.scope_id == 1)
        values = json.loads(connection.scalar(select(table.c.metrics_json).where(condition)))
        values['bytes'] += 1
        connection.execute(update(table).where(condition).values(metrics_json=rm.dumps(values)))
    panels.configure_reader(prepared, 'source-cost', 1, promote=True)
    row = complete(prepared)
    assert row['status'] == 'MISMATCH'
    with prepared.connect() as connection:
        assert not rm.route_enabled(connection, 'source-cost', 1)


def test_cancel_and_demotion_release_only_financial_reservation(prepared):
    panels.configure_reader(prepared, 'source-cost', 1, promote=True)
    with pytest.raises(rm.ProjectionUnavailable, match='Validação financeira'):
        rebuild.request(prepared)
    step_until(prepared, 'OBJECTS')
    with prepared.connect() as connection:
        before = list(connection.execute(select(main.Wave.id, main.Wave.status, main.Wave.batch_job_id).order_by(main.Wave.id)))
    result = reference.configure_reader(prepared, 'source-cost', 1, cancel=True)
    assert result['state'] == 'CANCELLED'
    with prepared.connect() as connection:
        head = rm.state(connection)
        assert state.head(connection, head['tenant_id'])['comparison_id'] is None
        assert not rm.route_enabled(connection, 'source-cost', 1)
        assert list(connection.execute(select(main.Wave.id, main.Wave.status, main.Wave.batch_job_id).order_by(main.Wave.id))) == before
    panels.configure_reader(prepared, 'source-cost', 1, promote=True)
    assert complete(prepared)['status'] == 'MATCH'
    assert panels.configure_reader(prepared, 'source-cost', 1, demote=True)['enabled'] is False


def test_validation_only_can_be_promoted_without_repeating_scan_when_document_unchanged(prepared):
    panels.configure_reader(prepared, 'source-cost', 1)
    assert complete(prepared)['status'] == 'MATCH'
    with prepared.connect() as connection:
        assert not rm.route_enabled(connection, 'source-cost', 1)
    assert panels.configure_reader(prepared, 'source-cost', 1, promote=True)['promoted']
    assert current(prepared)['status'] == 'MATCH'


def test_old_unknown_input_revision_is_not_assumed_verified(prepared):
    with prepared.begin() as connection:
        connection.execute(update(state.documents).where(state.documents.c.scope_type == 'source').values(input_revision=None))
    with pytest.raises(rm.ProjectionUnavailable, match='alinhado'):
        panels.configure_reader(prepared, 'source-cost', 1, promote=True)
    with prepared.connect() as connection:
        assert not rm.route_enabled(connection, 'source-cost', 1)


def test_enqueue_for_time_refresh_is_not_a_financial_input_mutation(prepared):
    with unit(prepared) as (connection, control):
        before = state.input_revision(connection, control['tenant_id'], 'source', 1)
        state.enqueue(connection, control, {('source', 1)}, AT)
        assert state.input_revision(connection, control['tenant_id'], 'source', 1) == before


def test_operational_status_and_standard_delivery_do_not_restart_financial_reference(prepared):
    panels.configure_reader(prepared, 'source-cost', 1, promote=True)
    before = step_until(prepared, 'OBJECTS')['captured_revision']
    with prepared.begin() as connection:
        # A standard object's delivery changes operational counters, but not
        # its financial quantities or restored-storage clock coefficients.
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(
            state='TRANSFERRED', transferred_at=AT))
        connection.execute(update(main.Source).where(main.Source.id == 1).values(status='QUEUED'))
        connection.execute(update(main.Wave).where(main.Wave.id == 1).values(status='RESTORING'))
    rm.consume(prepared, batch_size=40)
    assert current(prepared)['input_revision'] == before
    assert complete(prepared)['status'] == 'MATCH'
    with prepared.connect() as connection:
        assert rm.route_enabled(connection, 'source-cost', 1)


def test_project_navigation_exposes_missing_cost_without_recalculating_and_strict_client_gets_503(prepared, monkeypatch):
    assert panels.configure_reader(prepared, 'project-summary', 1, promote=True)['promoted']
    monkeypatch.setattr(main, 'wave_cost_estimate', lambda *_: pytest.fail('Project HTTP ran an estimator'))
    monkeypatch.setattr(main, 'migration_project_metrics', lambda *_args, **_kw: pytest.fail('Project HTTP ran aggregate metrics'))
    with Session(prepared) as session:
        reads.prepare_session(session)
        value = main.migration_project_report(1, include_costs=True, operational=True, session=session)
        assert 'cost' not in value and value['cost_read_model']['availability'] == 'UNAVAILABLE'
        assert value['read_model']['availability'] == 'STALE'
    from fastapi import HTTPException
    with Session(prepared) as session, pytest.raises(HTTPException) as failed:
        reads.prepare_session(session)
        main.migration_project_report(1, include_costs=True, session=session)
    assert failed.value.status_code == 503


def test_unavailable_financial_publication_does_not_hide_project_status(prepared, monkeypatch):
    assert panels.configure_reader(prepared, 'project-summary', 1, promote=True)['promoted']
    def unavailable(*_args, **_kwargs):
        raise HTTPException(status_code=503, detail='Financial publication unavailable')
    monkeypatch.setattr(reads, 'read', unavailable)
    with Session(prepared) as session:
        reads.prepare_session(session)
        result=main.migration_project_report(1, include_costs=True, operational=True, session=session)
    assert result['cost_read_model']=={'availability':'UNAVAILABLE','reason_codes':['PROJECT_COST_READ_FAILED']}
    assert result['read_model']['availability']=='STALE'
    assert 'PROJECT_COST_READ_FAILED' in result['read_model']['reason_codes']
    original_read=panels.read
    def with_previous_cost(*args, **kwargs):
        value=original_read(*args, **kwargs)
        return {**value, 'cost': {'one_time': 12, 'currency': 'BRL'}} if value is not None else None
    monkeypatch.setattr(panels, 'read', with_previous_cost)
    with Session(prepared) as session:
        reads.prepare_session(session)
        retained=main.migration_project_report(1, include_costs=True, operational=True, session=session)
    assert retained['cost']['one_time']==12
    assert retained['cost_read_model']['reason_codes']==['PROJECT_COST_READ_FAILED']
    with Session(prepared) as session, pytest.raises(HTTPException) as failure:
        reads.prepare_session(session)
        main.migration_project_report(1, include_costs=True, operational=False, session=session)
    assert failure.value.status_code==503


def test_project_cost_cannot_bypass_operational_summary_rollout(prepared):
    with pytest.raises(rm.ProjectionUnavailable, match='project-summary'):
        panels.configure_reader(prepared, 'project-cost', 1, promote=True)


def test_financial_reference_diagnostics_do_not_expose_private_cursor_or_bodies(prepared):
    panels.configure_reader(prepared, 'source-cost', 1)
    step_until(prepared, 'OBJECTS')
    with prepared.connect() as connection:
        current = rm.state(connection)
        value = state.diagnostics(connection, current)
    sample = value['references']['items']
    assert len(sample) == 1 and sample[0]['status'] == 'SCANNING'
    assert not {'object_key', 'point_json', 'aggregate_json', 'clear_cursor'} & set(sample[0])


def test_maintenance_holds_reference_cursor_and_manual_resume_does_not_restart_it(prepared):
    panels.configure_reader(prepared, 'source-cost', 1)
    step_until(prepared, 'OBJECTS')
    before = current(prepared)
    maintenance.enter(prepared, actor='test', reason='Reference checkpoint barrier')
    assert rm.consume(prepared)['state'] == 'PAUSED'
    assert current(prepared) == before
    with pytest.raises(rm.ProjectionUnavailable, match='manutenção'):
        reference.configure_reader(prepared, 'source-cost', 1, cancel=True)
    # Restore only the isolated test barrier. Operational release is manual.
    with prepared.begin() as connection:
        connection.execute(update(maintenance.control).where(maintenance.control.c.id == 1).values(active=False))
    assert complete(prepared)['status'] == 'MATCH'


def test_reference_for_quiet_source_keeps_progress_while_another_source_has_backlog(cost_model):
    with Session(cost_model) as session:
        session.add(main.Source(id=2, name='Other source', s3_bucket='other', destination_bucket='other',
            aws_region='sa-east-1', aws_connection_id=1, migration_project_id=1))
        session.commit()
    ready(cost_model, 40)
    enable(cost_model)
    finish(cost_model, 10)
    panels.configure_reader(cost_model, 'source-cost', 1, promote=True)
    with cost_model.begin() as connection:
        connection.execute(main.ObjectRecord.__table__.insert(), [dict(id=identity+100, source_id=2,
            object_key=f'other-{identity:05d}', size_bytes=1, storage_class='STANDARD') for identity in range(5000)])
    row = complete(cost_model, limit=4)
    assert row['status'] == 'MATCH' and row['object_count'] == 8
    with cost_model.connect() as connection:
        assert connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.source_id == 2).limit(1)).first()
        assert rm.route_enabled(connection, 'source-cost', 1)
        if cost_model.dialect.name == 'postgresql':
            query = select(main.ObjectRecord.id).where(main.ObjectRecord.source_id == 1,
                (main.ObjectRecord.object_key > '')).order_by(main.ObjectRecord.object_key, main.ObjectRecord.id).limit(1)
            connection.exec_driver_sql('ANALYZE objects')
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+str(query.compile(
                dialect=connection.dialect, compile_kwargs={'literal_binds': True}))).scalar_one()[0]['Plan']
            def nodes(node):
                yield node
                for child in node.get('Plans', []):
                    yield from nodes(child)
            types = [node['Node Type'] for node in nodes(plan)]
            assert 'Seq Scan' not in types and 'Sort' not in types
            assert any('Index' in kind for kind in types)


def test_disabling_producer_does_not_lose_relevant_input_revisions(prepared):
    panels.configure_reader(prepared, 'source-cost', 1, promote=True)
    row = step_until(prepared, 'OBJECTS')
    revision = row['captured_revision']
    state.configure_producer(prepared, enabled=False)
    with prepared.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(size_bytes=999))
    rm.consume(prepared, batch_size=40)
    assert current(prepared)['input_revision'] > revision
    state.configure_producer(prepared, enabled=True)
    assert complete(prepared)['status'] == 'STALE'
    with prepared.connect() as connection:
        assert not rm.route_enabled(connection, 'source-cost', 1)


@pytest.mark.parametrize('scope', ['source', 'project'])
def test_known_empty_reference_is_not_confused_with_an_unknown_missing_document(cost_model, scope):
    with Session(cost_model) as session:
        session.add(main.MigrationProject(id=2, name='Empty project'))
        if scope == 'source':
            session.add(main.Source(id=2, name='Empty source', s3_bucket='empty', destination_bucket='empty',
                aws_region='sa-east-1', aws_connection_id=1, migration_project_id=2))
        session.commit()
    ready(cost_model, 40)
    enable(cost_model)
    finish(cost_model, 10)
    if scope == 'project':
        panels.configure_reader(cost_model, 'project-summary', 2, promote=True)
    result = panels.configure_reader(cost_model, scope+'-cost', 2, promote=True)
    assert result['state'] == 'SCANNING'
    row = complete(cost_model, scope, identity=2)
    assert row['status'] == 'MATCH' and row['object_count'] == 0 and row['wave_count'] == 0, row['error_code']
    with cost_model.connect() as connection:
        assert rm.route_enabled(connection, scope+'-cost', 2)
