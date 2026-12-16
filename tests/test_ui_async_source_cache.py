"""The lightweight source snapshot never promotes the full reader."""
import test_maintenance_http  # initialise the application test environment

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
import pytest
from sqlalchemy import create_engine, delete, event
from sqlalchemy.orm import Session
from fastapi.encoders import jsonable_encoder

from app import main, console_read_models as models, console_read_panels as panels, console_read_facts as facts
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres, pricing_postgres


def test_source_without_destination_validation_never_scans_change_history(monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    monkeypatch.setattr(main.console_read_admission, 'read_projection', lambda *_args, **_kwargs: None)
    with Session(engine) as session:
        source=main.Source(name='source',s3_bucket='bucket',aws_region='us-east-1',destination_bucket='dest')
        session.add(source);session.flush()
        detected=main.utcnow()
        session.add(main.DiscoveryChange(source_id=source.id,object_key='key',change_type='MODIFIED',detected_at=detected))
        session.commit();source_id=source.id
        statements=[]
        def record(_connection,_cursor,sql,*_args):statements.append(sql.lower())
        event.listen(engine,'before_cursor_execute',record)
        try:
            result=main.source_summary(source_id,session,operational=True)
            assert result['destination_validation']['current_for_modified_changes'] is False
            assert not any('from discovery_changes' in sql for sql in statements)
            source.destination_validation_at=detected+timedelta(seconds=1);session.flush()
            statements.clear()
            result=main.source_summary(source_id,session,operational=True)
            assert result['destination_validation']['current_for_modified_changes'] is True
            assert any('from discovery_changes' in sql for sql in statements)
            source.destination_validation_at=detected-timedelta(seconds=1);session.flush()
            assert main.source_summary(source_id,session,operational=True)['destination_validation']['current_for_modified_changes'] is False
        finally:
            event.remove(engine,'before_cursor_execute',record)
    engine.dispose()


def test_light_snapshot_matches_operational_reader_without_inventory_scan(fixture):
    engine, factory, _, source = fixture
    with factory() as session:
        expected = jsonable_encoder(main.source_summary(source, session, operational=True))
    queries = []
    def record(_connection, _cursor, sql, *_args):
        queries.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', record)
    try:
        with factory() as session:
            actual = main.source_summary(source, session, operational=True, managed_read=True)
        with engine.connect() as connection:
            assert not models.route_enabled(connection, 'source-summary', source, fallback_global=True)
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    assert actual.pop('read_model')['availability'] in {'AVAILABLE', 'STALE'}
    assert actual == expected
    assert not any('from objects' in sql or 'from discovery_changes' in sql for sql in queries)


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_light_builder_uses_indexed_pending_facts_for_validated_source(request, backend):
    engine, factory, _, source_id = request.getfixturevalue(backend)
    detected=main.utcnow()
    with factory.begin() as session:
        session.get(main.Source,source_id).destination_validation_at=detected+timedelta(seconds=1)
        session.add(main.DiscoveryChange(source_id=source_id,object_key='validated-change',
            change_type='MODIFIED',detected_at=detected))
    settle(engine)
    with factory() as session:
        expected=main.source_summary(source_id,session,operational=True)
        assert expected['destination_validation']['current_for_modified_changes'] is True
    statements=[]
    def capture(_connection,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    with engine.begin() as connection:
        tenant=models.state(connection)['tenant_id']
        event.listen(connection,'before_cursor_execute',capture)
        try:
            with panels.building(connection,tenant) as view:
                result=panels.build_payload(view.session,'source-summary-light',source_id)
        finally:
            event.remove(connection,'before_cursor_execute',capture)
    assert jsonable_encoder(result)==jsonable_encoder(expected)
    assert not any('from discovery_changes' in sql or 'join discovery_changes' in sql for sql in statements)
    assert any('from console_read_facts' in sql and 'observed_at' in sql for sql in statements)
    with factory.begin() as session:
        session.get(main.Source,source_id).destination_validation_at=detected-timedelta(seconds=1)
    with engine.begin() as connection:
        with panels.building(connection,models.state(connection)['tenant_id']) as view:
            result=panels.build_payload(view.session,'source-summary-light',source_id)
            assert result['destination_validation']['current_for_modified_changes'] is False


def test_light_snapshot_marks_pending_changes_and_is_republished(fixture):
    engine, factory, _, source = fixture
    with factory.begin() as session:
        session.get(main.Source, source).discovery_size_bytes = 1234
    with factory() as session:
        old = main.source_summary(source, session, operational=True, managed_read=True)
        assert old['read_model']['availability'] == 'STALE'
        assert 'SOURCE_CHANGES_PENDING' in old['read_model']['reason_codes']
    settle(engine)
    with factory() as session:
        current = main.source_summary(source, session, operational=True, managed_read=True)
        assert current['bytes'] == 1234


def test_projection_validation_never_uses_the_light_snapshot(fixture):
    _, factory, _, source = fixture
    with factory() as session:
        session.info['console_projection_validation'] = True
        result = main.source_summary(source, session, operational=True, managed_read=True)
        assert 'read_model' not in result


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_idle_backfill_restores_light_snapshot_without_enabling_canonical_route(request, backend):
    engine, factory, _, source = request.getfixturevalue(backend)
    with engine.begin() as connection:
        control = models.state(connection)
        connection.execute(delete(models.snapshots).where(models.snapshots.c.tenant_id == control['tenant_id'],
            models.snapshots.c.scope_type == 'ui/source-summary-light', models.snapshots.c.scope_id == source))
        connection.execute(delete(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id == control['tenant_id'],
            facts.panel_jobs.c.family == 'source-summary-light', facts.panel_jobs.c.scope_id == source))
        assert panels.enqueue_missing_light_panel(connection, control, control['version'] + 1) == 1
    settle(engine)
    with factory() as session:
        assert 'read_model' in main.source_summary(source, session, operational=True, managed_read=True)
        assert not models.route_enabled(session.connection(), 'source-summary', source, fallback_global=True)


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_light_preparation_waits_for_existing_durable_job(request, backend):
    engine, factory, _, source = request.getfixturevalue(backend)
    with engine.begin() as connection:
        control = models.state(connection)
        connection.execute(delete(models.snapshots).where(models.snapshots.c.tenant_id == control['tenant_id'],
            models.snapshots.c.scope_type == 'ui/source-summary-light', models.snapshots.c.scope_id == source))
        assert panels.enqueue_missing_light_panel(connection, control, control['version'] + 1) == 1
    with factory() as session:
        response = main.source_summary(source, session, operational=True, managed_read=True)
        assert response.status_code == 202
    settle(engine)
    with factory() as session:
        assert 'read_model' in main.source_summary(source, session, operational=True, managed_read=True)


def test_light_snapshot_in_postgres(pipeline_postgres):
    engine, factory, _, source = pipeline_postgres
    with factory() as session:
        expected = jsonable_encoder(main.source_summary(source, session, operational=True))
        actual = main.source_summary(source, session, operational=True, managed_read=True)
        assert actual.pop('read_model')['availability'] in {'AVAILABLE', 'STALE'}
        assert actual == expected
        assert not models.route_enabled(session.connection(), 'source-summary', source, fallback_global=True)
    with factory.begin() as session:
        session.get(main.Source, source).discovery_size_bytes = 4321
    settle(engine)
    with factory() as session:
        assert main.source_summary(source, session, operational=True, managed_read=True)['bytes'] == 4321


def test_concurrent_light_reads_are_read_only_and_do_not_scan_inventory(pipeline_postgres):
    engine, factory, _, source = pipeline_postgres
    def read_one(_):
        statements = []
        with engine.connect() as connection:
            transaction = connection.begin()
            connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            def capture(_connection, _cursor, sql, *_args):
                statements.append(' '.join(sql.lower().split()))
            event.listen(connection, 'before_cursor_execute', capture)
            try:
                from sqlalchemy.orm import Session
                with Session(bind=connection) as session:
                    payload = main.source_summary(source, session, operational=True, managed_read=True)
                assert payload['source_id'] == source and 'read_model' in payload
                assert not any('from objects' in sql or 'from discovery_changes' in sql for sql in statements)
                assert all(sql.startswith('select ') for sql in statements)
            finally:
                event.remove(connection, 'before_cursor_execute', capture)
                transaction.rollback()
        return payload
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(read_one, range(16)))
    assert all(result == results[0] for result in results)
