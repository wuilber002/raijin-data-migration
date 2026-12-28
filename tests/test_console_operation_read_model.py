"""Operational metadata remains bounded and preserves task/discovery evidence."""

from datetime import timedelta

import pytest
from fastapi.encoders import jsonable_encoder
from sqlalchemy import event, select, update

from app import main, console_read_models as rm
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_read_panels import assert_contract
from test_console_pipeline_statistics import pipeline_postgres, pricing_postgres


def seed_active_work(factory, project, monkeypatch):
    fixed = rm.now()
    monkeypatch.setattr(main, 'utcnow', lambda: fixed)
    at = fixed - timedelta(hours=1)
    with factory.begin() as session:
        sources = [main.Source(name=f'active-{n}', s3_bucket=f'active-{n}', aws_region='sa-east-1',
            destination_bucket='dest', migration_project_id=project) for n in range(20)]
        session.add_all(sources)
        foreign = main.MigrationProject(name='other')
        session.add(foreign)
        session.flush()
        other = main.Source(name='other', s3_bucket='other', aws_region='sa-east-1',
                            destination_bucket='other', migration_project_id=foreign.id)
        session.add(other)
        waves = [main.Wave(source_id=s.id, name=s.name, max_bytes=100,
                           restore_days=3, restore_tier='BULK') for s in sources]
        session.add_all(waves)
        session.flush()
        other_id = other.id
        for source, wave in zip(sources, waves):
            session.add_all([
                main.Task(wave_id=wave.id, kind='POLL_RESTORE', state='RUNNING', created_at=at),
                main.DiscoveryJob(source_id=source.id, state='RUNNING', created_at=at),
                main.Event(source_id=source.id, kind='OLD', message='previous', created_at=at),
                main.Event(source_id=source.id, kind='SOURCE', message='current', created_at=fixed),
                main.Event(source_id=source.id, wave_id=wave.id, kind='WAVE', message='current', created_at=fixed)])
        moved_wave, moved_source = waves[-1].id, sources[-1].id
    return moved_wave, moved_source, other_id


def test_active_backlog_publishes_global_panels_with_default_budget(pipeline_postgres, monkeypatch):
    from collections import Counter
    from time import perf_counter
    from app.console_read_worker import Budget
    engine, factory, project, _ = pipeline_postgres
    seed_active_work(factory, project, monkeypatch)
    budget = Budget()
    jobs = rm.facts.panel_jobs.c
    started = perf_counter()
    ready = drained = None
    pending = []
    with engine.connect() as connection:
        control = rm.state(connection)
    with factory() as session:
        active = jsonable_encoder(main.active_operations(session=session))
        discovery = jsonable_encoder(main.discovery_queue(session=session))
    for turn in range(1, 401):
        rm.consume(engine, batch_size=budget.batch_size, budget_seconds=budget.budget_seconds,
                   defer_pending_diagnostics=True)
        with engine.connect() as connection:
            current = rm.state(connection)
            assert current['generation'] == control['generation'] and not current['consecutive_failures']
            pending = connection.execute(select(jobs.family, jobs.scope_id, jobs.error_code)
                                         .where(jobs.tenant_id == control['tenant_id'])).all()
            if connection.execute(select(rm.changes.c.entity_id).limit(1)).first():
                continue
            blocked = [row for row in pending if row.scope_id == 0 and row.family in rm.panels.GLOBAL_OPERATIONAL_PANELS]
            if not blocked and ready is None:
                points = {family: rm.read_snapshot(connection, 'ui/' + family, 0)
                          for family in rm.panels.GLOBAL_OPERATIONAL_PANELS}
                if all(p['availability'] == 'AVAILABLE' for p in points.values()):
                    assert active['shown'] == 40 and len(discovery) == 5
                    assert_contract(points['active-operations']['payload'], active)
                    assert_contract(points['discovery-queue']['payload']['items'], discovery)
                    ready = turn
                    print(f'global ready turn={turn} elapsed_s={perf_counter()-started:.2f} remaining={len(pending)}')
            if not pending and ready:
                drained = turn
                break
            if turn % 50 == 0:
                print('pending', turn, Counter((r.family, r.error_code) for r in pending), flush=True)
    print(f'final turn={turn} elapsed_s={perf_counter()-started:.2f}')
    assert drained and ready < drained, Counter((r.family, r.error_code) for r in pending)


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_active_builder_batches_events_and_fences_job_ownership(request, backend, monkeypatch):
    engine, factory, project, _ = request.getfixturevalue(backend)
    moved_wave, moved_source, other_id = seed_active_work(factory, project, monkeypatch)
    # Measure the builder once its inputs are applied, independently of the
    # many unrelated source report jobs generated by this synthetic batch.
    for _ in range(20):
        rm.consume(engine, batch_size=256)
        with engine.connect() as connection:
            if connection.execute(rm.changes.select().limit(1)).first() is None:
                break
    else:
        pytest.fail('Active operation inputs were not applied')
    with factory() as session:
        expected = main.active_operations(project_id=project, session=session)
    with engine.begin() as connection:
        tenant = rm.state(connection)['tenant_id']
        with rm.panels.building(connection, tenant) as view:
            queries = []
            event.listen(connection, 'before_cursor_execute', lambda _, _c, sql, *_args: queries.append(sql))
            result = main.active_operations(project_id=project, session=view.session)
            assert result['shown'] == 40
            assert jsonable_encoder(result) == jsonable_encoder(expected)
            print(f'active builder sql={len(queries)}')
            assert len(queries) <= 5
        connection.execute(update(main.Wave).where(main.Wave.id == moved_wave).values(source_id=other_id))
        connection.execute(update(main.DiscoveryJob).where(main.DiscoveryJob.source_id == moved_source)
                           .values(source_id=other_id))
        with rm.panels.building(connection, tenant) as view:
            result = main.active_operations(project_id=project, session=view.session)
            assert result['shown'] == 38
            assert all(item['source_id'] != other_id for item in result['items'])


def test_active_operations_keeps_top_twenty_per_kind_and_source_only_events(fixture, monkeypatch):
    engine, factory, project, source = fixture
    fixed = rm.now()
    at = fixed-timedelta(hours=1)
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    with factory() as session:
        wave = main.Wave(source_id=source, name="running-wave", max_bytes=10**9,
            restore_days=3, restore_tier="BULK", status="RESTORING")
        session.add(wave); session.flush()
        session.add_all([main.Task(wave_id=wave.id, kind="POLL_RESTORE", state="RUNNING", created_at=at)
            for _ in range(30)])
        session.add_all([main.DiscoveryJob(source_id=source, state="RUNNING", created_at=at,
            processing_started_at=at, checkpoint_recorded_at=at+timedelta(seconds=1),
            checkpoint_objects_observed=10, checkpoint_target_objects=100,
            mode="INTELLIGENT_TIERING_ARCHIVE_PROBE") for _ in range(30)])
        session.add_all([main.Event(source_id=source, kind="DISCOVERY_PROGRESS", message="checkpoint",
            created_at=at+timedelta(seconds=5)),
            main.Event(source_id=source, wave_id=wave.id, kind="RESTORE_PROGRESS", message="wave event",
                created_at=at+timedelta(seconds=6))])
        archived = main.Source(name="archived", s3_bucket="archived", aws_region="sa-east-1",
            destination_bucket="archived", migration_project_id=project, archived_at=at)
        session.add(archived); session.flush()
        archived_wave = main.Wave(source_id=archived.id, name="archived-wave", max_bytes=100,
            restore_days=3, restore_tier="BULK", status="RESTORING")
        session.add(archived_wave); session.flush()
        session.add(main.Task(wave_id=archived_wave.id, kind="POLL_RESTORE", state="RUNNING", created_at=at))
        another = main.Source(name="another-active", s3_bucket="another", aws_region="sa-east-1",
            destination_bucket="another", migration_project_id=project)
        session.add(another); session.flush()
        another_wave = main.Wave(source_id=another.id, name="another-wave", max_bytes=100,
            restore_days=3, restore_tier="BULK", status="RESTORING")
        session.add(another_wave); session.flush()
        session.add(main.Task(wave_id=another_wave.id, kind="POLL_RESTORE", state="RUNNING", created_at=at))
        session.commit()
        expected = jsonable_encoder(main.active_operations(project_id=project, session=session))
    settle(engine)
    with engine.connect() as connection:
        projected = rm.published_payload(connection, "ui/active-operations", project)
    projected.pop("read_model")
    assert_contract(projected, expected)
    assert projected["shown"] == 40
    assert {item["last_event_kind"] for item in projected["items"] if item["kind"] == "DISCOVERY"} == {"DISCOVERY_PROGRESS"}
    assert {item["last_event_kind"] for item in projected["items"] if item["kind"] == "TASK"} == {"RESTORE_PROGRESS", None}
    assert any(item["source_name"] == "another-active" for item in projected["items"])
    assert rm.panels.configure_reader(engine, "active-operations", project, promote=True)["matches"]
    queries = []
    def capture(_c, _cur, sql, *_args):
        queries.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            assert main.active_operations(project_id=project, session=session)["shown"] == 40
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in sql for sql in queries for marker in (
        "from tasks", "from discovery_jobs", "from events", "from objects", "count(", "sum(", "max("))
