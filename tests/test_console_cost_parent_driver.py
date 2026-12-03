"""Scoped, budgeted financial document producer; no public reader rollout."""

from datetime import timedelta
import json

import pytest
from sqlalchemy import event, select, text, update
from sqlalchemy.orm import Session

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_cost_parent_driver as driver, console_cost_parent_state as state
from app import console_cost_parent_context as context, console_cost_parent_builds as builds
from app import console_cost_frames as frames, console_cost_units as units
from test_console_cost_adapter import cost_model, AT
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_cost_parent_builds import unit
from test_console_cost_units import ready


def enable(db):
    with unit(db) as (connection, current):
        state.configure(connection, current, enabled=True)


def finish(db, limit=1):
    for _ in range(600):
        result = rm.consume(db, batch_size=limit)
        assert result['processed']+result['inventory_processed'] <= limit
        with db.connect() as connection:
            current = rm.state(connection)
            if not driver.work_pending(connection, current, rm.now()) and not units.pending(connection, current, rm.now()):
                retry = connection.execute(select(state.jobs)).mappings().all()
                assert not retry, [dict(row) for row in retry]
                return
    with db.connect() as connection:
        pytest.fail(str([dict(row) for row in connection.execute(select(state.jobs)).mappings()]))


def report(db, scope='source', identity=1):
    with driver.document_snapshot(db) as (connection, current):
        result = driver.read_document(connection, current, scope, identity)
    return dict(result['header'], **({'wave_estimates': result['parts']} if scope == 'source' else {}))


def step_until(db, predicate, limit=1):
    for _ in range(150):
        with unit(db) as (connection, current):
            row = state.head(connection, current['tenant_id'])
            active = state.get_job(connection, current['tenant_id'], row['active_scope'], row['active_id']) if row['active_scope'] else None
            if predicate(active):
                return dict(active)
            assert 0 < driver.advance(connection, current, AT, limit) <= limit
    pytest.fail('Financial checkpoint was not reached')


@pytest.mark.parametrize('configured', [False, True])
def test_source_and_project_match_existing_contract_and_keep_every_wave(cost_model, configured):
    if configured:
        with Session(cost_model) as session:
            session.add(main.CostPricing(aws_connection_id=1, currency='BRL', reference='private-free-form',
                include_oci_costs=True, expected_restore_poll_cycles=6,
                **{field: .002 for field in main.PRICING_RATE_FIELDS}))
            session.commit()
        ready(cost_model, 40)
    with Session(cost_model) as session, panels.at_time(AT):
        expected = main.get_source_cost_estimate(1, session)
        project = main.migration_project_metrics(session, session.get(main.MigrationProject, 1), include_costs=True)
    enable(cost_model)
    finish(cost_model)
    assert report(cost_model) == expected
    actual_project = report(cost_model, 'project')
    assert actual_project == project['cost']
    with cost_model.connect() as connection:
        retained = ' '.join(connection.scalars(select(state.contexts.c.payload_json)))
        assert 'private-free-form' not in retained and 'local-test-only' not in retained
        assert 'reference' not in json.loads(connection.scalar(select(state.contexts.c.payload_json)))


def test_reads_are_read_only_paged_and_do_not_scan_original_inventory(cost_model):
    enable(cost_model)
    finish(cost_model, 4)
    statements = []
    def observe(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(cost_model, 'before_cursor_execute', observe)
    try:
        with cost_model.begin() as connection:
            if cost_model.dialect.name == 'postgresql':
                connection.execute(text('SET TRANSACTION READ ONLY'))
            current = rm.state(connection)
            first = driver.read_document(connection, current, 'source', 1, limit=1)
            second = driver.read_document(connection, current, 'source', 1, after_wave_id=first['parts'][0]['wave_id'], limit=1)
            assert first['header']['waves'] == 3
            assert [first['parts'][0]['wave_id'], second['parts'][0]['wave_id']] == [1, 2]
            assert 'wave_estimates' not in first['header']
    finally:
        event.remove(cost_model, 'before_cursor_execute', observe)
    assert not any('from objects' in sql or 'from transfer_queue_items' in sql or ' from cost_pricing' in sql
        or 'sum(' in sql or 'count(' in sql or sql.lstrip().startswith(('insert ', 'update ', 'delete ')) for sql in statements)


def test_configuration_is_explicit_and_demand_does_not_enable_public_cost_ui(cost_model):
    with cost_model.connect() as connection:
        current = rm.state(connection)
        assert state.head(connection, current['tenant_id']) is None
        assert not driver.work_pending(connection, current, AT)
        with pytest.raises(rm.ProjectionUnavailable):
            driver.read_document(connection, current, 'source', 1)
    with cost_model.begin() as connection:
        connection.execute(text('UPDATE runtime_settings SET cost_estimation_enabled=false WHERE id=1'))
    ready(cost_model, 40)
    enable(cost_model)
    finish(cost_model, 5)
    with cost_model.connect() as connection:
        assert units.configuration(connection) == 64
        assert units.configuration(connection, allow_demand=False) is None
    assert report(cost_model)['waves'] == 3


def test_unapplied_policy_is_not_accepted_and_context_contains_only_bounded_rates(cost_model):
    with unit(cost_model) as (connection, current):
        value = context.create(connection, current, 1)
        assert context.validate(value) == value
        assert set(value['settings']) == set(context.SETTING_FIELDS)
        assert not any(key in value for key in ('secret_ocid', 'rates_json', 'reference', 'error', 'source_url'))
    with cost_model.begin() as connection:
        connection.execute(text("UPDATE sources SET name='new name' WHERE id=1"))
    with unit(cost_model) as (connection, current):
        with pytest.raises(rm.ProjectionUnavailable, match='aplicada'):
            context.create(connection, current, 1)
    ready(cost_model, 40)
    with unit(cost_model) as (connection, current):
        assert context.create(connection, current, 1)['source_name'] == 'new name'


@pytest.mark.parametrize('corruption', ['header', 'part', 'old-part'])
def test_corrupt_header_is_rejected_not_replaced_with_zero_or_live_calculation(cost_model, corruption):
    enable(cost_model)
    finish(cost_model, 5)
    with cost_model.begin() as connection:
        if corruption == 'header':
            connection.execute(update(state.documents).where(state.documents.c.scope_type == 'source').values(header_json='{"waves":0}'))
        else:
            generation = connection.scalar(select(state.documents.c.document_generation).where(state.documents.c.scope_type == 'source'))
            connection.execute(update(builds.parts).where(builds.parts.c.generation == generation,
                builds.parts.c.wave_id == 1).values(**(dict(row_hash=None) if corruption == 'old-part' else
                    dict(row_json='{"wave_id":1,"one_time":999,"complete":true}'))))
    with pytest.raises(ValueError, match='proof'):
        report(cost_model)


def test_project_currency_uses_lowest_wave_id_not_first_source_traversed(cost_model):
    with Session(cost_model) as session:
        session.add(main.AwsConnection(id=2, label='Second connection', secret_ocid='not-a-real-secret',
            aws_account_id='111111111111', default_region='sa-east-1', control_bucket='control'))
        session.add(main.Source(id=2, name='Second source', s3_bucket='second', destination_bucket='second',
            aws_region='sa-east-1', aws_connection_id=2, migration_project_id=1))
        session.add(main.CostPricing(aws_connection_id=2, currency='EUR'))
        session.flush()
        session.get(main.Wave, 1).source_id = 2
        session.commit()
    ready(cost_model, 40)
    with Session(cost_model) as session, panels.at_time(AT):
        expected = main.migration_project_metrics(session, session.get(main.MigrationProject, 1), include_costs=True)['cost']
    enable(cost_model)
    finish(cost_model)
    assert report(cost_model, 'project') == expected
    assert expected['currency'] == 'EUR'
    assert report(cost_model)['currency'] == 'USD'


@pytest.mark.parametrize('mode', ['unconnected', 'empty-label'])
def test_source_without_connection_and_empty_connection_label_preserve_legacy_contract(cost_model, mode):
    with cost_model.begin() as connection:
        connection.execute(text('UPDATE sources SET aws_connection_id=NULL WHERE id=1') if mode == 'unconnected'
            else text("UPDATE aws_connections SET label='' WHERE id=1"))
    ready(cost_model, 40)
    with Session(cost_model) as session, panels.at_time(AT):
        expected = main.get_source_cost_estimate(1, session)
    enable(cost_model)
    finish(cost_model, 5)
    assert report(cost_model) == expected


def test_reparent_after_project_visits_old_owner_does_not_remove_its_frozen_contribution(cost_model, monkeypatch):
    with Session(cost_model) as session:
        session.add(main.Source(id=2, name='Later source', s3_bucket='later', destination_bucket='later',
            aws_region='sa-east-1', aws_connection_id=1, migration_project_id=1))
        session.commit()
    ready(cost_model, 40)
    with Session(cost_model) as session, panels.at_time(AT):
        expected = main.migration_project_metrics(session, session.get(main.MigrationProject, 1), include_costs=True)['cost']
    enable(cost_model)
    active = step_until(cost_model, lambda job: job and job['scope_type'] == 'project' and job['phase'] == 'SOURCE'
        and job['source_cursor'] == 1)
    with cost_model.begin() as connection:
        connection.execute(text('UPDATE waves SET source_id=2 WHERE id=1'))
    # Apply the actual raw mutation and COW hook without advancing this job.
    with monkeypatch.context() as patch:
        patch.setattr(driver, 'guarded_advance', lambda *_args, **_kwargs: 0)
        ready(cost_model, 40)
    step_until(cost_model, lambda job: job and job['scope_type'] == 'project' and job['phase'] == 'PUBLISH')
    with unit(cost_model) as (connection, current):
        assert driver.advance(connection, current, AT, 1) == 1
    assert report(cost_model, 'project') == expected
    with cost_model.connect() as connection:
        assert frames.get(connection, rm.state(connection), active['frame_generation'])['state'] == 'SEALED'


def test_policy_change_aborts_private_candidate_and_preserves_last_published_document(cost_model):
    enable(cost_model)
    finish(cost_model, 5)
    previous = report(cost_model)
    with unit(cost_model) as (connection, current):
        state.enqueue(connection, current, {('source', 1)}, AT)
    active = step_until(cost_model, lambda job: job and job['phase'] == 'WAVES')
    with cost_model.begin() as connection:
        connection.execute(text("UPDATE sources SET name='Renamed source' WHERE id=1"))
    # The producer can abandon the old candidate, but must not erase its last
    # complete result or fabricate an empty new report while metadata catches up.
    for _ in range(6):
        rm.consume(cost_model, batch_size=5)
    assert report(cost_model) == previous
    with cost_model.connect() as connection:
        assert frames.get(connection, rm.state(connection), active['frame_generation'])['state'] == 'ABORTED'


def test_ordinary_copy_changes_do_not_rewind_active_candidate(cost_model, monkeypatch):
    enable(cost_model)
    finish(cost_model, 5)
    with unit(cost_model) as (connection, current):
        state.enqueue(connection, current, {('source', 1)}, AT)
    active = step_until(cost_model, lambda job: job and job['phase'] == 'WAVES')
    with unit(cost_model) as (connection, current):
        assert driver.advance(connection, current, AT, 1) == 1
    with cost_model.begin() as connection:
        connection.execute(text("UPDATE objects SET transferred_at=:at WHERE id=3"), {'at': AT})
    with monkeypatch.context() as patch:
        patch.setattr(driver, 'guarded_advance', lambda *_args, **_kwargs: 0)
        ready(cost_model, 40)
    with cost_model.connect() as connection:
        current = rm.state(connection)
        row = state.get_job(connection, current['tenant_id'], 'source', 1)
        assert row['frame_generation'] == active['frame_generation'] and row['wave_cursor'] == 1
        assert row['requested_order'] > row['started_order']
        assert frames.get(connection, current, active['frame_generation'])['state'] == 'CAPTURING'
    step_until(cost_model, lambda job: job and job['scope_type'] == 'source' and job['phase'] == 'PUBLISH')
    with unit(cost_model) as (connection, current):
        assert driver.advance(connection, current, AT, 1) == 1
        queued = state.get_job(connection, current['tenant_id'], 'source', 1)
        assert queued['phase'] == 'QUEUED' and queued['first_order'] == queued['requested_order']


def test_sparse_refresh_coalesces_and_clock_rewind_is_charged(cost_model, monkeypatch):
    enable(cost_model)
    finish(cost_model, 5)
    with unit(cost_model) as (connection, current):
        docs = connection.execute(select(state.documents)).mappings().all()
        assert all(row['next_refresh_at'] is not None for row in docs)
        future = AT+timedelta(seconds=16)
        assert driver.work_pending(connection, current, future)
        assert driver.advance(connection, current, future, 1) == 1
        scheduled = connection.execute(select(state.documents).where(state.documents.c.refresh_pending.is_(True))).all()
        assert len(scheduled) == 1
    # A rewind also requests a new reference without negative durations or a
    # GET initiating calculation. It does not append duplicate job identities.
    with unit(cost_model) as (connection, current):
        assert driver.advance(connection, current, AT-timedelta(seconds=1), 1) == 1
        assert len(connection.execute(select(state.jobs)).all()) == 2


def test_missing_runtime_settings_use_authoritative_defaults_without_inserting_row(cost_model):
    with cost_model.begin() as connection:
        connection.execute(text('DELETE FROM runtime_settings WHERE id=1'))
    ready(cost_model, 40)
    enable(cost_model)
    finish(cost_model, 5)
    assert report(cost_model)['waves'] == 3
    with cost_model.connect() as connection:
        assert connection.execute(text('SELECT id FROM runtime_settings WHERE id=1')).first() is None
        assert units.configuration(connection) == main.RuntimeSettings.__table__.c.multipart_part_size_mib.default.arg


def test_page_and_checkpoint_roll_back_together_and_deadline_keeps_exact_prefix(cost_model):
    enable(cost_model)
    active = step_until(cost_model, lambda job: job and job['phase'] == 'WAVES')
    with pytest.raises(RuntimeError, match='rollback'):
        with unit(cost_model) as (connection, current):
            assert driver.advance(connection, current, AT, 100, deadline=0) == 1
            raise RuntimeError('rollback')
    with unit(cost_model) as (connection, current):
        row = state.get_job(connection, current['tenant_id'], active['scope_type'], active['scope_id'])
        assert row['wave_cursor'] == 0
        assert connection.execute(select(builds.parts).where(builds.parts.c.generation == active['document_generation'])).first() is None
        assert driver.advance(connection, current, AT, 100, deadline=0) == 1
        row = state.get_job(connection, current['tenant_id'], active['scope_type'], active['scope_id'])
        assert row['wave_cursor'] == 1 and row['phase'] == 'WAVES'
        candidate = builds.get(connection, current, active['document_generation'])
        assert json.loads(candidate['metrics_json'])['waves'] == 1


def test_one_unit_budget_publishes_under_continuous_copy_deltas_without_restarting_frame(cost_model):
    enable(cost_model)
    finish(cost_model, 5)
    with unit(cost_model) as (connection, current):
        state.enqueue(connection, current, {('source', 1)}, AT)
    first = None
    for _ in range(120):
        with cost_model.begin() as connection:
            connection.execute(text('UPDATE objects SET size_bytes=size_bytes+1 WHERE id=1'))
        result = rm.consume(cost_model, batch_size=1)
        assert result['processed']+result['inventory_processed'] <= 1
        with cost_model.connect() as connection:
            current = rm.state(connection)
            doc = connection.execute(select(state.documents).where(state.documents.c.scope_type == 'source',
                state.documents.c.scope_id == 1)).mappings().one()
            if doc['version'] > 1:
                assert first is not None and doc['frame_generation'] == first
                assert doc['applied_root_version'] <= current['version']
                return
            row = state.get_job(connection, current['tenant_id'], 'source', 1)
            if row and row['frame_generation']:
                if first is None:
                    first = row['frame_generation']
                assert row['frame_generation'] == first
    pytest.fail('Copy traffic starved the scoped parent document')


def test_failed_source_backs_off_without_starving_another_project(cost_model, monkeypatch):
    with Session(cost_model) as session:
        session.add(main.MigrationProject(id=2, name='Unaffected project'))
        session.add(main.Source(id=2, name='Unaffected source', s3_bucket='unaffected', destination_bucket='unaffected',
            aws_region='sa-east-1', aws_connection_id=1, migration_project_id=2))
        session.commit()
    ready(cost_model, 40)
    original = context.create
    def fail(connection, current, identity):
        if identity == 1:
            raise ValueError('provider-detail-must-not-be-retained')
        return original(connection, current, identity)
    monkeypatch.setattr(context, 'create', fail)
    enable(cost_model)
    for _ in range(100):
        result = rm.consume(cost_model, batch_size=1)
        assert result['processed']+result['inventory_processed'] <= 1
        with cost_model.connect() as connection:
            done = connection.execute(select(state.documents.c.version).where(state.documents.c.scope_type == 'source',
                state.documents.c.scope_id == 2)).first()
            if done:
                rows = connection.execute(select(state.jobs).where(state.jobs.c.scope_id == 1)).mappings().all()
                assert rows and all(row['phase'] == 'RETRY' and row['error_code'] == 'ValueError' for row in rows)
                assert 'provider-detail' not in str(rows)
                break
    else:
        pytest.fail('Another project was starved by a financial retry')
    assert report(cost_model, identity=2)['waves'] == 0


def test_auxiliary_enqueue_failure_preserves_quantity_generation_and_domain_ack(cost_model, monkeypatch):
    enable(cost_model)
    finish(cost_model, 5)
    with cost_model.connect() as connection:
        generation = units.head(connection, rm.state(connection)['tenant_id'])['active_generation']
    def fail(*_args, **_kwargs):
        raise RuntimeError('private enqueue fault')
    monkeypatch.setattr(state, 'enqueue_sources', fail)
    with cost_model.begin() as connection:
        connection.execute(text('UPDATE objects SET size_bytes=size_bytes+1 WHERE id=1'))
    for _ in range(6):
        rm.consume(cost_model, batch_size=5)
    with cost_model.connect() as connection:
        current = rm.state(connection)
        assert not rm.capture_namespace.pending(connection, current['tenant_id'])
        assert units.head(connection, current['tenant_id'])['active_generation'] == generation
        assert state.head(connection, current['tenant_id'])['error_code'] == 'RuntimeError'
        assert units.quantities(connection, current, 'wave', 1, AT)['metrics']['bytes'] > 0


def test_retirement_is_bounded_restartable_and_never_deletes_current_document(cost_model):
    enable(cost_model)
    finish(cost_model, 5)
    with cost_model.connect() as connection:
        old = dict(connection.execute(select(state.documents).where(state.documents.c.scope_type == 'source')).mappings().one())
    with unit(cost_model) as (connection, current):
        state.enqueue(connection, current, {('source', 1)}, AT)
    finish(cost_model, 1)
    assert report(cost_model)['waves'] == 3
    later = AT+timedelta(seconds=61)
    for _ in range(50):
        with unit(cost_model) as (connection, current):
            used = driver.collect(connection, current, later, 1)
            assert used <= 1
            if not used:
                assert frames.get(connection, current, old['frame_generation']) is None
                assert builds.get(connection, current, old['document_generation']) is None
                break
    else:
        pytest.fail('Retired financial document was not collected')
    assert report(cost_model)['waves'] == 3
    with unit(cost_model) as (connection, current):
        live = dict(connection.execute(select(state.documents).where(state.documents.c.scope_type == 'source')).mappings().one())
        driver._retire(connection, current, live, AT, grace=False)
        assert driver.collect(connection, current, AT, 1) == 1
        row = connection.execute(select(state.retired)).mappings().one()
        assert row['failures'] == 1 and row['error_code'] == 'ValueError'
    assert report(cost_model)['waves'] == 3


def test_quantity_demand_cache_is_isolated_from_private_namespace_in_same_transaction(cost_model):
    from app import console_generation_context
    with cost_model.begin() as connection:
        connection.execute(text('UPDATE runtime_settings SET cost_estimation_enabled=false WHERE id=1'))
    ready(cost_model, 40)
    enable(cost_model)
    with unit(cost_model) as (connection, current):
        assert units.configuration(connection) == 64
        connection.execute(rm.control.insert().values(**dict(current, id=2, tenant_id='private-demand-test')))
        with console_generation_context.candidate():
            assert units.configuration(connection) is None
        assert units.configuration(connection) == 64
        state.configure(connection, current, enabled=False)
        assert units.configuration(connection) is None


@pytest.mark.parametrize('cost_model', ['postgres'], indirect=True)
def test_project_source_page_uses_natural_owner_index_without_scanning_other_projects(cost_model, monkeypatch):
    with cost_model.begin() as connection:
        current = rm.state(connection)
        connection.execute(text('INSERT INTO console_cost_parent_sources(tenant_id,source_id,project_id) '
            'SELECT :tenant,g,CASE WHEN g%2=0 THEN 1 ELSE 2 END FROM generate_series(100,20100) g'),
            {'tenant': current['tenant_id']})
        connection.execute(text('ANALYZE console_cost_parent_sources'))
    queries = []
    def observe(_c, _cu, sql, params, *_):
        if sql.lstrip().lower().startswith('select') and 'from console_cost_parent_sources' in sql.lower():
            queries.append((sql, params))
    def stop(*_args):
        raise RuntimeError('seek observed')
    monkeypatch.setattr(context, 'create', stop)
    event.listen(cost_model, 'before_cursor_execute', observe)
    try:
        with unit(cost_model) as (connection, current):
            with pytest.raises(RuntimeError, match='seek observed'):
                driver._source(connection, current, dict(scope_type='project', scope_id=1, source_cursor=7000))
    finally:
        event.remove(cost_model, 'before_cursor_execute', observe)
    assert len(queries) == 1
    with cost_model.connect() as connection:
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+queries[0][0], queries[0][1]).scalar_one()[0]['Plan']
    def nodes(value):
        return [value]+[child for item in value.get('Plans', []) for child in nodes(item)]
    actual = nodes(plan)
    assert not any(item['Node Type'] in {'Seq Scan', 'Sort', 'Aggregate'} for item in actual)
    assert any(item.get('Index Name') == 'ix_console_cost_parent_project_sources' for item in actual)
    assert sum(item.get('Rows Removed by Filter', 0) for item in actual) == 0


@pytest.mark.parametrize('cost_model', ['postgres'], indirect=True)
def test_reader_keeps_same_manifest_and_parts_across_publication_and_physical_gc(cost_model):
    enable(cost_model)
    finish(cost_model, 5)
    with driver.document_snapshot(cost_model) as (connection, current):
        assert connection.get_isolation_level() == 'REPEATABLE READ'
        first = driver.read_document(connection, current, 'source', 1, limit=1)
        with cost_model.begin() as writer:
            writer.execute(text('UPDATE objects SET size_bytes=size_bytes+1 WHERE id=1'))
        finish(cost_model, 5)
        for _ in range(100):
            with unit(cost_model) as (writer, writer_current):
                if not driver.collect(writer, writer_current, AT+timedelta(seconds=61), 5):
                    break
        else:
            pytest.fail('GC did not finish while a reader kept its MVCC snapshot')
        second = driver.read_document(connection, current, 'source', 1, after_wave_id=1, limit=1)
        assert second['manifest']['document_generation'] == first['manifest']['document_generation']
        assert second['manifest']['version'] == first['manifest']['version']
        assert second['parts'][0]['wave_id'] == 2
    with driver.document_snapshot(cost_model) as (connection, current):
        latest = driver.read_document(connection, current, 'source', 1)
        assert latest['manifest']['version'] > first['manifest']['version']


@pytest.mark.parametrize('scope', ['source', 'project'])
def test_scoped_frame_does_not_retain_unrelated_projects_copy_or_policy_deltas(cost_model, monkeypatch, scope):
    from app import console_cost_wave_frames as wave_frames
    with Session(cost_model) as session:
        session.add(main.MigrationProject(id=2, name='Unrelated project'))
        session.add(main.Source(id=2, name='Unrelated source', s3_bucket='unrelated', destination_bucket='unrelated',
            aws_region='sa-east-1', aws_connection_id=1, migration_project_id=2))
        session.add(main.Wave(id=10, source_id=2, name='Unrelated wave', max_bytes=1000, restore_days=7, restore_tier='BULK'))
        session.flush()
        session.add(main.ObjectRecord(id=100, source_id=2, wave_id=10, object_key='unrelated', size_bytes=10,
            storage_class='STANDARD', state='DISCOVERED'))
        session.commit()
    ready(cost_model, 40)
    enable(cost_model)
    finish(cost_model, 5)
    with unit(cost_model) as (connection, current):
        state.enqueue(connection, current, {(scope, 1)}, AT)
    active = step_until(cost_model, lambda job: job and job['scope_type'] == scope and job['phase'] == 'WAVES')
    with cost_model.begin() as connection:
        connection.execute(text('UPDATE objects SET size_bytes=size_bytes+1 WHERE id=100'))
        connection.execute(text('UPDATE waves SET restore_days=8 WHERE id=10'))
    with monkeypatch.context() as patch:
        patch.setattr(driver, 'guarded_advance', lambda *_args, **_kwargs: 0)
        ready(cost_model, 40)
    with cost_model.connect() as connection:
        current = rm.state(connection)
        frame = frames.get(connection, current, active['frame_generation'])
        assert frame['state'] == 'CAPTURING'
        saved = connection.execute(select(frames.quantities.c.scope_type, frames.quantities.c.scope_id).where(
            frames.quantities.c.generation == active['frame_generation'])).all()
        assert ('wave', 10) not in saved and ('source', 2) not in saved
        assert connection.execute(select(wave_frames.copies).where(wave_frames.copies.c.generation == active['frame_generation'],
            wave_frames.copies.c.wave_id == 10)).first() is None


def test_scoped_source_keeps_quantity_before_image_under_old_reparented_owner(cost_model, monkeypatch):
    from app import console_cost_wave_frames as wave_frames
    with Session(cost_model) as session:
        session.add(main.Source(id=2, name='New owner', s3_bucket='new-owner', destination_bucket='new-owner',
            aws_region='sa-east-1', aws_connection_id=1, migration_project_id=1))
        session.commit()
    ready(cost_model, 40)
    enable(cost_model)
    finish(cost_model, 5)
    with unit(cost_model) as (connection, current):
        state.enqueue(connection, current, {('source', 1)}, AT)
    active = step_until(cost_model, lambda job: job and job['scope_type'] == 'source' and job['phase'] == 'WAVES')
    with cost_model.connect() as connection:
        before = units.quantities(connection, rm.state(connection), 'wave', 1, AT)['metrics']['bytes']
    with cost_model.begin() as connection:
        connection.execute(text('UPDATE waves SET source_id=2 WHERE id=1'))
    with monkeypatch.context() as patch:
        patch.setattr(driver, 'guarded_advance', lambda *_args, **_kwargs: 0)
        ready(cost_model, 40)
        with cost_model.begin() as connection:
            connection.execute(text('UPDATE objects SET size_bytes=size_bytes+100 WHERE id=1'))
        ready(cost_model, 40)
    with unit(cost_model) as (connection, current):
        assert wave_frames.read_frozen(connection, current, active['frame_generation'], 1)['source_id'] == 1
        assert frames.read_frozen(connection, current, active['frame_generation'], 'wave', 1)['metrics']['bytes'] == before


def test_scoped_source_excludes_new_low_id_and_above_frontier_waves(cost_model, monkeypatch):
    with cost_model.begin() as connection:
        connection.execute(text('UPDATE objects SET wave_id=NULL WHERE wave_id=2'))
        connection.execute(text('DELETE FROM waves WHERE id=2'))
    ready(cost_model, 40)
    enable(cost_model)
    finish(cost_model, 5)
    with unit(cost_model) as (connection, current):
        state.enqueue(connection, current, {('source', 1)}, AT)
    step_until(cost_model, lambda job: job and job['scope_type'] == 'source' and job['phase'] == 'WAVES')
    with Session(cost_model) as session:
        session.add_all([main.Wave(id=identity, source_id=1, name=f'Late wave {identity}',
            max_bytes=1000, restore_tier='BULK', restore_days=5) for identity in (2, 4)])
        session.commit()
    with monkeypatch.context() as patch:
        patch.setattr(driver, 'guarded_advance', lambda *_args, **_kwargs: 0)
        ready(cost_model, 40)
    step_until(cost_model, lambda job: job and job['scope_type'] == 'source' and job['phase'] == 'PUBLISH')
    with unit(cost_model) as (connection, current):
        assert driver.advance(connection, current, AT, 1) == 1
    assert [row['wave_id'] for row in report(cost_model)['wave_estimates']] == [1, 3]


def test_disabled_execution_keeps_metadata_deletions_for_resume(cost_model):
    with Session(cost_model) as session:
        session.add(main.Source(id=2, name='Temporary source', s3_bucket='temporary', destination_bucket='temporary',
            aws_region='sa-east-1', aws_connection_id=1, migration_project_id=1))
        session.commit()
    ready(cost_model, 40)
    enable(cost_model)
    finish(cost_model, 5)
    assert report(cost_model, identity=2)['waves'] == 0
    with unit(cost_model) as (connection, current):
        state.configure(connection, current, enabled=False)
    with cost_model.begin() as connection:
        connection.execute(text('DELETE FROM sources WHERE id=2'))
    ready(cost_model, 40)
    with cost_model.connect() as connection:
        current = rm.state(connection)
        assert not driver.work_pending(connection, current, AT)
        assert state.get_job(connection, current['tenant_id'], 'source', 2) is not None
    enable(cost_model)
    finish(cost_model, 5)
    with pytest.raises(rm.ProjectionUnavailable):
        report(cost_model, identity=2)
