"""Full configuration selections, independent of generated horizon/progress."""
import json
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import event, select, func
from sqlalchemy.exc import DBAPIError

from app import main as m, wave_configurations as configurations
from app import wave_configuration_totals as totals
from test_restored_transfer_priority import session
from test_wave_configurations import inventory, imported, dynamic, exhaust, edit_payload


@pytest.mark.parametrize('bad', [True, -1, '3', None, 1.5])
def test_persisted_page_rejects_invalid_recorded_count_without_inventing_zero(bad):
    config = SimpleNamespace(id=17, mode='import-pipeline', parameters_json=json.dumps({
        totals.KEY: {'objects': bad, 'size_bytes': 0}, 'import_objects': bad}))
    assert totals.persisted_for_page([config])[17] == {
        'objects': None, 'size_bytes': None, 'scope': 'unavailable'}


def test_persisted_page_keeps_proven_empty_selection_distinct_from_unknown():
    empty = SimpleNamespace(id=17, mode='manual', parameters_json=json.dumps({
        totals.KEY: {'objects': 0, 'size_bytes': 0}}))
    unknown = SimpleNamespace(id=18, mode='manual', parameters_json='{}')
    assert totals.persisted_for_page([empty, unknown]) == {
        17: {'objects': 0, 'size_bytes': 0, 'scope': 'selection'},
        18: {'objects': None, 'size_bytes': None, 'scope': 'unavailable'},
    }


def test_persisted_page_candidate_reads_no_inventory_and_keeps_unknown_size(inventory):
    session, source, objects = inventory
    _, recorded = imported(session, source, objects[:3])
    _, legacy = imported(session, source, objects[3:6])
    parameters = json.loads(legacy.parameters_json)
    parameters.pop(totals.KEY)
    legacy.parameters_json = json.dumps(parameters)
    session.flush()

    def no_query(_conn, _cursor, statement, _parameters, _context, _many):
        pytest.fail(f'persisted-only candidate unexpectedly queried: {statement}')

    event.listen(session.bind, 'before_cursor_execute', no_query)
    try:
        result = totals.persisted_for_page([recorded, legacy])
    finally:
        event.remove(session.bind, 'before_cursor_execute', no_query)
    assert result[recorded.id] == {'objects': 3, 'size_bytes': 18, 'scope': 'selection'}
    assert result[legacy.id] == {'objects': 3, 'size_bytes': None, 'scope': 'unavailable'}
    assert totals.KEY not in json.loads(legacy.parameters_json)


def test_persisted_list_avoids_inventory_aggregates_for_legacy_import(inventory):
    session, source, objects = inventory
    _, config = imported(session, source, objects[:3])
    parameters = json.loads(config.parameters_json)
    parameters.pop(totals.KEY)
    parameters.pop('import_objects', None)
    config.parameters_json = json.dumps(parameters)
    session.commit()
    statements = []

    def capture_sql(_conn, _cursor, statement, _parameters, _context, _many):
        sql = ' '.join(statement.lower().split())
        # Express verifies singleton membership with COUNT over two LIMIT 2
        # subqueries. This is not an aggregate over the inventory. Keep
        # rejecting unbounded counts, extra aggregates and payload loads.
        if 'express_preparation_control' in sql and ' as previous_held' in sql:
            assert sql.count('count(') == sql.count('count(*)') == 2
            assert 'sum(' not in sql and 'objects.object_key' not in sql
            assert 'from import_pipeline_items where import_pipeline_items.pipeline_run_id =' in sql
            assert 'from incremental_batch_runs where incremental_batch_runs.job_id =' in sql
            from sqlalchemy.sql import visitors, Select
            queries = visitors.iterate(_context.compiled.statement)
            limits = [q._limit for q in queries if isinstance(q, Select) and q._limit_clause is not None]
            assert limits == [2, 2]
            return
        statements.append(sql)

    event.listen(session.bind, 'before_cursor_execute', capture_sql)
    try:
        result = m.list_wave_configurations(source.id, None, 50, session, persisted_only=True)
    finally:
        event.remove(session.bind, 'before_cursor_execute', capture_sql)
    item = next(item for item in result['items'] if item['id'] == config.id)
    assert item['data_totals'] == {'objects': None, 'size_bytes': None, 'scope': 'unavailable'}
    assert item['parameters']['import_objects'] is None
    assert not any(('objects' in sql or 'import_pipeline_items' in sql) and
                   ('count(' in sql or 'sum(' in sql) for sql in statements)


@pytest.mark.parametrize('persisted_only', [False, True])
def test_configuration_list_prefetches_page_runs_once(inventory, monkeypatch, persisted_only):
    session, source, objects = inventory
    first, _ = imported(session, source, objects[:2])
    second, _ = imported(session, source, objects[2:4])
    source_id, expected = source.id, {first.id, second.id}
    session.commit()
    session.expunge_all()
    seen = []
    original = configurations.describe

    def describe(*args, **kwargs):
        assert 'run' in kwargs
        seen.append(kwargs['run'].id if kwargs['run'] else None)
        return original(*args, **kwargs)

    statements = []
    def capture(_conn, _cursor, statement, _parameters, _context, _many):
        statements.append(statement.lower())

    monkeypatch.setattr(configurations, 'describe', describe)
    event.listen(session.bind, 'before_cursor_execute', capture)
    try:
        result = m.list_wave_configurations(source_id, None, 50, session, persisted_only=persisted_only)
    finally:
        event.remove(session.bind, 'before_cursor_execute', capture)
    assert expected <= set(seen)
    assert expected <= {item['pipeline_run_id'] for item in result['items']}
    full_reads = [sql for sql in statements if sql.lstrip().startswith('select dynamic_pipeline_runs.id, dynamic_pipeline_runs.source_id')]
    assert len(full_reads) == 1


def test_configuration_list_manual_page_does_not_fetch_runs(inventory):
    session, source, _ = inventory
    configs = [m.WaveCreationConfiguration(source_id=source.id, mode='manual', parameters_json='{}')
               for _ in range(3)]
    session.add_all(configs)
    session.commit()
    source_id = source.id
    expected = sorted((config.id for config in configs), reverse=True)
    session.expunge_all()
    statements = []
    def capture(_conn, _cursor, statement, _parameters, _context, _many):
        statements.append(statement.lower())

    event.listen(session.bind, 'before_cursor_execute', capture)
    try:
        first = m.list_wave_configurations(source_id, None, 2, session, persisted_only=True)
        second = m.list_wave_configurations(source_id, first['next_before_id'], 2, session, persisted_only=True)
    finally:
        event.remove(session.bind, 'before_cursor_execute', capture)
    assert [item['id'] for item in first['items'] + second['items']] == expected
    assert first['next_before_id'] == expected[1] and second['next_before_id'] is None
    assert not any('from dynamic_pipeline_runs' in sql for sql in statements)


def test_prefetched_list_keeps_individual_description_semantics(inventory):
    session, source, objects = inventory
    first, _ = imported(session, source, objects[:3])
    second, _ = imported(session, source, objects[3:5])
    first.status = 'COMPLETED'
    second.status = 'NEEDS_ATTENTION'
    session.commit()
    configs = list(session.scalars(select(m.WaveCreationConfiguration)
        .where(m.WaveCreationConfiguration.source_id == source.id)))
    totals = configurations.data_totals.persisted_for_page(configs)
    expected = {config.id: configurations.describe(session, config, source,
        totals=totals[config.id], persisted_only=True) for config in configs}
    result = m.list_wave_configurations(source.id, None, 50, session, persisted_only=True)
    assert {item['id']: item for item in result['items']} == expected


def test_deferred_editability_does_not_probe_inventory_or_claim_unavailable(inventory, monkeypatch):
    session, source, objects = inventory
    run, config = imported(session, source, objects[:3])
    def unexpected(*_args):
        pytest.fail('deferred description must not check remaining inventory')
    monkeypatch.setattr(configurations, 'remaining', unexpected)
    result = configurations.describe(session, config, source,
        totals={'objects': None, 'size_bytes': None, 'scope': 'unavailable'},
        wave_count=0, run=run, defer_editability=True)
    assert result['can_edit'] is None
    assert result['read_only_reason'] == 'Editability has not been checked'
    run.status = 'COMPLETED'
    result = configurations.describe(session, config, source,
        totals={'objects': None, 'size_bytes': None, 'scope': 'unavailable'},
        wave_count=0, run=run, defer_editability=True)
    assert result['can_edit'] is False
    assert result['read_only_reason'] == 'All waves have already been created'


def test_persisted_list_reuses_recorded_total_for_missing_import_count(inventory):
    session, source, objects = inventory
    _, config = imported(session, source, objects[:3])
    parameters = json.loads(config.parameters_json)
    parameters.pop('import_objects', None)
    config.parameters_json = json.dumps(parameters)
    session.commit()
    result = m.list_wave_configurations(source.id, None, 50, session, persisted_only=True)
    item = next(item for item in result['items'] if item['id'] == config.id)
    assert item['data_totals'] == {'objects': 3, 'size_bytes': 18, 'scope': 'selection'}
    assert item['parameters']['import_objects'] == 3
    assert 'import_objects' not in json.loads(config.parameters_json)


def test_page_wave_counts_match_individual_counts_with_bounded_queries(inventory):
    session, source, objects = inventory
    run, imported_config = imported(session, source, objects[:3])
    run.status = 'COMPLETED'
    session.commit()
    m.create_wave(source.id, m.WaveCreate(name='manual-count', max_bytes=20,
        restore_days=4, restore_tier='BULK'), session)
    configs = list(session.scalars(select(m.WaveCreationConfiguration)
        .where(m.WaveCreationConfiguration.source_id == source.id)))
    expected = {config.id: configurations.describe(session, config, source)['wave_count'] for config in configs}
    manual = next(config for config in configs if config.mode == 'manual')
    assert expected[imported_config.id] > 0 and expected[manual.id] == 1
    statements, run_queries = [], []

    def capture_sql(_conn, _cursor, statement, _parameters, _context, _many):
        if 'count(' in statement.lower() and 'waves' in statement.lower():
            statements.append(statement)
        if 'from dynamic_pipeline_runs' in statement.lower():
            run_queries.append(statement)

    event.listen(session.bind, 'before_cursor_execute', capture_sql)
    try:
        assert configurations.page_wave_counts(session, configs) == expected
    finally:
        event.remove(session.bind, 'before_cursor_execute', capture_sql)
    assert len(statements) == 2
    assert len(run_queries) == 1


def test_page_wave_counts_query_count_does_not_grow_with_page(inventory):
    session, source, _objects = inventory
    configs = [m.WaveCreationConfiguration(source_id=source.id, mode='manual', parameters_json='{}')
               for _ in range(100)]
    session.add_all(configs)
    session.flush()
    session.add_all([m.Wave(source_id=source.id, name=f'count-{config.id}', max_bytes=10,
        restore_days=1, restore_tier='BULK', creation_configuration_id=config.id) for config in configs])
    session.flush()
    statements = []

    def capture_sql(_conn, _cursor, statement, _parameters, _context, _many):
        statements.append(statement)

    event.listen(session.bind, 'before_cursor_execute', capture_sql)
    try:
        counts = configurations.page_wave_counts(session, configs)
    finally:
        event.remove(session.bind, 'before_cursor_execute', capture_sql)
    assert len(counts) == 100 and set(counts.values()) == {1}
    assert len(statements) == 1


def test_import_snapshot_includes_unmaterialized_files_and_survives_edits_and_completion(inventory):
    session, source, objects = inventory
    run, config = imported(session, source, objects[:6])
    assert session.scalar(select(m.ImportPipelineItem.id).where(
        m.ImportPipelineItem.pipeline_run_id == run.id, m.ImportPipelineItem.wave_id.is_(None)).limit(1))
    data = configurations.describe(session, config, source)["data_totals"]
    assert data == {"objects": 6, "size_bytes": 36, "scope": "selection"}
    assert totals.KEY not in configurations.describe(session, config, source)["initial_parameters"]
    configurations.edit(session, source.id, config.id, edit_payload(config))
    exhaust(session, run)
    objects[0].size_bytes = 9999
    session.commit()
    assert configurations.describe(session, config, source)["data_totals"] == data


def test_queued_import_and_legacy_membership_count_all_files_not_just_waves(inventory):
    session, source, objects = inventory
    imported(session, source, objects[:6])
    run, config = imported(session, source, objects[6:9])
    parameters = json.loads(config.parameters_json)
    parameters.pop(totals.KEY)
    config.parameters_json = json.dumps(parameters)
    session.commit()
    description = configurations.describe(session, config, source)
    assert description["wave_count"] == 0 and description["status"] == "QUEUED"
    assert description["data_totals"] == {"objects": 3, "size_bytes": 18, "scope": "selection"}
    assert totals.KEY not in json.loads(config.parameters_json), "GET must not write a backfill"


def test_normal_selection_includes_own_waves_and_all_still_eligible_objects(inventory):
    session, source, objects = inventory
    run, config = dynamic(session, source)
    m.materialize_dynamic_pipeline_horizon(session, m.runtime_settings(session), run)
    session.commit()
    initial = configurations.describe(session, config, source)
    assert initial["data_totals"]["objects"] is None, "Never present horizon size as configuration total"
    data = totals.calculate(session, source.id, config.id)
    assert (data["objects"], data["size_bytes"], data["scope"]) == (12, 72, "selection")
    revision = config.revision
    exhaust(session, run)
    assert configurations.describe(session, config, source)["data_totals"] == {
        "objects": 12, "size_bytes": 72, "scope": "selection"}
    assert config.revision == revision


def test_open_total_splits_aggregates_without_double_counting_rediscovery(inventory):
    session, source, objects = inventory
    run, config = dynamic(session, source)
    m.materialize_dynamic_pipeline_horizon(session, m.runtime_settings(session), run)
    session.flush()
    member = session.scalar(select(m.ObjectRecord).where(m.ObjectRecord.wave_id.is_not(None))
        .execution_options(populate_existing=True).limit(1))
    assert member is not None
    member.state = m.ObjectState.DISCOVERED
    session.commit()
    statements = []
    def capture(_conn, _cursor, sql, *_args):
        if 'sum(objects.size_bytes)' in sql:
            statements.append(sql)
    event.listen(session.bind, 'before_cursor_execute', capture)
    try:
        result = totals.calculate(session, source.id, config.id)
    finally:
        event.remove(session.bind, 'before_cursor_execute', capture)
    assert (result['objects'], result['size_bytes']) == (12, 72)
    assert len(statements) == 1 and 'UNION ALL' in statements[0]
    assert statements[0].count('sum(objects.size_bytes)') == 2


def test_normal_selection_respects_prefix_class_and_other_import_reservations(inventory):
    session, source, objects = inventory
    imported(session, source, [objects[1]])
    objects[10].storage_class = "STANDARD"
    session.commit()
    result = m.create_dynamic_waves(source.id, m.DynamicWaveCreate(max_bytes=10,
        restore_days=4, restore_tier="BULK", prefix="object-1", storage_class="DEEP_ARCHIVE"), session)
    run = session.get(m.DynamicPipelineRun, result["pipeline_run_id"])
    config = configurations.configuration_for_run(session, run)
    data = totals.calculate(session, source.id, config.id)
    assert (data["objects"], data["size_bytes"]) == (1, 6), "Only object-11 is eligible"


def test_new_and_removed_imports_invalidate_only_open_normal_totals(inventory):
    session, source, objects = inventory
    _, normal = dynamic(session, source)
    assert totals.calculate(session, source.id, normal.id)["objects"] == 12
    _, queued_import = imported(session, source, objects[:3])
    assert totals.KEY not in json.loads(normal.parameters_json)
    assert totals.calculate(session, source.id, normal.id)["objects"] == 9
    configurations.remove(session, source.id, queued_import.id, queued_import.revision)
    session.commit()
    assert totals.KEY not in json.loads(normal.parameters_json)
    assert totals.calculate(session, source.id, normal.id)["objects"] == 12
    assert normal.revision == 1


@pytest.mark.parametrize("mode", ["manual", "automatic", "prefix", "priority-import"])
def test_finite_modes_capture_totals_without_later_inventory_queries(inventory, mode):
    session, source, objects = inventory
    if mode == "manual":
        response = m.create_wave(source.id, m.WaveCreate(name="one", max_bytes=20,
            restore_days=4, restore_tier="BULK"), session)
    elif mode in {"automatic", "prefix"}:
        response = m.create_automatic_waves(source.id, m.AutomaticWaveCreate(max_bytes=20,
            restore_days=4, restore_tier="BULK", prefix="object-1" if mode == "prefix" else ""), session)
    else:
        response = m.create_prioritized_import_waves(source.id, m.PrioritizedWaveImport(
            content=f"s3://{source.s3_bucket}/{objects[0].object_key}", max_bytes=20,
            restore_days=4, restore_tier="BULK"), session)
    config = session.scalar(select(m.WaveCreationConfiguration))

    def no_inventory(_conn, _cursor, statement, _parameters, _context, _many):
        assert "objects" not in statement.lower() and "import_pipeline_items" not in statement.lower()

    event.listen(session.bind, "before_cursor_execute", no_inventory)
    try:
        data = totals.for_page(session, [config])[config.id]
    finally:
        event.remove(session.bind, "before_cursor_execute", no_inventory)
    assert data["objects"] == response["objects"]
    assert data["size_bytes"] == response["bytes"]
    parameters = json.loads(config.parameters_json)
    parameters.pop(totals.KEY)
    config.parameters_json = json.dumps(parameters)
    session.commit()
    assert totals.for_page(session, [config])[config.id] == data, "Legacy finite configurations use their own waves only"


def test_legacy_import_with_moved_membership_does_not_invent_zero_size(inventory):
    session, source, objects = inventory
    run, config = imported(session, source, objects[:5])
    parameters = json.loads(config.parameters_json)
    parameters.pop(totals.KEY)
    parameters["import_objects"] = 999
    config.parameters_json = json.dumps(parameters)
    session.commit()
    data = totals.for_page(session, [config])[config.id]
    assert data["objects"] == 999 and data["size_bytes"] is None
    with pytest.raises(HTTPException) as error:
        totals.calculate(session, source.id, config.id)
    assert error.value.status_code == 409
    assert totals.KEY not in json.loads(config.parameters_json)


def test_totals_cannot_be_calculated_through_another_source(inventory):
    session, source, objects = inventory
    _, config = imported(session, source, objects[:5])
    foreign = m.Source(name="foreign", s3_bucket="foreign", aws_region="us-east-1", destination_bucket="foreign")
    session.add(foreign)
    session.commit()
    with pytest.raises(HTTPException) as error:
        totals.calculate(session, foreign.id, config.id)
    assert error.value.status_code == 404


def test_failed_aggregate_waits_for_new_request(inventory, monkeypatch):
    session, source, _ = inventory
    _, config = dynamic(session, source)
    session.commit()
    identity = source.id, config.id
    m.calculate_wave_configuration_totals(*identity, session)
    def fail(*args, **kwargs):
        raise HTTPException(503, "timeout")
    monkeypatch.setattr(totals, "calculate", fail)
    totals.advance(session.bind)
    with pytest.raises(HTTPException) as error:
        totals.request_total(session, *identity)
    assert error.value.status_code == 503
    assert session.scalar(select(totals.jobs.c.failed))


def test_requests_coalesce_and_publish_without_inventory_on_http_path(inventory):
    session, source, _ = inventory
    _, config = dynamic(session, source)
    session.commit()
    identity = source.id, config.id
    def check(_conn, _cursor, sql, *_args):
        assert 'FROM objects' not in sql
    event.listen(session.bind, 'before_cursor_execute', check)
    try:
        for _ in range(2):
            assert m.calculate_wave_configuration_totals(*identity, session)['scope'] == 'pending'
        assert session.scalar(select(func.count()).select_from(totals.jobs)) == 1
    finally:
        event.remove(session.bind, 'before_cursor_execute', check)
    session.rollback()
    totals.advance(session.bind)
    session.expire_all()
    assert m.calculate_wave_configuration_totals(*identity, session)['objects'] == 12
    assert not session.scalar(select(func.count()).select_from(totals.jobs))


def test_count_timeout_rolls_back_the_snapshot_and_preserves_parameters(inventory, monkeypatch):
    session, source, _ = inventory
    _, config = dynamic(session, source)
    original = config.parameters_json
    execute = session.execute

    class Timeout(Exception):
        sqlstate = '57014'

    def timed_out(query, *args, **kwargs):
        sql = str(query)
        if 'coalesce(sum(objects.size_bytes)' in sql and 'FROM objects' in sql:
            raise DBAPIError(sql, {}, Timeout())
        return execute(query, *args, **kwargs)

    monkeypatch.setattr(session, 'execute', timed_out)
    with pytest.raises(HTTPException) as error:
        totals.calculate(session, source.id, config.id)
    assert error.value.status_code == 503
    assert config.parameters_json == original
    assert session.scalar(select(m.Source.id).where(m.Source.id == source.id)) == source.id


@pytest.mark.parametrize('session', ['postgres'], indirect=True)
def test_dynamic_configuration_waits_for_a_slot_without_loading_objects(inventory):
    from sqlalchemy.orm import Session
    session, source, _ = inventory
    run, config = dynamic(session, source)
    run.status = 'SCHEDULED'
    session.commit()
    source_id, config_id = source.id, config.id
    session.expunge_all()
    def reject_inventory(_session, entity):
        assert not isinstance(entity, m.ObjectRecord)
    event.listen(session, 'loaded_as_persistent', reject_inventory)
    def read():
        return m.list_wave_configurations(source_id, None, 50, session, managed_read=True,
                                          persisted_only=True, incremental_first=True)
    with Session(session.bind) as first, Session(session.bind) as second:
        assert m.console_read_admission.try_admit(first, 'operations', 1)
        assert m.console_read_admission.try_admit(second, 'operations', 2)
        assert read().status_code == 202
        session.rollback()
        first.rollback()
        assert read()['items'][0]['id'] == config_id
        session.rollback()


@pytest.mark.parametrize('session', ['postgres'], indirect=True)
def test_only_one_uncached_total_calculation_can_run_in_postgres(inventory):
    session, source, _ = inventory
    _, config = dynamic(session, source)
    with session.bind.begin() as other:
        other.execute(select(func.pg_advisory_xact_lock(0x5241494A494E544F)))
        with pytest.raises(HTTPException) as error:
            totals.calculate(session, source.id, config.id)
        assert error.value.status_code == 409
        assert totals.KEY not in json.loads(config.parameters_json)
        session.rollback()
    result = totals.calculate(session, source.id, config.id)
    assert result['objects'] == 12 and result['size_bytes'] == 72
