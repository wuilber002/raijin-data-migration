"""The report header preserves the legacy DTO without loading its inventory."""

from datetime import datetime, timedelta
import re

import pytest
from sqlalchemy import event, select, text, update
from sqlalchemy.orm import Session

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_read_facts as facts, console_wave_report_header as header
from app import console_report_vectors as vectors
from test_console_cost_adapter import AT, cost_model
from test_console_report_statistics import report_model
from test_console_report_vectors import finish
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import settle


@pytest.fixture
def prepared(report_model):
    with Session(report_model) as session:
        for identity, state in ((1, 'TRANSFERRED'), (2, 'VERIFIED'), (3, 'FAILED')):
            obj = session.get(main.ObjectRecord, identity)
            obj.state, obj.size_bytes = state, 2**54+identity
            obj.transfer_started_at = AT-timedelta(hours=identity)
            obj.transferred_at = AT-timedelta(minutes=identity)
            obj.transfer_elapsed_seconds = identity+.25
        # Integrity is independent of revision and transfer state. Empty
        # non-null errors are failures, not false-ish missing evidence.
        old = session.get(main.ObjectRecord, 5)
        old.integrity_verified_at, old.integrity_error = AT, ''
        old.wave_id = 1
        session.add_all([main.Task(id=90, wave_id=1, kind='POLL_RESTORE', state='FAILED'),
            main.Task(id=91, wave_id=1, kind='TRANSFER_CONTINUOUS', state='READY')])
        session.commit()
    settle(report_model)
    vectors.configure_producer(report_model, enabled=True)
    finish(report_model)
    return report_model


def normalized(value):
    if isinstance(value, datetime):
        return facts.timestamp(value).isoformat()
    if isinstance(value, dict):
        return {key: normalized(item) for key, item in value.items()}
    if isinstance(value, list):
        return [normalized(item) for item in value]
    return value


def compose(engine, identity=1):
    with engine.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view:
        return header.compose(view, identity, AT)


@pytest.mark.parametrize('wave_id', [1, 2, 3])
def test_header_matches_legacy_report_for_mixed_empty_and_old_revision_waves(prepared, wave_id):
    with Session(prepared) as session:
        expected = main.wave_report(wave_id, session)
    actual = compose(prepared, wave_id)
    for field in ('storage_tiers', 'object_states', 'objects', 'bytes', 'restore_requirement', 'summary',
            'integrity', 'restore_timing', 'batch_evidence_polling'):
        assert normalized(actual[field]) == normalized(expected[field]), field
    assert actual['lane_statistics'] == dict(segments=expected['continuous_lane']['dispatches'],
        bytes_transferred=expected['continuous_lane']['bytes_transferred'],
        dispatch_batches=expected['continuous_lane']['dispatch_batches_returned'])
    if wave_id == 1:
        assert actual['objects'] == 4 and actual['bytes'] > 2**54
        assert actual['integrity']['verified'] == actual['integrity']['failed'] == 1
        assert actual['summary']['failed_tasks'] == 1
        assert actual['lane_statistics']['segments'] == 2  # includes zero-byte segment


def test_composition_is_readonly_and_never_loads_inventory_history_or_prices(prepared):
    statements = []
    with prepared.connect() as connection:
        transaction = connection.begin()
        if connection.dialect.name == 'postgresql':
            connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        def capture(_c, _cu, sql, *_a):
            statements.append(' '.join(sql.lower().split()))
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            with panels.building(connection, rm.state(connection)['tenant_id']) as view:
                assert header.compose(view, 1, AT)['objects'] == 4
                assert not view.session.new and not view.session.dirty and not view.session.deleted
        finally:
            event.remove(connection, 'before_cursor_execute', capture)
            transaction.rollback()
    assert statements and all(sql.startswith('select ') for sql in statements)
    assert not any(re.search(r'\b(?:from|join)\s+(?:objects|transfer_queue_items|tasks|restore_attempts|'
        r'transfer_lane_segments|transfer_dispatch_batches|cost_pricing|global_aws_pricing)\b', sql)
        or 'count(' in sql or 'sum(' in sql for sql in statements)


def test_missing_generation_does_not_compute_or_fall_back(prepared, monkeypatch):
    vectors.configure_producer(prepared, enabled=False)
    monkeypatch.setattr(main, 'wave_report', lambda *_a, **_k: pytest.fail('Legacy fallback called'))
    with pytest.raises(rm.ProjectionUnavailable, match='preparação|indisponíveis'):
        compose(prepared)


def test_mismatched_applied_counters_are_unknown_instead_of_a_mixed_header(prepared):
    with prepared.begin() as connection:
        tenant = rm.state(connection)['tenant_id']
        row = connection.execute(select(rm.cells).where(rm.cells.c.tenant_id == tenant,
            rm.cells.c.scope_type == 'wave', rm.cells.c.scope_id == 1,
            rm.cells.c.dimension.like('all:%')).limit(1)).mappings().one()
        import json
        values = json.loads(row['metrics_json']); values['bytes'] += 1
        connection.execute(update(rm.cells).where(rm.cells.c.tenant_id == tenant,
            rm.cells.c.scope_type == 'wave', rm.cells.c.scope_id == 1,
            rm.cells.c.dimension == row['dimension']).values(metrics_json=rm.dumps(values)))
    with pytest.raises(rm.ProjectionUnavailable, match='mesma revisão'):
        compose(prepared)


def test_private_full_serializer_preserves_report_contract_without_inventory_queries(prepared):
    # This is not a public-reader promotion: evidence diagnostics and history
    # pagination still have their own acceptance gate. These attempts have no
    # imported completion report, so no diagnostic inventory join is needed.
    with Session(prepared) as session:
        expected = [main.wave_report(identity, session) for identity in (1, 2, 3)]
    statements = []
    def capture(_c, _cu, sql, *_a):
        statements.append(' '.join(sql.lower().split()))
    event.listen(prepared, 'before_cursor_execute', capture)
    try:
        with prepared.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view:
            actual = [main.wave_report(identity, view.session) for identity in (1, 2, 3)]
            assert not view.session.new and not view.session.dirty and not view.session.deleted
    finally:
        event.remove(prepared, 'before_cursor_execute', capture)
    for item in actual:
        sample = item.pop('object_sample')
        assert sample['total'] == item['objects'] and len(sample['items']) <= 20
        assert sample['reference'] == 'APPLIED_REPORT_SAMPLE'
    assert normalized(actual) == normalized(expected)
    assert not any(re.search(r'\b(?:from|join)\s+transfer_queue_items\b', sql) for sql in statements)
    points = [sql for sql in statements if re.search(r'\bfrom\s+objects\b', sql)]
    assert points and all('where objects.id =' in sql and 'objects.wave_id =' in sql and 'substr(' in sql
        and not any(token in sql for token in ('count(', 'sum(', 'order by', ' offset ')) for sql in points)
    assert 'wave-report' in panels.READERS and 'wave-report' not in panels.FAMILIES


def test_scheduled_reprocessing_does_not_reuse_old_batch_diagnosis(prepared):
    with Session(prepared) as session:
        wave = session.get(main.Wave, 1)
        wave.status, wave.batch_job_id = 'RESTORE_SCHEDULED', None
        attempt = session.get(main.RestoreAttempt, 2)
        attempt.job_id, attempt.failure_summary = 'previous-job', 'Historical evidence'
        session.commit()
        report = main.wave_report(1, session)
        assert report['restore_reprocessing_pending'] and report['restore_diagnosis'] is None
        assert report['restore_attempts'][0]['job_id'] == 'previous-job'


def test_restore_reapproval_header_keeps_operational_diagnosis_and_counts(prepared):
    with prepared.begin() as connection:
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1)
            .values(state='REAPPROVAL_REQUIRED', size_bytes=123))
        connection.execute(update(main.Wave).where(main.Wave.id == 1)
            .values(restore_reapproval_required=True, restore_reapproval_reason='Expired temporary copy',
                restore_reapproval_detected_at=AT))
    settle(prepared)
    with Session(prepared) as session:
        expected = main.wave_report(1, session)
    with prepared.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view:
        actual = main.wave_report(1, view.session)
    assert actual.pop('object_sample')['total'] == expected['objects']
    assert normalized(actual) == normalized(expected)
    assert actual['restore_reapproval']['affected_objects'] == 1
    assert actual['restore_reapproval']['affected_bytes'] == 123
    assert actual['restore_diagnosis']['action_required']
    assert actual['restore_diagnosis']['reasons'][0]['code'] == 'RESTORE_REAPPROVAL_REQUIRED'


@pytest.mark.parametrize('reapproval', [False, True])
@pytest.mark.parametrize('kind,state', [('TRANSFER_CONTINUOUS', 'READY'), ('POLL_RESTORE', 'READY'),
    ('SUBMIT_BATCH_RESTORE', 'RUNNING'), ('POLL_RESTORE', 'SUCCEEDED'), (None, None)])
def test_restore_retry_hint_uses_only_applied_pending_tasks_and_keeps_legacy_predicates(prepared, reapproval, kind, state):
    with Session(prepared) as session:
        wave = session.get(main.Wave, 1)
        wave.batch_job_id = 'existing-batch'
        wave.restore_reapproval_required = reapproval
        wave.restore_reapproval_reason = 'Expired temporary copy' if reapproval else None
        session.get(main.RestoreAttempt, 2).failure_summary = 'Completion evidence not imported'
        # Keep the pre-existing poll FAILED and complete the ordinary task;
        # the explicit matrix below is the only pending work in this wave.
        session.get(main.Task, 91).state = 'SUCCEEDED'
        session.get(main.TransferQueueItem, 1).state = 'REAPPROVAL_REQUIRED'
        if kind:
            session.add(main.Task(id=500, wave_id=1, kind=kind, state=state))
        # Pending work in another wave cannot disable this wave's hint.
        session.add(main.Task(id=501, wave_id=2, kind='POLL_RESTORE', state='READY'))
        session.commit()
    settle(prepared)
    with Session(prepared) as session:
        expected = main.wave_report(1, session)
    queries = []
    with prepared.begin() as connection:
        def record(_c, _cu, sql, *_a):
            queries.append(' '.join(sql.lower().split()))
        event.listen(connection, 'before_cursor_execute', record)
        try:
            with panels.building(connection, rm.state(connection)['tenant_id']) as view:
                actual = main.wave_report(1, view.session)
        finally:
            event.remove(connection, 'before_cursor_execute', record)
    assert actual.pop('object_sample')['total'] == expected['objects']
    assert normalized(actual) == normalized(expected)
    blocking = state in {'READY', 'RUNNING'} and (not reapproval or kind in {'POLL_RESTORE', 'SUBMIT_BATCH_RESTORE'})
    assert actual['restore_diagnosis']['can_retry_evidence'] is (not blocking)
    assert not any(re.search(r'\b(?:from|join)\s+tasks\b', sql) for sql in queries)


def test_retry_hint_advances_only_after_root_applies_pending_task_change(prepared):
    with Session(prepared) as session:
        wave = session.get(main.Wave, 1)
        wave.batch_job_id, wave.restore_reapproval_required = 'existing-batch', True
        session.get(main.TransferQueueItem, 1).state = 'REAPPROVAL_REQUIRED'
        session.add(main.Task(id=500, wave_id=1, kind='POLL_RESTORE', state='SUCCEEDED'))
        session.commit()
    settle(prepared)
    def hint():
        with prepared.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view:
            return main.wave_report(1, view.session)['restore_diagnosis']['can_retry_evidence']
    assert hint() is True
    with prepared.begin() as connection:
        connection.execute(update(main.Task).where(main.Task.id == 500).values(state='READY'))
    assert hint() is True  # No synchronous live-history query to refresh it.
    settle(prepared)
    assert hint() is False


def test_private_report_wave_text_is_explicit_preview_with_full_detail_without_loading_source_blobs(prepared):
    original = 'motivo 😀 ' * 10000
    with prepared.begin() as connection:
        connection.execute(update(main.Wave).where(main.Wave.id == 1).values(
            batch_job_id='existing-batch', restore_reapproval_required=True, restore_reapproval_reason=original))
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1)
            .values(state='REAPPROVAL_REQUIRED'))
        connection.execute(update(main.Source).where(main.Source.id == 1)
            .values(completion_estimate_json='ignored-source-text'*10000))
    settle(prepared)
    with Session(prepared) as session:
        expected = main.wave_report(1, session)
    statements = []
    with prepared.begin() as connection:
        def record(_c, _cu, sql, *_a): statements.append(' '.join(sql.lower().split()))
        event.listen(connection, 'before_cursor_execute', record)
        try:
            with panels.building(connection, rm.state(connection)['tenant_id']) as view:
                actual = main.wave_report(1, view.session)
        finally: event.remove(connection, 'before_cursor_execute', record)
    assert len(expected['restore_reapproval']['reason']) == len(original)
    assert actual['restore_reapproval']['reason'] == original[:2048]
    pages = actual.pop('history_pages')
    assert pages.pop('waves') == dict(next=None, limit=1,
        text_previews={'1': {'restore_reapproval_reason': dict(truncated=True, preview_chars=2048)}})
    assert all(info['next'] is None and info['text_previews'] == {} for info in pages.values())
    assert actual.pop('object_sample')['total'] == expected['objects']
    expected['restore_reapproval']['reason'] = expected['restore_diagnosis']['reasons'][0]['message'] = original[:2048]
    assert normalized(actual) == normalized(expected)
    assert not any('completion_estimate_json' in sql or 'length(' in sql or 'waves.name' in sql for sql in statements)
    wave_reads = [sql for sql in statements if ' from waves ' in sql]
    assert len(wave_reads) == 1 and 'substr(waves.restore_reapproval_reason,' in wave_reads[0]
    with prepared.connect() as connection:
        assert connection.scalar(select(main.Wave.restore_reapproval_reason).where(main.Wave.id == 1)) == original


def test_header_seeks_numeric_ranges_without_materializing_attempt_dimensions_or_caches(prepared, monkeypatch):
    with prepared.begin() as connection:
        tenant = rm.state(connection)['tenant_id']
        connection.execute(rm.cells.insert(), [dict(tenant_id=tenant, scope_type='wave', scope_id=1,
            dimension=f'attempt:{identity}', metrics_json='not-a-packet') for identity in range(1000, 11000)])
        if connection.dialect.name == 'postgresql':
            connection.execute(text('ANALYZE console_read_cells'))
    with prepared.begin() as connection, panels.building(connection, rm.state(connection)['tenant_id']) as view:
        monkeypatch.setattr(view, 'groups', lambda *_a, **_k: pytest.fail('Whole owner dimensions loaded'))
        monkeypatch.setattr(view, 'totals', lambda *_a, **_k: pytest.fail('Whole owner totals loaded'))
        queries = []
        def capture(_c, _cu, sql, parameters, *_a):
            if 'console_read_cells.dimension >=' in sql:
                queries.append((sql, parameters))
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            assert header.compose(view, 1, AT)['objects'] == 4
        finally:
            event.remove(connection, 'before_cursor_execute', capture)
        assert ('wave', 1) not in view.cache
        assert len(queries) == 4
        if connection.dialect.name == 'postgresql':
            def nodes(plan):
                return [plan]+[child for part in plan.get('Plans', []) for child in nodes(part)]
            for sql, parameters in queries:
                plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, parameters).scalar_one()[0]['Plan']
                found = nodes(plan)
                assert not any(item['Node Type'] in {'Seq Scan', 'Sort', 'Aggregate'} for item in found), plan
                assert any('Index' in item['Node Type'] for item in found), plan
                assert all(item.get('Rows Removed by Filter', 0) <= 2 for item in found), plan
                assert plan['Actual Rows'] < 10, plan


def test_excess_header_dimensions_are_explicitly_unknown_not_partially_added(prepared):
    with prepared.begin() as connection:
        tenant = rm.state(connection)['tenant_id']
        connection.execute(rm.cells.insert(), [dict(tenant_id=tenant, scope_type='wave', scope_id=1,
            dimension=f'all:UNKNOWN:CLASS-{identity}', metrics_json='{"objects":1}')
            for identity in range(header.MAX_HEADER_DIMENSIONS+1)])
    with pytest.raises(rm.ProjectionUnavailable, match='envelope'):
        compose(prepared)


def test_invalid_header_cell_is_not_a_known_zero(prepared):
    with prepared.begin() as connection:
        tenant = rm.state(connection)['tenant_id']
        dimension = connection.scalar(select(rm.cells.c.dimension).where(rm.cells.c.tenant_id == tenant,
            rm.cells.c.scope_type == 'wave', rm.cells.c.scope_id == 1, rm.cells.c.dimension.like('all:%')).limit(1))
    for raw in ('[]', '{"objects":true}', '{"objects":1,"bytes":null}', '{"objects":1,"rate":NaN}', 'x'*(header.MAX_CELL_PACKET+1)):
        with prepared.begin() as connection:
            connection.execute(update(rm.cells).where(rm.cells.c.tenant_id == tenant,
                rm.cells.c.scope_type == 'wave', rm.cells.c.scope_id == 1,
                rm.cells.c.dimension == dimension).values(metrics_json=raw))
        with pytest.raises(rm.ProjectionUnavailable, match='indisponíveis'):
            compose(prepared)
