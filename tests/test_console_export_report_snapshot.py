"""Explicit private coordinator tests; not evidence of Root/public activation."""
from datetime import timedelta
import json
import time

import pytest
from sqlalchemy import delete, event, func, select, text

from app import console_export_report_snapshot as snapshot
from app import console_export_report_values as values
from app import console_export_inputs as inputs, console_export_jobs as jobs, console_read_models as rm
from test_console_export_report_values import native, unit, applied, AT
from test_cost_pricing_reads_postgres import pricing_postgres

IDENTITY = 'b'*32


def fact(identity, *, kind='waves', source=11, wave=None, **fields):
    return dict(tenant_id='native-values', entity_type=kind, entity_id=identity, source_id=source,
        wave_id=wave, attempted=False, pending=False, scheduled=False, expiry_accounted=True,
        **{name: fields.get(name) for name in rm.facts.TIMES})


def cell(wave, dimension, **metrics):
    return dict(tenant_id='native-values', scope_type='wave', scope_id=wave,
        dimension=dimension, metrics_json=rm.dumps(metrics))


@pytest.fixture
def captured(native):
    snapshot.metadata.create_all(native.engine)
    with native.engine.begin() as connection:
        connection.execute(rm.facts.checkpoint.insert(), [dict(tenant_id='native-values',
            entity_type=kind, cursor_id=0, done=True) for kind in ('waves', 'objects', 'transfer_lane_segments')])
        for wave, source in [(47, 11), (73, 22)]:
            connection.execute(rm.ledger.insert().values(tenant_id='native-values', entity_type='waves',
                entity_id=wave, payload_json=rm.dumps(applied('waves', wave, source_id=source, name=f'wave-{wave}'))))
        connection.execute(rm.facts.facts.insert(), [fact(31), fact(47), fact(73, source=22),
            fact(301, kind='objects', wave=31, requested_at=AT-timedelta(days=2), restored_at=AT-timedelta(days=1)),
            fact(302, kind='transfer_lane_segments', wave=31, started_at=AT-timedelta(seconds=30), completed_at=AT)])
        connection.execute(rm.cells.insert(), [cell(31, 'all:DISCOVERED:STANDARD', objects=2, bytes=20),
            cell(47, 'all:TRANSFERRED:STANDARD', objects=3, bytes=30, transferred_objects=3, transferred_bytes=30)])
    return native


def start(native, *, input_limit=10*1024**2):
    with unit(native) as (connection, current, budget):
        return snapshot.start(connection, current, IDENTITY, 11, budget, input_limit=input_limit, tenant_id='logical-owner')


def frame(native):
    with native.engine.connect() as connection:
        return snapshot._frame(connection, IDENTITY)


def finish(native, *, limit=2):
    for _ in range(250):
        if frame(native)['state'] != 'CAPTURING':
            break
        with unit(native) as (connection, current, budget):
            snapshot.advance(connection, current, IDENTITY, budget, limit=limit)
    assert frame(native)['state'] == 'SEALED'
    with native.engine.connect() as connection:
        return [json.loads(body) for body in connection.scalars(select(snapshot.rows.c.body)
            .where(snapshot.rows.c.input_id == IDENTITY).order_by(snapshot.rows.c.ordinal))]


def bump(connection, current):
    connection.execute(rm.control.update().where(rm.control.c.id == 1).values(version=current['version']+1,
        updated_at=AT+timedelta(seconds=current['version'])))


def test_large_report_captures_derived_values_without_whole_json_or_domain_reads(captured):
    statements = []
    def observe(_c, _cur, statement, *_args): statements.append(statement.lower())
    event.listen(captured.engine, 'before_cursor_execute', observe)
    try:
        initial = start(captured)
        result = finish(captured)
    finally:
        event.remove(captured.engine, 'before_cursor_execute', observe)
    assert initial['wave_frontier'] == 73 and initial['root_version'] == 17
    assert [row[1] for row in result] == [31, 47]
    assert result[0][4:9] == [2, 20, 0, 0, 0]
    assert result[1][4:9] == [3, 30, 3, 30, 0]
    assert result[0][14] == 30
    assert not any(token in sql for sql in statements for token in (
        'from objects ', 'from waves ', 'from sources ', 'sum(', 'count(', ' like ', 'raw_body'))
    assert frame(captured)['row_count'] == 2
    with captured.engine.connect() as connection:
        assert connection.scalar(select(snapshot.control.c.input_id)) is None


def test_one_snapshot_is_retained_across_cell_changes_new_absence_and_timing_revisions(captured):
    start(captured)
    with unit(captured) as (connection, current, budget):
        changes = {('objects', 301): dict(w=31, s=11)}
        deltas = {('wave', 31, 'all:DISCOVERED:STANDARD'): {}, ('wave', 31, 'all:FAILED:STANDARD'): {}}
        snapshot.observe(connection, current, changes, {('objects', 301): dict(w=31, s=11)}, deltas, budget)
        connection.execute(delete(rm.cells).where(rm.cells.c.scope_id == 31))
        connection.execute(rm.cells.insert().values(**cell(31, 'all:FAILED:STANDARD', objects=10, bytes=100, failed_objects=10)))
        connection.execute(rm.facts.facts.update().where(rm.facts.facts.c.entity_type == 'objects').values(
            requested_at=AT, restored_at=AT))
        bump(connection, current)
    # A second change must not overwrite either the old value OR absent image.
    with unit(captured) as (connection, current, budget):
        snapshot.observe(connection, current, changes, {}, deltas, budget)
        connection.execute(rm.cells.update().where(rm.cells.c.scope_id == 31).values(metrics_json=rm.dumps(dict(objects=50, bytes=500))))
        bump(connection, current)
    result = finish(captured)
    assert result[0][4:9] == [2, 20, 0, 0, 0]
    assert result[0][9] == str(AT-timedelta(days=2))
    assert result[0][12] == 86400
    with captured.engine.connect() as connection:
        assert connection.scalar(select(snapshot.cells.c.body).where(snapshot.cells.c.dimension == 'all:FAILED:STANDARD')) is None
        assert connection.scalar(select(func.count()).select_from(snapshot.cells)) == 2


def test_late_low_and_high_waves_are_excluded_and_deleted_original_wave_remains(captured):
    start(captured)
    with unit(captured) as (connection, current, budget):
        after = {('waves', 7): applied('waves', 7), ('waves', 100): applied('waves', 100), ('waves', 47): None}
        before = {('waves', 47): applied('waves', 47, name='wave-47')}
        snapshot.observe(connection, current, after, before, {('wave', 47, 'all:TRANSFERRED:STANDARD'): {}}, budget)
        connection.execute(delete(rm.ledger).where(rm.ledger.c.entity_type == 'waves', rm.ledger.c.entity_id == 47))
        connection.execute(delete(rm.facts.facts).where(rm.facts.facts.c.entity_type == 'waves', rm.facts.facts.c.entity_id == 47))
        connection.execute(delete(rm.cells).where(rm.cells.c.scope_id == 47))
        for wave in (7, 100):
            connection.execute(rm.ledger.insert().values(tenant_id='native-values', entity_type='waves', entity_id=wave,
                payload_json=rm.dumps(after['waves', wave])))
            connection.execute(rm.facts.facts.insert().values(**fact(wave)))
        bump(connection, current)
    result = finish(captured)
    assert [row[1] for row in result] == [31, 47]
    assert result[1][4:9] == [3, 30, 3, 30, 0]


def test_reparent_in_and_out_preserves_source_membership_and_frozen_source_name(captured):
    original = start(captured)['source_json']
    with unit(captured) as (connection, current, budget):
        after = {('waves', 31): applied('waves', 31, source_id=22), ('waves', 73): applied('waves', 73, source_id=11)}
        before = {('waves', 31): applied('waves', 31), ('waves', 73): applied('waves', 73, source_id=22, name='wave-73')}
        snapshot.observe(connection, current, after, before, {}, budget)
        for (kind, wave), payload in after.items():
            connection.execute(rm.ledger.update().where(rm.ledger.c.entity_type == kind, rm.ledger.c.entity_id == wave)
                .values(payload_json=rm.dumps(payload)))
            connection.execute(rm.facts.facts.update().where(rm.facts.facts.c.entity_type == kind, rm.facts.facts.c.entity_id == wave)
                .values(source_id=payload['s']))
        connection.execute(rm.ledger.update().where(rm.ledger.c.entity_type == 'sources').values(
            payload_json=rm.dumps(applied('sources', 11, name='renamed-later'))))
        bump(connection, current)
    result = finish(captured)
    assert [row[1] for row in result] == [31, 47]
    assert all(row[0] == json.loads(original)['name'] for row in result)


def test_only_one_capture_is_active_but_sealed_inputs_do_not_block_another(captured):
    start(captured)
    with unit(captured) as (connection, current, budget):
        with pytest.raises(inputs.Deferred, match='CAPTURE_BUSY'):
            snapshot.start(connection, current, 'c'*32, 11, budget, input_limit=10*1024**2, tenant_id='logical-owner')
    finish(captured)
    with unit(captured) as (connection, current, budget):
        other = snapshot.start(connection, current, 'c'*32, 11, budget, input_limit=10*1024**2, tenant_id='logical-owner')
        assert other['state'] == 'CAPTURING'


@pytest.mark.parametrize('failure', ['budget', 'quota'])
def test_capture_admission_failure_aborts_only_private_work_and_retains_quota(captured, failure):
    start(captured, input_limit=snapshot.FRAME_BYTES if failure == 'quota' else 10*1024**2)
    with unit(captured, entities=1 if failure == 'budget' else 1000) as (connection, current, budget):
        snapshot.observe(connection, current, {('objects', 301): dict(w=31, s=11)}, {},
            {('wave', 31, 'all:DISCOVERED:STANDARD'): {}}, budget)
        # The domain/Root write may still commit after private savepoint rollback.
        bump(connection, current)
    assert frame(captured)['state'] == 'ABORTED'
    assert frame(captured)['used_bytes'] == snapshot.FRAME_BYTES
    assert frame(captured)['row_count'] == 0
    with captured.engine.connect() as connection:
        assert rm.state(connection)['version'] == 18
        assert connection.scalar(select(snapshot.control.c.input_id)) is None
        assert connection.scalar(select(func.count()).select_from(snapshot.waves)) == 0


def test_failed_advance_rolls_back_cursor_and_copies_then_can_resume(captured):
    start(captured)
    previous = frame(captured)
    with unit(captured, bytes=200000) as (connection, current, budget):
        with pytest.raises(inputs.Deferred):
            snapshot.advance(connection, current, IDENTITY, budget)
    assert frame(captured) == previous
    assert len(finish(captured)) == 2


def test_wrong_generation_is_never_sealed_under_the_new_root(captured):
    start(captured)
    with captured.engine.begin() as connection:
        connection.execute(rm.control.update().values(generation='f'*32))
    with unit(captured) as (connection, current, budget):
        with pytest.raises(jobs.Unavailable, match='ROOT_CHANGED'):
            snapshot.advance(connection, current, IDENTITY, budget)
    assert frame(captured)['state'] == 'CAPTURING'
    with unit(captured, entities=1) as (connection, current, budget):
        aborted = snapshot.abort(connection, current, IDENTITY, budget, reason='EXPORT_REPORT_ROOT_CHANGED')
        assert aborted['state'] == 'ABORTED' and aborted['used_bytes'] == snapshot.FRAME_BYTES
    with captured.engine.connect() as connection:
        assert connection.scalar(select(snapshot.control.c.input_id)) is None


def test_paid_cell_cursors_pass_irrelevant_dimensions_including_unicode(captured):
    with captured.engine.begin() as connection:
        connection.execute(rm.cells.insert(), [cell(31, f'attempt:{index:04d}:é測試', objects=1)
            for index in range(17)])
    start(captured)
    result = finish(captured, limit=3)
    assert result[0][4:9] == [2, 20, 0, 0, 0]


def test_exact_totals_beyond_bigint_survive_durable_folds_and_native_rows(captured):
    with captured.engine.begin() as connection:
        connection.execute(rm.cells.update().where(rm.cells.c.scope_id == 31).values(
            metrics_json=rm.dumps(dict(objects=2**63, bytes=2**100))))
    start(captured)
    result = finish(captured)
    assert result[0][4:6] == [2**63, 2**100]
    with unit(captured) as (connection, _current, budget):
        read = snapshot.read_rows(connection, IDENTITY, budget, limit=1)
        assert read['rows'][0][4:6] == [2**63, 2**100]


def test_sealed_reader_resumes_with_chain_after_root_switch_without_domain_access(captured):
    start(captured)
    expected = finish(captured)
    with captured.engine.begin() as connection:
        connection.execute(rm.control.update().values(tenant_id='replacement-namespace', generation='f'*32))
        connection.execute(delete(rm.ledger))
        connection.execute(delete(rm.cells))
        connection.execute(delete(rm.facts.facts))
    with unit(captured) as (connection, _current, budget):
        point = snapshot.point(connection, IDENTITY)
        first = snapshot.read_rows(connection, IDENTITY, budget, limit=1)
        assert not first['complete'] and first['after'] == 1
    with unit(captured) as (connection, _current, budget):
        second = snapshot.read_rows(connection, IDENTITY, budget, after=first['after'], chain=first['chain'], limit=1)
        assert second['complete'] and second['after'] == 2
    assert first['rows']+second['rows'] == expected
    assert point['tenant_id'] == 'logical-owner' and point['root_namespace'] == 'native-values'
    assert point['rows'] == 2 and point['root_version'] == 17


@pytest.mark.parametrize('corruption', ['missing', 'body', 'chain', 'eof'])
def test_sealed_reader_detects_corruption_not_a_successful_truncated_input(captured, corruption):
    start(captured)
    finish(captured)
    with captured.engine.begin() as connection:
        condition = snapshot.rows.c.ordinal == 1
        if corruption == 'missing':
            connection.execute(delete(snapshot.rows).where(condition))
        elif corruption == 'body':
            connection.execute(snapshot.rows.update().where(condition).values(body='[]'))
        elif corruption == 'chain':
            connection.execute(snapshot.rows.update().where(condition).values(chain='a'*64))
        else:
            connection.execute(snapshot.frames.update().values(chain='a'*64))
    with unit(captured) as (connection, _current, budget):
        with pytest.raises(jobs.Unavailable, match='(MISSING|INTEGRITY|CHAIN)'):
            snapshot.read_rows(connection, IDENTITY, budget)


def test_empty_membership_requires_real_eof_and_preserves_empty_report(captured):
    with captured.engine.begin() as connection:
        connection.execute(delete(rm.facts.facts).where(rm.facts.facts.c.entity_type == 'waves'))
        connection.execute(delete(rm.ledger).where(rm.ledger.c.entity_type == 'waves'))
    start(captured)
    assert finish(captured) == []
    with unit(captured) as (connection, _current, budget):
        result = snapshot.read_rows(connection, IDENTITY, budget, limit=1)
        assert result['complete'] and result['rows'] == [] and result['after'] == 0


def test_foreign_object_traffic_does_not_consume_source_input_quota(captured):
    initial = start(captured)
    with unit(captured) as (connection, current, budget):
        snapshot.observe(connection, current, {('objects', 900): dict(w=73, s=22)}, {},
            {('wave', 73, 'all:DISCOVERED:STANDARD'): {}}, budget)
    assert frame(captured)['used_bytes'] == initial['used_bytes']
    with captured.engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(snapshot.waves)) == 0
    assert len(finish(captured)) == 2


def test_concurrent_capture_cannot_replace_the_single_active_root_owner(captured):
    if captured.backend != 'postgresql':
        pytest.skip('SQLite has no advisory locks; PostgreSQL exercises actual contention')
    with unit(captured) as (first, current, budget):
        snapshot.start(first, current, IDENTITY, 11, budget, input_limit=10*1024**2, tenant_id='logical-owner')
        with rm.projection_transaction(captured.engine) as second:
            deadline = time.monotonic()+5
            second.info['console_projection_budget'] = (second.get_transaction(), deadline)
            other_budget = inputs.Budget(100, inputs.MAX_UNIT_BYTES, deadline)
            with pytest.raises(inputs.Deferred, match='ROOT_BUSY'):
                snapshot.start(second, current, 'c'*32, 11, other_budget,
                    input_limit=10*1024**2, tenant_id='logical-owner')
    with captured.engine.connect() as connection:
        assert connection.scalar(select(snapshot.control.c.input_id)) == IDENTITY
        assert connection.scalar(select(func.count()).select_from(snapshot.frames)) == 1


def test_one_entity_units_make_durable_progress_without_unbounded_batch_growth(captured):
    with unit(captured, entities=1) as (connection, current, budget):
        snapshot.start(connection, current, IDENTITY, 11, budget, input_limit=10*1024**2, tenant_id='logical-owner')
        assert budget.used_entities == 1
    for _ in range(30):
        with unit(captured, entities=1) as (connection, current, budget):
            result = snapshot.advance(connection, current, IDENTITY, budget)
            assert budget.used_entities == 1
            if result['state'] == 'SEALED':
                break
    else:
        pytest.fail('One-entity native capture did not converge')
    after, chain, seen = 0, None, []
    for _ in range(3):
        with unit(captured, entities=1) as (connection, _current, budget):
            result = snapshot.read_rows(connection, IDENTITY, budget, after=after, chain=chain)
            assert budget.used_entities == 1
        seen += result['rows']
        after, chain = result['after'], result['chain']
        if result['complete']:
            break
    assert result['complete'] and [row[1] for row in seen] == [31, 47]


def test_real_sql_failure_in_before_image_rolls_back_private_writes_not_root(captured, monkeypatch):
    start(captured)
    original = snapshot._freeze_wave
    def failing(connection, *args, **kwargs):
        original(connection, *args, **kwargs)
        # A real PostgreSQL/SQLite error AFTER a before-image was inserted.
        connection.execute(text('SELECT missing_snapshot_column FROM console_export_report_capture'))
    monkeypatch.setattr(snapshot, '_freeze_wave', failing)
    with unit(captured) as (connection, current, budget):
        snapshot.observe(connection, current, {('objects', 301): dict(w=31, s=11)}, {}, {}, budget)
        bump(connection, current)
    result = frame(captured)
    assert result['state'] == 'ABORTED' and result['error_code'] == 'EXPORT_REPORT_CAPTURE_DATABASE_FAILED'
    assert result['used_bytes'] == snapshot.FRAME_BYTES
    with captured.engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(snapshot.waves)) == 0
        assert rm.state(connection)['version'] == 18


def test_abort_never_changes_a_sealed_certificate_or_releases_its_inputs(captured):
    start(captured)
    finish(captured)
    previous = frame(captured)
    with unit(captured) as (connection, current, budget):
        snapshot.abort(connection, current, IDENTITY, budget, reason='EXPORT_REPORT_JOB_CANCELLED')
    assert frame(captured) == previous


def test_paginated_eof_probes_physical_extra_rows_not_only_declared_count(captured):
    start(captured)
    finish(captured)
    with captured.engine.begin() as connection:
        connection.execute(snapshot.rows.insert().values(input_id=IDENTITY, ordinal=2, wave_id=99,
            body='[]', sha256='a'*64, chain='b'*64))
    with unit(captured, entities=1) as (connection, _current, budget):
        first = snapshot.read_rows(connection, IDENTITY, budget)
        assert not first['complete']
    with unit(captured, entities=1) as (connection, _current, budget):
        with pytest.raises(jobs.Unavailable, match='EOF_INTEGRITY'):
            snapshot.read_rows(connection, IDENTITY, budget, after=first['after'], chain=first['chain'])


@pytest.mark.parametrize('coverage', ['missing', 'unfinished'])
def test_missing_or_incomplete_sparse_fact_coverage_never_becomes_a_zero_report(captured, coverage):
    with captured.engine.begin() as connection:
        condition = rm.facts.checkpoint.c.entity_type == 'waves'
        if coverage == 'missing':
            connection.execute(delete(rm.facts.checkpoint).where(condition))
        else:
            connection.execute(rm.facts.checkpoint.update().where(condition).values(done=False))
    with pytest.raises(inputs.Deferred, match='FACTS_PREPARING'):
        start(captured)
    with captured.engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(snapshot.frames)) == 0
