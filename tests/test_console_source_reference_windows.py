"""Independent original-journal geometry, without producer kernels as oracle."""
from datetime import timedelta
import json

import pytest
from sqlalchemy import event, select, text, update

from app import console_read_models as rm
from app import console_source_completion_reference as reference
from app import console_source_reference_windows as windows
from test_console_source_completion_reference import db, original_db, pricing_postgres, AT, row, tick, finish


def geometry(engine):
    with engine.connect() as connection:
        current = rm.state(connection)
        job = reference._decode(reference._row(connection, current, 1), current)
        return reference.captured_windows(connection, current, job)


def test_independent_original_geometry_uses_foreign_dependencies_and_service_fallback(db):
    engine, _ = db
    reference.configure(engine, 1)
    assert finish(engine)['state'] == 'INPUTS_CAPTURED'
    value = geometry(engine)
    expected = value['restore_expected']
    assert expected['active_seconds'] == 48*3600 and expected['windows'] == 1
    actual = value['restore_actual']
    assert actual['active_seconds'] == 0 and actual['windows'] == 1
    assert actual['completed_at'] == (AT+timedelta(microseconds=123456)).isoformat()
    # The local segment joins a FOREIGN queue and object; its missing end is
    # recovered from that foreign object's recorded elapsed time (NULL here),
    # then the owning wave's terminal timestamp, equal to its start: discarded.
    assert value['transfer_actual']['windows'] == 0
    assert not row(engine)['reference'].get('original_fence_complete')


def test_restore_union_keeps_fractional_totals_planned_fallbacks_and_own_wave_membership(db):
    engine, tables = db
    with engine.begin() as connection:
        for wave in [dict(id=9, source_id=1, restore_tier='STANDARD',
                planned_restore_at=AT+timedelta(seconds=200000), predicted_restore_complete_seconds=2.5),
                dict(id=10, source_id=1, restore_tier='OTHER', predicted_restore_complete_seconds=-3),
                dict(id=11, source_id=1, restore_tier=None),
                dict(id=20, source_id=2, restore_tier='BULK', planned_restore_at=AT+timedelta(seconds=500000))]:
            connection.execute(tables['waves'].insert().values(**wave))
        for obj in [dict(id=7, source_id=2, wave_id=9, is_current_revision=False,
                restore_requested_at=AT+timedelta(seconds=4.5), restored_at=AT+timedelta(seconds=6.1)),
                dict(id=8, source_id=1, wave_id=10, is_current_revision=False,
                restore_requested_at=AT+timedelta(seconds=10), restored_at=AT+timedelta(seconds=9))]:
            connection.execute(tables['objects'].insert().values(**obj))
        connection.execute(tables['transfer_lane_segments'].insert().values(id=20, source_id=1,
            wave_id=20, queue_item_id=11, started_at=None, bytes_transferred=0))
    reference.configure(engine, 1)
    finish(engine, limit=1)
    result = geometry(engine)
    assert result['restore_expected']['active_seconds'] == 172802
    assert result['restore_expected']['windows'] == 2
    assert result['restore_expected']['idle_seconds'] == 27200
    assert result['restore_actual']['active_seconds'] == 1
    assert result['restore_actual']['idle_seconds'] == 4
    assert result['restore_actual']['windows'] == 2


def add_intervals(engine, tables):
    # Native joins must use the segment's wave, not its queue's wave. They
    # accept foreign owners, missing optional objects and tied segment starts.
    with engine.begin() as connection:
        connection.execute(update(tables['objects']).where(tables['objects'].c.id == 4)
            .values(transfer_elapsed_seconds=1.75))
        for item in [dict(id=20, source_id=2, wave_id=8, object_id=None, attempts=0),
                     dict(id=21, source_id=2, wave_id=8, object_id=99, attempts=1)]:
            connection.execute(tables['transfer_queue_items'].insert().values(**item))
        connection.execute(tables['waves'].insert().values(id=20, source_id=2, restore_tier='STANDARD',
            planned_restore_at=AT, predicted_restore_complete_seconds=0,
            transfer_observed_completed_at=AT+timedelta(seconds=10.6)))
        for identity, queue, wave, start, end in [
            (10, 11, 8, 2, 2.75), (11, 11, 8, 2, 2.25),
            (12, 11, 8, 4, 4.4), (13, 11, 8, 5, 5.4),
            (14, 20, 20, 10, None), (15, 21, 20, 10.2, 10.2),
            (16, 99, 8, 0, 100), (17, 11, 99, 0, 100),
            (18, 11, 8, None, 30), (19, 11, 8, 25, 24),
        ]:
            connection.execute(tables['transfer_lane_segments'].insert().values(id=identity,
                source_id=1, queue_item_id=queue, wave_id=wave,
                started_at=AT+timedelta(seconds=start) if start is not None else None,
                completed_at=AT+timedelta(seconds=end) if end is not None else None,
                bytes_transferred=0))


def test_durable_union_preserves_fractional_accumulation_recovers_end_and_never_counts_foreign_segments(db):
    engine, tables = db
    add_intervals(engine, tables)
    reference.configure(engine, 1)
    finish(engine, limit=1, until=lambda item:item['phase'] == 'FOLD_WINDOWS' and item['kind_index'] == 2)
    tick(engine, limit=1)
    if engine.dialect.name == 'postgresql': engine.dispose()
    assert finish(engine, limit=1)['state'] == 'INPUTS_CAPTURED'
    result = geometry(engine)['transfer_actual']
    # [0,1.75], [2,2.75], [4,4.4], [5,5.4], [10,10.6], [25,26.75]
    # Durations are truncated once, not per interval or per paid page.
    assert result['active_seconds'] == 5
    assert result['idle_seconds'] == 21
    assert result['windows'] == 6 and result['intervals'] == 8
    assert result['completed_at'] == (AT+timedelta(seconds=26.75)).isoformat()
    captured = row(engine)
    with engine.connect() as connection:
        gaps = list(connection.scalars(select(reference.rows.c.payload_json).where(
            reference.rows.c.request_id == captured['request_id'], reference.rows.c.entity_type == windows.GAPS)
            .order_by(reference.rows.c.entity_id)))
        assert len(gaps) == 5
        assert json.loads(gaps[0]) == dict(started_at=(AT+timedelta(seconds=1.75)).isoformat(),
            completed_at=(AT+timedelta(seconds=2)).isoformat())
        assert not connection.execute(select(rm.routes)).first()


def test_original_window_units_do_not_read_original_tables_or_reuse_producer_kernel(db, monkeypatch):
    from app import console_completion_windows as producer
    engine, tables = db
    add_intervals(engine, tables)
    reference.configure(engine, 1)
    finish(engine, until=lambda item:item['phase'] == 'WAVE_WINDOWS')
    queries = []
    def capture(_c, _cu, statement, *_a): queries.append(' '.join(statement.lower().split()))
    event.listen(engine, 'before_cursor_execute', capture)
    def forbidden(*_a, **_k): pytest.fail('Producer union used as reference')
    try:
        with monkeypatch.context() as context:
            for name in ('empty', 'advance', 'seal', 'result'): context.setattr(producer, name, forbidden)
            finish(engine, limit=1, until=lambda item:item['phase'] == 'TEXTS')
            assert geometry(engine)['transfer_actual']['windows'] == 6
    finally: event.remove(engine, 'before_cursor_execute', capture)
    assert not any(' from '+kind+' ' in sql for sql in queries for kind in reference.KINDS)
    assert not any('count(' in sql or ' offset ' in sql and engine.dialect.name != 'sqlite' for sql in queries)
    ordered = [sql for sql in queries if 'order by console_source_completion_reference_rows.at' in sql]
    assert ordered and all('limit' in sql for sql in ordered)


def test_union_checkpoint_and_gap_writes_rollback_together_then_resume(db, monkeypatch):
    engine, tables = db
    add_intervals(engine, tables)
    reference.configure(engine, 1)
    finish(engine, limit=1, until=lambda item:item['phase'] == 'FOLD_WINDOWS' and item['kind_index'] == 2)
    tick(engine, limit=1)
    before = row(engine)
    save = reference._save
    def fail_after_state(connection, current, job, **values):
        if values.get('phase') == 'FOLD_WINDOWS': raise ValueError('injected after fold/gap writes')
        return save(connection, current, job, **values)
    with monkeypatch.context() as context:
        context.setattr(reference, '_save', fail_after_state)
        tick(engine, limit=1)
    assert row(engine)['failures'] == 1
    with engine.connect() as connection:
        values = reference._stored(connection, rm.state(connection), before, windows.FOLDS[2], [1])[1]
        assert values['accepted'] == 1
        assert not connection.execute(select(reference.rows.c.entity_id).where(
            reference.rows.c.request_id == before['request_id'], reference.rows.c.entity_type == windows.GAPS)).first()
    with engine.begin() as connection: connection.execute(update(reference.jobs).values(retry_at=None))
    assert finish(engine, limit=1)['state'] == 'INPUTS_CAPTURED'
    assert geometry(engine)['transfer_actual']['windows'] == 6


@pytest.mark.parametrize('tamper', ['missing', 'body', 'index'])
def test_captured_window_state_rejects_corruption_and_absence_without_fallback(db, tamper):
    engine, _ = db
    reference.configure(engine, 1)
    finish(engine)
    with engine.begin() as connection:
        query = reference.rows.c.entity_type == windows.FOLDS[0]
        if tamper == 'missing': connection.execute(reference.rows.delete().where(query))
        elif tamper == 'body': connection.execute(reference.rows.update().where(query).values(payload_json='{}'))
        else: connection.execute(reference.rows.update().where(query).values(owner_source_id=999))
    with pytest.raises(ValueError): geometry(engine)


def test_old_request_cleanup_preserves_future_nested_window_protocol(db):
    engine, _ = db
    reference.configure(engine, 1)
    finish(engine)
    previous = row(engine)
    with engine.begin() as connection:
        current = rm.state(connection)
        body = reference._stored(connection, current, previous, windows.FOLDS[0], [1])[1]
        body['protocol'] = windows.VERSION+1
        connection.execute(reference.rows.update().where(reference.rows.c.entity_type == windows.FOLDS[0]).values(
            payload_json=reference._json(body), checksum=reference._checksum(current, previous, windows.FOLDS[0], 1, -1, body)))
    reference.configure(engine, 1)
    for _ in range(3):
        tick(engine, limit=100)
        with engine.begin() as connection: connection.execute(update(reference.jobs).values(retry_at=None))
    assert row(engine)['state'] == 'BLOCKED'
    with engine.connect() as connection:
        body = connection.scalar(select(reference.rows.c.payload_json).where(
            reference.rows.c.request_id == previous['request_id'], reference.rows.c.entity_type == windows.FOLDS[0]))
        assert json.loads(body)['protocol'] == windows.VERSION+1


def test_chronological_reference_page_uses_natural_postgres_index(db):
    engine, _ = db
    if engine.dialect.name != 'postgresql': pytest.skip('Natural PostgreSQL EXPLAIN only')
    reference.configure(engine, 1)
    finish(engine, until=lambda item:item['phase'] == 'FOLD_WINDOWS' and item['kind_index'] == 2)
    captured = row(engine)
    records = []
    with engine.begin() as connection:
        current = rm.state(connection)
        for identity in range(100, 10100):
            start = AT+timedelta(seconds=identity)
            body = dict(started_at=start.isoformat(), completed_at=(start+timedelta(seconds=1)).isoformat())
            records.append(dict(tenant_id=current['tenant_id'], request_id=captured['request_id'],
                entity_type=windows.INTERVALS[2], entity_id=identity, part_id=-1,
                protocol=reference.VERSION, root_generation=current['generation'], source_id=1,
                **reference._indexes(body), payload_json=reference._json(body),
                checksum=reference._checksum(current, captured, windows.INTERVALS[2], identity, -1, body)))
        connection.execute(reference.rows.insert(), records)
        connection.execute(text('ANALYZE '+reference.rows.name))
    queries = []
    def capture(_c, _cu, statement, parameters, *_a):
        if 'ORDER BY console_source_completion_reference_rows.at' in statement:
            queries.append((statement, parameters))
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        tick(engine, limit=5)
        tick(engine, limit=5)  # exercise both initial and keyset continuation
    finally: event.remove(engine, 'before_cursor_execute', capture)
    assert len(queries) == 2
    for sql, parameters in queries:
        with engine.connect() as connection:
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, FORMAT JSON) '+sql, parameters).scalar_one()[0]['Plan']
        nodes = []
        def walk(node):
            nodes.append(node)
            for child in node.get('Plans', []): walk(child)
        walk(plan)
        assert plan['Node Type'] == 'Limit' and plan['Actual Rows'] == 5
        assert any(node.get('Index Name') == 'ix_source_reference_chronological' for node in nodes)
        assert not any(node['Node Type'] in {'Seq Scan', 'Sort', 'Aggregate'} for node in nodes)


@pytest.mark.parametrize('change', [dict(protocol=2), dict(sealed=1), dict(cursor_id=True),
    dict(active_seconds=float('nan')), dict(idle_seconds=-1), dict(accepted=1),
    dict(cursor_at=AT.isoformat()), dict(extra='unknown')])
def test_independent_checkpoint_rejects_future_or_incoherent_contract(change):
    value = windows._empty()
    value.update(change)
    with pytest.raises(ValueError): windows._state(value)
