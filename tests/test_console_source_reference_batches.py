"""Independent bounded dispatch metrics: no producer accumulator/original I/O."""
from datetime import timedelta
import json

import pytest
from sqlalchemy import event, select, text, update

from app import main, console_read_models as rm
from app import console_source_completion_reference as reference
from app import console_source_reference_batches as batches
from test_console_source_completion_reference import db, original_db, pricing_postgres, AT, row, tick, finish


EXPECTED = dict(samples=3, peak_workers=7, average_workers=4.,
    observed_link_mbps=dict(samples=3, minimum=.11, average=20.19, maximum=40.22))


def samples(engine, tables):
    with engine.begin() as connection:
        # ID and chronological order deliberately differ; same-time ties use ID.
        connection.execute(tables['transfer_dispatch_batches'].insert(), [
            dict(id=10+i, source_id=1, wave_id=8, started_at=AT+timedelta(seconds=5-i),
                worker_target=workers, observed_lane_mbps=link)
            for i, (workers,link) in enumerate([(2, 20.234), (3, .111), (7, 40.222),
                (-1, -3.), (None, None)])])


def state(engine):
    with engine.connect() as connection:
        job = row(engine)
        return batches._read(reference, connection, rm.state(connection), job)


def captured(engine):
    with engine.connect() as connection:
        return reference.captured_batches(connection, rm.state(connection), row(engine))


def test_positive_worker_and_link_samples_are_folded_independently_and_restartable(db):
    engine, tables = db
    samples(engine, tables)
    reference.configure(engine, 1)
    finish(engine, limit=1, until=lambda value:value['phase'] == 'BATCH_STATISTICS')
    tick(engine, limit=1)
    first = state(engine)
    assert first['batches'] == 1 and first['cursor_id'] == 1 and not first['sealed']
    if engine.dialect.name == 'postgresql': engine.dispose()
    assert finish(engine, limit=1)['state'] == 'INPUTS_CAPTURED'
    assert captured(engine) == EXPECTED
    terminal = state(engine)
    assert terminal['batches'] == 6 and terminal['cursor_id'] == 10
    assert terminal['worker_sum'] == 12 and terminal['sealed']
    assert len(reference._json(terminal)) < 1024


def test_null_zero_negative_and_foreign_samples_are_not_positive_evidence(db):
    engine, tables = db
    with engine.begin() as connection:
        connection.execute(tables['transfer_dispatch_batches'].insert(), [
            dict(id=10, source_id=1, started_at=AT, worker_target=-5, observed_lane_mbps=-100.),
            dict(id=11, source_id=1, started_at=AT, worker_target=None, observed_lane_mbps=None),
            dict(id=12, source_id=2, started_at=AT, worker_target=100, observed_lane_mbps=500.)])
    reference.configure(engine, 1)
    finish(engine)
    assert state(engine)['batches'] == 3
    assert captured(engine) == dict(samples=0, peak_workers=0, average_workers=0,
        observed_link_mbps=dict(samples=0, minimum=None, maximum=None, average=None))


def test_no_batches_needs_a_sealed_zero_control_not_absence(db):
    engine, tables = db
    with engine.begin() as connection: connection.execute(tables['transfer_dispatch_batches'].delete())
    reference.configure(engine, 1)
    finish(engine, until=lambda value:value['phase'] == 'BATCH_STATISTICS')
    with pytest.raises(ValueError): captured(engine)
    finish(engine)
    assert state(engine)['batches'] == 0 and state(engine)['sealed']
    assert captured(engine)['observed_link_mbps']['minimum'] is None
    with engine.begin() as connection:
        connection.execute(reference.rows.delete().where(reference.rows.c.entity_type == batches.CONTROL))
    with pytest.raises(ValueError): captured(engine)


def test_paid_fold_does_not_read_live_tables_or_call_producer_or_native(db, monkeypatch):
    from app import console_completion_batch_stats as producer
    engine, tables = db
    samples(engine, tables)
    reference.configure(engine, 1)
    finish(engine, until=lambda value:value['phase'] == 'BATCH_STATISTICS')
    queries = []
    def record(_c, _cu, sql, *_a): queries.append(' '.join(sql.lower().split()))
    def forbidden(*_a, **_k): pytest.fail('Producer/native used as independent statistics oracle')
    event.listen(engine, 'before_cursor_execute', record)
    try:
        with monkeypatch.context() as context:
            context.setattr(producer, 'fold', forbidden)
            context.setattr(producer, 'result', forbidden)
            context.setattr(main, 'source_completion_statistics', forbidden)
            finish(engine, limit=2)
            assert captured(engine) == EXPECTED
    finally: event.remove(engine, 'before_cursor_execute', record)
    assert not any(' from '+kind+' ' in query for query in queries for kind in reference.KINDS)
    assert not any('count(' in query or ' offset ' in query and engine.dialect.name != 'sqlite' for query in queries)
    pages = [query for query in queries if 'order by console_source_completion_reference_rows.at' in query]
    assert pages and all('limit' in query for query in pages)
    with engine.connect() as connection: assert not connection.execute(select(rm.routes)).first()


def test_checkpoint_and_fold_roll_back_together_after_partial_write(db, monkeypatch):
    engine, tables = db
    samples(engine, tables)
    reference.configure(engine, 1)
    finish(engine, until=lambda value:value['phase'] == 'BATCH_STATISTICS')
    before = state(engine)
    write = batches._write
    def fail(*args, **kwargs):
        write(*args, **kwargs)
        raise ValueError('fault after independent statistics write')
    with monkeypatch.context() as context:
        context.setattr(batches, '_write', fail)
        tick(engine, limit=1)
    assert row(engine)['failures'] == 1 and state(engine) == before
    with engine.begin() as connection: connection.execute(update(reference.jobs).values(retry_at=None))
    finish(engine, limit=1)
    assert captured(engine) == EXPECTED


@pytest.mark.parametrize('damage', ['future_protocol', 'cursor', 'null_at', 'bool_sample'])
def test_corrupt_future_or_incoherent_state_is_not_adopted(db, damage):
    engine, _ = db
    reference.configure(engine, 1)
    finish(engine, until=lambda value:value['phase'] == 'BATCH_STATISTICS')
    job = row(engine)
    with engine.begin() as connection:
        current = rm.state(connection)
        kind, identity = (batches.KIND, 1) if damage in {'null_at', 'bool_sample'} else (batches.CONTROL, 1)
        body = reference._stored(connection, current, job, kind, [identity])[identity]
        if damage == 'future_protocol': body['protocol'] = batches.VERSION+1
        elif damage == 'cursor': body['cursor_id'] = 123
        elif damage == 'null_at': body['started_at'] = None
        else: body['worker_target'] = True
        connection.execute(reference.rows.update().where(reference.rows.c.entity_type == kind,
            reference.rows.c.entity_id == identity).values(payload_json=reference._json(body),
            **reference._indexes(body), checksum=reference._checksum(current, job, kind, identity, -1, body)))
    for _ in range(3):
        tick(engine)
        with engine.begin() as connection: connection.execute(update(reference.jobs).values(retry_at=None))
    assert row(engine)['state'] == 'BLOCKED'
    assert row(engine)['phase'] == 'BATCH_STATISTICS'
    if damage == 'future_protocol':
        reference.configure(engine, 1)
        for _ in range(3):
            tick(engine, limit=100)
            with engine.begin() as connection: connection.execute(update(reference.jobs).values(retry_at=None))
        assert row(engine)['state'] == 'BLOCKED'
        with engine.connect() as connection:
            value = connection.scalar(select(reference.rows.c.payload_json).where(
                reference.rows.c.request_id == job['request_id'], reference.rows.c.entity_type == batches.CONTROL))
            assert json.loads(value)['protocol'] == batches.VERSION+1


def test_chronological_and_null_probes_use_natural_postgres_index(db):
    engine, _ = db
    if engine.dialect.name != 'postgresql': pytest.skip('Natural PostgreSQL EXPLAIN only')
    reference.configure(engine, 1)
    finish(engine, until=lambda value:value['phase'] == 'BATCH_STATISTICS')
    job = row(engine)
    with engine.begin() as connection:
        current = rm.state(connection)
        template = reference._stored(connection, current, job, batches.KIND, [1])[1]
        records = []
        for identity in range(1000, 21000):
            body = dict(template, id=identity, started_at=(AT+timedelta(seconds=identity)).isoformat())
            records.append(dict(tenant_id=current['tenant_id'], request_id=job['request_id'],
                entity_type=batches.KIND, entity_id=identity, part_id=-1, protocol=reference.VERSION,
                root_generation=current['generation'], source_id=1, **reference._indexes(body),
                payload_json=reference._json(body),
                checksum=reference._checksum(current, job, batches.KIND, identity, -1, body)))
        connection.execute(reference.rows.insert(), records)
        connection.execute(text('ANALYZE '+reference.rows.name))
    queries = []
    def record(_c, _cu, sql, parameters, *_a):
        if 'ORDER BY console_source_completion_reference_rows.at' in sql or 'console_source_completion_reference_rows.at IS NULL' in sql:
            queries.append((sql, parameters))
    event.listen(engine, 'before_cursor_execute', record)
    try: tick(engine, limit=3)
    finally: event.remove(engine, 'before_cursor_execute', record)
    assert state(engine)['batches'] == 3
    assert len(queries) == 2
    for sql, parameters in queries:
        with engine.connect() as connection:
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, FORMAT JSON) '+sql, parameters).scalar_one()[0]['Plan']
        nodes = []
        def walk(node):
            nodes.append(node)
            for child in node.get('Plans', []): walk(child)
        walk(plan)
        assert plan['Node Type'] == 'Limit'
        assert any(node.get('Index Name') == 'ix_source_reference_chronological' for node in nodes)
        assert not any(node['Node Type'] in {'Seq Scan', 'Sort', 'Aggregate'} for node in nodes)


@pytest.mark.parametrize('change', [dict(protocol=2), dict(protocol=True), dict(sealed=1),
    dict(batches=True), dict(cursor_id=1), dict(worker_samples=1), dict(worker_sum=1),
    dict(peak_workers=1), dict(link_samples=1), dict(link_sum=1.), dict(link_sum=float('inf')),
    dict(link_min=1.), dict(link_sum=0), dict(extra='unknown')])
def test_strict_checkpoint_rejects_incompatible_or_incoherent_values(change):
    body = dict(protocol=1, cursor_at=None, cursor_id=0, sealed=False,
        **dict.fromkeys(batches.COUNTS, 0), link_sum=0., link_min=None, link_max=None)
    body.update(change)
    with pytest.raises(ValueError): batches._state(body)
