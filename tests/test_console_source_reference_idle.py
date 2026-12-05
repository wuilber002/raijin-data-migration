"""Independent idle reference: foreign links, full text, order and restart."""
from datetime import timedelta
import json

import pytest
from sqlalchemy import event, select, text, update

from app import main, console_read_models as rm
from app import console_source_completion_reference as reference
from app import console_source_reference_idle as idle
from test_console_source_completion_reference import db, original_db, pricing_postgres, AT, row, tick, finish


EXPECTED = dict(initial_restore_wait_seconds=3, awaiting_restore_seconds=3,
    dispatch_or_lease_seconds=3, worker_unavailable_seconds=3,
    throttle_retry_seconds=3, capacity_limited_seconds=6, unknown_seconds=0)


def setup_lane(engine, tables):
    with engine.begin() as connection:
        connection.execute(update(tables['transfer_queue_items']).where(tables['transfer_queue_items'].c.id == 10)
            .values(available_at=AT-timedelta(seconds=3)))
        # Actual work uses a FOREIGN queue. The foreign-owner segment already
        # in the fixture uses OWN queue10 at second20: this is the sole proof
        # of pending local work, and must not enter the actual-work union.
        for identity in range(7):
            start = AT+timedelta(seconds=4*identity)
            connection.execute(tables['transfer_lane_segments'].insert().values(id=100+identity,
                source_id=1, queue_item_id=11, wave_id=8, started_at=start,
                completed_at=start+timedelta(seconds=1), bytes_transferred=1))
        for identity, values in enumerate([
            dict(worker_target=0, autoscale_reason='retry also present'),
            dict(worker_target=4, autoscale_reason='x'*(idle.originals.PART_CHARS-2)+'RETRY'),
            dict(worker_target=4, autoscale_reason='marginal', host_capacity_reason='gain'),
            dict(worker_target=4, autoscale_reason='re', host_capacity_reason='try', host_capacity_factor=0.),
            dict(worker_target=4, host_capacity_factor=.5),
            dict(worker_target=4, autoscale_reason='throttled but no pending item'),
        ]):
            connection.execute(tables['transfer_dispatch_batches'].insert().values(id=10+identity,
                source_id=1, wave_id=8, started_at=AT+timedelta(seconds=4*(identity+1)), **values))


def captured(engine):
    with engine.connect() as connection:
        current = rm.state(connection)
        job = reference._decode(reference._row(connection, current, 1), current)
        return reference.captured_idle(connection, current, job)


def test_independent_categories_use_foreign_pending_links_full_text_and_native_priority(db):
    engine, tables = db
    setup_lane(engine, tables)
    reference.configure(engine, 1)
    assert finish(engine)['state'] == 'INPUTS_CAPTURED'
    assert captured(engine) == EXPECTED
    with engine.connect() as connection:
        current, job = rm.state(connection), row(engine)
        retry = reference._stored(connection, current, job, idle.REASONS, [11])[11]
        joined = reference._stored(connection, current, job, idle.REASONS, [12])[12]
        split = reference._stored(connection, current, job, idle.REASONS, [13])[13]
        assert retry['throttle'] and retry['complete']
        assert joined['capacity'] and not joined['throttle']
        assert not split['throttle'] and not split['capacity']
        assert not connection.execute(select(rm.routes)).first()


def test_keywords_cross_part_boundaries_and_resume_without_an_unbounded_buffer(db):
    engine, tables = db
    setup_lane(engine, tables)
    reference.configure(engine, 1)
    finish(engine, limit=1, until=lambda value:value['phase'] == 'IDLE_REASONS'
        and value['cursor_id'] == 10 and value['kind_index'] == 1)
    with engine.connect() as connection:
        current = rm.state(connection)
        state = reference._stored(connection, current, row(engine), idle.REASONS, [11])[11]
        assert state['field'] == 0 and state['offset'] == idle.originals.PART_CHARS
        assert len(state['tail']) <= 12 and state['tail'].endswith('re')
        assert not state['throttle']
    if engine.dialect.name == 'postgresql': engine.dispose()
    assert finish(engine, limit=1)['state'] == 'INPUTS_CAPTURED'
    assert captured(engine) == EXPECTED


def test_idle_units_read_only_bounded_journal_pages_and_do_not_call_native_or_producer(db, monkeypatch):
    from app import console_completion_resolve as producer
    engine, tables = db
    setup_lane(engine, tables)
    reference.configure(engine, 1)
    finish(engine, until=lambda value:value['phase'] == 'IDLE_QUEUES')
    queries = []
    def record(_c, _cu, sql, *_a): queries.append(' '.join(sql.lower().split()))
    def forbidden(*_a, **_k): pytest.fail('Native/producer classification used as reference')
    event.listen(engine, 'before_cursor_execute', record)
    try:
        with monkeypatch.context() as context:
            context.setattr(main, '_completion_lane_idle_breakdown', forbidden)
            context.setattr(producer, 'idle_kind', forbidden)
            assert finish(engine, limit=2)['state'] == 'INPUTS_CAPTURED'
            assert captured(engine) == EXPECTED
    finally: event.remove(engine, 'before_cursor_execute', record)
    assert not any(' from '+kind+' ' in sql for sql in queries for kind in reference.KINDS)
    assert not any('count(' in sql for sql in queries)
    probes = [sql for sql in queries if 'order by console_source_completion_reference_rows.at' in sql]
    assert probes and all('limit' in sql for sql in probes)


def test_gap_counter_and_cursor_roll_back_together_then_resume(db, monkeypatch):
    engine, tables = db
    setup_lane(engine, tables)
    reference.configure(engine, 1)
    finish(engine, until=lambda value:value['phase'] == 'IDLE_GAPS')
    tick(engine, limit=1)
    before = row(engine)
    save = reference._save
    def fault(connection, current, job, **values):
        if values.get('phase') in {'IDLE_GAPS', 'DONE'}: raise ValueError('after idle counters before cursor')
        return save(connection, current, job, **values)
    with monkeypatch.context() as context:
        context.setattr(reference, '_save', fault)
        tick(engine, limit=1)
    failed = row(engine)
    assert failed['failures'] == 1 and failed['cursor_id'] == before['cursor_id']
    with engine.connect() as connection:
        state = reference._stored(connection, rm.state(connection), before, idle.CONTROL, [1])[1]
        assert state['totals']['worker_unavailable_seconds'] == 3
        assert state['totals']['throttle_retry_seconds'] == 0
    with engine.begin() as connection: connection.execute(update(reference.jobs).values(retry_at=None))
    finish(engine)
    assert captured(engine) == EXPECTED


@pytest.mark.parametrize('scenario', ['null_availability', 'no_future_batch', 'no_batches'])
def test_missing_availability_or_scheduler_decisions_do_not_invent_a_cause(db, scenario):
    engine, tables = db
    setup_lane(engine, tables)
    expected = dict(EXPECTED)
    with engine.begin() as connection:
        if scenario == 'null_availability':
            connection.execute(update(tables['transfer_queue_items']).where(tables['transfer_queue_items'].c.id == 10)
                .values(available_at=None))
            expected = dict.fromkeys(idle.CATEGORIES, 0); expected['awaiting_restore_seconds'] = 18
        elif scenario == 'no_future_batch':
            connection.execute(tables['transfer_dispatch_batches'].delete().where(tables['transfer_dispatch_batches'].c.id == 15))
            connection.execute(update(tables['transfer_lane_segments']).where(tables['transfer_lane_segments'].c.id == 2)
                .values(started_at=AT+timedelta(seconds=100)))
            expected.update(dispatch_or_lease_seconds=6, awaiting_restore_seconds=0)
        else:
            connection.execute(tables['transfer_dispatch_batches'].delete())
            expected = dict.fromkeys(idle.CATEGORIES, 0)
            expected.update(initial_restore_wait_seconds=3, dispatch_or_lease_seconds=15, awaiting_restore_seconds=3)
    reference.configure(engine, 1)
    finish(engine)
    assert captured(engine) == expected


def test_classification_truncates_each_gap_not_the_combined_union_idle(db):
    from test_console_source_reference_windows import add_intervals
    engine, tables = db
    add_intervals(engine, tables)
    reference.configure(engine, 1)
    finish(engine)
    expected = dict.fromkeys(idle.CATEGORIES, 0)
    expected.update(dispatch_or_lease_seconds=5, awaiting_restore_seconds=14)
    assert captured(engine) == expected
    with engine.connect() as connection:
        assert reference.captured_windows(connection, rm.state(connection), row(engine))['transfer_actual']['idle_seconds'] == 21
    assert sum(expected.values()) == 19


@pytest.mark.parametrize('damage', ['missing_part', 'truncated_valid_checksum'])
def test_missing_original_tail_blocks_without_reading_live_text_or_advancing_checkpoint(db, damage):
    engine, tables = db
    setup_lane(engine, tables)
    reference.configure(engine, 1)
    finish(engine, until=lambda value:value['phase'] == 'IDLE_REASONS'
        and value['cursor_id'] == 10 and value['kind_index'] == 1)
    previous = row(engine)
    with engine.begin() as connection:
        current = rm.state(connection)
        condition = ((reference.rows.c.entity_type == 'text/autoscale_reason')
            & (reference.rows.c.entity_id == 11) & (reference.rows.c.part_id == idle.originals.PART_CHARS))
        if damage == 'missing_part': connection.execute(reference.rows.delete().where(condition))
        else:
            body = reference.captured_text(connection, current, previous, 11, 'autoscale_reason', idle.originals.PART_CHARS)
            body['body'] = body['body'][:-1]
            connection.execute(reference.rows.update().where(condition).values(payload_json=reference._json(body),
                checksum=reference._checksum(current, previous, 'text/autoscale_reason', 11, idle.originals.PART_CHARS, body)))
    queries = []
    def record(_c, _cu, sql, *_a): queries.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', record)
    try:
        for _ in range(3):
            tick(engine)
            with engine.begin() as connection: connection.execute(update(reference.jobs).values(retry_at=None))
    finally: event.remove(engine, 'before_cursor_execute', record)
    assert row(engine)['state'] == 'BLOCKED' and row(engine)['cursor_id'] == previous['cursor_id']
    assert not any(' from transfer_dispatch_batches ' in sql for sql in queries)
    with engine.connect() as connection:
        state = reference._stored(connection, rm.state(connection), previous, idle.REASONS, [11])[11]
        assert state['offset'] == idle.originals.PART_CHARS and not state['throttle']


@pytest.mark.parametrize('tamper', ['missing', 'checksum', 'indexes'])
def test_empty_geometry_is_zero_only_with_a_valid_sealed_idle_checkpoint(db, tamper):
    engine, _ = db
    reference.configure(engine, 1)
    finish(engine)
    assert captured(engine) == dict.fromkeys(idle.CATEGORIES, 0)
    with engine.begin() as connection:
        condition = reference.rows.c.entity_type == idle.CONTROL
        if tamper == 'missing': connection.execute(reference.rows.delete().where(condition))
        elif tamper == 'checksum': connection.execute(reference.rows.update().where(condition).values(payload_json='{}'))
        else: connection.execute(reference.rows.update().where(condition).values(owner_source_id=999))
    with pytest.raises(ValueError): captured(engine)


def test_future_nested_idle_protocol_is_preserved_during_recapture_cleanup(db):
    engine, _ = db
    reference.configure(engine, 1)
    finish(engine)
    previous = row(engine)
    with engine.begin() as connection:
        current = rm.state(connection)
        state = reference._stored(connection, current, previous, idle.CONTROL, [1])[1]
        state['protocol'] = idle.VERSION+1
        connection.execute(reference.rows.update().where(reference.rows.c.entity_type == idle.CONTROL).values(
            payload_json=reference._json(state),
            checksum=reference._checksum(current, previous, idle.CONTROL, 1, -1, state)))
    reference.configure(engine, 1)
    for _ in range(3):
        tick(engine, limit=100)
        with engine.begin() as connection: connection.execute(update(reference.jobs).values(retry_at=None))
    assert row(engine)['state'] == 'BLOCKED'
    with engine.connect() as connection:
        body = connection.scalar(select(reference.rows.c.payload_json).where(
            reference.rows.c.request_id == previous['request_id'], reference.rows.c.entity_type == idle.CONTROL))
        assert json.loads(body)['protocol'] == idle.VERSION+1


def test_real_pending_and_batch_probes_use_natural_postgres_index(db):
    engine, tables = db
    if engine.dialect.name != 'postgresql': pytest.skip('Natural PostgreSQL EXPLAIN only')
    setup_lane(engine, tables)
    reference.configure(engine, 1)
    finish(engine, until=lambda value:value['phase'] == 'IDLE_GAPS')
    job = row(engine)
    with engine.begin() as connection:
        current = rm.state(connection)
        records = []
        def append(kind, identity, body):
            records.append(dict(tenant_id=current['tenant_id'], request_id=job['request_id'],
                entity_type=kind, entity_id=identity, part_id=-1, protocol=reference.VERSION,
                root_generation=current['generation'], source_id=1, **reference._indexes(body),
                payload_json=reference._json(body), checksum=reference._checksum(current, job, kind, identity, -1, body)))
        maximum = (AT+timedelta(seconds=20000)).isoformat()
        for identity in range(1000, 11000):
            append(idle.QUEUES, identity, dict(protocol=1, observed_at=(AT+timedelta(seconds=identity)).isoformat(),
                max_started_at=maximum, prefix_max_at=maximum, prefix_ready=True))
        for identity in range(2000, 12000):
            body = dict.fromkeys(('id', *idle.originals.FIELDS['transfer_dispatch_batches'],
                *(field+'_bytes' for field in idle.originals.TEXT_FIELDS)))
            body.update(id=identity, source_id=1, wave_id=8, started_at=(AT+timedelta(seconds=identity)).isoformat(),
                worker_target=4, host_capacity_factor=1.)
            append('transfer_dispatch_batches', identity, body)
        append(idle.REASONS, 7001, dict(protocol=1, field=3, offset=0, field_bytes=0, tail='',
            has_text=False, throttle=False, capacity=False, complete=True))
        connection.execute(reference.rows.insert(), records)
        connection.execute(text('ANALYZE '+reference.rows.name))
    queries = []
    def record(_c, _cu, sql, parameters, *_a):
        if 'ORDER BY console_source_completion_reference_rows.at' in sql: queries.append((sql, parameters))
    event.listen(engine, 'before_cursor_execute', record)
    try:
        with engine.connect() as connection:
            assert idle._category(reference, connection, rm.state(connection), job,
                AT+timedelta(seconds=7000), AT+timedelta(seconds=7001)) == 'dispatch_or_lease_seconds'
    finally: event.remove(engine, 'before_cursor_execute', record)
    assert len(queries) == 2
    for sql, parameters in queries:
        with engine.connect() as connection:
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, FORMAT JSON) '+sql, parameters).scalar_one()[0]['Plan']
        nodes = []
        def walk(node):
            nodes.append(node)
            for child in node.get('Plans', []): walk(child)
        walk(plan)
        assert plan['Node Type'] == 'Limit' and plan['Actual Rows'] == 1
        assert any(node.get('Index Name') == 'ix_source_reference_chronological' for node in nodes)
        assert not any(node['Node Type'] in {'Seq Scan', 'Sort', 'Aggregate'} for node in nodes)


@pytest.mark.parametrize('change', [dict(protocol=2), dict(field=True), dict(offset=-1),
    dict(offset=1), dict(tail='x'*13), dict(has_text=False, throttle=True),
    dict(complete=True), dict(extra='unknown')])
def test_future_or_incoherent_decision_checkpoint_is_rejected(change):
    body = dict(protocol=1, field=0, offset=0, field_bytes=0, tail='',
        has_text=False, throttle=False, capacity=False, complete=False)
    body.update(change)
    with pytest.raises(ValueError): idle._reason(body)


@pytest.mark.parametrize('change', [dict(batch_id=True), dict(source_id=True), dict(wave_id=True),
    dict(offset=True), dict(body=42), dict(body='x'*(idle.originals.PART_CHARS+1)),
    dict(next_offset=True), dict(next_offset=3), dict(extra='unknown')])
def test_original_part_contract_is_strict_before_streaming(change):
    body = dict(batch_id=1, source_id=1, wave_id=8, field='reason', offset=0, body='abc', next_offset=None)
    body.update(change)
    with pytest.raises(ValueError): idle._part(body, dict(id=1, wave_id=8), 1, 'reason', 0)
