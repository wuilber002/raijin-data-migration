"""Independent original curve selection, exact terminal tuples and full texts."""
from datetime import timedelta
import json

import pytest
from sqlalchemy import delete, event, select, text, update

from app import main, console_read_models as rm
from app import console_source_completion_reference as reference
from app import console_source_reference_batches as batches
from app import console_source_reference_curve as curve
from test_console_source_completion_reference import db, original_db, pricing_postgres, AT, row, tick, finish


def decisions(count, *, same_time=False):
    return [dict(id=1000+i, source_id=1, wave_id=8, started_at=AT if same_time else AT+timedelta(seconds=i),
        worker_target=4, observed_lane_mbps=10., observed_per_raiju_mbps=2.5,
        host_capacity_factor=1., marginal_gain_mbps=.01,
        host_capacity_reason=None, autoscale_reason=None, reason=None) for i in range(count)]


def prepare(engine, items):
    """Seed a full ORIGINAL journal to isolate the paid folds, not an approval.

    The real Root test separately captures its own operational records and
    compares to the native report. These scalar/text rows cannot be replaced
    by a producer fixture or a native-rendered curve.
    """
    reference.configure(engine, 1)
    finish(engine, limit=10, until=lambda value:value['phase'] == 'BATCH_STATISTICS')
    job = row(engine)
    with engine.begin() as connection:
        current = rm.state(connection)
        kinds = (batches.KIND, *('text/'+field for field in originals_fields()))
        connection.execute(delete(reference.rows).where(*reference._request_key(reference.rows, current, job['request_id']),
            reference.rows.c.entity_type.in_(kinds)))
        for item in items:
            body = {key: value for key,value in item.items() if key not in originals_fields()}
            body.update({field+'_bytes': len(item[field].encode('utf-8')) if item[field] is not None else None
                for field in originals_fields()})
            reference._store(connection, current, job, batches.KIND, item['id'], body)
            for field in originals_fields():
                raw = item[field]
                for offset in range(0, max(1, len(raw or '')), reference.originals.PART_CHARS):
                    following = offset+reference.originals.PART_CHARS
                    part = dict(batch_id=item['id'], source_id=1, wave_id=item['wave_id'], field=field,
                        offset=offset, body=raw[offset:following] if raw is not None else None,
                        next_offset=following if following < len(raw or '') else None)
                    reference._store(connection, current, job, 'text/'+field, item['id'], part, part=offset)
    return job


def originals_fields(): return reference.originals.TEXT_FIELDS


def state(engine):
    with engine.connect() as connection: return curve._read(reference, connection, rm.state(connection), row(engine))


def captured(engine):
    result, after = [], -1
    with engine.connect() as connection:
        current, job = rm.state(connection), row(engine)
        while True:
            page = reference.captured_curve_page(connection, current, job, after=after, limit=17)
            result.extend(page['items'])
            after = page['next_after']
            if after is None: return result


def native_selection(items):
    ordered = sorted(items, key=lambda item:(item['started_at'],item['id']))
    def native_tuple(item):
        return tuple(item[key] for key in ('started_at', 'worker_target', 'observed_lane_mbps',
            'observed_per_raiju_mbps', 'host_capacity_factor', 'host_capacity_reason',
            'marginal_gain_mbps', 'autoscale_reason'))
    if len(ordered) <= 120: return ordered
    # Independent transcription of the native list/tuple rule, not a producer helper.
    import math
    selected = ordered[::math.ceil(len(ordered)/120)]
    if native_tuple(selected[-1]) != native_tuple(ordered[-1]): selected.append(ordered[-1])
    return selected


@pytest.mark.parametrize('count', [0,1,120,121,122,240,241])
def test_native_stride_and_terminal_with_bounded_points_and_pages(db, count):
    engine, _ = db
    items = decisions(count)
    # Out-of-order insertion is not chronological evidence.
    prepare(engine, list(reversed(items)))
    assert finish(engine, limit=100)['state'] == 'INPUTS_CAPTURED'
    actual = captured(engine)
    assert [point['batch_id'] for point in actual] == [item['id'] for item in native_selection(items)]
    assert len(actual) <= 121 and len(reference._json(state(engine))) < 1024
    assert state(engine)['seen'] == count and state(engine)['sealed']
    if actual:
        assert actual[-1]['at'] == items[-1]['started_at']
        assert actual[-1]['workers'] == 4 and actual[-1]['lane_mbps'] == 10.
    with engine.connect() as connection: assert not connection.execute(select(rm.routes)).first()


@pytest.mark.parametrize('change', ['identical', 'other_wave', 'generic_reason', 'null_worker',
    'null_host', 'rounded_link', 'null_empty', 'tail', 'unequal_lengths'])
def test_terminal_compares_original_values_and_complete_strings_not_rendered_defaults(db, change):
    engine, _ = db
    items = decisions(122, same_time=True)
    terminal = items[-1]
    if change == 'other_wave': terminal['wave_id'] = 999
    elif change == 'generic_reason': terminal['reason'] = 'retry is not part of the native curve tuple'
    elif change == 'null_worker':
        items[-2]['worker_target'] = 0;terminal['worker_target'] = None
    elif change == 'null_host':
        items[-2]['host_capacity_factor'] = 0.;terminal['host_capacity_factor'] = None
    elif change == 'rounded_link':
        items[-2]['observed_lane_mbps'] = 10.001;terminal['observed_lane_mbps'] = 10.002
    elif change == 'null_empty': terminal['autoscale_reason'] = ''
    elif change in {'tail','unequal_lengths'}:
        prefix = '😀'*(2*reference.originals.PART_CHARS+5)
        items[-2]['host_capacity_reason'] = prefix+'A'
        terminal['host_capacity_reason'] = prefix+'B' if change == 'tail' else '😀'*10
    prepare(engine, items)
    finish(engine, limit=100)
    actual, expected = captured(engine), native_selection(items)
    assert [point['batch_id'] for point in actual] == [item['id'] for item in expected]
    assert state(engine)['terminal_added'] == (len(expected) == 62)
    if change == 'null_worker': assert actual[-2]['workers'] == actual[-1]['workers'] == 0
    if change == 'null_host': assert actual[-2]['host_capacity_factor'] == actual[-1]['host_capacity_factor'] == 1.
    if change == 'rounded_link': assert actual[-2]['lane_mbps'] == actual[-1]['lane_mbps'] == 10.


def test_restart_in_middle_of_unicode_comparison_and_full_tail_missing_is_not_equality(db):
    engine, _ = db
    items = decisions(122, same_time=True)
    prefix = '漢😀'*(reference.originals.PART_CHARS+7)
    items[-2]['host_capacity_reason'] = prefix+'A'
    items[-1]['host_capacity_reason'] = prefix+'B'
    prepare(engine, items)
    finish(engine, limit=100, until=lambda value:value['phase'] == 'CURVE_TEXTS')
    tick(engine, limit=1)
    checkpoint = state(engine)
    assert checkpoint['comparison']['offset'] == reference.originals.PART_CHARS
    assert not checkpoint['comparison']['different'] and not checkpoint['sealed']
    if engine.dialect.name == 'postgresql': engine.dispose()
    finish(engine, limit=100)
    assert state(engine)['terminal_added'] and state(engine)['samples'] == 62


def test_selection_and_point_writes_roll_back_together_then_same_page_resumes(db, monkeypatch):
    engine, _ = db
    prepare(engine, decisions(122))
    finish(engine, limit=100, until=lambda value:value['phase'] == 'CURVE_SELECT')
    before = state(engine)
    write = curve._write
    def fail(*args, **kwargs):
        write(*args, **kwargs)
        raise ValueError('fault after selection and checkpoint writes')
    with monkeypatch.context() as context:
        context.setattr(curve, '_write', fail)
        tick(engine, limit=3)
    assert row(engine)['failures'] == 1 and state(engine) == before
    with engine.connect() as connection:
        assert not connection.execute(select(reference.rows.c.entity_id).where(reference.rows.c.entity_type == curve.POINTS)).first()
    with engine.begin() as connection: connection.execute(update(reference.jobs).values(retry_at=None))
    finish(engine, limit=100)
    assert len(captured(engine)) == 62


@pytest.mark.parametrize('damage', ['missing_tail', 'truncated_valid_checksum', 'future_control'])
def test_missing_or_future_text_evidence_blocks_without_live_fallback(db, damage):
    engine, _ = db
    items = decisions(122, same_time=True)
    for item in items[-2:]: item['host_capacity_reason'] = 'x'*(reference.originals.PART_CHARS+7)
    job = prepare(engine, items)
    finish(engine, limit=100, until=lambda value:value['phase'] == 'CURVE_TEXTS')
    tick(engine, limit=1)
    before = state(engine)
    with engine.begin() as connection:
        current = rm.state(connection)
        if damage == 'future_control':
            kind, identity, part = curve.CONTROL, 1, -1
            body = dict(before, protocol=curve.VERSION+1)
        else:
            kind, identity, part = 'text/host_capacity_reason', items[-1]['id'], reference.originals.PART_CHARS
            body = reference.captured_text(connection, current, job, identity, 'host_capacity_reason', part)
            body['body'] = body['body'][:-1]
        condition = (reference.rows.c.entity_type == kind, reference.rows.c.entity_id == identity, reference.rows.c.part_id == part)
        if damage == 'missing_tail': connection.execute(reference.rows.delete().where(*condition))
        else: connection.execute(reference.rows.update().where(*condition).values(payload_json=reference._json(body),
            checksum=reference._checksum(current, job, kind, identity, part, body)))
    for _ in range(3):
        tick(engine)
        with engine.begin() as connection: connection.execute(update(reference.jobs).values(retry_at=None))
    assert row(engine)['state'] == 'BLOCKED' and row(engine)['phase'] == 'CURVE_TEXTS'
    with pytest.raises(ValueError): captured(engine)
    if damage == 'future_control':
        reference.configure(engine, 1)
        for _ in range(3):
            tick(engine, limit=100)
            with engine.begin() as connection: connection.execute(update(reference.jobs).values(retry_at=None))
        assert row(engine)['state'] == 'BLOCKED'
        with engine.connect() as connection:
            body = connection.scalar(select(reference.rows.c.payload_json).where(reference.rows.c.request_id == job['request_id'],
                reference.rows.c.entity_type == curve.CONTROL))
            assert json.loads(body)['protocol'] == curve.VERSION+1


def test_curve_uses_only_original_journal_without_producer_native_or_live_text(db, monkeypatch):
    from app import console_source_completion_curve as producer
    engine, _ = db
    items = decisions(122, same_time=True)
    for item in items[-2:]: item['autoscale_reason'] = 'y'*20000
    prepare(engine, items)
    finish(engine, limit=100, until=lambda value:value['phase'] == 'CURVE_SELECT')
    queries = []
    def record(_c, _cu, sql, *_a): queries.append(' '.join(sql.lower().split()))
    def forbidden(*_a, **_k): pytest.fail('Producer/native used as independent curve oracle')
    event.listen(engine, 'before_cursor_execute', record)
    try:
        with monkeypatch.context() as context:
            context.setattr(producer, 'advance', forbidden)
            context.setattr(producer, '_semantic', forbidden)
            context.setattr(main, 'source_completion_statistics', forbidden)
            finish(engine, limit=100)
            assert len(captured(engine)) == 61
    finally: event.remove(engine, 'before_cursor_execute', record)
    assert not any(' from '+kind+' ' in query for query in queries for kind in reference.KINDS)
    assert not any('count(' in query for query in queries)


def test_natural_chronological_initial_and_continuation_queries_are_indexed(db):
    engine, _ = db
    if engine.dialect.name != 'postgresql': pytest.skip('Natural PostgreSQL EXPLAIN only')
    job = prepare(engine, decisions(1))
    with engine.begin() as connection:
        current = rm.state(connection)
        template = reference._stored(connection, current, job, batches.KIND, [1000])[1000]
        records = []
        for identity in range(2000,22000):
            body = dict(template, id=identity, started_at=(AT+timedelta(seconds=identity)).isoformat())
            records.append(dict(tenant_id=current['tenant_id'], request_id=job['request_id'], entity_type=batches.KIND,
                entity_id=identity, part_id=-1, protocol=reference.VERSION, root_generation=current['generation'],
                source_id=1, **reference._indexes(body), payload_json=reference._json(body),
                checksum=reference._checksum(current, job, batches.KIND, identity, -1, body)))
        connection.execute(reference.rows.insert(), records)
        connection.execute(text('ANALYZE '+reference.rows.name))
    finish(engine, limit=100, until=lambda value:value['phase'] == 'CURVE_SELECT')
    queries = []
    def record(_c, _cu, sql, parameters, *_a):
        if 'ORDER BY console_source_completion_reference_rows.at' in sql or 'console_source_completion_reference_rows.at IS NULL' in sql:
            queries.append((sql, parameters))
    event.listen(engine, 'before_cursor_execute', record)
    try:
        tick(engine, limit=3);tick(engine, limit=3)
    finally: event.remove(engine, 'before_cursor_execute', record)
    assert state(engine)['seen'] == 6 and len(queries) == 4
    for sql, parameters in queries:
        with engine.connect() as connection:
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, FORMAT JSON) '+sql, parameters).scalar_one()[0]['Plan']
        nodes = []
        def walk(node):
            nodes.append(node)
            for child in node.get('Plans', []): walk(child)
        walk(plan)
        assert plan['Node Type'] == 'Limit' and plan['Actual Rows'] <= 3
        assert any(node.get('Index Name') == 'ix_source_reference_chronological' for node in nodes)
        assert not any(node['Node Type'] in {'Seq Scan','Sort','Aggregate'} for node in nodes)


def test_future_point_survives_retirement(db):
    engine, _ = db
    job = prepare(engine, decisions(1))
    finish(engine, limit=100)
    assert len(captured(engine)) == 1
    with engine.begin() as connection:
        current = rm.state(connection)
        body = reference._stored(connection, current, job, curve.POINTS, [1])[1]
        body['protocol'] = curve.VERSION+1
        connection.execute(reference.rows.update().where(reference.rows.c.entity_type == curve.POINTS).values(
            payload_json=reference._json(body), checksum=reference._checksum(current, job, curve.POINTS, 1, -1, body)))
    with pytest.raises(ValueError): captured(engine)
    reference.configure(engine, 1)
    for _ in range(3):
        tick(engine, limit=100)
        with engine.begin() as connection: connection.execute(update(reference.jobs).values(retry_at=None))
    assert row(engine)['state'] == 'BLOCKED'
    with engine.connect() as connection:
        body = connection.scalar(select(reference.rows.c.payload_json).where(reference.rows.c.request_id == job['request_id'],
            reference.rows.c.entity_type == curve.POINTS))
        assert json.loads(body)['protocol'] == curve.VERSION+1


@pytest.mark.parametrize('count', [0,1])
def test_missing_control_never_becomes_a_ready_empty_curve(db, count):
    engine, _ = db
    prepare(engine, decisions(count))
    finish(engine, limit=100, until=lambda value:value['phase'] == 'CURVE_SELECT')
    with pytest.raises(ValueError): captured(engine)
    finish(engine, limit=100)
    assert len(captured(engine)) == count
    with engine.begin() as connection:
        connection.execute(reference.rows.delete().where(reference.rows.c.entity_type == curve.CONTROL))
    with pytest.raises(ValueError): captured(engine)


@pytest.mark.parametrize('change', [dict(protocol=True), dict(protocol=2), dict(total=True),
    dict(stride=0), dict(samples=1), dict(cursor_id=1), dict(seen=1), dict(sealed=1),
    dict(terminal_added=True), dict(extra='unknown')])
def test_strict_curve_control_rejects_unknown_or_incoherent_state(change):
    body = dict(protocol=1, total=0, stride=1, seen=0, samples=0, cursor_at=None, cursor_id=0,
        terminal_added=False, sealed=False, comparison=curve._empty_comparison())
    body.update(change)
    with pytest.raises(ValueError): curve._control(body)


@pytest.mark.parametrize('change', [dict(field=True), dict(field=3), dict(offset=1), dict(left_bytes=1),
    dict(left_done=True), dict(left_done=1), dict(different=1), dict(extra='unknown')])
def test_strict_original_text_continuation_rejects_unknown_or_incoherent_state(change):
    body = curve._empty_comparison();body.update(change)
    with pytest.raises(ValueError): curve._comparison(body)


@pytest.mark.parametrize('change', [dict(offset=8192), dict(offset=8192,left_bytes=8192),
    dict(offset=8192,left_bytes=8192,right_bytes=9000)])
def test_text_byte_prefix_is_coherent_with_completed_character_chunks(change):
    body = curve._empty_comparison();body.update(change)
    with pytest.raises(ValueError): curve._comparison(body)


@pytest.mark.parametrize('change', ['missing_proof','partial_proof','premature_field_end','different_not_appended'])
def test_terminal_cannot_be_dropped_without_completed_text_equality(change):
    comparison = curve._empty_comparison()
    body = dict(protocol=1, total=122, stride=2, seen=122, samples=61, cursor_at=AT.isoformat(), cursor_id=1121,
        terminal_added=False, sealed=True, comparison=comparison)
    if change == 'partial_proof': comparison['field'] = 1
    elif change == 'premature_field_end': comparison['field'] = 2;body['sealed'] = False
    elif change == 'different_not_appended': comparison.update(field=2,different=True)
    with pytest.raises(ValueError): curve._control(body)
