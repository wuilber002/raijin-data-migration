"""Original-object reference is paged and independent of the Root point."""
from datetime import datetime, timezone
import json
import time
import pytest
from sqlalchemy import event, text

from app import console_flight_board_reference as reference
from app import console_source_completion_originals as originals
from test_console_flight_board_inputs import seed, reference as aggregate_reference
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_bounded_pages_match_original_aggregate_including_other_wave(request, backend):
    engine, factory, _project, source = request.getfixturevalue('fixture' if backend == 'sqlite' else 'pipeline_postgres')
    waves, objects, _at = seed(factory, source)
    statements = []
    with factory() as session:
        def capture(_connection, _cursor, sql, _parameters, _context, _many):
            statements.append(' '.join(sql.lower().split()))
        event.listen(session.bind, 'before_cursor_execute', capture)
        try:
            state = reference.initial(waves[0], max(objects))
            while not state['done']:
                state = reference.advance(state, reference.page(session, waves[0], state['cursor'], 2,
                                          ceiling=state['ceiling']), 2)
        finally:
            event.remove(session.bind, 'before_cursor_execute', capture)
    actual = reference.result(state)
    assert actual.pop('total_bytes') == 100
    assert actual == aggregate_reference(factory, waves[0])
    assert len(statements) >= 3
    assert all('limit' in sql and 'objects.id >' in sql and 'objects.id <=' in sql and 'order by' in sql for sql in statements)
    assert all(sql.startswith('select ') and ' group by ' not in sql for sql in statements)


def test_reference_rejects_unfinished_bad_cursors_and_duplicate_pages():
    state = reference.initial(7, 100)
    with pytest.raises(ValueError): reference.result(state)
    with pytest.raises(ValueError): reference.initial(True, 100)
    row = dict(id=1, wave_id=7, size_bytes=0, restore_requested_at=None, restored_at=None,
               transfer_started_at=None, transferred_at=None, restore_expires_at=None)
    foreign = reference.advance(state, [{**row, 'wave_id': 8}], 1)
    assert foreign['cursor'] == 1 and foreign['objects'] == 0
    state = reference.advance(state, [row], 1)
    with pytest.raises(ValueError): reference.advance(state, [row], 1)
    state = reference.advance(state, [], 1)
    assert reference.result(state)['total_bytes'] == 0
    with pytest.raises(ValueError): reference.advance(state, [], 1)


def test_checkpoint_roundtrip_and_resume_fence_identity_and_corruption():
    generation, execution = 'a'*32, 'b'*32
    first = dict(id=1, wave_id=7, size_bytes=5, restore_requested_at=None,
        restored_at=datetime(2026, 1, 1, tzinfo=timezone.utc), transfer_started_at=None,
        transferred_at=None, restore_expires_at=None)
    state = reference.advance(reference.initial(7, 100), [first], 1)
    raw = reference.encode_checkpoint(state, generation=generation, execution_id=execution)
    restored = reference.decode_checkpoint(raw, generation=generation, execution_id=execution, wave_id=7)
    assert restored == state
    second = dict(first, id=2, size_bytes=3, restored_at=None)
    resumed = reference.advance(restored, [second], 2)
    assert reference.result(resumed)['total_bytes'] == 8
    for gen, run, wave in (('c'*32, execution, 7), (generation, 'd'*32, 7), (generation, execution, 8)):
        with pytest.raises(ValueError): reference.decode_checkpoint(raw, generation=gen, execution_id=run, wave_id=wave)
    for name, value in (('restored', 9), ('cursor', True), ('done', 1), ('first_available', 'invalid')):
        body = json.loads(raw); body['state'][name] = value
        with pytest.raises(ValueError): reference.decode_checkpoint(json.dumps(body), generation=generation,
                                                                    execution_id=execution, wave_id=7)
    body = json.loads(raw); body['protocol'] = 1
    with pytest.raises(ValueError): reference.decode_checkpoint(json.dumps(body), generation=generation,
                                                                execution_id=execution, wave_id=7)
    with pytest.raises(ValueError): reference.decode_checkpoint('x' * 4097, generation=generation,
                                                                execution_id=execution, wave_id=7)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_admitted_page_checks_source_and_shared_byte_budget(request, backend):
    engine, factory, _project, source = request.getfixturevalue('fixture' if backend == 'sqlite' else 'pipeline_postgres')
    waves, objects, _at = seed(factory, source)
    with engine.begin() as connection:
        start = reference.admitted_start(connection, source, waves[0])
        assert start['wave_id'] == waves[0] and start['ceiling'] >= max(objects) and start['cursor'] == 0
        rows = reference.admitted_page(connection, source, waves[0], 0, ceiling=max(objects), limit=2)
        assert 0 < len(rows) <= 2
        with pytest.raises(originals.OriginalInputUnavailable, match='SCOPE_CHANGED'):
            reference.admitted_start(connection, source + 10000, waves[0])
        with pytest.raises(originals.OriginalInputUnavailable, match='SCOPE_CHANGED'):
            reference.admitted_page(connection, source + 10000, waves[0], 0, ceiling=max(objects), limit=2)
        with pytest.raises(originals.OriginalInputUnavailable, match='BYTE_ADMISSION'):
            reference.admitted_page(connection, source, waves[0], 0, ceiling=max(objects), limit=2,
                                    max_bytes=originals.ROW_BYTES)
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic() - 1)
        try:
            with pytest.raises(originals.OriginalInputUnavailable, match='TIME_BUDGET'):
                reference.admitted_page(connection, source, waves[0], 0, ceiling=max(objects), limit=2)
            with pytest.raises(originals.OriginalInputUnavailable, match='TIME_BUDGET'):
                reference.admitted_start(connection, source, waves[0])
        finally:
            del connection.info['console_projection_budget']


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_admitted_reference_reads_in_read_only_transaction(request, backend):
    engine, factory, _project, source = request.getfixturevalue('fixture' if backend == 'sqlite' else 'pipeline_postgres')
    waves, _objects, _at = seed(factory, source)
    with engine.begin() as connection:
        if backend == 'postgres':
            connection.execute(text('SET TRANSACTION READ ONLY'))
        state = reference.admitted_start(connection, source, waves[0])
        while not state['done']:
            rows = reference.admitted_page(connection, source, waves[0], state['cursor'], ceiling=state['ceiling'], limit=2)
            state = reference.advance(state, rows, 2)
    result = reference.result(state)
    assert result.pop('total_bytes') == 100
    assert result == aggregate_reference(factory, waves[0])
