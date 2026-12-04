"""All applied metadata histories, bounded pages and independent epochs."""

from copy import deepcopy
from datetime import datetime, timezone
from types import SimpleNamespace
import time
from uuid import uuid4

import pytest
from sqlalchemy import delete, event, select, update

from app import console_read_models as rm, console_report_records as records
from app import console_report_history_comparison as comparison, console_report_history_pages as pages
from test_restored_transfer_priority import session

AT = datetime(2026, 12, 4, tzinfo=timezone.utc)


def packet(kind, **overrides):
    fields = {name: 0 if name in records.NUMERIC_FIELDS else None for name in records.FIELDS[kind]}
    if kind in records.TEMPORAL: fields['started_at'] = AT
    if kind == 'tasks': fields.update(kind='POLL_RESTORE', state='FAILED', error='literal history')
    fields.update(overrides)
    return dict(w=1, **records.encode(kind, fields))


@pytest.fixture
def histories(session):
    engine = session.bind
    with engine.begin() as connection:
        rm.install(connection)
        active = dict(tenant_id='left-'+uuid4().hex, generation=uuid4().hex)
        candidate = dict(tenant_id='right-'+uuid4().hex, generation=uuid4().hex)
        for current in (active, candidate):
            changes = {('tasks', identity): packet('tasks') for identity in range(1, 26)}
            changes.update({(kind, 100): packet(kind) for kind in records.KINDS if kind != 'tasks'})
            records.sync(connection, current['tenant_id'], changes)
    return SimpleNamespace(engine=engine, active=active, candidate=candidate)


def step(value, checkpoint=None, *, limit=3):
    with value.engine.begin() as connection:
        return comparison.advance(connection, value.active, value.candidate, 1, checkpoint,
            limit=limit, deadline=time.monotonic()+30)


def finish(value, checkpoint=None):
    states = []
    for _ in range(100):
        result = step(value, checkpoint)
        assert result['processed'] <= 3
        states.append(result['state']); checkpoint = result['checkpoint']
        if result['state'] != 'PENDING': return result, states
    pytest.fail('Bounded metadata comparison did not finish')


def test_complete_histories_round_trip_checkpoint_with_bounded_indexed_reads(histories):
    sql = []
    def record(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(histories.engine, 'before_cursor_execute', record)
    try:
        result, states = finish(histories)
    finally: event.remove(histories.engine, 'before_cursor_execute', record)
    assert result['state'] == 'MATCH' and states.count('PENDING') >= 8
    assert result['checkpoint']['collections']['tasks']['rows'] == 25
    assert all(value['state'] == 'MATCH' for value in result['checkpoint']['collections'].values())
    assert len(rm.dumps(result['checkpoint'])) < comparison.MAX_CHECKPOINT
    assert 'literal history' not in rm.dumps(result['checkpoint'])
    reads = [statement for statement in sql if ' from console_report_records ' in statement]
    assert reads and all('substr(' in statement and 'limit' in statement for statement in reads)
    assert not any(word in statement for statement in sql for word in ('count(', 'sum(', ' from tasks ', ' from objects '))
    assert not any(statement.startswith(('insert ', 'delete ', 'update ')) for statement in sql)


def test_changed_tail_outside_initial_previews_is_not_missed(histories):
    # The parent task preview contains only the most recent ten rows. #2 is
    # outside it, and this scan must still prove it, not compare two previews.
    with histories.engine.begin() as connection:
        records.sync(connection, histories.candidate['tenant_id'], {('tasks', 2): packet('tasks', error='different old tail')})
    result, _ = finish(histories)
    assert result['state'] == 'MISMATCH'
    assert result['checkpoint']['collections']['tasks']['left'] != result['checkpoint']['collections']['tasks']['right']


def test_equal_length_but_literal_iso_errors_are_not_time_normalized(histories):
    with histories.engine.begin() as connection:
        records.sync(connection, histories.active['tenant_id'], {('tasks', 25): packet('tasks', error='2026-12-04T00:00:00Z')})
        records.sync(connection, histories.candidate['tenant_id'], {('tasks', 25): packet('tasks', error='2026-12-04T00:00:00+00:00')})
    result, _ = finish(histories)
    assert result['state'] == 'MISMATCH'


def test_insert_and_delete_change_collection_proof_not_an_empty_match(histories):
    with histories.engine.begin() as connection:
        connection.execute(delete(records.records).where(records.records.c.tenant_id == histories.candidate['tenant_id'],
            records.records.c.entity_type == 'tasks', records.records.c.entity_id == 25))
    result, _ = finish(histories)
    assert result['state'] == 'MISMATCH'


def test_hot_collection_resets_only_itself_and_completed_collections_are_retained(histories):
    value = None
    for _ in range(4): value = step(histories, value['checkpoint'] if value else None)
    before = deepcopy(value['checkpoint'])
    assert before['collections']['tasks']['rows'] == 3
    assert before['collections']['restore_attempts']['state'] == 'MATCH'
    with histories.engine.begin() as connection:
        for current in (histories.active, histories.candidate):
            records.sync(connection, current['tenant_id'], {('tasks', 25): packet('tasks', error='new traffic')})
    after = step(histories, before)['checkpoint']
    assert after['collections']['tasks']['rows'] == 3  # Restart, not six rows.
    assert after['collections']['tasks']['stamps'] != before['collections']['tasks']['stamps']
    assert after['collections']['restore_attempts'] == before['collections']['restore_attempts']
    assert before == value['checkpoint']  # No mutation of the durable input.
    assert finish(histories, after)[0]['state'] == 'MATCH'


def test_old_match_is_rechecked_against_current_collection_epochs(histories):
    before, _ = finish(histories)
    with histories.engine.begin() as connection:
        records.sync(connection, histories.candidate['tenant_id'], {('tasks', 2): packet('tasks', attempts=9)})
    assert finish(histories, before['checkpoint'])[0]['state'] == 'MISMATCH'


def test_future_protocol_foreign_binding_and_invalid_checkpoint_are_preserved(histories):
    checkpoint = step(histories)['checkpoint']
    candidates = []
    for key, value in (('protocol', 99), ('turn', True), ('binding', {'wave_id': True}), ('collections', {'unknown': {}})):
        body = deepcopy(checkpoint); body[key] = value; candidates.append(body)
    body = deepcopy(checkpoint); body['collections']['tasks']['stamps'][0]['v'] = True; candidates.append(body)
    body = deepcopy(checkpoint); body['collections']['tasks']['state'] = 'MATCH'
    body['collections']['tasks']['right'] = 'f'*64; candidates.append(body)
    for body in candidates:
        previous = deepcopy(body)
        with pytest.raises(rm.ProjectionUnavailable, match='incompatível'): step(histories, body)
        assert body == previous


def test_corrupt_oversized_body_or_search_index_is_never_accepted(histories):
    with histories.engine.begin() as connection:
        connection.execute(update(records.records).where(records.records.c.tenant_id == histories.candidate['tenant_id'],
            records.records.c.entity_type == 'tasks', records.records.c.entity_id == 1).values(record_kind='WRONG'))
    with pytest.raises(rm.ProjectionUnavailable, match='índice'): step(histories)
    with histories.engine.begin() as connection:
        connection.execute(update(records.records).where(records.records.c.tenant_id == histories.candidate['tenant_id'],
            records.records.c.entity_type == 'tasks', records.records.c.entity_id == 1)
            .values(record_kind='POLL_RESTORE', payload_json=' '* (records.MAX_PACKET+100)))
    with pytest.raises(rm.ProjectionUnavailable, match='Histórico'): step(histories)


def test_missing_history_revision_trigger_closes_comparison(histories):
    from sqlalchemy import text
    with histories.engine.begin() as connection:
        sql = ('DROP TRIGGER '+pages.TRIGGER+' ON console_report_records' if connection.dialect.name == 'postgresql'
            else 'DROP TRIGGER '+pages.TRIGGER+'_update')
        connection.execute(text(sql))
    with pytest.raises(rm.ProjectionUnavailable, match='rastreamento'): step(histories)


def test_expired_deadline_and_invalid_budgets_load_no_records(histories, monkeypatch):
    monkeypatch.setattr(comparison, '_page', lambda *_a, **_k: pytest.fail('Expired comparison read history'))
    with histories.engine.connect() as connection:
        with pytest.raises(rm.ProjectionUnavailable, match='Orçamento'):
            comparison.advance(connection, histories.active, histories.candidate, 1, deadline=time.monotonic()-1)
        for options in (dict(limit=True), dict(limit=9), dict(deadline=float('inf')), dict(deadline=10**500)):
            arguments = dict(limit=1, deadline=time.monotonic()+30); arguments.update(options)
            with pytest.raises(ValueError): comparison.advance(connection, histories.active, histories.candidate, 1, **arguments)
