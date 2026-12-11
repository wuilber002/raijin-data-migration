"""Complete applied ownership is not inferred from sparse temporal evidence."""
import json

import pytest
from sqlalchemy import delete, event, select, text, update

from app import console_completion_membership as membership, console_read_models as rm
from test_console_completion_receipts import receipt_model, root, pricing_postgres


@pytest.fixture
def model(receipt_model):
    with root(receipt_model) as (connection, current):
        membership.metadata.create_all(connection)
        connection.execute(delete(rm.ledger))
        connection.execute(rm.ledger.insert(), [dict(tenant_id=current['tenant_id'], entity_type=kind,
            entity_id=identity, payload_json=json.dumps(dict(s=1 if identity < 1000 else 2, w=1)))
            for kind in membership.KINDS for identity in (1, 2, 1000)])
    return receipt_model


def finish(engine):
    for _ in range(100):
        with root(engine) as (connection, current):
            if membership.ready(connection, current): return
            assert membership.guarded_advance(connection, current, 1) == 1
    pytest.fail('Finite applied membership replay did not finish')


def test_explicit_bounded_replay_includes_all_kinds_without_timestamps_and_no_original_reads(model):
    with root(model) as (connection, current):
        assert not membership.work_pending(connection, current)
        assert not membership.ready(connection, current)
        membership.request(connection, current)
        # This unrelated inbox entry deliberately never drains.
        rm.enqueue(connection, current, 'objects', 99999)
    sql = []
    def capture(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(model, 'before_cursor_execute', capture)
    try: finish(model)
    finally: event.remove(model, 'before_cursor_execute', capture)
    with root(model) as (connection, current):
        assert len(list(connection.execute(select(membership.rows)))) == 18
        assert connection.scalar(select(rm.changes.c.entity_id)) == 99999
        assert membership.ready(connection, current)
        assert not membership.work_pending(connection, current)
        assert all(row.cursor_id == row.ceiling_id == 1000 for row in connection.execute(select(membership.replays)))
    assert not any(' from objects ' in statement or ' from transfer_queue_items ' in statement
        or 'count(' in statement or 'sum(' in statement for statement in sql)
    ledger_reads = [statement for statement in sql if 'from console_read_contributions' in statement]
    assert ledger_reads and all('substr(' in statement and ' limit ' in statement for statement in ledger_reads)


def test_coverage_does_not_lose_low_id_moves_or_deletes_and_rolls_back_with_ledger(model):
    with root(model) as (connection, current): membership.request(connection, current)
    finish(model)
    with pytest.raises(RuntimeError, match='crash'):
        with root(model) as (connection, current):
            membership.sync(connection, current, {('objects', 1):dict(s=2, w=None), ('objects', 2):None})
            connection.execute(delete(rm.ledger).where(rm.ledger.c.entity_type == 'objects', rm.ledger.c.entity_id == 2))
            raise RuntimeError('crash after index mutation')
    with root(model) as (connection, current):
        owned = list(connection.scalars(select(membership.rows.c.entity_id).where(
            membership.rows.c.entity_type == 'objects', membership.rows.c.source_id == 1)))
        assert owned == [1, 2]
        assert connection.scalar(select(rm.ledger.c.entity_id).where(rm.ledger.c.entity_type == 'objects', rm.ledger.c.entity_id == 2)) == 2
        membership.sync(connection, current, {('objects', 1):dict(s=2, w=None), ('objects', 2):None,
            ('objects', 7):dict(s=1, w=1)})
        assert list(connection.scalars(select(membership.rows.c.entity_id).where(
            membership.rows.c.entity_type == 'objects', membership.rows.c.source_id == 1))) == [7]
        assert membership.ready(connection, current)


def test_deadline_rolls_back_replay_cursor_and_index_page(model, monkeypatch):
    with root(model) as (connection, current): membership.request(connection, current)
    original = membership.sync
    def expire(connection, current, changes):
        original(connection, current, changes)
        connection.info['console_projection_budget'] = (connection.get_transaction(), 0)
    monkeypatch.setattr(membership, 'sync', expire)
    with root(model) as (connection, current):
        before = dict(membership._control(connection, current, 'waves'))
        assert membership.guarded_advance(connection, current, 1) == 0
        assert dict(membership._control(connection, current, 'waves')) == before
        assert connection.execute(select(membership.rows)).first() is None


@pytest.mark.parametrize('corruption', ['future_control', 'wrong_generation', 'future_row', 'invalid_owner', 'bad_cursor'])
def test_unknown_metadata_fails_closed_and_is_not_deleted_or_overwritten(model, corruption):
    with root(model) as (connection, current): membership.request(connection, current)
    finish(model)
    with root(model) as (connection, current):
        if corruption == 'future_control':
            connection.execute(update(membership.replays).values(protocol=9))
        elif corruption == 'wrong_generation':
            connection.execute(update(membership.replays).values(root_generation='b'*32))
        elif corruption == 'future_row':
            connection.execute(update(membership.rows).values(protocol=9))
        elif corruption == 'invalid_owner':
            membership.sync(connection, current, {('objects', 1):dict(s=True)})
        else:
            connection.execute(update(membership.replays).values(cursor_id=1001))
        assert not membership.ready(connection, current)
        assert not membership.work_pending(connection, current)
        assert membership.diagnostics(connection, current)['kinds']['objects']['state'] == (
            'INCOMPATIBLE_INDEX' if corruption in {'future_row', 'invalid_owner'} else 'INCOMPATIBLE')
        before = list(connection.execute(select(membership.rows)))
        if corruption != 'invalid_owner':
            membership.sync(connection, current, {('objects', 1):None, ('objects', 2):dict(s=999)})
            assert list(connection.execute(select(membership.rows))) == before
        if corruption in {'future_control', 'wrong_generation', 'bad_cursor'}:
            with pytest.raises(rm.ProjectionUnavailable): membership.request(connection, current)


def test_cold_empty_certificate_never_certifies_an_existing_namespace(model):
    with root(model) as (connection, current):
        assert not membership.prepare_empty(connection, current)
        assert connection.execute(select(membership.replays)).first() is None
        connection.execute(delete(rm.ledger))
        assert membership.prepare_empty(connection, current)
        assert membership.ready(connection, current)
        assert not membership.prepare_empty(connection, current)


def test_batched_protection_is_tenant_scoped_and_reread_after_savepoint_rollback(model):
    with root(model) as (connection, current):
        for tenant in (current['tenant_id'], 'foreign'):
            connection.execute(membership.replays.insert(), [dict(tenant_id=tenant,
                entity_type=kind, protocol=membership.VERSION, root_generation=current['generation'],
                cursor_id=0, ceiling_id=0, done=True) for kind in membership.KINDS])
        connection.execute(update(membership.replays).where(
            membership.replays.c.tenant_id == 'foreign').values(protocol=9))
        connection.execute(update(membership.replays).where(
            *membership._key(membership.replays, current, 'objects')).values(protocol=9))
        statements = []
        def capture(_c, _cur, sql, *_a): statements.append(sql)
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            assert membership._protected(connection, current) == {'objects'}
        finally:
            event.remove(connection, 'before_cursor_execute', capture)
        assert len(statements) == 1 and statements[0].lstrip().startswith('SELECT')
        savepoint = connection.begin_nested()
        connection.execute(update(membership.replays).where(
            *membership._key(membership.replays, current, 'waves')).values(root_generation='b'*32))
        assert membership._protected(connection, current) == {'objects', 'waves'}
        savepoint.rollback()
        assert membership._protected(connection, current) == {'objects'}


def test_source_enumeration_uses_natural_owner_index_not_foreign_history(model):
    if model.dialect.name != 'postgresql': pytest.skip('PostgreSQL planner evidence')
    with root(model) as (connection, current):
        for start in range(0, 20000, 1000):
            connection.execute(membership.rows.insert(), [dict(tenant_id=current['tenant_id'],
                entity_type='objects', entity_id=identity+1, protocol=1, valid=True,
                source_id=1 if identity == 0 else 2, wave_id=1 if identity == 0 else 2)
                for identity in range(start, start+1000)])
        connection.execute(text('ANALYZE console_completion_membership'))
        query = select(membership.rows.c.entity_id).where(membership.rows.c.tenant_id == current['tenant_id'],
            membership.rows.c.entity_type == 'objects', membership.rows.c.source_id == 1,
            membership.rows.c.entity_id > 0, membership.rows.c.entity_id <= 20000).order_by(membership.rows.c.entity_id).limit(10)
        plan = connection.scalar(text('EXPLAIN (FORMAT JSON) '+str(query.compile(
            dialect=connection.dialect, compile_kwargs={'literal_binds':True}))))
        encoded = json.dumps(plan)
        assert 'ix_console_completion_membership_source' in encoded
        assert 'Seq Scan' not in encoded
        wave_query = select(membership.rows.c.entity_id).where(membership.rows.c.tenant_id == current['tenant_id'],
            membership.rows.c.entity_type == 'objects', membership.rows.c.wave_id == 1,
            membership.rows.c.entity_id > 0, membership.rows.c.entity_id <= 20000).order_by(membership.rows.c.entity_id).limit(10)
        wave_plan = connection.scalar(text('EXPLAIN (FORMAT JSON) '+str(wave_query.compile(
            dialect=connection.dialect, compile_kwargs={'literal_binds':True}))))
        assert 'ix_console_completion_membership_wave' in json.dumps(wave_plan)
        connection.execute(text("SET LOCAL plan_cache_mode='force_generic_plan'"))
        connection.execute(text('PREPARE membership_invalid(text,text) AS SELECT entity_id '
            'FROM console_completion_membership WHERE tenant_id=$1 AND entity_type=$2 '
            'AND (protocol<>1 OR source_id IS NULL OR valid IS FALSE) LIMIT 1'))
        plan = connection.scalar(text("EXPLAIN (FORMAT JSON) EXECUTE membership_invalid('receipts','objects')"))
        assert 'ix_console_completion_membership_invalid' in json.dumps(plan)
        connection.execute(text('DEALLOCATE membership_invalid'))
