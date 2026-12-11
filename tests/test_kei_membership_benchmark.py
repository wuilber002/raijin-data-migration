"""Experimental membership write: guarded conflict instead of pre-reading rows.

This is deliberately test-only until complete Root equivalence and repeatable
PostgreSQL performance are demonstrated. Never run against production data.
"""
import json
import time
from statistics import median

import pytest
from sqlalchemy import delete, or_, select, update

from app import console_completion_membership as member
from app import console_inventory_generations as inventory
from app import console_preparation_timing as timing
from app import console_read_facts as facts
from app import console_read_models as rm
from test_executive_preparation_quantum import quantum_db
from test_executive_summary_view import summary_service
from test_maintenance_http import http_runtime
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_completion_membership import model, finish
from test_console_completion_receipts import receipt_model, root


def experimental_sync(connection, current, changes):
    """Preserve incompatible rows atomically in the write predicate."""
    selected = {key: value for key, value in changes.items() if key[0] in member.KINDS}
    if not selected:
        return
    rm.failure_groups._owned(connection, current)
    protected = member._protected(connection, current)
    output, removed = [], []
    for (kind, identity), value in selected.items():
        if kind in protected:
            continue
        if value is None:
            removed.append((kind, identity))
            continue
        source = value.get('s') if isinstance(value, dict) else None
        wave = value.get('w') if isinstance(value, dict) else None
        valid_source = type(source) is int and 0 < source < 2**63
        valid_wave = wave is None or type(wave) is int and 0 < wave < 2**63
        output.append(dict(tenant_id=current['tenant_id'], entity_type=kind, entity_id=identity,
            protocol=member.VERSION, valid=valid_source and valid_wave,
            source_id=source if valid_source else None, wave_id=wave if valid_wave else None))
    if output:
        if connection.dialect.name == 'postgresql':
            from sqlalchemy.dialects.postgresql import insert
        elif connection.dialect.name == 'sqlite':
            from sqlalchemy.dialects.sqlite import insert
        else:
            raise ValueError('Unsupported projection database')
        statement = insert(member.rows)
        names = ('protocol', 'valid', 'source_id', 'wave_id')
        changed = or_(*(member.rows.c[name].is_distinct_from(statement.excluded[name]) for name in names))
        statement = statement.on_conflict_do_update(index_elements=('tenant_id', 'entity_type', 'entity_id'),
            set_={name: statement.excluded[name] for name in names},
            where=(member.rows.c.protocol == member.VERSION) & changed)
        connection.execute(statement, output)
    if removed:
        connection.execute(delete(member.rows).where(member.rows.c.tenant_id == current['tenant_id'],
            member.rows.c.protocol == member.VERSION, rm.entity_predicate(member.rows, removed)))


def test_experimental_sync_preserves_unknown_protocol_and_rolls_back(model):
    with root(model) as (connection, current):
        member.request(connection, current)
    finish(model)
    with root(model) as (connection, current):
        key = (member.rows.c.entity_type == 'objects', member.rows.c.entity_id == 1)
        connection.execute(update(member.rows).where(*key).values(protocol=9))
        before = dict(connection.execute(select(member.rows).where(*key)).mappings().one())
        experimental_sync(connection, current, {('objects', 1): dict(s=999), ('objects', 2): None})
        assert dict(connection.execute(select(member.rows).where(*key)).mappings().one()) == before
        assert connection.execute(select(member.rows).where(member.rows.c.entity_type == 'objects',
            member.rows.c.entity_id == 2)).first() is None
        experimental_sync(connection, current, {('objects', 1): None})
        assert dict(connection.execute(select(member.rows).where(*key)).mappings().one()) == before
    with pytest.raises(RuntimeError, match='abort'):
        with root(model) as (connection, current):
            experimental_sync(connection, current, {('objects', 7): dict(s=1, w=None)})
            raise RuntimeError('abort')
    with root(model) as (connection, current):
        assert connection.execute(select(member.rows).where(member.rows.c.entity_type == 'objects',
            member.rows.c.entity_id == 7)).first() is None


def test_experimental_sync_preserves_kind_with_unknown_coverage(model):
    with root(model) as (connection, current):
        member.request(connection, current)
    finish(model)
    with root(model) as (connection, current):
        connection.execute(update(member.replays).where(member.replays.c.entity_type == 'objects').values(protocol=9))
        previous = list(connection.execute(select(member.rows).where(member.rows.c.entity_type == 'objects')
            .order_by(member.rows.c.entity_id)))
        experimental_sync(connection, current, {('objects', 1): None, ('objects', 2): dict(s=999),
                                                 ('objects', 7): dict(s=1)})
        assert list(connection.execute(select(member.rows).where(member.rows.c.entity_type == 'objects')
            .order_by(member.rows.c.entity_id))) == previous


@pytest.mark.parametrize('scenario', ['initial', 'replay', 'changed', 'deleted'])
def test_full_root_membership_equivalence_and_latency(quantum_db, monkeypatch, record_property, scenario):
    from app import console_executive_readiness as ready, executive_summary_automation as automatic, main
    db, _ = quantum_db
    automatic.prepare(db)
    monkeypatch.setattr(ready, 'preparation_turn', lambda *_: 1)
    monkeypatch.setattr(ready, '_unfinished', lambda *_: 1)
    if scenario != 'initial':
        assert rm.consume(db, batch_size=300, budget_seconds=30)['processed'] == 300
        with db.begin() as connection:
            if scenario == 'changed':
                connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id <= 300).values(state='FAILED'))
            elif scenario == 'deleted':
                connection.execute(main.ObjectRecord.__table__.delete().where(main.ObjectRecord.id <= 300))
            else:
                current = rm.state(connection)
                connection.execute(rm.changes.insert(), [dict(tenant_id=current['tenant_id'], entity_type='objects',
                    entity_id=i, source_id=1, previous_source_id=1, bootstrap=False,
                    queued_at=rm.now(), changed_at=rm.now()) for i in range(1, 301)])
    reference = member.sync
    samples = {'reference': [], 'candidate': []}
    expected = None
    for policy in ('reference', 'candidate', 'candidate', 'reference') * 2:
        monkeypatch.setattr(member, 'sync', reference if policy == 'reference' else experimental_sync)
        with db.connect() as connection:
            transaction = connection.begin()
            try:
                assert rm._lock(connection)
                with timing.capture() as trace, timing.observe(connection):
                    start = time.perf_counter()
                    result = rm._consume(db, batch_size=300, budget_seconds=30, _connection=connection)
                    elapsed = time.perf_counter() - start
                    measured = trace.snapshot()
                assert result['processed'] == 300
                actual = {table.name: list(connection.execute(select(table).order_by(*table.primary_key)))
                    for table in (rm.ledger, rm.cells, facts.facts, member.rows, inventory.live)}
                actual['source_checkpoints'] = list(connection.execute(select(ready.scopes.cursors).where(
                    ready.scopes.cursors.c.entity_type == ready.KIND).order_by(*ready.scopes.cursors.primary_key)))
                actual['work'] = (result['processed'], result['inventory_processed'], result['version'])
                actual['inbox'] = list(connection.execute(select(rm.changes.c.entity_type, rm.changes.c.entity_id,
                    rm.changes.c.source_id, rm.changes.c.previous_source_id).order_by(*rm.changes.primary_key)))
                assert expected is None or actual == expected
                expected = actual
                samples[policy].append(dict(seconds=elapsed, phases=measured))
            finally:
                transaction.rollback()
    evidence = dict(backend=db.dialect.name, scenario=scenario, rows=300, same_state=True,
        samples=samples, medians={name: median(item['seconds'] for item in values) for name, values in samples.items()})
    record_property('kei_membership_root', json.dumps(evidence))
