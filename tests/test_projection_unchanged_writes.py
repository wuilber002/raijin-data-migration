"""No-op packets keep physical tuples, real changes and ordinary row locks."""
import json
import time
from statistics import median

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.exc import OperationalError

from app import console_read_models as rm, console_read_facts as facts
from app import console_completion_membership as membership, console_inventory_generations as inv
from test_cost_pricing_reads_postgres import pricing_postgres
from test_executive_preparation_quantum import quantum_db
from test_executive_summary_view import summary_service
from test_maintenance_http import http_runtime


@pytest.fixture(params=['sqlite', 'postgresql'])
def write_db(request):
    db = (create_engine('sqlite+pysqlite:///:memory:') if request.param == 'sqlite'
          else request.getfixturevalue('pricing_postgres'))
    with db.begin() as c:
        for table in (rm.ledger, facts.facts, membership.rows, inv.live):
            table.create(c)
    yield db
    if request.param == 'sqlite':
        db.dispose()


def packets(tenant='one', count=100):
    return [
        (rm.ledger, ('tenant_id', 'entity_type', 'entity_id'), ('payload_json',),
         [dict(tenant_id=tenant, entity_type='objects', entity_id=i, payload_json='{"s":1}')
          for i in range(count)]),
        (facts.facts, ('tenant_id', 'entity_type', 'entity_id'),
         ('source_id', 'wave_id', 'state', 'attempted', 'pending', 'scheduled', 'expiry_accounted'),
         [dict(tenant_id=tenant, entity_type='objects', entity_id=i, source_id=1, wave_id=None,
               state='TRANSFERRED', attempted=False, pending=False, scheduled=False, expiry_accounted=True)
          for i in range(count)]),
        (membership.rows, ('tenant_id', 'entity_type', 'entity_id'),
         ('protocol', 'valid', 'source_id', 'wave_id'),
         [dict(tenant_id=tenant, entity_type='objects', entity_id=i, protocol=membership.VERSION,
               valid=True, source_id=1, wave_id=None) for i in range(count)]),
        (inv.live, ('tenant_id', 'object_id'), ('source_id', 'payload_json'),
         [dict(tenant_id=tenant, object_id=i, source_id=1, payload_json='{"b":10}')
          for i in range(count)]),
    ]


def write(c, packet, optimized=True):
    table, keys, updates, rows = packet
    if table is inv.live:
        inv._upsert(c, table, rows, keys, updates, skip_unchanged=optimized)
    else:
        rm._upsert(c, table, rows, keys, updates, bulk_parameters=True, skip_unchanged=optimized)


def physical(c, table):
    if c.dialect.name == 'postgresql':
        return list(c.execute(text('SELECT ctid::text, xmin::text FROM ' + table.name + ' ORDER BY ctid')))
    return c.scalar(text('SELECT total_changes()'))


def test_identical_replay_does_not_create_physical_updates(write_db):
    with write_db.begin() as c:
        for packet in packets():
            write(c, packet)
            before = physical(c, packet[0])
            write(c, packet)
            assert physical(c, packet[0]) == before
            assert len(list(c.execute(select(packet[0])))) == 100


def test_default_upsert_remains_opt_in_and_keeps_original_update_behavior(write_db):
    table, keys, updates, rows = packets(count=1)[0]
    with write_db.begin() as c:
        rm._upsert(c, table, rows, keys, updates, bulk_parameters=True)
        before = physical(c, table)
        rm._upsert(c, table, rows, keys, updates, bulk_parameters=True)
        assert physical(c, table) != before


def test_changes_null_transitions_and_tenants_are_preserved(write_db):
    with write_db.begin() as c:
        for packet in packets(count=3) + packets('other', count=3):
            write(c, packet)
        for packet in packets(count=3):
            table, keys, updates, rows = packet
            if 'wave_id' in updates:
                for row in rows:
                    row['wave_id'] = 37
                write(c, packet)
                for row in rows:
                    row['wave_id'] = None
            else:
                for row in rows:
                    row['payload_json'] = '{"changed":true}'
            write(c, packet)
            actual = list(c.execute(select(table).where(table.c.tenant_id == 'one')).mappings())
            for expected in rows:
                identity = expected.get('entity_id', expected.get('object_id'))
                row = next(r for r in actual if r.get('entity_id', r.get('object_id')) == identity)
                assert all(row[k] == v for k, v in expected.items())
            other = list(c.execute(select(table).where(table.c.tenant_id == 'other')).mappings())
            assert len(other) == 3
            if 'payload_json' in updates:
                assert all(r['payload_json'] != '{"changed":true}' for r in other)


def test_rollbacks_keep_original_values_and_retry_is_exact(write_db):
    with write_db.begin() as c:
        for packet in packets(count=4):
            write(c, packet)
    with pytest.raises(RuntimeError), write_db.begin() as c:
        for packet in packets(count=5):
            write(c, packet)
        raise RuntimeError('whole Root failed')
    with write_db.begin() as c:
        for packet in packets(count=4):
            assert len(list(c.execute(select(packet[0])))) == 4
            write(c, packet)


def test_noop_conflict_does_not_skip_a_locked_row(write_db):
    if write_db.dialect.name != 'postgresql':
        pytest.skip('Real PostgreSQL conflict locks')
    packet = packets(count=1)[0]
    with write_db.begin() as c:
        write(c, packet)
    with write_db.begin() as blocker:
        blocker.execute(select(rm.ledger).with_for_update())
        with pytest.raises(OperationalError) as caught, write_db.begin() as c:
            c.exec_driver_sql("SET LOCAL lock_timeout='100ms'")
            write(c, packet)
        assert caught.value.orig.sqlstate == '55P03'
    with write_db.begin() as c:
        write(c, packet)


def test_actual_facts_writer_keeps_aliases_and_identical_tuple_versions(write_db):
    changes = {('objects', i): dict(s=1, w=10, t='TRANSFERRED',
               fact_completed_at='2026-12-10T10:00:00+00:00') for i in range(100)}
    with write_db.begin() as c:
        facts.sync(c, 'one', changes)
        before = physical(c, facts.facts)
        facts.sync(c, 'one', changes)
        assert physical(c, facts.facts) == before
        facts.sync(c, 'one', {key: None for key in changes})
        assert list(c.execute(select(facts.facts))) == []


def test_replay_benchmark_has_equal_data_and_records_all_samples(write_db, record_property):
    selected = packets(count=300)
    with write_db.begin() as c:
        for packet in selected:
            write(c, packet)
    samples = {'reference': [], 'unchanged_guard': []}
    states = {}
    for policy in ('reference', 'unchanged_guard', 'unchanged_guard', 'reference') * 2:
        with write_db.connect() as c:
            transaction = c.begin()
            try:
                before = time.perf_counter()
                for packet in selected:
                    write(c, packet, policy != 'reference')
                samples[policy].append(time.perf_counter() - before)
                states[policy] = [list(c.execute(select(p[0]).order_by(*p[0].primary_key)))
                                  for p in selected]
            finally:
                transaction.rollback()
    assert states['reference'] == states['unchanged_guard']
    result = dict(backend=write_db.dialect.name, rows_per_table=300, tables=4,
                  scenario='identical_replay_not_initial_insert', samples=samples,
                  medians={key: median(values) for key, values in samples.items()})
    record_property('kei_unchanged_replay', json.dumps(result))
    print('KEI_UNCHANGED_REPLAY ' + json.dumps(result, sort_keys=True))


def test_postgres_identical_facts_reduce_update_wal_without_skipping_conflicts(write_db, record_property):
    if write_db.dialect.name != 'postgresql':
        pytest.skip('Actual PostgreSQL WAL instrumentation')
    from sqlalchemy import or_
    from sqlalchemy.dialects.postgresql import insert
    packet = packets(count=300)[1]
    table, keys, updates, rows = packet
    with write_db.begin() as c:
        write(c, packet)
    plans = {}
    for policy in ('reference', 'unchanged_guard'):
        with write_db.connect() as c:
            transaction = c.begin()
            try:
                query = insert(table).values(rows)
                changed = or_(*(table.c[name].is_distinct_from(query.excluded[name]) for name in updates))
                query = query.on_conflict_do_update(index_elements=keys,
                    set_={name: query.excluded[name] for name in updates},
                    where=changed if policy == 'unchanged_guard' else None)
                sql = str(query.compile(dialect=c.dialect, compile_kwargs={'literal_binds': True}))
                plans[policy] = c.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) ' + sql).scalar_one()[0]
            finally:
                transaction.rollback()
    guarded, reference = plans['unchanged_guard']['Plan'], plans['reference']['Plan']
    assert guarded['Conflicting Tuples'] == reference['Conflicting Tuples'] == 300
    assert guarded['Rows Removed by Conflict Filter'] == 300
    assert guarded.get('WAL Bytes', 0) < reference['WAL Bytes']
    record_property('kei_unchanged_facts_wal', json.dumps(plans))


@pytest.mark.parametrize('scenario', ['initial_insert', 'identical_replay', 'replay_with_timestamps'])
def test_real_root_preserves_state_and_records_initial_and_replayed_inputs(
        quantum_db, monkeypatch, record_property, scenario):
    from app import console_executive_readiness as ready, executive_summary_automation as automatic
    from app import console_preparation_timing as timing
    db, _client = quantum_db
    if scenario == 'replay_with_timestamps':
        from datetime import timedelta
        from sqlalchemy import update
        from app import main
        at = main.utcnow() - timedelta(days=1)
        with main.SessionLocal.begin() as session:
            session.execute(update(main.ObjectRecord).where(main.ObjectRecord.source_id == 1)
                            .values(state='TRANSFERRED', transferred_at=at, restored_at=at))
    automatic.prepare(db)
    monkeypatch.setattr(ready, 'preparation_turn', lambda *_a: 1)
    # Hold admission constant in BOTH variants; this benchmark is not a
    # fairness test and must not rotate to the unrelated two-object source.
    monkeypatch.setattr(ready, '_unfinished', lambda *_a: 1)
    if scenario != 'initial_insert':
        assert rm.consume(db, batch_size=300)['processed'] == 300
        with db.begin() as c:
            current = rm.state(c)
            c.execute(rm.changes.insert(), [dict(tenant_id=current['tenant_id'], entity_type='objects',
                entity_id=i, source_id=1, previous_source_id=1, bootstrap=False,
                queued_at=rm.now(), changed_at=rm.now()) for i in range(1, 301)])
    original_rm, original_inv = rm._upsert, inv._upsert
    def reference_rm(*args, **kwargs):
        kwargs['skip_unchanged'] = False
        return original_rm(*args, **kwargs)
    def reference_inv(*args, **kwargs):
        kwargs['skip_unchanged'] = False
        return original_inv(*args, **kwargs)
    samples = {'reference': [], 'unchanged_guard': []}
    states = {}
    for policy in ('reference', 'unchanged_guard', 'unchanged_guard', 'reference') * 2:
        monkeypatch.setattr(rm, '_upsert', reference_rm if policy == 'reference' else original_rm)
        monkeypatch.setattr(inv, '_upsert', reference_inv if policy == 'reference' else original_inv)
        with db.connect() as c:
            transaction = c.begin()
            try:
                assert rm._lock(c)
                with timing.capture() as trace, timing.observe(c):
                    before = time.perf_counter()
                    result = rm._consume(db, batch_size=300, budget_seconds=30, _connection=c)
                    elapsed = time.perf_counter() - before
                    measured = trace.snapshot()
                assert result['processed'] == 300
                actual = {table.name: list(c.execute(select(table).order_by(*table.primary_key)))
                          for table in (rm.ledger, rm.cells, facts.facts, membership.rows, inv.live)}
                actual['work'] = (result['processed'], result['inventory_processed'], result['version'])
                actual['source_checkpoints'] = list(c.execute(select(ready.scopes.cursors).where(
                    ready.scopes.cursors.c.entity_type == ready.KIND).order_by(*ready.scopes.cursors.primary_key)))
                actual['inbox_identities'] = list(c.execute(select(
                    rm.changes.c.tenant_id, rm.changes.c.entity_type, rm.changes.c.entity_id,
                    rm.changes.c.source_id, rm.changes.c.previous_source_id, rm.changes.c.bootstrap)
                    .order_by(*rm.changes.primary_key)))
                if states:
                    assert actual == next(iter(states.values()))
                states[policy] = actual
                samples[policy].append(dict(seconds=elapsed, phases=measured))
            finally:
                transaction.rollback()
    result = dict(backend=db.dialect.name, scenario=scenario, rows=300, same_state=True,
                  samples=samples, medians={key: median(v['seconds'] for v in values)
                                           for key, values in samples.items()},
                  scope='isolated Root, not VM throughput or physical disk shrink')
    record_property('kei_unchanged_root', json.dumps(result))
    print('KEI_UNCHANGED_ROOT ' + json.dumps({k: v for k, v in result.items() if k != 'samples'}, sort_keys=True))
