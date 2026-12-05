"""Independent raw input pages, without installing any Root-derived tables."""
from datetime import datetime, timedelta, timezone
import re
import time

import pytest
from sqlalchemy import Column, MetaData, Table, create_engine, delete, event, inspect, select, text, update

from app import main, console_source_completion_originals as originals
from test_cost_pricing_reads_postgres import pricing_postgres

AT = datetime(2026, 12, 4, 20, tzinfo=timezone.utc)


@pytest.fixture(params=['sqlite', 'postgres'])
def db(request):
    engine = create_engine('sqlite+pysqlite:///:memory:') if request.param == 'sqlite' else request.getfixturevalue('pricing_postgres')
    # Exactly the physical original fields used by this boundary; no ORM
    # defaults, relationships, triggers, projection tables or packet codecs.
    metadata = MetaData()
    names = dict(originals.FIELDS)
    names['transfer_dispatch_batches'] += originals.TEXT_FIELDS
    names['sources'] = originals.SOURCE_FIELDS + ('completion_estimate_json', 'name', 'aws_endpoint_snapshot_json')
    names['runtime_settings'] = originals.SETTINGS_FIELDS
    for kind, fields in names.items():
        original = main.Base.metadata.tables[kind]
        columns = ['id'] + list(fields)
        if kind == 'objects': columns += ['object_key', 'metadata_json']
        if kind == 'events': columns += ['message', 'wave_id']
        Table(kind, metadata, *(Column(name, original.c[name].type, primary_key=name == 'id') for name in columns))
    with engine.begin() as connection:
        metadata.create_all(connection)
        def put(kind, rows):
            for row in rows: connection.execute(metadata.tables[kind].insert().values(**row))
        put('sources', [dict(id=1, status='DISCOVERED',
            completion_estimate_json='{"schema":3,"link_mbps":0}', name='private source',
            aws_endpoint_snapshot_json='SECRET PROFILE'), dict(id=2, status='DISCOVERING')])
        connection.execute(metadata.tables['runtime_settings'].insert().values(id=1,
            max_throughput_mbps=0, continuous_transfer_min_marginal_gain_mbps=7.5))
        put('objects', [dict(id=2, source_id=1, wave_id=8,
            size_bytes=2**60+3, state='VERIFIED', is_current_revision=True, delivery_integrity_status='OCI_ACCEPTED',
            restore_requested_at=AT, restored_at=AT+timedelta(microseconds=123456), object_key='PRIVATE KEY', metadata_json='SECRET'),
            dict(id=4, source_id=2, wave_id=8, size_bytes=17, state='TRANSFERRED', is_current_revision=False,
                delivery_integrity_status=None, restore_requested_at=None, restored_at=AT, object_key='FOREIGN PRIVATE KEY'),
            dict(id=6, source_id=1, wave_id=None, size_bytes=0, state='FAILED', is_current_revision=True,
                delivery_integrity_status=None, restore_requested_at=None, restored_at=None, object_key='last')])
        connection.execute(metadata.tables['waves'].insert().values(id=8, source_id=1, restore_tier='BULK',
            planned_restore_at=AT, predicted_restore_complete_seconds=0., transfer_observed_completed_at=AT))
        put('transfer_dispatch_batches', [dict(id=1, source_id=1, wave_id=8,
            started_at=AT, worker_target=0, observed_lane_mbps=0., observed_per_raiju_mbps=None,
            host_capacity_factor=0., marginal_gain_mbps=-.12345,
            host_capacity_reason='host 😀 é 漢字 '*4000+' original tail', autoscale_reason=None, reason=''),
            dict(id=2, source_id=2, wave_id=8, started_at=AT, worker_target=3, host_capacity_reason='foreign')])
    yield engine, metadata.tables
    if request.param == 'sqlite': engine.dispose()


def capture(engine):
    statements = []
    def record(_c, _cu, statement, params, *_a): statements.append((' '.join(statement.lower().split()), params))
    event.listen(engine, 'before_cursor_execute', record)
    return statements, record


def test_exact_sparse_pk_pages_preserve_foreign_members_large_integers_and_paid_eof(db):
    engine, _ = db
    statements, record = capture(engine)
    try:
        with engine.connect() as connection, originals.Originals(connection, 1) as reader:
            ceiling = reader.frontier('objects')
            first = reader.page('objects', ceiling=ceiling, limit=1)
            second = reader.page('objects', after=first['after'], ceiling=ceiling, limit=1)
            third = reader.page('objects', after=second['after'], ceiling=ceiling, limit=1)
            eof = reader.page('objects', after=third['after'], ceiling=ceiling, limit=1)
    finally: event.remove(engine, 'before_cursor_execute', record)
    assert ceiling == 6
    assert [page['items'][0]['id'] for page in (first, second, third)] == [2, 4, 6]
    assert not any(page['done'] for page in (first, second, third))
    assert eof['done'] and not eof['items'] and eof['after'] == 6
    assert first['items'][0]['size_bytes'] == 2**60+3
    assert second['items'][0]['source_id'] == 2 and second['items'][0]['wave_id'] == 8
    assert second['items'][0]['restore_requested_at'] is None and second['items'][0]['restored_at'] is not None
    assert third['items'][0]['size_bytes'] == 0 and third['items'][0]['wave_id'] is None
    for sql, parameters in statements:
        assert not any(word in sql for word in ('object_key', 'metadata_json', 'count(', 'max(', ' join ', 'console_'))
        if ' offset ' in sql:
            assert engine.dialect.name == 'sqlite' and parameters[-1] == 0
    reads = [sql for sql, _ in statements if sql.startswith('select ') and ' from objects ' in sql]
    assert len(reads) == 5 and all('limit' in sql and 'order by objects.id' in sql for sql in reads)


def test_original_metadata_uses_only_source_settings_pks_and_never_loads_secrets_or_installs_root(db):
    engine, _ = db
    statements, record = capture(engine)
    try:
        with engine.connect() as connection, originals.Originals(connection, 1) as reader:
            value = reader.metadata()
    finally: event.remove(engine, 'before_cursor_execute', record)
    assert value['source']['completion_estimate_json'] == '{"schema":3,"link_mbps":0}'
    assert value['settings'] == dict(max_throughput_mbps=0, continuous_transfer_min_marginal_gain_mbps=7.5)
    assert all(word not in str(value) for word in ('SECRET', 'private source', 'PRIVATE KEY'))
    assert not any(word in sql for sql, _ in statements for word in ('aws_endpoint', 'secret', 'console_', ' join '))
    assert len([sql for sql, _ in statements if sql.startswith('select ')]) == 2
    with engine.connect() as connection:
        assert not any(name.startswith('console_') for name in inspect(connection).get_table_names())


def test_fixed_dependency_lookup_preserves_absence_and_cross_owner_metadata(db):
    engine, _ = db
    with engine.connect() as connection, originals.Originals(connection, 1) as reader:
        rows = reader.lookup('objects', [99, 4, 2])
        assert list(rows) == [99, 4, 2] and rows[99] is None
        assert rows[4]['source_id'] == 2 and rows[4]['wave_id'] == 8
        assert reader.lookup('waves', [8])[8]['source_id'] == 1
        assert reader.lookup('objects', []) == {}


def test_batch_metadata_never_downloads_text_and_fragments_reconstruct_complete_unicode_null_and_empty(db):
    engine, tables = db
    with engine.connect() as connection:
        expected = connection.scalar(select(tables['transfer_dispatch_batches'].c.host_capacity_reason).where(
            tables['transfer_dispatch_batches'].c.id == 1))
    statements, record = capture(engine)
    try:
        with engine.connect() as connection, originals.Originals(connection, 1) as reader:
            row = reader.page('transfer_dispatch_batches', ceiling=2)['items'][0]
            assert row['host_capacity_reason_bytes'] == len(expected.encode())
            assert row['autoscale_reason_bytes'] is None and row['reason_bytes'] == 0
            assert row['worker_target'] == 0 and row['host_capacity_factor'] == 0.
            assert not set(originals.TEXT_FIELDS) & row.keys()
            pieces, offset = [], 0
            while True:
                part = reader.text(1, 'host_capacity_reason', offset=offset, limit=731)
                assert len(part['body']) <= 731
                pieces.append(part['body'])
                offset = part['next_offset']
                if offset is None: break
            assert ''.join(pieces) == expected
            assert reader.text(1, 'autoscale_reason')['body'] is None
            assert reader.text(1, 'reason')['body'] == ''
    finally: event.remove(engine, 'before_cursor_execute', record)
    reads = [sql for sql, _ in statements if ' from transfer_dispatch_batches ' in sql]
    assert reads and all('substr(' in sql or 'octet_length(' in sql or 'cast(' in sql for sql in reads)
    assert not any('console_' in sql or re.search(r'(?<![a-z_])length\(transfer_dispatch_batches.host_capacity_reason\)', sql)
        for sql in reads)


@pytest.mark.parametrize('kind', list(originals.FIELDS))
def test_every_original_category_is_a_bounded_pk_walk_without_derived_or_text_columns(db, kind):
    engine, _ = db
    with engine.connect() as connection, originals.Originals(connection, 1) as reader:
        cap = reader.frontier(kind)
        result = reader.page(kind, ceiling=cap, limit=3)
        assert result['kind'] == kind and result['ceiling'] == cap and len(result['items']) <= 3


def test_unit_guard_rejects_writes_and_detaches_before_caller_checkpoint(db):
    engine, tables = db
    with engine.begin() as connection:
        with pytest.raises(originals.OriginalInputUnavailable, match='WRITE_FORBIDDEN'):
            with originals.Originals(connection, 1):
                connection.execute(update(tables['waves']).values(restore_tier='STANDARD'))
        assert connection.scalar(select(tables['waves'].c.restore_tier)) == 'BULK'
        # This stand-in for a caller's checkpoint proves the SELECT-only
        # guard has left; the helper neither committed nor rolled back it.
        connection.execute(update(tables['waves']).values(restore_tier='STANDARD'))
        assert connection.get_transaction().is_active
    with engine.connect() as connection:
        assert connection.scalar(select(tables['waves'].c.restore_tier)) == 'STANDARD'


def test_budget_admission_happens_before_original_body_queries_and_time_is_not_renewed(db, monkeypatch):
    engine, _ = db
    statements, record = capture(engine)
    try:
        with engine.connect() as connection, originals.Originals(connection, 1, max_bytes=1) as reader:
            with pytest.raises(originals.OriginalInputUnavailable, match='BYTE_ADMISSION'): reader.metadata()
            with pytest.raises(originals.OriginalInputUnavailable, match='BYTE_ADMISSION'): reader.page('objects', ceiling=6)
            with pytest.raises(originals.OriginalInputUnavailable, match='BYTE_ADMISSION'): reader.text(1, 'host_capacity_reason')
            with pytest.raises(originals.OriginalInputUnavailable, match='BYTE_ADMISSION'): reader.lookup('objects', [2])
        with engine.connect() as connection, originals.Originals(connection, 1) as reader:
            deadline = reader.deadline
            monkeypatch.setattr(originals.time, 'monotonic', lambda: deadline+1)
            with pytest.raises(originals.OriginalInputUnavailable, match='TIME_BUDGET'): reader.frontier('objects')
            assert reader.deadline == deadline
    finally: event.remove(engine, 'before_cursor_execute', record)
    assert not any(' from '+kind+' ' in sql for sql, _ in statements for kind in originals.FIELDS)
    assert not any(' from sources ' in sql or ' from runtime_settings ' in sql for sql, _ in statements)


def test_unit_budget_is_cumulative_and_does_not_reset_between_pages(db):
    engine, _ = db
    with engine.connect() as connection, originals.Originals(connection, 1, max_bytes=originals.ROW_BYTES) as reader:
        assert reader.page('objects', ceiling=6, limit=1)['after'] == 2
        with pytest.raises(originals.OriginalInputUnavailable, match='BYTE_ADMISSION'):
            reader.page('objects', after=2, ceiling=6, limit=1)


def test_large_basis_fails_explicitly_never_truncates_or_loads_other_source_config(db):
    engine, tables = db
    with engine.begin() as connection:
        connection.execute(update(tables['sources']).where(tables['sources'].c.id == 1)
            .values(completion_estimate_json='x'*(originals.MAX_BASIS+100)))
    with engine.connect() as connection, originals.Originals(connection, 1) as reader:
        with pytest.raises(originals.OriginalInputUnavailable, match='BASIS_OVERSIZED'): reader.metadata()


def test_original_fragments_reject_foreign_missing_invalid_offset_and_arbitrary_columns(db):
    engine, _ = db
    with engine.connect() as connection, originals.Originals(connection, 1) as reader:
        with pytest.raises(originals.OriginalInputUnavailable, match='FOREIGN_TEXT'): reader.text(2, 'host_capacity_reason')
        with pytest.raises(originals.OriginalInputUnavailable, match='BATCH_MISSING'): reader.text(99, 'host_capacity_reason')
        with pytest.raises(originals.OriginalInputUnavailable, match='TEXT_OFFSET'): reader.text(1, 'autoscale_reason', offset=1)
        with pytest.raises(originals.OriginalInputUnavailable, match='TEXT_OFFSET'): reader.text(1, 'reason', offset=1)
        with pytest.raises(ValueError): reader.text(1, 'aws_secret_access_key')
        with pytest.raises(ValueError): reader.lookup('objects', [2, 2])
        with pytest.raises(ValueError): reader.lookup('objects', [True])
        with pytest.raises(ValueError): reader.lookup('objects', list(range(1, 102)))
        with pytest.raises(ValueError): reader.page('objects', after=7, ceiling=6)
        with pytest.raises(ValueError): reader.page('objects', ceiling=6, limit=True)
        with pytest.raises(ValueError): reader.page('objects', ceiling=6, limit=101)
        with pytest.raises(ValueError): reader.frontier('console_read_ledger')


def test_ceiling_is_not_misrepresented_as_a_change_fence_low_id_writes_remain_observable(db):
    engine, tables = db
    with engine.connect() as connection, originals.Originals(connection, 1) as reader:
        cap = reader.frontier('objects')
        first = reader.page('objects', ceiling=cap, limit=1)
    with engine.begin() as connection:
        connection.execute(tables['objects'].insert().values(id=1, source_id=1, size_bytes=99))
        connection.execute(delete(tables['objects']).where(tables['objects'].c.id == 4))
        connection.execute(update(tables['objects']).where(tables['objects'].c.id == 6).values(source_id=2))
    with engine.connect() as connection, originals.Originals(connection, 1) as reader:
        later = reader.page('objects', after=first['after'], ceiling=cap)
        assert [row['id'] for row in later['items']] == [6] and later['items'][0]['source_id'] == 2
        assert reader.lookup('objects', [1, 4])[4] is None
        assert reader.lookup('objects', [1])[1]['size_bytes'] == 99
        assert reader.frontier('objects') == cap  # A max-ID proof would be false.
        assert 'matches' not in later and 'state' not in later and 'promoted' not in later


@pytest.mark.parametrize('source, options', [(True, {}), (0, {}), (2**63, {}), (1, {'max_bytes': True}),
    (1, {'max_bytes': 0}), (1, {'budget_seconds': True}), (1, {'budget_seconds': float('nan')}),
    (1, {'budget_seconds': float('inf')}), (1, {'budget_seconds': 31}), (1, {'budget_seconds': 10**1000})])
def test_invalid_admission_cannot_open_queries(source, options):
    with pytest.raises(ValueError): originals.Originals(None, source, **options)


def test_calls_require_an_explicit_unit_and_do_not_create_a_transaction():
    reader = originals.Originals(None, 1)
    with pytest.raises(RuntimeError, match='Explicit'): reader.frontier('objects')


def test_enclosing_root_deadline_is_not_extended_but_old_transaction_budget_is_not_reused(db):
    engine, _ = db
    with engine.connect() as connection:
        transaction = connection.begin()
        expired = time.monotonic()-1
        connection.info['console_projection_budget'] = (transaction, expired)
        reader = originals.Originals(connection, 1, budget_seconds=30)
        assert reader.deadline == expired
        with pytest.raises(originals.OriginalInputUnavailable, match='TIME_BUDGET'):
            with reader: pytest.fail('An exhausted enclosing budget must not be renewed')
        transaction.rollback()
        with connection.begin():
            with originals.Originals(connection, 1) as reader:
                assert reader.deadline > time.monotonic() and reader.frontier('objects') == 6


def test_natural_postgres_plan_walks_only_the_admitted_pk_page_not_the_unrelated_history(db):
    engine, tables = db
    if engine.dialect.name != 'postgresql': pytest.skip('PostgreSQL natural planner evidence')
    with engine.begin() as connection:
        connection.execute(tables['objects'].insert(), [dict(id=100+index, source_id=2, size_bytes=1,
            state='DISCOVERED', object_key='not-selected', metadata_json='not-selected'*100)
            for index in range(10000)])
        connection.execute(text('ANALYZE objects'))
    statements, record = capture(engine)
    try:
        with engine.connect() as connection, originals.Originals(connection, 1) as reader:
            page = reader.page('objects', after=5099, ceiling=10099, limit=5)
    finally: event.remove(engine, 'before_cursor_execute', record)
    assert [row['id'] for row in page['items']] == [5100, 5101, 5102, 5103, 5104]
    query, params = next((sql, params) for sql, params in statements if ' from objects ' in sql)
    with engine.connect() as connection:
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+query, params).scalar_one()[0]['Plan']
    def nodes(node):
        yield node
        for child in node.get('Plans', []): yield from nodes(child)
    nodes = list(nodes(plan))
    assert nodes[0]['Node Type'] == 'Limit' and nodes[0]['Actual Rows'] == 5
    assert any(node['Node Type'] == 'Index Scan' and node['Actual Rows'] == 5
        and node.get('Index Name') == 'objects_pkey' for node in nodes)
    assert not any(node['Node Type'] in {'Seq Scan', 'Sort', 'Aggregate'} for node in nodes)


def test_original_read_unit_also_works_in_a_real_readonly_transaction_without_implicit_defaults(db):
    engine, _ = db
    with engine.connect() as connection:
        transaction = connection.begin()
        if engine.dialect.name == 'postgresql': connection.execute(text('SET TRANSACTION READ ONLY'))
        with originals.Originals(connection, 1) as reader:
            assert reader.metadata()['source']['id'] == 1
            assert reader.page('objects', ceiling=6, limit=2)['after'] == 4
            assert reader.text(1, 'reason')['body'] == ''
        assert transaction.is_active
        transaction.rollback()
