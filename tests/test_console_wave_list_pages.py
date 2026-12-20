"""Wave offsets are transaction-local derivatives of one frozen publication."""
import json
import pytest
from sqlalchemy import create_engine, event, select, update
from app import console_read_models as rm, console_wave_list_pages as pages


@pytest.fixture
def stored():
    engine = create_engine('sqlite://')
    rm.snapshots.create(engine)
    rm.cells.create(engine)
    with engine.begin() as connection:
        current = dict(tenant_id='active', generation='a'*32, version=7)
        items = [dict(id=i*3, name=f'onda {i} · 日本語', nested=['[', ']', 'á']) for i in range(1, 252)]
        rm._store(connection, current, 'ui/waves', 24, 7, {'items':items})
        row = connection.execute(select(rm.snapshots)).mappings().one()
        assert row['payload_json'] == rm.dumps({'items':items})
        yield connection, current, items, row
    engine.dispose()


@pytest.mark.parametrize('damage', ['missing-tail', 'extra-tail', 'wrong-last', 'unindexed'])
def test_administrative_wave_check_verifies_tail_without_repair(stored, damage):
    connection, _, items, _ = stored
    cells = rm.cells
    if damage == 'missing-tail':
        connection.execute(cells.delete().where(cells.c.dimension == pages._key(753)))
    elif damage == 'extra-tail':
        connection.execute(cells.insert().values(tenant_id='active',scope_type=pages.SCOPE,
            scope_id=24,dimension=pages._key(754),metrics_json='[]'))
    elif damage == 'wrong-last':
        key = cells.c.dimension == pages._key(300)
        entry = json.loads(connection.scalar(select(cells.c.metrics_json).where(key)))
        entry[1] = 300
        connection.execute(cells.update().where(key).values(metrics_json=rm.dumps(entry)))
    else:
        pages.discard(connection, 'active', 24)
    statements = []
    def capture(_conn, _cursor, sql, *_args):
        statements.append(sql.lower())
    event.listen(connection, 'before_cursor_execute', capture)
    try:
        if damage == 'unindexed':
            pages.verify_pages(connection, 'active', 24, {'items':items})
            assert sum('substr(console_read_snapshots.payload_json' in sql for sql in statements)==1
        else:
            with pytest.raises(rm.ProjectionUnavailable):
                pages.verify_pages(connection, 'active', 24, {'items':items})
    finally:
        event.remove(connection, 'before_cursor_execute', capture)
    assert all(sql.startswith('select') for sql in statements)


def test_verification_rejects_changed_document_with_unchanged_offsets(stored):
    connection, _, items, row = stored
    connection.execute(update(rm.snapshots).values(payload_json=row['payload_json'].replace('onda', 'ONDA')))
    with pytest.raises(rm.ProjectionUnavailable):
        pages.verify_pages(connection, 'active', 24, {'items':items})


def test_verification_rejects_missing_tail_after_full_offset_page(stored):
    connection, current, _, _ = stored
    payload = {'items':[{'id':i} for i in range(1, 10002)]}
    rm._store(connection, current, 'ui/waves', 24, 8, payload)
    pages.verify_pages(connection, 'active', 24, payload)
    connection.execute(rm.cells.delete().where(rm.cells.c.dimension == pages._key(10001)))
    with pytest.raises(rm.ProjectionUnavailable):
        pages.verify_pages(connection, 'active', 24, payload)


def test_sparse_pages_fetch_only_requested_spans_and_no_repair(stored):
    connection, current, items, row = stored
    for cursor in (0, 2, 3, 297, 299, 300, 301, 450, 600, 750, 753, 999):
        statements = []
        def capture(_conn, _cursor, sql, *_args):
            statements.append(sql.lower())
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            result = pages.read(connection, row, cursor, 100)
        finally:
            event.remove(connection, 'before_cursor_execute', capture)
        assert result['items'] == [item for item in items if item['id'] > cursor][:100]
        assert all(sql.startswith('select') for sql in statements)
        reads = [sql for sql in statements if 'console_read_snapshots' in sql]
        assert len(reads) == 1
        assert all('substr(console_read_snapshots.payload_json' in sql for sql in reads)
    rm._store(connection, current, 'ui/waves', 24, 7, {'items':items[:3]})
    assert not connection.execute(select(rm.cells)).first()
    short = connection.execute(select(rm.snapshots)).mappings().one()
    assert pages.read(connection, short, 3, 1)['items'] == items[1:2]


def test_replacement_rollback_and_cross_generation_are_fenced(stored):
    connection, current, items, row = stored
    save = connection.begin_nested()
    rm._store(connection, current, 'ui/waves', 24, 7, {'items':items[1:]})
    with pytest.raises(ValueError):
        pages.read(connection, row, 0, 5)
    save.rollback()
    assert pages.read(connection, row, 0, 5)['items'] == items[:5]
    with pytest.raises(ValueError):
        pages.read(connection, dict(row, generation='b'*32), 0, 5)
    connection.execute(update(rm.snapshots).values(payload_json=row['payload_json'].replace('onda', 'ONDA')))
    with pytest.raises(ValueError):
        pages.read(connection, row, 0, 5)


def test_crossing_page_refuses_nonadjacent_offsets_before_fetching_body(stored):
    connection, _, _, row = stored
    key = rm.cells.c.dimension == pages._key(600)
    entry = json.loads(connection.scalar(select(rm.cells.c.metrics_json).where(key)))
    entry[4] += 1
    connection.execute(update(rm.cells).where(key).values(metrics_json=rm.dumps(entry)))
    with pytest.raises(ValueError, match='Invalid wave page index'):
        pages.read(connection, row, 297, 100)
    assert len(pages.read(connection, row, 0, 100)['items']) == 100


@pytest.mark.parametrize('damage', ['missing', 'malformed', 'extra'])
def test_duplicate_publication_repairs_only_damaged_index(stored, damage, monkeypatch):
    connection, current, items, row = stored
    expected = connection.execute(select(rm.cells).order_by(rm.cells.c.dimension)).all()
    key = rm.cells.c.dimension == pages._key(600)
    if damage == 'missing':
        connection.execute(rm.cells.delete().where(key))
    elif damage == 'malformed':
        connection.execute(update(rm.cells).where(key).values(metrics_json='x'*10000))
    else:
        connection.execute(rm.cells.insert().values(tenant_id='active', scope_type=pages.SCOPE,
            scope_id=24, dimension=pages._key(999), metrics_json='{}'))
    monkeypatch.setattr(rm, '_notify_publication', lambda *_: pytest.fail('Index repair republished data'))
    rm._store(connection, current, 'ui/waves', 24, 8, {'items':items})
    assert connection.execute(select(rm.cells).order_by(rm.cells.c.dimension)).all() == expected
    assert connection.execute(select(rm.snapshots)).mappings().one() == row
    assert pages.read(connection, row, 300, 100)['items'] == items[100:200]
    monkeypatch.setattr(pages, 'publish', lambda *_: pytest.fail('Healthy offsets were rewritten'))
    rm._store(connection, current, 'ui/waves', 24, 8, {'items':items})


def test_duplicate_checks_beyond_first_offset_page(stored):
    connection, current, _, _ = stored
    payload = {'items': [{'id':i} for i in range(1, 10102)]}
    rm._store(connection, current, 'ui/waves', 24, 8, payload)
    connection.execute(rm.cells.delete().where(rm.cells.c.dimension == pages._key(10100)))
    rm._store(connection, current, 'ui/waves', 24, 9, payload)
    row = connection.execute(select(rm.snapshots)).mappings().one()
    assert row['version'] == 8
    assert pages.read(connection, row, 10000, 100)['items'] == payload['items'][10000:10100]


def test_large_unindexed_read_is_bounded_until_worker_repairs(stored):
    connection, current, _, _ = stored
    payload = {'items': [{'id':i, 'name':'x'*8000} for i in range(1, 302)]}
    rm._store(connection, current, 'ui/waves', 24, 8, payload)
    pages.discard(connection, 'active', 24)
    row = connection.execute(select(rm.snapshots)).mappings().one()
    statements = []
    def capture(_conn, _cursor, sql, params, *_args):
        statements.append((sql.lower(), params))
    event.listen(connection, 'before_cursor_execute', capture)
    try:
        with pytest.raises(ValueError, match='requires a page index'):
            pages.read(connection, row, 150, 100)
    finally:
        event.remove(connection, 'before_cursor_execute', capture)
    assert all(sql.startswith('select') for sql, _ in statements)
    reads = [(sql, params) for sql, params in statements if 'console_read_snapshots' in sql]
    assert len(reads) == 1 and 'substr(console_read_snapshots.payload_json' in reads[0][0]
    assert reads[0][1][:2] == (1, 2 * pages.MAX_CHARS + 2)
    rm._store(connection, current, 'ui/waves', 24, 9, payload)
    assert pages.read(connection, row, 150, 100)['items'] == payload['items'][150:250]


@pytest.mark.parametrize('ids', [[1, 2, 2], [1, 3, 2], [True], [0], [2**63]])
def test_unindexed_read_rejects_invalid_order_even_beyond_requested_page(stored, ids):
    connection, _, _, row = stored
    pages.discard(connection, 'active', 24)
    connection.execute(update(rm.snapshots).values(payload_json=rm.dumps({'items':[{'id':i} for i in ids]})))
    with pytest.raises(ValueError, match='Invalid wave order'):
        pages.read(connection, row, 0, 1)


def test_legacy_unindexed_document_stays_read_only(stored):
    connection, current, items, row = stored
    pages.discard(connection, 'active', 24)
    assert pages.read(connection, row, 300, 50)['items'] == items[100:150]
    assert not connection.execute(select(rm.cells)).first()
    rm._store(connection, current, 'ui/waves', 24, 8, {'items':items})
    assert connection.execute(select(rm.snapshots)).mappings().one() == row
    assert len(connection.execute(select(rm.cells)).all()) == 3
    assert pages.read(connection, row, 300, 50)['items'] == items[100:150]
