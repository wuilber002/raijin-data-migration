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


def test_legacy_unindexed_document_stays_read_only(stored):
    connection, current, items, row = stored
    pages.discard(connection, 'active', 24)
    assert pages.read(connection, row, 300, 50)['items'] == items[100:150]
    assert not connection.execute(select(rm.cells)).first()
    rm._store(connection, current, 'ui/waves', 24, 8, {'items':items})
    assert connection.execute(select(rm.snapshots)).mappings().one() == row
    assert len(connection.execute(select(rm.cells)).all()) == 3
    assert pages.read(connection, row, 300, 50)['items'] == items[100:150]
