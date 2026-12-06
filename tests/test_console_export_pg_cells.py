"""Large-cell native transport: exact CSV, bounded driver values, no cloud."""

import csv
import hashlib
import io

import pytest
from sqlalchemy import bindparam, event, func, select, text, update

from app import console_export_pg_snapshot as native, console_export_pg_cells as cells
from test_console_export_pg_snapshot import database
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('body', [
    None, '', 'simple', 'a\rb', 'a,b', 'a"b', 'a\nb', 'áç😀漢字',
    'no quotes ' * (cells.PART_CHARS // 2),
    ('😀á' * cells.PART_CHARS) + ',"\nlast',
    ('x' * (cells.PART_CHARS - 1)) + '"' + ('y' * cells.PART_CHARS),
])
def test_fragmented_cell_matches_exact_legacy_csv_bytes(database, body):
    engine, records = database
    with engine.begin() as connection:
        connection.execute(update(records).where(records.c.id == 1).values(body=body))
    with native.Snapshot(engine) as snapshot:
        cell = cells.prepare(snapshot, select(records.c.body).where(records.c.id == bindparam('identity')), {'identity': 1})
        raw = list(cell.fragments())
        assert all(0 < len(part) <= cells.PART_CHARS * 4 for part in raw)
        assert b''.join(raw) == (body or '').encode('utf-8')
        output = list(cell.csv_fragments())
        assert all(0 < len(part) <= cells.PART_CHARS * 8 for part in output)
        expected = io.StringIO(newline='')
        csv.writer(expected, lineterminator='\n').writerow([body, 'following-cell'])
        assert b''.join(output) + b',following-cell\n' == expected.getvalue().encode('utf-8')
    assert snapshot.acknowledged


def test_large_cell_keeps_same_snapshot_while_inline_server_cursor_is_open(database):
    engine, records = database
    original = ('chunk"😀\n' * cells.PART_CHARS) + 'end'
    with engine.begin() as connection:
        connection.execute(update(records).where(records.c.id == 1).values(body=original))
    with native.Snapshot(engine, limits=native.Limits(batch_rows=1)) as snapshot:
        inline = snapshot.batches(select(records.c.id).order_by(records.c.id))
        assert next(inline)[0].id == 1
        cell = cells.prepare(snapshot, select(records.c.body).where(records.c.id == 1))
        fragments = cell.fragments()
        body = [next(fragments)]
        with engine.begin() as writer:
            writer.execute(update(records).where(records.c.id == 1).values(body='replacement'))
        body.extend(fragments)
        assert b''.join(body) == original.encode('utf-8')
        assert [row.id for batch in inline for row in batch] == list(range(2, 8))
    with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_CLOSED$'):
        list(cell.fragments())


def test_metadata_and_fragments_never_select_complete_text_across_driver(database):
    engine, records = database
    with engine.begin() as connection:
        connection.execute(update(records).where(records.c.id == 1).values(body='á' * (cells.PART_CHARS * 3)))
    captured = []
    def executed(_connection, _cursor, sql, *_args):
        if 'detailed_snapshot_fixture' in sql:
            captured.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', executed)
    try:
        with native.Snapshot(engine) as snapshot:
            cell = cells.prepare(snapshot, select(records.c.body).where(records.c.id == 1))
            assert sum(map(len, cell.fragments())) == cells.PART_CHARS * 6
    finally:
        event.remove(engine, 'before_cursor_execute', executed)
    assert len(captured) == 4
    assert captured[0].startswith('select char_length(') and 'octet_length(' in captured[0]
    assert all(sql.startswith('select substr(') for sql in captured[1:])
    assert all(' limit ' in sql for sql in captured)


def test_missing_nonunique_and_invalid_cell_selects_fail_without_guessing(database):
    engine, records = database
    with native.Snapshot(engine) as snapshot:
        for statement in [text('SELECT body FROM detailed_snapshot_fixture'), select(records)]:
            with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_CELL_SELECT_REQUIRED$'):
                cells.prepare(snapshot, statement)
        with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_ROW_MISSING$'):
            cells.prepare(snapshot, select(records.c.body).where(records.c.id == 99))
        with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_ROW_NOT_UNIQUE$'):
            cells.prepare(snapshot, select(records.c.body))


def test_maintenance_interrupts_large_cell_before_another_fragment(database):
    from app import maintenance
    engine, records = database
    with engine.begin() as connection:
        connection.execute(update(records).where(records.c.id == 1).values(body='x' * cells.PART_CHARS * 3))
    with native.Snapshot(engine) as snapshot:
        fragments = cells.prepare(snapshot, select(records.c.body).where(records.c.id == 1)).fragments()
        assert len(next(fragments)) == cells.PART_CHARS
        with engine.begin() as connection:
            connection.execute(update(maintenance.control).values(active=True))
        with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_MAINTENANCE$'):
            next(fragments)
    assert snapshot.acknowledged


def test_multimegabyte_native_cell_is_streamed_without_a_business_size_cap(database):
    engine, records = database
    motif = '😀,"\n'
    repetitions = 384 * 1024
    with engine.begin() as connection:
        connection.execute(update(records).where(records.c.id == 1).values(body=func.repeat(motif, repetitions)))
    digest = hashlib.sha256()
    expected = hashlib.sha256(b'"')
    for _ in range(repetitions):
        expected.update(motif.replace('"', '""').encode('utf-8'))
    expected.update(b'"')
    with native.Snapshot(engine) as snapshot:
        cell = cells.prepare(snapshot, select(records.c.body).where(records.c.id == 1))
        assert cell.size_bytes == len(motif.encode('utf-8')) * repetitions > 2 * 1024**2
        assert cell.chars == len(motif) * repetitions
        count = 0
        for part in cell.csv_fragments():
            assert len(part) <= cells.PART_CHARS * 8
            digest.update(part)
            count += 1
        assert count > 100
    assert snapshot.acknowledged and digest.digest() == expected.digest()
