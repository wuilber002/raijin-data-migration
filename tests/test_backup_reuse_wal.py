import os

import pytest
from sqlalchemy import text

from app import backup_reuse_wal as wal
from test_maintenance_postgres import postgres


def test_wal_coverage_fails_closed():
    lock = b'rmgr: Heap len (rec/tot): 54/ 54, tx: 1, lsn: 0/100, prev 0/80, desc: LOCK xmax: 1\n'
    change = b'rmgr: Heap len (rec/tot): 54/ 54, tx: 1, lsn: 0/138, prev 0/100, desc: UPDATE blkref #0: rel 1663/42/987 blk 0\n'
    def check(lines):
        return wal.unchanged(lines, '0/100', '0/170', {'1663/42/987'})
    assert check([lock, change])
    for action in (b'UNKNOWN', b'TRUNCATE', b'UPDATE_OTHER'):
        assert not check([lock, change.replace(b'UPDATE', action)])
    for lines in ([], [lock], [change], [lock, change[:-1]], [lock, b'unrecognized\n'],
                  [lock, change.replace(b'987', b'988')], [lock, change.replace(b'prev 0/100', b'prev 0/88')]):
        assert not check(lines)
    assert not wal.verify('0/100', '0/170', 1, set(), command=['false'])


def test_record_alignment_includes_continuation_headers():
    assert wal._record_end(8192 - 32, 32) == 8192
    assert wal._record_end(8192 - 32, 54) == 8192 + 24 + 24
    assert wal._record_end(16777216 - 32, 54) == 16777216 + 40 + 24


@pytest.mark.skipif(not os.getenv('RAIJIN_TEST_WALDUMP'), reason='Dedicated disposable PostgreSQL only')
def test_real_wal_rejects_equal_size_change_and_truncate(postgres):
    command = [os.environ['RAIJIN_TEST_WALDUMP'], '-p', os.environ['RAIJIN_TEST_WALROOT']]
    with postgres.begin() as c:
        c.execute(text("INSERT INTO tasks VALUES (1,'READY')"))
        c.execute(text("CREATE TABLE volatile_control (id integer)"))
        c.execute(text("INSERT INTO volatile_control VALUES (1)"))
        allowed = set(c.scalars(text("""SELECT pg_catalog.pg_relation_filepath('volatile_control'::regclass)
            """)))
        allowed = {path.replace("base/", "1663/") for path in allowed}
        timeline = c.scalar(text("SELECT (pg_control_checkpoint()).timeline_id"))
    def mark():
        with postgres.begin() as c:
            return c.scalar(text("SELECT pg_current_wal_flush_lsn()::text"))
    start = mark()
    with postgres.begin() as c:
        c.execute(text("UPDATE volatile_control SET id=2"))
    middle = mark()
    assert wal.verify(start, middle, timeline, allowed, command=command)
    with postgres.begin() as c:
        c.execute(text("UPDATE tasks SET state='ERROR'"))
    after = mark()
    assert not wal.verify(start, after, timeline, allowed, command=command)
    with postgres.begin() as c:
        c.execute(text("TRUNCATE tasks"))
    assert not wal.verify(after, mark(), timeline, allowed, command=command)
