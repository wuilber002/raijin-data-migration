"""The private board envelope installs empty and never repairs partial state."""
import re

import pytest
from sqlalchemy import BigInteger, create_engine, event, inspect
from sqlalchemy.ext.compiler import compiles

from app import console_flight_board_storage as storage
from app import console_source_raw_epochs as raw
from test_cost_pricing_reads_postgres import pricing_postgres


@compiles(BigInteger, 'sqlite')
def sqlite_big_integer(_type, _compiler, **_kwargs):
    return 'INTEGER'


@pytest.fixture(params=['sqlite', 'postgres'])
def database(request):
    engine = (create_engine('sqlite+pysqlite:///:memory:')
              if request.param == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    yield engine
    if request.param == 'sqlite':
        engine.dispose()


def test_inactive_envelope_is_empty_idempotent_and_never_reads_domain(database):
    statements = []
    def record(_connection, _cursor, sql, *_args):
        statements.append(' '.join(sql.lower().split()))
    event.listen(database, 'before_cursor_execute', record)
    try:
        with database.begin() as connection:
            assert storage.install_inactive(connection) is True
            assert storage.empty(connection) is True
        first_ddl = [sql for sql in statements if sql.startswith('create ')]
        with database.begin() as connection:
            assert storage.install_inactive(connection) is False
            assert storage.empty(connection) is True
    finally:
        event.remove(database, 'before_cursor_execute', record)
    assert len(first_ddl) == len(storage.TABLES)
    assert not any(re.search(r'\b(?:from|join|update|into)\s+'
                             r'(?:objects|tasks|waves|sources|restore_attempts)\b', sql)
                   for sql in statements)


def test_partial_envelope_is_preserved_and_rejected(database):
    with database.begin() as connection:
        storage.TABLES[0].create(connection)
        with pytest.raises(raw.Unavailable,
                           match='BOARD_PRIVATE_STORAGE_INCOMPATIBLE'):
            storage.install_inactive(connection)
        assert inspect(connection).has_table(storage.TABLES[0].name)
        assert not inspect(connection).has_table(storage.TABLES[-1].name)
