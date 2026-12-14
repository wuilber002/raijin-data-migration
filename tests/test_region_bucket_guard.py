import re

import pytest
from sqlalchemy import bindparam, create_engine, select

from app.region_bucket_guard import valid_control_bucket
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_control_bucket_sql_matches_python_rule(request, backend):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    values = [None, '', ' ', '\t', 'abc', 'a-b', 'a.b', '0a9', 'a' * 63,
              'ab', 'a' * 64, '-abc', 'abc-', '.abc', 'abc.', 'abc_def',
              'ABC', 'a b', 'ébc', 'a\nb', 'a/b', 'abc😀']
    # Exercise every ASCII character in each position; SQLite permits embedded
    # NUL while PostgreSQL text does not, so cover it only on SQLite below.
    values.extend(value for code in range(1, 128)
                  for value in (chr(code) + 'ab', 'a' + chr(code) + 'b', 'ab' + chr(code)))
    if backend == 'sqlite':
        values.extend(['abc\x00', 'a\x00b'])
    with engine.connect() as connection:
        for value in values:
            actual = connection.scalar(select(valid_control_bucket(bindparam('bucket'))), {'bucket': value})
            expected = bool(value is not None and re.fullmatch(r'[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]', value))
            assert bool(actual) is expected, repr(value)
    if backend == 'sqlite':
        engine.dispose()
