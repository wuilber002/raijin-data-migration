from contextlib import closing
from datetime import timedelta
from pathlib import Path

import pytest

from app import main
from app.express_calibration import cadence
from test_restored_transfer_priority import session


def test_preinstall_measurement_matches_bundle(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('operator query uses PostgreSQL window functions')
    script = (Path(__file__).resolve().parents[1] / 'scripts/measure-express-cadence.sql').read_text()
    with closing(session.bind.raw_connection()) as raw, raw.driver_connection.cursor() as cursor:
        def read():
            cursor.execute(script)
            while cursor.description is None:
                assert cursor.nextset()
            row = dict(zip([c.name for c in cursor.description], cursor.fetchone()))
            assert cursor.nextset() and cursor.statusmessage == 'COMMIT'
            return row

        assert read()['samples'] == 0
        stamp = main.utcnow()
        rows = []
        for index in range(1001):
            stamp -= timedelta(seconds=(20, 20, 20, 20, 30, 61, 0, 20)[index % 8])
            rows.append(dict(observed_at=stamp, aggregate_mbps=0 if index % 23 == 0 else 900))
        session.execute(main.RuntimeLaneMeasurement.__table__.insert(), rows[::-1])
        session.commit()
        actual = read()
        evidence = dict(available=True, coverage=dict(more=True), rows=[
            dict(row, observed_at=row['observed_at'].isoformat()) for row in rows[:1000]])
        expected = cadence(evidence, actual['captured_at'].isoformat())
        assert actual['eligible_pairs_upper_bound'] > 0
        for key in ('samples', 'truncated', 'fresh_at_capture', 'gap_p95_s',
                    'gaps_at_least_ttl', 'duplicate_times', 'eligible_pairs_upper_bound', 'possible_pairs'):
            assert actual[key] == expected[key], key
