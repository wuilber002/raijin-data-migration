from sqlalchemy import func, select

from app import console_flight_private_dto_builds as builds
from app import console_flight_private_dto_verifications as verifications
from test_console_flight_private_dto_builds import CURRENT, LANE, setup


def completed(monkeypatch):
    engine = setup(monkeypatch)
    with engine.begin() as connection:
        verifications.metadata.create_all(connection)
        builds.begin(connection, CURRENT, LANE)
    for _ in range(10):
        with engine.begin() as connection:
            result = builds.advance(connection, CURRENT, LANE)
        if result['done']:
            break
    # The producer fixture deliberately uses a reduced fake wave. Verification
    # tests exercise storage/cursors/hash; canonical wave shape is covered by
    # the pure DTO tests.
    monkeypatch.setattr(verifications.dto, 'validate_wave', lambda value: value)
    return engine


def test_verification_resumes_one_child_per_turn_and_matches_digest(monkeypatch):
    engine = completed(monkeypatch)
    with engine.begin() as connection:
        assert not verifications.work_pending(connection, dict(CURRENT, version=8))
        first = verifications.advance_next(connection, CURRENT)
        assert not verifications.work_pending(connection, dict(CURRENT, version=8))
    assert first == {'used': 1, 'done': False, 'phase': 'WAVES',
                     'lane_generation': LANE}
    phases = []
    for _ in range(10):
        with engine.begin() as connection:
            result = verifications.advance_next(connection, CURRENT)
            phases.append(result['phase'])
        if result['done']:
            break
    assert result['done'] is True
    assert phases == ['WAVES', 'WAVES', 'OBSERVED', 'OBSERVED',
                      'FORECAST', 'FORECAST', 'FINALIZE', 'DONE']
    with engine.begin() as connection:
        row = connection.execute(select(verifications.verifications)).mappings().one()
        job = connection.execute(select(builds.builds)).mappings().one()
        assert row['materials_digest'] == job['materials_digest']
        assert not verifications.work_pending(connection, CURRENT)


def test_verification_rejects_changed_canonical_child(monkeypatch):
    engine = completed(monkeypatch)
    with engine.begin() as connection:
        verifications.advance_next(connection, CURRENT)
        connection.execute(builds.wave_rows.update().where(
            builds.wave_rows.c.wave_id == 1).values(payload_json=' {"bad":true}'))
    with engine.begin() as connection:
        try:
            verifications.advance_next(connection, CURRENT)
        except Exception as error:
            assert 'BOARD_DTO_WAVE_INCOMPATIBLE' in str(error)
        else:
            raise AssertionError('changed child was accepted')
    with engine.begin() as connection:
        assert connection.scalar(select(func.count()).select_from(
            verifications.verifications)) == 1


def test_verification_storage_installs_empty_and_rejects_absence():
    from sqlalchemy import create_engine
    from app import console_source_raw_epochs as raw
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        assert verifications.preflight(connection) is False
        verifications.install(connection)
        assert verifications.empty(connection)
        verifications.verifications.drop(connection)
        try:
            verifications.preflight(connection, mandatory=True)
        except raw.Unavailable as error:
            assert 'STORAGE_UNAVAILABLE' in str(error)
        else:
            raise AssertionError('missing storage was accepted')
