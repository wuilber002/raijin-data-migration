import json

import pytest
from sqlalchemy import event, select

from app import console_flight_scope_builds as builds
from app import console_flight_scope_waves as scope
from app import console_source_raw_epochs as raw
from test_console_flight_scope_waves import CURRENT, setup


def install(engine):
    with engine.begin() as connection:
        builds.install(connection)


@pytest.mark.parametrize(('arguments', 'expected'), [
    ({}, ('GLOBAL', 0, [1, 2, 3])),
    ({'source_id': 10}, ('SOURCE', 10, [1, 2])),
    ({'run_id': 100}, ('RUN', 100, [1])),
    ({'project_id': 7}, ('PROJECT', 7, [1, 2])),
])
def test_admits_exact_applied_scope_without_public_approval(arguments, expected):
    engine = setup(); install(engine)
    statements = []
    event.listen(engine, 'before_cursor_execute',
                 lambda _c, _cursor, statement, _params, _context, _many:
                 statements.append(statement.lower()))
    with engine.begin() as connection:
        value = builds.begin(connection, CURRENT, **arguments)

    kind, identity, wave_ids = expected
    assert (value['scope_type'], value['scope_id']) == (kind, identity)
    assert [item['wave_id'] for item in value['membership']] == wave_ids
    assert value['phase'] == 'ADMITTED'
    assert value['state'] == 'BUILDING'
    assert value['source_version'] == CURRENT['version']
    assert value['truncated'] is False
    assert not any((' from waves ' in statement
                    or ' from objects ' in statement
                    or ' from transfer_queue_items ' in statement)
                   for statement in statements)


def test_reuses_identical_point_and_preserves_prior_build_on_new_version():
    engine = setup(); install(engine)
    with engine.begin() as connection:
        first = builds.begin(connection, CURRENT, source_id=10)
        same = builds.begin(connection, CURRENT, source_id=10)
        assert same['generation'] == first['generation']

        newer = dict(CURRENT, version=2)
        second = builds.begin(connection, newer, source_id=10)
        assert second['generation'] != first['generation']
        assert connection.scalar(select(builds.builds.c.generation).where(
            builds.builds.c.generation == first['generation'])) == first['generation']
        assert builds.current(connection, newer,
                              source_id=10)['generation'] == second['generation']


def test_membership_order_and_owner_are_frozen_independently_from_scope_rows():
    engine = setup(); install(engine)
    with engine.begin() as connection:
        value = builds.begin(connection, CURRENT)
        connection.execute(scope.waves.update().where(
            scope.waves.c.wave_id == 1).values(source_id=99))
        stored = builds.current(connection, CURRENT)
    assert stored['membership'] == value['membership']
    assert stored['membership'][0] == {'wave_id': 1, 'source_id': 10}


def test_corrupt_or_partial_storage_fails_closed():
    engine = setup()
    with engine.begin() as connection:
        builds.heads.create(connection)
        with pytest.raises(raw.Unavailable, match='STORAGE_INCOMPATIBLE'):
            builds.preflight(connection)

    engine = setup(); install(engine)
    with engine.begin() as connection:
        value = builds.begin(connection, CURRENT)
        connection.execute(builds.builds.update().where(
            builds.builds.c.generation == value['generation']).values(
                membership_json=json.dumps([{'wave_id': 1,
                                             'source_id': 10},
                                            {'wave_id': 1,
                                             'source_id': 10}])))
        with pytest.raises(raw.Unavailable, match='MEMBERSHIP_INCOMPATIBLE'):
            builds.current(connection, CURRENT)


def test_invalid_scope_is_rejected_before_enrollment():
    engine = setup(); install(engine)
    with engine.begin() as connection:
        with pytest.raises(ValueError, match='Invalid private'):
            builds.begin(connection, CURRENT, source_id=10, project_id=7)
