import json
from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine, event, select

from app import console_flight_dto_inputs as inputs
from app import console_flight_scope_labels as labels
from app import console_read_models as rm
from app import console_source_raw_epochs as raw


CURRENT = {'tenant_id': 'tenant-a', 'generation': 'a' * 32, 'version': 7}


def database():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        labels.install(connection)
        rm.ledger.create(connection)
        connection.execute(rm.ledger.insert(), [dict(
            tenant_id='tenant-a', entity_type=kind, entity_id=identity,
            payload_json=json.dumps(payload, sort_keys=True))
            for kind, identity, payload in (
                ('sources', 2, inputs.encode('sources', {
                    'name': 'source-two', 'migration_project_id': 3})),
                ('migration_projects', 3,
                 inputs.encode('migration_projects', {
                     'name': 'project-three'})),
            )])
    return engine


@pytest.mark.parametrize(('scope_type', 'scope_id', 'expected'), (
    ('GLOBAL', 0, None), ('RUN', 4, None),
    ('SOURCE', 2, 'source-two'), ('PROJECT', 3, 'project-three')))
def test_freezes_exact_label_from_root_ledger_without_operational_reads(
        scope_type, scope_id, expected):
    engine = database(); statements = []
    event.listen(engine, 'before_cursor_execute',
        lambda _c, _cursor, statement, _params, _context, _many:
        statements.append(statement.lower()))
    with engine.begin() as connection:
        row = labels.freeze(connection, CURRENT, generation='b' * 32,
            scope_type=scope_type, scope_id=scope_id,
            source_version=CURRENT['version'])
    assert row['source_name'] == expected
    assert not any((' from sources ' in statement
                    or ' from migration_projects ' in statement
                    or ' from waves ' in statement)
                   for statement in statements)


def test_label_is_immutable_and_missing_scalar_fails_closed():
    engine = database()
    with engine.begin() as connection:
        first = labels.freeze(connection, CURRENT, generation='b' * 32,
            scope_type='SOURCE', scope_id=2,
            source_version=CURRENT['version'])
        connection.execute(rm.ledger.update().where(
            rm.ledger.c.entity_type == 'sources',
            rm.ledger.c.entity_id == 2).values(payload_json=json.dumps(
                inputs.encode('sources', {'name': 'changed',
                                          'migration_project_id': 3}))))
        second = labels.freeze(connection, CURRENT, generation='b' * 32,
            scope_type='SOURCE', scope_id=2,
            source_version=CURRENT['version'])
        assert first['source_name'] == second['source_name'] == 'source-two'
        with pytest.raises(raw.Unavailable, match='SCALAR_UNAVAILABLE'):
            labels.freeze(connection, CURRENT, generation='c' * 32,
                scope_type='SOURCE', scope_id=99,
                source_version=CURRENT['version'])


def test_partial_or_corrupt_storage_fails_closed():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        labels.labels.create(connection)
        index = next(iter(labels.labels.indexes))
        index.drop(connection)
        with pytest.raises(raw.Unavailable, match='STORAGE_INCOMPATIBLE'):
            labels.preflight(connection)

    engine = database()
    with engine.begin() as connection:
        connection.execute(labels.labels.insert().values(
            tenant_id='tenant-a', generation='b' * 32,
            protocol=labels.PROTOCOL, root_generation='a' * 32,
            source_version=7, scope_type='SOURCE', scope_id=2,
            source_name=None, captured_at=datetime(
                2026, 12, 19, tzinfo=timezone.utc)))
        with pytest.raises(raw.Unavailable, match='LABEL_INCOMPATIBLE'):
            labels.get(connection, CURRENT, generation='b' * 32)
