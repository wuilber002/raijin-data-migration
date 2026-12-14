import json
from types import SimpleNamespace

import pytest
from sqlalchemy import Column, MetaData, String, Table, create_engine, select
from sqlalchemy.dialects import postgresql

from app.region_route_guard import FIELDS, route_matches, snapshot_matches_profile
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize(('changes', 'snapshot_kind', 'expected'), [
    ({}, 'valid', True), ({'s3_endpoint_url':'https://different.example'}, 'valid', False),
    ({}, 'missing', False), ({}, 'malformed', False), ({}, 'array', False),
    ({'unexpected':'value'}, 'valid', False),
])
def test_python_and_sqlite_route_guard_agree(changes, snapshot_kind, expected):
    profile = dict(sts_endpoint_url=None, s3_endpoint_url='https://private.example',
                   s3control_endpoint_url=None, s3_addressing_style='auto', tls_ca_bundle_path=None)
    snapshot = dict(profile, **changes)
    if snapshot_kind == 'missing': del snapshot['sts_endpoint_url']
    raw = '{' if snapshot_kind == 'malformed' else '[]' if snapshot_kind == 'array' else json.dumps(snapshot)
    assert snapshot_matches_profile(raw, SimpleNamespace(**profile)) is expected
    engine = create_engine('sqlite://')
    metadata = MetaData()
    table = Table('route_test', metadata, Column('snapshot', String), *(Column(field, String) for field in FIELDS))
    metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(table.insert().values(snapshot=raw, **profile))
        actual = connection.scalar(select(route_matches(table.c.snapshot, *(table.c[field] for field in FIELDS))))
        assert bool(actual) is expected
    engine.dispose()


def test_postgres_route_guard_uses_guarded_jsonb_cast():
    metadata = MetaData()
    table = Table('route_test', metadata, Column('snapshot', String), *(Column(field, String) for field in FIELDS))
    sql = str(select(route_matches(table.c.snapshot, *(table.c[field] for field in FIELDS))).compile(dialect=postgresql.dialect()))
    assert 'IS JSON OBJECT WITH UNIQUE KEYS' in sql and 'pg_input_is_valid' in sql
    assert 'CASE WHEN' in sql and 'jsonb_build_object' in sql


def test_duplicate_json_keys_are_never_accepted():
    profile = dict(sts_endpoint_url=None, s3_endpoint_url='https://private.example',
                   s3control_endpoint_url=None, s3_addressing_style='auto', tls_ca_bundle_path=None)
    raw = json.dumps(profile)[:-1] + ', "s3_endpoint_url": "https://private.example"}'
    assert not snapshot_matches_profile(raw, SimpleNamespace(**profile))
    engine = create_engine('sqlite://')
    metadata = MetaData()
    table = Table('route_test', metadata, Column('snapshot', String), *(Column(field, String) for field in FIELDS))
    metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(table.insert().values(snapshot=raw, **profile))
        assert not connection.scalar(select(route_matches(table.c.snapshot, *(table.c[field] for field in FIELDS))))
    engine.dispose()


def test_postgres_route_guard_fails_closed_for_malformed_and_missing_snapshots(pricing_postgres):
    metadata = MetaData()
    table = Table('route_test', metadata, Column('snapshot', String), *(Column(field, String) for field in FIELDS))
    profile = dict(sts_endpoint_url=None, s3_endpoint_url='https://private.example',
                   s3control_endpoint_url=None, s3_addressing_style='auto', tls_ca_bundle_path=None)
    with pricing_postgres.begin() as connection:
        metadata.create_all(connection)
        duplicate = json.dumps(profile)[:-1] + ', "s3_endpoint_url":"https://private.example"}'
        for raw, expected in ((json.dumps(profile), True), ('{', False), ('{}', False), (duplicate, False),
                              (json.dumps({**profile, 'extra':'\x00'}), False),
                              (json.dumps({**profile, 's3_endpoint_url':'https://wrong.example'}), False)):
            connection.execute(table.delete())
            connection.execute(table.insert().values(snapshot=raw, **profile))
            assert bool(connection.scalar(select(route_matches(table.c.snapshot, *(table.c[field] for field in FIELDS))))) is expected
