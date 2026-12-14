from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine
from app import aws_region_catalog_store as store


@pytest.fixture
def connection():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as conn:
        store.install(conn)
        yield conn
    engine.dispose()


def test_atomic_publication_failure_preserves_last_valid_snapshot(connection):
    when = datetime(2026, 12, 11, tzinfo=timezone.utc)
    assert store.publish(connection, revision=0, regions=[{'code':'us-east-1', 'name':'US East'}],
                         source='AWS_PUBLIC_REFERENCE', at=when)
    assert not store.publish(connection, revision=0, regions=[{'code':'sa-east-1', 'name':'São Paulo'}],
                             source='AWS_PUBLIC_REFERENCE')
    assert store.record_failure(connection, revision=1, error_code='TIMEOUT')
    result = store.get(connection)
    assert result['revision'] == 2 and result['regions'] == [{'code':'us-east-1', 'name':'US East'}]
    assert result['last_error_code'] == 'TIMEOUT' and result['last_success_at'] is not None


@pytest.mark.parametrize('regions', [[], [{'code':'us-east-1','name':''}],
    [{'code':'us-east-1','name':'One'}, {'code':'us-east-1','name':'Two'}],
    [{'code':'not a region','name':'Bad'}]])
def test_invalid_payload_never_changes_state(connection, regions):
    with pytest.raises(ValueError): store.publish(connection, revision=0, regions=regions, source='AWS_PUBLIC_REFERENCE')
    assert store.get(connection)['revision'] == 0 and store.get(connection)['regions'] == []


def test_unclassified_failure_cannot_be_persisted(connection):
    with pytest.raises(ValueError): store.record_failure(connection, revision=0, error_code='secret exception')
    assert store.get(connection)['last_error_code'] is None


def test_shorter_catalog_does_not_replace_complete_last_snapshot(connection):
    regions = [{'code':'us-east-1','name':'US East'}, {'code':'sa-east-1','name':'São Paulo'}]
    assert store.publish(connection, revision=0, regions=regions, source='AWS_PUBLIC_REFERENCE')
    with pytest.raises(ValueError, match='omite regiões'):
        store.publish(connection, revision=1, regions=[regions[0]], source='AWS_PUBLIC_REFERENCE')
    assert len(store.get(connection)['regions']) == 2 and store.get(connection)['revision'] == 1


def test_existing_incompatible_table_is_not_repaired_or_overwritten():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        connection.exec_driver_sql('CREATE TABLE aws_region_catalog (id INTEGER PRIMARY KEY, unexpected TEXT)')
        with pytest.raises(ValueError, match='incompatível'):
            store.install(connection)
        columns = connection.exec_driver_sql('PRAGMA table_info(aws_region_catalog)').all()
        assert [column[1] for column in columns] == ['id', 'unexpected']
    engine.dispose()
