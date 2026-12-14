import pytest
from sqlalchemy import create_engine

from app import backup_config as config


@pytest.fixture
def payload():
    return {'region': 'sa-saopaulo-1', 'bucket': 'backups',
            'automatic_prefix': 'raijin/automatic', 'update_prefix': 'raijin/update', 'restore_prefix': 'raijin/restore',
            'automatic_enabled': True, 'cron': '15 2 * * *', 'timezone': 'America/Sao_Paulo'}


def validated(payload):
    return config.validate(payload, discovered_namespace='namespace', discovered_tenancy='ocid1.tenancy.test')


def test_discovery_and_schedule_are_validated_and_namespace_cannot_be_supplied(payload):
    result = validated(payload)
    assert result['namespace'] == 'namespace'
    assert result['cron'] == '15 2 * * *'
    assert config.update_ready(result) is True
    assert config.update_ready(None) is False
    assert config.update_ready(dict(result, update_prefix='')) is False
    with pytest.raises(config.InvalidConfiguration):
        validated(dict(payload, namespace='injected'))
    for updates in ({'cron': '* * * * *'}, {'timezone': 'not-a-timezone'},
                    {'automatic_enabled': 1}, {'region': 'invalid'},
                    {'update_prefix': 'raijin/automatic/child'}, {'bucket': '../bad'}):
        with pytest.raises(config.InvalidConfiguration):
            validated(dict(payload, **updates))


def test_revision_conflicts_do_not_replace_existing_configuration(payload):
    engine = create_engine('sqlite://')
    config.metadata.create_all(engine)
    with engine.begin() as connection:
        row = config.save(connection, validated(payload), expected_revision=0, actor_id=3)
        assert row['revision'] == 1
        with pytest.raises(config.ConfigurationConflict):
            config.save(connection, validated(payload), expected_revision=0, actor_id=3)
        assert config.get(connection)['revision'] == 1
        row = config.save(connection, validated(dict(payload, automatic_enabled=False)),
                          expected_revision=1, actor_id=3)
        assert row['revision'] == 2 and row['automatic_enabled'] is False
        with pytest.raises(config.ConfigurationConflict):
            config.save(connection, validated(payload), expected_revision=1, actor_id=3)
        assert config.get(connection)['automatic_enabled'] is False


def test_install_is_idempotent_and_next_due_follows_schedule(payload):
    engine = create_engine('sqlite://')
    from datetime import datetime, timezone
    with engine.begin() as connection:
        assert config.preflight(connection) is False
        config.install(connection)
        config.install(connection)
        now = datetime(2026, 12, 14, 1, 0, tzinfo=timezone.utc)
        row = config.save(connection, validated(payload), expected_revision=0, actor_id=3, now=now)
        # 02:15 in Sao Paulo corresponds to 05:15 UTC.
        assert row['next_due_at'].hour == 5 and row['next_due_at'].minute == 15
