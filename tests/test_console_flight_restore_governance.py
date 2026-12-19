import pytest
from sqlalchemy import create_engine

from app import console_flight_restore_governance as governance
from app import console_flight_run_waves as ownership
from app import console_read_models as rm
from app import console_source_raw_epochs as raw


CURRENT = {'tenant_id': 'tenant-a', 'generation': 'a' * 32, 'version': 9}
SETTINGS = {
    'dynamic_restore_max_slots': 4,
    'continuous_transfer_target_buffer_seconds': 3600,
    'continuous_transfer_max_buffer_seconds': 7200,
}
RUNS = {20: {'source_id': 10, 'restore_tier': 'BULK',
             'restore_days': 3}}
CAPACITY = {'rates': [[10, 80.0, 'DURABLE_LANE_HISTORY']]}
BACKLOG = {10: {'remaining_bytes': 800_000_000}}


def setup():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        ownership.metadata.create_all(connection)
        rm.cells.create(connection)
        connection.execute(ownership.controls.insert().values(
            tenant_id='tenant-a', protocol=ownership.PROTOCOL,
            root_generation='a' * 32, done=True))
        connection.execute(ownership.rows.insert(), [dict(
            tenant_id='tenant-a', wave_id=wave, protocol=ownership.PROTOCOL,
            valid=True, source_id=10, run_id=20, status=status)
            for wave, status in ((1, 'RESTORING'), (2, 'RESTORE_REQUESTED'),
                                 (3, 'RESTORE_SCHEDULED'))])
        connection.execute(rm.cells.insert(), [
            dict(tenant_id='tenant-a', scope_type='wave', scope_id=1,
                 dimension='current:RESTORING:GLACIER',
                 metrics_json='{"bytes":1000000000,"objects":2}'),
            dict(tenant_id='tenant-a', scope_type='wave', scope_id=1,
                 dimension='current:RESTORING:DEEP_ARCHIVE',
                 metrics_json='{"bytes":500000000,"objects":1}'),
            dict(tenant_id='tenant-a', scope_type='wave', scope_id=3,
                 dimension='meta:tasks:READY:SUBMIT_BATCH_RESTORE',
                 metrics_json='{"objects":1}'),
            dict(tenant_id='tenant-a', scope_type='wave', scope_id=3,
                 dimension='meta:tasks:RUNNING:SUBMIT_BATCH_RESTORE',
                 metrics_json='{"objects":1}'),
        ])
    return engine


def test_snapshot_matches_adaptive_policy_and_distinct_submitted_wave():
    engine = setup()
    with engine.connect() as connection:
        assert governance.snapshot(connection, CURRENT, RUNS, SETTINGS,
                                   CAPACITY, BACKLOG) == {
            '20': {
                'capacity': 3,
                'occupied': 3,
                'backlog_seconds': 80,
                'maximum_buffer_seconds': 7200,
                'active_restore_waves': 2,
                'submitted_restore_waves': 1,
                'active_remaining_bytes': 1_500_000_000,
            }}


def test_non_durable_rate_keeps_safe_cold_start_baseline():
    engine = setup()
    with engine.connect() as connection:
        result = governance.snapshot(connection, CURRENT, RUNS, SETTINGS,
            {'rates': [[10, 80.0, 'ACTIVE_SNAPSHOT']]}, BACKLOG)
        assert result['20']['capacity'] == 2


def test_invalid_applied_cell_fails_closed():
    engine = setup()
    with engine.begin() as connection:
        connection.execute(rm.cells.update().where(
            rm.cells.c.scope_id == 1).values(metrics_json='not-json'))
        with pytest.raises(raw.Unavailable, match='CELL_INCOMPATIBLE'):
            governance.snapshot(connection, CURRENT, RUNS, SETTINGS,
                                CAPACITY, BACKLOG)


def test_unfinished_ownership_fails_closed():
    engine = setup()
    with engine.begin() as connection:
        connection.execute(ownership.controls.update().values(done=False))
        with pytest.raises(raw.Unavailable, match='NOT_READY'):
            governance.snapshot(connection, CURRENT, RUNS, SETTINGS,
                                CAPACITY, BACKLOG)
