from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine, event, select, text, update
from sqlalchemy.orm import sessionmaker

from app import console_flight_dto_inputs as inputs
from app import console_read_models as rm
from app import main
from app.production_migrations import (MIGRATION_DESCRIPTIONS,
    PRODUCTION_SCHEMA_VERSION, migrate, migration_checksum)
from test_cost_pricing_reads_postgres import pricing_postgres


AT = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(params=['sqlite', 'postgres'])
def database(request):
    engine = (create_engine('sqlite+pysqlite:///:memory:')
              if request.param == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    yield engine
    if request.param == 'sqlite':
        engine.dispose()


def packets():
    return {
        'sources': dict(name='source', migration_project_id=7),
        'migration_projects': dict(name='project'),
        'waves': dict(source_id=2, name='wave', status='RESTORE_SCHEDULED',
            created_at=AT.isoformat(), pipeline_run_id=3,
            planned_restore_at=AT.isoformat(), planned_transfer_start_at=None,
            predicted_restore_first_seconds=4.5, predicted_transfer_seconds=6,
            restore_observed_at=None, first_restore_available_at=None,
            last_restore_available_at=None, transfer_observed_started_at=None,
            transfer_observed_completed_at=None,
            restore_submission_deadline_at=AT.isoformat(), restore_tier='BULK',
            planner_mode='DYNAMIC'),
        'dynamic_pipeline_runs': dict(source_id=2, status='SCHEDULED',
            restore_tier='BULK', restore_days=3, scheduled_restores=True),
        'runtime_settings': dict(max_throughput_mbps=1000,
            continuous_transfer_target_buffer_seconds=3600,
            continuous_transfer_max_buffer_seconds=7200,
            dynamic_restore_max_slots=4),
    }


@pytest.mark.parametrize('kind', inputs.KINDS)
def test_scalar_packets_round_trip_without_live_fallback(kind):
    packet = inputs.encode(kind, packets()[kind])
    assert packet['flight_dto_input_version'] == inputs.VERSION
    assert inputs.packet(kind, packet) == packet['flight_dto_input']
    assert not inputs.needs_replay(packet, kind)


def test_missing_old_or_invalid_packet_fails_closed():
    assert inputs.needs_replay({}, 'waves')
    with pytest.raises(inputs.InputUpgradePending):
        inputs.packet('waves', {})
    broken = inputs.encode('waves', dict(packets()['waves'], name='x' * 129))
    assert broken['flight_dto_input'] is None
    with pytest.raises(ValueError, match='INVALID'):
        inputs.packet('waves', broken)
    assert inputs.encode('objects', {'object_key': 'never copied'}) == {}
    assert not inputs.needs_replay({}, 'objects')


def test_columns_are_fixed_aliased_and_text_is_bounded_before_driver():
    available = set(packets()['waves'])
    columns = inputs.columns('waves', available)
    assert 'substr(name,1,129) AS flight_dto_name' in columns
    assert 'status AS flight_dto_status' not in columns
    assert 'substr(status,1,65) AS flight_dto_status' in columns
    assert 'created_at AS flight_dto_created_at' in columns
    assert not any('object' in column for column in columns)


def test_root_payload_fetches_all_scalar_inputs_from_one_bounded_pk_page(database):
    engine = database
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as session:
        # These production identifiers are BIGINTs.  SQLite does not apply its
        # implicit rowid autoincrement rule to BIGINT primary keys, so keep the
        # fixture portable by assigning the finite identities explicitly.
        project = main.MigrationProject(id=101, name='dto project')
        session.add(project); session.flush()
        source = main.Source(id=102, name='dto source', s3_bucket='source',
            destination_bucket='destination', aws_region='us-east-1',
            migration_project_id=project.id)
        session.add(source); session.flush()
        run = main.DynamicPipelineRun(id=103, source_id=source.id,
            planner_version='dto-v1',
            status='SCHEDULED', target_max_bytes=100, target_transfer_seconds=3600,
            max_objects=100, restore_safety_seconds=60, restore_horizon_waves=2,
            restore_days=3, restore_tier='BULK', transfer_strategy='AS_OBJECTS_AVAILABLE',
            scheduled_restores=True)
        session.add(run); session.flush()
        wave = main.Wave(id=104, source_id=source.id, pipeline_run_id=run.id,
            name='dto wave',
            planner_mode='DYNAMIC', status='RESTORE_SCHEDULED', max_bytes=100,
            restore_days=3, restore_tier='BULK', planned_restore_at=AT,
            predicted_restore_first_seconds=45, predicted_transfer_seconds=90)
        settings = main.RuntimeSettings(id=1, max_throughput_mbps=1000,
            continuous_transfer_target_buffer_seconds=3600,
            continuous_transfer_max_buffer_seconds=7200)
        session.add_all((wave, settings)); session.commit()
        identities = dict(project=project.id, source=source.id, run=run.id,
                          wave=wave.id, settings=settings.id)
    work = [
        {'entity_type': 'migration_projects', 'entity_id': identities['project']},
        {'entity_type': 'sources', 'entity_id': identities['source']},
        {'entity_type': 'dynamic_pipeline_runs', 'entity_id': identities['run']},
        {'entity_type': 'waves', 'entity_id': identities['wave']},
        {'entity_type': 'runtime_settings', 'entity_id': identities['settings']},
    ]
    with engine.connect() as connection:
        result = rm._payloads(connection, work)
    for item in work:
        kind, identity = item['entity_type'], item['entity_id']
        value = inputs.packet(kind, result[kind, identity])
        assert set(value) == set(inputs.FIELDS[kind])
    assert inputs.packet('sources', result['sources', identities['source']]) == {
        'name': 'dto source', 'migration_project_id': identities['project']}
    wave_value = inputs.packet('waves', result['waves', identities['wave']])
    assert wave_value['source_id'] == identities['source']
    assert wave_value['pipeline_run_id'] == identities['run']
    assert wave_value['planned_restore_at'] == AT.isoformat()
    assert wave_value['predicted_transfer_seconds'] == 90.0


def test_v131_resets_only_small_scalar_input_replays_without_domain_scan(database):
    engine = database
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=131'))
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(
            capture_enabled=True))
        tenant = connection.scalar(select(rm.control.c.tenant_id).where(
            rm.control.c.id == 1))
        rm.facts.prepare(connection, tenant)
        connection.execute(update(rm.facts.checkpoint).values(cursor_id=99, done=True))
    statements = []
    def capture(_connection, _cursor, statement, *_args):
        statements.append(' '.join(statement.lower().split()))
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    with engine.connect() as connection:
        states = {kind: (cursor, done) for kind, cursor, done in
                  connection.execute(select(
                      rm.facts.checkpoint.c.entity_type,
                      rm.facts.checkpoint.c.cursor_id,
                      rm.facts.checkpoint.c.done,
                  )).all()}
        for kind in inputs.KINDS:
            assert states[kind] == (0, False)
        assert states['objects'] == (99, True)
        receipt = connection.execute(text(
            'SELECT description,checksum FROM raijin_schema_revisions WHERE version=131'
        )).one()
        assert receipt == (MIGRATION_DESCRIPTIONS[131],
            migration_checksum(131, MIGRATION_DESCRIPTIONS[131]))
        governance_receipt = connection.execute(text(
            'SELECT description,checksum FROM raijin_schema_revisions WHERE version=134'
        )).one()
        assert governance_receipt == (MIGRATION_DESCRIPTIONS[134],
            migration_checksum(134, MIGRATION_DESCRIPTIONS[134]))
    reads = [statement for statement in statements
             if statement.startswith(('select ', 'with '))]
    assert not any(' from objects ' in statement
                   or ' from transfer_queue_items ' in statement
                   or ' from transfer_lane_segments ' in statement
                   for statement in reads)
