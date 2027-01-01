import json
import re
from datetime import datetime, timezone
from pathlib import Path

import pytest
from sqlalchemy import BigInteger, Column, Integer, MetaData, Table, create_engine, event, inspect, select, text, update
from sqlalchemy.ext.compiler import compiles

from app.main import Base
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_flight_retention_migration import database as timeline_database
from app.production_migrations import (
    MIGRATION_DESCRIPTIONS,
    PRODUCTION_SCHEMA_VERSION,
    ProductionMigrationError,
    current_revision,
    migration_checksum,
    migrate,
)


@compiles(BigInteger, 'sqlite')
def sqlite_bigint(_type, _compiler, **_kwargs):
    # This module must work independently of another test module registering
    # SQLite's INTEGER autoincrement representation for production BIGINTs.
    return 'INTEGER'


def _report_validation_ddl_allowed(sql):
    """V65 rechecks derived triggers; never permit a raw-provider capture target."""
    normalized = ' '.join(sql.lower().split())
    base = re.match(r'create trigger if not exists console_validation_(snapshot|flags)_(insert|update|delete)\b', normalized)
    if base:
        table = 'console_read_snapshots' if base[1] == 'snapshot' else 'console_read_routes'
        return re.search(r'\bon '+table+r'\b', normalized) is not None
    if _series_validation_ddl_allowed(sql):return True
    tables = dict(frames='console_wave_report_frames', frame_heads='console_wave_report_frame_heads',
        failure_groups='console_failure_groups', failure_heads='console_failure_group_heads',
        archive_heads='console_archive_heads', archive_nodes='console_archive_nodes',
        records='console_report_records', counts='console_read_cells', reasons='console_batch_reason_groups')
    for family, table in tables.items():
        name = 'console_report_validation_'+family+'_v1'
        if normalized.startswith('create or replace function '+name+'()'):
            return True
        if re.match(r'create trigger (?:if not exists )?'+name+r'(?:_(?:insert|update|delete))?\b', normalized):
            return re.search(r'\bon '+table+r'\b', normalized) is not None
    return False


def _series_validation_ddl_allowed(sql):
    normalized=' '.join(sql.lower().split())
    from test_console_flight_capacity_inputs_migration import without_runtime_capture_ddl
    if not without_runtime_capture_ddl([normalized]):
        return True
    for family,table in {'policy':'console_source_series_subscriptions','parents':'console_source_series_parents'}.items():
        for prefix,versions in (('console_series_validation_',(1,2)),('console_series_original_',(1,))):
            for version in versions:
                name=prefix+family+'_v'+str(version)
                if normalized.startswith('create or replace function '+name+'()'):return True
                if re.match(r'create trigger '+name+r'(?:_(?:insert|update|delete))?\b',normalized):
                    return re.search(r'\bon '+table+r'\b',normalized) is not None
    return False


def _capacity_metadata_capture_ddl_allowed(sql):
    """V116 adds this independent metadata hook, never a provider-table hook."""
    normalized=' '.join(sql.lower().split())
    name='console_capture_runtime_lane_measurements'
    if normalized.startswith('create or replace function '+name+'() returns trigger '):
        return True
    if re.match(r'create trigger console_capture after insert or update or delete on runtime_lane_measurements\b',normalized):
        return 'execute function '+name+'()' in normalized
    trigger=re.match(r'create trigger if not exists '+name+r'_(insert|update|delete|old_identity) after (insert|update|delete) on runtime_lane_measurements\b',normalized)
    return bool(trigger and trigger[2]==('update' if trigger[1]=='old_identity' else trigger[1]))


def test_v34_keeps_capture_identity_and_snapshots_without_reading_domain_inventory():
    from app import console_read_models as models
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY, '
            'applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, description TEXT NOT NULL, checksum VARCHAR(64))'))
        for version in range(1, 36):
            connection.execute(text('INSERT INTO raijin_schema_revisions(version,description,checksum) VALUES(:v,:d,:c)'),
                {'v': version, 'd': MIGRATION_DESCRIPTIONS[version], 'c': migration_checksum(version, MIGRATION_DESCRIPTIONS[version])})
        connection.execute(text('CREATE TABLE console_read_control (id INTEGER PRIMARY KEY, tenant_id VARCHAR(64) NOT NULL, '
            'capture_enabled BOOLEAN NOT NULL, baseline_complete BOOLEAN NOT NULL, state VARCHAR(24) NOT NULL, '
            'generation VARCHAR(32) NOT NULL, version BIGINT NOT NULL, updated_at TIMESTAMP NOT NULL, '
            'last_error_code VARCHAR(80), last_error_at TIMESTAMP, consecutive_failures INTEGER NOT NULL)'))
        connection.execute(text("INSERT INTO console_read_control VALUES(1,'original-inbox',1,1,'SHADOW','old-generation',7,CURRENT_TIMESTAMP,NULL,NULL,0)"))
        connection.execute(text('CREATE TABLE objects(id INTEGER PRIMARY KEY,source_id INTEGER,wave_id INTEGER,size_bytes BIGINT)'))
        connection.execute(text('INSERT INTO objects VALUES(1,1,10,1024)'))
        models.snapshots.create(connection)
        models.bootstrap.create(connection)
        connection.execute(models.snapshots.insert().values(tenant_id='original-inbox',scope_type='source',scope_id=1,
            contract_version=2,generation='old-generation',version=7,payload_json='{"retained":true}',computed_at=models.now()))
        connection.execute(models.bootstrap.insert().values(tenant_id='original-inbox',entity_type='objects',cursor_id=1,enumerated=True))
    statements = []
    event.listen(engine, 'before_cursor_execute', lambda _c, _cu, sql, *_: statements.append(sql.lower()))
    assert migrate(engine, MetaData()) == PRODUCTION_SCHEMA_VERSION
    assert not any(' from objects' in sql or sql.lstrip().startswith('update objects') for sql in statements)
    with engine.connect() as connection:
        row = models.state(connection)
        assert row['capture_tenant_id'] == row['tenant_id'] == 'original-inbox'
        assert row['baseline_complete'] and row['capture_enabled'] and row['version'] == 7
        assert row['generation'] == 'old-generation'
        assert connection.execute(text('SELECT payload_json FROM console_read_snapshots')).scalar_one() == '{"retained":true}'
        assert connection.execute(text('SELECT size_bytes FROM objects WHERE id=1')).scalar_one() == 1024
    assert migrate(engine, MetaData()) == PRODUCTION_SCHEMA_VERSION


def test_production_baseline_is_explicit_and_idempotent():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    metadata = MetaData()
    Table("example", metadata, Column("id", Integer, primary_key=True))
    assert migrate(engine, metadata) == PRODUCTION_SCHEMA_VERSION
    assert current_revision(engine) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        assert connection.dialect.has_table(connection, "raijin_schema_metadata")
        columns = {column["name"] for column in connection.dialect.get_columns(connection, "raijin_schema_revisions")}
        assert "checksum" in columns
        rows = connection.execute(text(
            "SELECT version, description, checksum FROM raijin_schema_revisions ORDER BY version"
        )).all()
        assert [(version, description) for version, description, _ in rows] == list(MIGRATION_DESCRIPTIONS.items())
        assert all(checksum == migration_checksum(version, description) for version, description, checksum in rows)
    assert migrate(engine, metadata) == PRODUCTION_SCHEMA_VERSION


def test_observer_upgrade_never_rebuilds_optional_dispatch_index(timeline_database):
    from app import express_restore_index as sparse
    from app.express_dispatch_control import dispatch_control
    engine = timeline_database
    with engine.begin() as connection:
        if engine.dialect.name == 'postgresql':
            assert sparse.status(connection) == 'READY'
            connection.exec_driver_sql(f'DROP INDEX {sparse.NAME}')
        connection.execute(text("DELETE FROM raijin_schema_revisions WHERE version >= 171"))
        dispatch_control.drop(connection)
    statements = []
    def record(_connection, _cursor, statement, *_args):
        if sparse.NAME in statement.lower():
            statements.append(statement)
    event.listen(engine, 'before_cursor_execute', record)
    try:
        for _ in range(2):
            assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    assert not statements
    with engine.connect() as connection:
        assert sparse.NAME not in {index['name'] for index in inspect(connection).get_indexes('objects')}
        assert connection.execute(select(dispatch_control)).first() is None


def test_dispatch_control_upgrade_never_seeds_authority(timeline_database):
    from app.express_dispatch_control import dispatch_control
    with timeline_database.begin() as connection:
        connection.execute(text("DELETE FROM raijin_schema_revisions WHERE version >= 171"))
        dispatch_control.drop(connection)
    for _ in range(2):
        assert migrate(timeline_database, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        with timeline_database.connect() as connection:
            assert connection.execute(select(dispatch_control)).first() is None


def test_pilot_retirement_disables_routes_and_revokes_only_once(timeline_database):
    from app import main, express_authorization, express_dispatch_control
    paths = {route.path for route in main.app.routes}
    assert not any(path.startswith(('/api/express-dispatch/', '/api/express-preparation/')) for path in paths)
    assert any(path.startswith('/api/express-import/') for path in paths)
    grants = express_authorization.grants
    with timeline_database.begin() as c:
        c.execute(text("DELETE FROM raijin_schema_revisions WHERE version >= 178"))
        c.execute(grants.insert().values(id=1, source_id=32, revision=1, build='a'*40,
            fingerprint='a'*64, proposal='private', expires_at=main.utcnow()))
        assert express_authorization.active_scope(c) is None
        assert express_dispatch_control.active_window(c) is None
    for _ in range(2):
        assert migrate(timeline_database, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        with timeline_database.connect() as c:
            assert c.execute(select(grants.c.revision, grants.c.proposal)).one() == (2, None)
            audit = main.ConsoleAuthAuditEvent
            details = c.execute(select(audit.detail_json).where(
                audit.event_type == 'EXPRESS_PREPARATION_REVOKED')).scalar_one()
            assert json.loads(details) == {'revision': 2, 'reason': 'PILOT_RETIRED'}


def test_p0_monitor_upgrade_preserves_authority_and_is_repeatable(timeline_database):
    from app.express_import import monitor, active
    with timeline_database.begin() as connection:
        connection.execute(text("DELETE FROM raijin_schema_revisions WHERE version >= 177"))
        monitor.drop(connection)
        connection.execute(active.insert().values(slot=1, wave_id=42, run_id=7))
    for _ in range(2):
        assert migrate(timeline_database, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        with timeline_database.connect() as connection:
            assert connection.execute(select(monitor)).first() is None
            assert connection.execute(select(active)).one() == (1, 7, 42)


def test_continuous_p0_upgrade_does_not_approve_or_start_imports(timeline_database):
    from app.express_import import metadata
    with timeline_database.begin() as connection:
        connection.execute(text("DELETE FROM raijin_schema_revisions WHERE version >= 173"))
        metadata.drop_all(connection)
    for _ in range(2):
        assert migrate(timeline_database, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        with timeline_database.connect() as connection:
            for table in metadata.sorted_tables:
                assert connection.execute(select(table)).first() is None


def test_ui_file_upgrade_never_seeds_a_batch(timeline_database):
    from app.express_dispatch_control import prepared_file
    with timeline_database.begin() as connection:
        connection.execute(text("DELETE FROM raijin_schema_revisions WHERE version >= 172"))
        prepared_file.drop(connection)
    for _ in range(2):
        assert migrate(timeline_database, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        with timeline_database.connect() as connection:
            assert connection.execute(select(prepared_file)).first() is None


def test_express_control_upgrade_never_seeds_authority(timeline_database):
    from app.express_authorization import grants
    engine = timeline_database
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM raijin_schema_revisions WHERE version >= 170"))
        grants.drop(connection)
    for _ in range(2):
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        with engine.connect() as connection:
            assert connection.execute(select(grants)).first() is None


def test_express_identity_upgrade_keeps_old_intents_unverified(timeline_database):
    from app.express_window_reservation import commit_intent, reservation

    engine = timeline_database
    token = 'a' * 32
    with engine.begin() as c:
        c.execute(text("DELETE FROM raijin_schema_revisions WHERE version >= 169"))
        c.execute(text("ALTER TABLE express_multipart_commit_intents DROP COLUMN dispatch_fingerprint"))
        c.execute(reservation.insert().values(id=1, token=token, item_id=7, lease_token='held',
                  part_count=0, reserved_bytes=0, valid_until=datetime.now(timezone.utc)))
        c.execute(commit_intent.insert().values(token=token, object_id=9, upload_id='held',
                  upload_marker='b' * 32, endpoint='test', namespace='test', bucket='target',
                  object_key='original', size_bytes=10, source_etag='e', checksum='a' * 44))
        old = c.execute(text("SELECT * FROM express_multipart_commit_intents")).mappings().one()
        grant = c.execute(select(reservation)).one()
    assert current_revision(engine) == 168
    for _ in range(2):
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        with engine.connect() as c:
            assert c.execute(select(reservation)).one() == grant
            assert c.execute(select(commit_intent)).mappings().one() == dict(old, dispatch_fingerprint=None)


def test_raiju_capacity_upgrade_preserves_controller_limits(timeline_database):
    engine = timeline_database
    lane = Base.metadata.tables["runtime_lane_control_states"]
    with engine.begin() as c:
        c.execute(lane.insert().values(id=1, effective_worker_cap=3, target_workers=2))
        c.execute(text("DELETE FROM raijin_schema_revisions WHERE version >= 168"))
        c.execute(text("ALTER TABLE runtime_lane_control_states DROP COLUMN host_worker_cap"))
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.begin() as c:
        limits = select(lane.c.host_worker_cap, lane.c.effective_worker_cap, lane.c.target_workers)
        assert c.execute(limits).one() == (None, 3, 2)
        c.execute(lane.update().values(host_worker_cap=11))
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as c:
        assert c.execute(limits).one() == (11, 3, 2)


def test_timeline_upgrade_preserves_existing_settings_and_receipts(timeline_database):
    engine = timeline_database
    settings = Base.metadata.tables['runtime_settings']
    receipts = text('SELECT * FROM raijin_schema_revisions WHERE version <= 150 ORDER BY version')
    limit = text('SELECT queue_timeline_wave_limit FROM runtime_settings WHERE id = 1')
    with engine.begin() as c:
        c.execute(settings.insert().values(id=1))
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version >= 151'))
        c.execute(text('ALTER TABLE runtime_settings DROP COLUMN queue_timeline_wave_limit'))
        previous = list(c.execute(receipts))
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.begin() as c:
        assert list(c.execute(receipts)) == previous
        assert c.scalar(limit) == 10
        c.execute(settings.update().where(settings.c.id == 1).values(queue_timeline_wave_limit=15))
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as c:
        assert c.scalar(limit) == 15


def test_observer_upgrade_keeps_multipart_and_existing_receipts(timeline_database):
    from app import express_decisions, express_priority, incremental_pipeline, main
    from sqlalchemy.orm import Session

    engine = timeline_database
    additions = (express_priority.metadata, incremental_pipeline.metadata, express_decisions.metadata)
    receipts = text('SELECT * FROM raijin_schema_revisions WHERE version <= 153 ORDER BY version')
    with engine.begin() as c:
        for metadata in additions:
            metadata.drop_all(c)
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version > 153'))
        before = c.execute(receipts).all()
    with Session(engine) as db:
        source = main.Source(name='legacy', s3_bucket='legacy', aws_region='us-east-1',
                             destination_bucket='target')
        db.add(source)
        db.flush()
        obj = main.ObjectRecord(source_id=source.id, object_key='partial', size_bytes=100,
            storage_class='STANDARD', state='TRANSFERRING', multipart_upload_id='existing',
            transfer_progress_bytes=50)
        db.add(obj)
        db.flush()
        db.add(main.MultipartCheckpointPart(object_id=obj.id, part_number=1,
            etag='part-etag', size_bytes=50, checksum_sha256='part-checksum'))
        db.commit()
    tables = [main.ObjectRecord.__table__, main.MultipartCheckpointPart.__table__]
    with engine.connect() as c:
        original = [c.execute(select(t)).one() for t in tables]
    assert current_revision(engine) == 153
    for _ in range(2):
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        with engine.connect() as c:
            assert c.execute(receipts).all() == before
            assert [c.execute(select(t)).one() for t in tables] == original
            for metadata in additions:
                for table in metadata.sorted_tables:
                    assert c.execute(select(table)).first() is None


def test_incremental_upgrade_recovers_previous_owners(timeline_database):
    from app import incremental_pipeline as inc
    from sqlalchemy.orm import Session
    from app import main
    engine = timeline_database
    with Session(engine) as db:
        source = main.Source(name='previous', s3_bucket='previous', aws_region='us-east-1',
                             destination_bucket='target')
        db.add(source)
        db.flush()
        parent = main.WaveCreationConfiguration(source_id=source.id, mode=inc.MODE)
        run = main.DynamicPipelineRun(source_id=source.id)
        db.add_all([parent, run])
        db.flush()
        expected = (run.id, parent.id)
        db.add(main.WaveCreationConfiguration(source_id=source.id, mode=inc.CHILD_MODE,
            pipeline_run_id=run.id, parameters_json=json.dumps({'parent_configuration_id': parent.id,
                'incremental_job_id': 78, 'pipeline_priority': 0})))
        db.commit()
    with engine.begin() as c:
        inc.run_owners.drop(c)
        inc.batch_runs.drop(c)
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version >= 158'))
    for _ in range(2):
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        with engine.connect() as c:
            assert c.execute(select(inc.run_owners)).one() == expected
            assert c.execute(select(inc.batch_runs)).one() == (expected[0], 78, 0)


def test_express_decision_upgrade_keeps_receipts_and_history(timeline_database):
    from app import express_decisions as audit
    from app.main import utcnow
    engine = timeline_database
    with engine.begin() as c:
        audit.history.drop(c)
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version >= 157'))
        old = list(c.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.begin() as c:
        c.execute(audit.history.insert().values(wave_id=1, queue_item_id=2,
                  reason='RESTORE_RISK', observed_at=utcnow()))
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as c:
        assert c.scalar(select(audit.history.c.reason)) == 'RESTORE_RISK'
        assert list(c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version < 157 ORDER BY version'))) == old


def test_express_membership_upgrade_preserves_partial_discovery_and_parked_copy(timeline_database):
    from sqlalchemy.orm import Session
    from app import express_decisions as audit, express_priority, incremental_pipeline as inc, main
    from test_restored_transfer_priority import queued

    engine = timeline_database
    with Session(engine) as db:
        source = main.Source(name='upgrade-parked', s3_bucket='upgrade-parked',
                             aws_region='us-east-1', destination_bucket='target')
        db.add(source)
        db.flush()
        _, wave, obj, item = queued(db, 'upgrade-parked', source=source, restored=False)
        job = main.DiscoveryJob(source_id=source.id, mode=inc.JOB_MODE, state='READY',
                                checkpoint_pages_completed=2)
        run = main.DynamicPipelineRun(source_id=source.id)
        db.add_all([job, run])
        db.flush()
        params = dict(parent_configuration_id=123, incremental_job_id=job.id, pipeline_priority=0)
        db.add(main.WaveCreationConfiguration(source_id=source.id, mode=inc.CHILD_MODE,
            pipeline_run_id=run.id, parameters_json=json.dumps(params)))
        db.execute(inc.batches.insert().values(job_id=job.id, configuration_id=123,
            request_id='upgrade-existing', revision=1, state='LISTING', cursor='next-page',
            created_at=main.utcnow()))
        obj.multipart_upload_id = 'checkpoint'
        item.state, item.attempts = 'MULTIPART_RESUME', 1
        db.add(main.MultipartCheckpointPart(object_id=obj.id, part_number=1,
            etag='part-etag', size_bytes=1, checksum_sha256='part-checksum'))
        audit.record(db, wave.id, item.id, 'RESTORE_RISK', main.utcnow())
        expected = (run.id, job.id, 0)
        db.commit()
    preserved = [main.DiscoveryJob.__table__, inc.batches, main.TransferQueueItem.__table__,
                 main.ObjectRecord.__table__, main.MultipartCheckpointPart.__table__, audit.history]
    with engine.begin() as c:
        inc.batch_runs.drop(c)
        from app.express_window_reservation import reservation
        reservation.drop(c)
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version >= 159'))
        before = [c.execute(select(table)).all() for table in preserved]
    assert current_revision(engine) == 158
    for _ in range(2):
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        with engine.connect() as c:
            assert c.execute(select(inc.batch_runs)).one() == expected
            assert [c.execute(select(table)).all() for table in preserved] == before
            assert not c.execute(select(express_priority.policies)).first()
            assert not c.execute(select(reservation)).first()
    assert express_priority.PILOT_ENABLED is False


def test_incremental_summary_upgrade_keeps_existing_batches(timeline_database):
    from app import incremental_pipeline as inc
    from app.main import utcnow
    engine = timeline_database
    with engine.begin() as c:
        inc.summaries.drop(c)
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version >= 156'))
        c.execute(inc.batches.insert().values(job_id=100, configuration_id=2, request_id='existing',
            revision=1, state='ADMITTED', created_at=utcnow()))
    for _ in range(2):
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as c:
        assert c.scalar(select(inc.batches.c.state).where(inc.batches.c.job_id == 100)) == 'ADMITTED'
        assert not c.execute(select(inc.summaries)).first()


def test_incremental_discovery_upgrade_is_empty_and_repeatable(timeline_database):
    from app import incremental_pipeline as inc
    engine = timeline_database
    with engine.begin() as c:
        inc.metadata.drop_all(c)
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version >= 155'))
        before = list(c.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
    for _ in range(2):
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as c:
        for table in inc.metadata.sorted_tables:
            assert not c.execute(select(table)).first()
        assert list(c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version < 155 ORDER BY version'))) == before


def test_wave_priority_upgrade_is_empty_and_repeatable(timeline_database):
    from app import express_priority
    engine = timeline_database
    with engine.begin() as c:
        express_priority.policies.drop(c)
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version >= 154'))
        before = list(c.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
    for _ in range(2):
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as c:
        assert not c.execute(select(express_priority.policies)).first()
        assert list(c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version < 154 ORDER BY version'))) == before


def test_restore_cell_index_upgrade_preserves_history(timeline_database):
    from app import console_read_models as rm
    engine = timeline_database
    with engine.begin() as c:
        rm.restore_cells_index.drop(c)
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version >= 153'))
        receipts = list(c.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
        names = ['all:RESTORE_REQUESTED:GLACIER', 'all:RESTORE_REQUEST_ACCEPTED:GLACIER',
                 'all:RESTORING:DEEP_ARCHIVE', 'restore-risk', 'all:RESTORED:STANDARD',
                 'all:TRANSFERRED:STANDARD']
        c.execute(rm.cells.insert(), [dict(tenant_id='history', scope_type='wave',
            scope_id=i, dimension=name, metrics_json='{}') for i, name in enumerate(names)])
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as c:
        assert rm.restore_cells_index.name in {i['name'] for i in inspect(c).get_indexes(rm.cells.name)}
        assert list(c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version < 153 ORDER BY version'))) == receipts
        query = select(rm.cells.c.dimension).where(rm.cells.c.tenant_id=='history').order_by(rm.cells.c.scope_id)
        assert list(c.scalars(query)) == names
        assert list(c.scalars(query.where(rm.RESTORE_CELL_FILTER))) == names[:4]
        if engine.dialect.name == 'postgresql':
            c.execute(text("""INSERT INTO console_read_cells
                (tenant_id, scope_type, scope_id, dimension, metrics_json)
                SELECT 'history', 'wave', n, 'all:TRANSFERRED:STANDARD', '{}'
                FROM generate_series(100,100099) n"""))
            c.execute(text("ANALYZE console_read_cells"))
            statement = query.where(rm.RESTORE_CELL_FILTER).compile(
                dialect=c.dialect, compile_kwargs={'literal_binds': True})
            plan = list(c.exec_driver_sql('EXPLAIN ' + str(statement)).scalars())
            assert any(rm.restore_cells_index.name in row for row in plan), plan


def test_v161_preserves_existing_reservation_and_adds_empty_commit_evidence(timeline_database):
    from datetime import timedelta
    from app.express_window_reservation import commit_intent, reservation

    engine = timeline_database
    with engine.begin() as connection:
        commit_intent.drop(connection)
        connection.execute(text('ALTER TABLE objects DROP COLUMN multipart_upload_marker'))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version >= 161'))
        connection.execute(reservation.insert().values(id=1, token='c' * 32, lease_token='original',
            item_id=123, part_count=0, reserved_bytes=0, valid_until=datetime.now(timezone.utc) + timedelta(minutes=1)))
        before = connection.execute(select(reservation)).one()
    assert current_revision(engine) == 160
    for _ in range(2):
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        with engine.connect() as connection:
            assert connection.execute(select(reservation)).one() == before
            assert connection.execute(select(commit_intent)).first() is None
            assert 'multipart_upload_marker' in {entry['name'] for entry in inspect(connection).get_columns('objects')}


def test_v181_upgrade_preserves_previous_inventory(timeline_database):
    engine = timeline_database
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE objects DROP COLUMN publication_job_id'))
        connection.execute(text('ALTER TABLE express_discovery_cycles DROP COLUMN isolated'))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version >= 181'))
    for _ in range(2):
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        with engine.connect() as connection:
            assert 'publication_job_id' in {c['name'] for c in inspect(connection).get_columns('objects')}
            assert 'isolated' in {c['name'] for c in inspect(connection).get_columns('express_discovery_cycles')}


def test_release_manifest_declares_current_production_schema_revision():
    manifest = json.loads((Path(__file__).resolve().parents[1] / "release-manifest.json").read_text(encoding="utf-8"))
    assert type(manifest["contracts"]["database_schema"]) is int
    assert type(manifest["database_migration"]["required_revision"]) is int
    assert list(MIGRATION_DESCRIPTIONS) == list(range(1, PRODUCTION_SCHEMA_VERSION + 1))
    assert manifest["contracts"]["database_schema"] == PRODUCTION_SCHEMA_VERSION
    assert manifest["database_migration"] == {
        "required_revision": PRODUCTION_SCHEMA_VERSION,
        "mode": "EXPAND_ONLY",
    }


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v124_installs_only_empty_sei_receipts_and_fails_closed_on_missing_schema(backend, request):
    from app import restore_submission_state as receipts
    engine=create_engine('sqlite://') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine,Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        receipts.preflight(connection,mandatory=True)
        receipts.preparations.drop(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=124'))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        connection.execute(Base.metadata.tables['migration_projects'].insert().values(id=710,name='kept',status='RUNNING'))
    statements=[]
    def capture(_c,_cu,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        assert migrate(engine,Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',capture)
    assert not any(re.search(r'\b(?:from|join|update|into)\s+(?:objects|tasks|waves|sources)\b', sql)
                   for sql in statements)
    with engine.begin() as connection:
        assert connection.execute(select(receipts.preparations)).first() is None
        assert connection.execute(text('SELECT name FROM migration_projects WHERE id=710')).scalar_one()=='kept'
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<124 ORDER BY version')))==history
        receipts.preparations.drop(connection)
    with pytest.raises(ProductionMigrationError,match='Restore preparation schema'):
        migrate(engine,Base.metadata)
    with engine.connect() as connection:
        assert not inspect(connection).has_table(receipts.preparations.name)
    if backend=='sqlite':engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v78_adds_empty_retirement_and_only_translates_known_active_namespace_cleanup(backend,request):
    from app import console_source_completion_retention as retention,console_generation_cleanup as cleanup,console_read_models as models
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,Base.metadata)
    old=len(cleanup.NAMESPACE_TABLES_V29)
    samples=[('tail','WORKING',cleanup.V29_TABLE_CONTRACT,old+1,'[9]'),
        ('namespace','PENDING',cleanup.V29_TABLE_CONTRACT,2,'[9]'),
        ('done','DONE',cleanup.V29_TABLE_CONTRACT,old+1,'[9]'),
        ('future','WORKING','f'*64,old+1,'[9]'),
        ('bad-tail','WORKING',cleanup.V29_TABLE_CONTRACT,old+2,'[9]'),
        ('bad-index','WORKING',cleanup.V29_TABLE_CONTRACT,old+len(cleanup.TAIL_V29),'[]')]
    with engine.begin() as connection:
        retention.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=80'))
        before=models.state(connection)
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        for identity,state,contract,index,cursor in samples:
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity,namespace='retired-sources',purpose='RETIRED',
                state=state,table_index=index,cursor_json=cursor,table_contract=contract,
                not_before=models.now(),created_at=models.now(),updated_at=models.now()))
    sql=[]
    def capture(_c,_cu,statement,*_a):sql.append(' '.join(statement.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        assert migrate(engine,Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',capture)
    with engine.connect() as connection:
        assert models.state(connection) == before
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<80 ORDER BY version'))) == history
        assert connection.execute(select(retention.retired)).first() is None
        assert retention.next_due(connection,models.state(connection)) is None
        checkpoints={row['execution_id']:row for row in connection.execute(select(cleanup.checkpoints)).mappings()}
        for identity in ('tail','namespace'):assert checkpoints[identity]['table_contract'] == cleanup.TABLE_CONTRACT
        assert checkpoints['tail']['table_index'] == len(cleanup.TABLES)+1 and checkpoints['tail']['cursor_json'] == '[9]'
        assert checkpoints['namespace']['table_index'] == 2
        for identity in ('done','bad-tail','bad-index'):assert checkpoints[identity]['table_contract'] == cleanup.V29_TABLE_CONTRACT
        assert checkpoints['future']['table_contract'] == 'f'*64
    assert not any(re.search(r'\b(?:from|join)\s+(?:events|objects|sources|waves|console_read_contributions)\b',statement)
        or statement.startswith(('delete from console_source_', 'insert into console_source_', 'insert into console_read_changes',
            'update console_read_control')) for statement in sql)


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v80_adds_empty_original_reference_journals_and_preserves_known_history(backend,request):
    from app import console_source_completion_reference as reference,console_generation_cleanup as cleanup,console_read_models as models
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,Base.metadata)
    with engine.begin() as connection:
        reference.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=82'))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        before=models.state(connection)
        old=len(cleanup.NAMESPACE_TABLES_V31)
        for identity,state,contract,index,cursor in [('known','WORKING',cleanup.V31_TABLE_CONTRACT,old+1,'[9]'),
                ('future','WORKING','f'*64,old+1,'[9]'),('done','DONE',cleanup.V31_TABLE_CONTRACT,old+1,'[9]'),
                ('bad','WORKING',cleanup.V31_TABLE_CONTRACT,old+2,'[9]')]:
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity,namespace='retired-reference',purpose='RETIRED',
                state=state,table_contract=contract,table_index=index,cursor_json=cursor,
                not_before=models.now(),created_at=models.now(),updated_at=models.now()))
    sql=[]
    def capture(_c,_cu,statement,*_a):sql.append(' '.join(statement.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        assert migrate(engine,Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',capture)
    with engine.connect() as connection:
        assert models.state(connection)==before
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<82 ORDER BY version')))==history
        for table in reference.metadata.tables.values():assert connection.execute(select(table)).first() is None
        rows={row.execution_id:row for row in connection.execute(select(cleanup.checkpoints))}
        assert rows['known'].table_contract==cleanup.TABLE_CONTRACT and rows['known'].table_index==len(cleanup.TABLES)+1
        assert rows['known'].cursor_json=='[9]'
        assert rows['future'].table_contract=='f'*64
        for identity in ('done','bad'):assert rows[identity].table_contract==cleanup.V31_TABLE_CONTRACT
    assert not any(re.search(r'\b(?:from|join|update)\s+(?:objects|sources|waves|events|transfer_queue_items|console_read_contributions)\b',query)
        or query.startswith(('insert into console_source_completion_reference','insert into console_read_changes','update console_read_control'))
        for query in sql)


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v79_adds_empty_opt_in_watches_and_translates_only_known_retirement_contracts(backend,request):
    from app import console_source_completion_watch as watch,console_source_completion_retention as retention
    from app import console_generation_cleanup as cleanup,console_read_models as models
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,Base.metadata)
    at=datetime(2026,12,4,tzinfo=timezone.utc)
    with engine.begin() as connection:
        watch.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=81'))
        before=models.state(connection)
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        for number,protocol,contract,state in [(1,1,retention.V1_TABLE_CONTRACT,'WORKING'),
                (2,99,retention.V1_TABLE_CONTRACT,'WORKING'),(3,1,'f'*64,'WORKING'),
                (4,1,retention.V1_TABLE_CONTRACT,'DONE')]:
            connection.execute(retention.retired.insert().values(tenant_id='retired',generation=f'{number:032x}',
                protocol=protocol,root_generation='e'*32,source_id=1,table_contract=contract,state=state,
                table_index=16,cursor_json='[]',not_before=at,last_served=0,failures=0))
        old=len(cleanup.NAMESPACE_TABLES_V30)
        connection.execute(cleanup.checkpoints.insert().values(execution_id='known',namespace='retired',purpose='RETIRED',
            state='WORKING',table_index=old+1,cursor_json='[9]',table_contract=cleanup.V30_TABLE_CONTRACT,
            not_before=at,created_at=at,updated_at=at))
    sql=[]
    def capture(_c,_cu,statement,*_a): sql.append(' '.join(statement.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        assert migrate(engine,Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally: event.remove(engine,'before_cursor_execute',capture)
    with engine.connect() as connection:
        assert models.state(connection)==before
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<81 ORDER BY version')))==history
        for table in watch.metadata.tables.values(): assert connection.execute(select(table)).first() is None
        rows={row.generation:row for row in connection.execute(select(retention.retired))}
        assert rows[f'{1:032x}'].table_contract==retention.TABLE_CONTRACT
        assert rows[f'{2:032x}'].table_contract==retention.V1_TABLE_CONTRACT
        assert rows[f'{3:032x}'].table_contract=='f'*64
        assert rows[f'{4:032x}'].table_contract==retention.V1_TABLE_CONTRACT
        checkpoint=connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert checkpoint['table_contract']==cleanup.TABLE_CONTRACT and checkpoint['table_index']==len(cleanup.TABLES)+1
        assert checkpoint['cursor_json']=='[9]'
    assert not any(re.search(r'\b(?:from|join|update)\s+(?:events|objects|sources|waves|transfer_queue_items|console_read_contributions)\b',s)
        or s.startswith(('insert into console_source_completion_watches','insert into console_read_changes',
            'update console_read_control')) for s in sql)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v77_adds_empty_root_jobs_without_work_or_rollout_and_only_translates_known_gc(backend,request):
    from app import console_source_completion_driver as driver,console_generation_cleanup as cleanup,console_read_models as models
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,Base.metadata)
    old=len(cleanup.NAMESPACE_TABLES_V28)
    samples=[('tail','WORKING',cleanup.V28_TABLE_CONTRACT,old+1,'[9]'),
        ('namespace','PENDING',cleanup.V28_TABLE_CONTRACT,2,'[9]'),
        ('done','DONE',cleanup.V28_TABLE_CONTRACT,old+1,'[9]'),
        ('future','WORKING','f'*64,old+1,'[9]'),
        ('bad','WORKING',cleanup.V28_TABLE_CONTRACT,old+2,'[9]')]
    with engine.begin() as connection:
        driver.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=79'))
        before=models.state(connection)
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        for identity,state,contract,index,cursor in samples:
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity,namespace='old-source-jobs',purpose='RETIRED',
                state=state,table_index=index,cursor_json=cursor,table_contract=contract,
                not_before=models.now(),created_at=models.now(),updated_at=models.now()))
    sql=[]
    def capture(_c,_cu,statement,*_a):sql.append(' '.join(statement.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        assert migrate(engine,Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',capture)
    with engine.connect() as connection:
        assert models.state(connection) == before
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<79 ORDER BY version'))) == history
        assert all(connection.execute(select(table)).first() is None for table in driver.metadata.tables.values())
        assert not driver.work_pending(connection,models.state(connection))
        checkpoints={row['execution_id']:row for row in connection.execute(select(cleanup.checkpoints)).mappings()}
        for identity in ('tail','namespace'):assert checkpoints[identity]['table_contract'] == cleanup.TABLE_CONTRACT
        assert checkpoints['tail']['table_index'] == len(cleanup.TABLES)+1 and checkpoints['tail']['cursor_json'] == '[9]'
        assert checkpoints['namespace']['table_index'] == 2
        for identity in ('done','bad'):assert checkpoints[identity]['table_contract'] == cleanup.V28_TABLE_CONTRACT
        assert checkpoints['future']['table_contract'] == 'f'*64
    assert not any(re.search(r'\b(?:from|join)\s+(?:events|objects|sources|waves|console_read_contributions)\b',statement)
        or statement.startswith(('insert into console_source_completion_jobs','insert into console_read_changes','update console_read_control')) for statement in sql)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v76_adds_empty_documents_without_work_and_only_translates_known_active_gc(backend,request):
    from app import console_source_completion_document as document,console_generation_cleanup as cleanup,console_read_models as models
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,Base.metadata)
    old=len(cleanup.NAMESPACE_TABLES_V27)
    samples=[('tail','WORKING',cleanup.V27_TABLE_CONTRACT,old+1,'[9]'),
        ('namespace','PENDING',cleanup.V27_TABLE_CONTRACT,2,'[9]'),
        ('done','DONE',cleanup.V27_TABLE_CONTRACT,old+1,'[9]'),
        ('future','WORKING','f'*64,old+1,'[9]'),
        ('bad','WORKING',cleanup.V27_TABLE_CONTRACT,old+2,'[9]'),
        ('bad-index','WORKING',cleanup.V27_TABLE_CONTRACT,old+len(cleanup.TAIL_V27),'[]')]
    with engine.begin() as connection:
        document.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=78'))
        before=models.state(connection)
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        for identity,state,contract,index,cursor in samples:
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity,namespace='old-completion-doc',purpose='RETIRED',
                state=state,table_index=index,cursor_json=cursor,table_contract=contract,
                not_before=models.now(),created_at=models.now(),updated_at=models.now()))
    sql=[]
    def capture(_c,_cu,statement,*_a):sql.append(' '.join(statement.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        assert migrate(engine,Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',capture)
    with engine.connect() as connection:
        assert models.state(connection) == before
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<78 ORDER BY version'))) == history
        assert connection.execute(select(document.documents)).first() is None
        checkpoints={row['execution_id']:row for row in connection.execute(select(cleanup.checkpoints)).mappings()}
        for identity in ('tail','namespace'):assert checkpoints[identity]['table_contract'] == cleanup.TABLE_CONTRACT
        assert checkpoints['tail']['table_index'] == len(cleanup.TABLES)+1 and checkpoints['tail']['cursor_json'] == '[9]'
        assert checkpoints['namespace']['table_index'] == 2
        for identity in ('done','bad','bad-index'):assert checkpoints[identity]['table_contract'] == cleanup.V27_TABLE_CONTRACT
        assert checkpoints['future']['table_contract'] == 'f'*64
    assert not any(re.search(r'\b(?:from|join)\s+(?:events|objects|sources|waves|console_read_contributions|console_source_completion_builds)\b',statement)
        or statement.startswith(('insert into console_source_completion_documents','insert into console_read_changes','update console_read_control')) for statement in sql)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v75_adds_empty_direct_event_tables_and_only_translates_known_active_gc(backend,request):
    from app import console_completion_events as events,console_generation_cleanup as cleanup,console_read_models as models
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,Base.metadata)
    old=len(cleanup.NAMESPACE_TABLES_V26)
    samples=[('tail','WORKING',cleanup.V26_TABLE_CONTRACT,old+1,'[9]'),
        ('namespace','PENDING',cleanup.V26_TABLE_CONTRACT,2,'[9]'),
        ('done','DONE',cleanup.V26_TABLE_CONTRACT,old+1,'[9]'),
        ('future','WORKING','f'*64,old+1,'[9]'),
        ('bad','WORKING',cleanup.V26_TABLE_CONTRACT,old+2,'[9]'),
        ('bad-index','WORKING',cleanup.V26_TABLE_CONTRACT,old+len(cleanup.TAIL_V26),'[]')]
    with engine.begin() as connection:
        events.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=77'))
        before=models.state(connection)
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        for identity,state,contract,index,cursor in samples:
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity,namespace='old-direct-events',purpose='RETIRED',
                state=state,table_index=index,cursor_json=cursor,table_contract=contract,
                not_before=models.now(),created_at=models.now(),updated_at=models.now()))
    sql=[]
    def capture(_c,_cu,statement,*_a): sql.append(' '.join(statement.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        assert migrate(engine,Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally: event.remove(engine,'before_cursor_execute',capture)
    with engine.connect() as connection:
        assert models.state(connection) == before
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<77 ORDER BY version'))) == history
        assert all(connection.execute(select(table).limit(1)).first() is None for table in events.metadata.tables.values())
        checkpoints={row['execution_id']:row for row in connection.execute(select(cleanup.checkpoints)).mappings()}
        for identity in ('tail','namespace'): assert checkpoints[identity]['table_contract'] == cleanup.TABLE_CONTRACT
        assert checkpoints['tail']['table_index'] == len(cleanup.TABLES)+1 and checkpoints['tail']['cursor_json'] == '[9]'
        assert checkpoints['namespace']['table_index'] == 2
        for identity in ('done','bad','bad-index'): assert checkpoints[identity]['table_contract'] == cleanup.V26_TABLE_CONTRACT
        assert checkpoints['future']['table_contract'] == 'f'*64
        assert {'ix_completion_event_direct_source','ix_completion_event_incompatible'} == {
            item['name'] for item in inspect(connection).get_indexes(events.rows.name)}
    assert not any(re.search(r'\b(?:from|join)\s+(?:events|objects|sources|waves|console_read_contributions)\b',statement)
        or statement.startswith(('insert into console_completion_event_','insert into console_read_changes','update console_read_control')) for statement in sql)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v74_adds_empty_curve_tables_without_work_and_translates_only_known_gc(backend, request):
    from app import console_source_completion_curve as curve, console_generation_cleanup as cleanup
    from app import console_read_models as models
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, Base.metadata)
    old = len(cleanup.NAMESPACE_TABLES_V25)
    samples = [('tail', 'WORKING', cleanup.V25_TABLE_CONTRACT, old+1, '[9]'),
        ('namespace', 'PENDING', cleanup.V25_TABLE_CONTRACT, 2, '[9]'),
        ('done', 'DONE', cleanup.V25_TABLE_CONTRACT, old+1, '[9]'),
        ('future', 'WORKING', 'f'*64, old+1, '[9]'),
        ('bad', 'WORKING', cleanup.V25_TABLE_CONTRACT, old+2, '[9]'),
        ('bad-index', 'WORKING', cleanup.V25_TABLE_CONTRACT, old+len(cleanup.TAIL_V25), '[]')]
    with engine.begin() as connection:
        curve.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=76'))
        before = models.state(connection)
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        for identity, state, contract, index, cursor in samples:
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity, namespace='old-curve', purpose='RETIRED',
                state=state, table_index=index, cursor_json=cursor, table_contract=contract,
                not_before=models.now(), created_at=models.now(), updated_at=models.now()))
    sql = []
    def capture(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally: event.remove(engine, 'before_cursor_execute', capture)
    with engine.connect() as connection:
        assert models.state(connection) == before
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<76 ORDER BY version'))) == history
        assert all(connection.execute(select(table).limit(1)).first() is None for table in curve.metadata.tables.values())
        checkpoints = {row['execution_id']:row for row in connection.execute(select(cleanup.checkpoints)).mappings()}
        for identity in ('tail', 'namespace'):
            assert checkpoints[identity]['table_contract'] == cleanup.TABLE_CONTRACT
        assert checkpoints['tail']['table_index'] == len(cleanup.TABLES)+1
        assert checkpoints['tail']['cursor_json'] == '[9]'
        assert checkpoints['namespace']['table_index'] == 2
        for identity in ('done', 'bad', 'bad-index'): assert checkpoints[identity]['table_contract'] == cleanup.V25_TABLE_CONTRACT
        assert checkpoints['future']['table_contract'] == 'f'*64
    assert not any(statement.startswith(('insert into console_source_completion_curve_',
        'update console_read_control', 'insert into console_read_changes')) for statement in sql)
    assert not any(re.search(r'\b(?:from|join)\s+(?:objects|waves|transfer_dispatch_batches|console_completion_context_rows)\b', statement) for statement in sql)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v73_adds_empty_full_text_artifacts_and_tracking_without_body_reads_or_activation(backend, request):
    from app import console_completion_texts as texts, console_read_models as models
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        # Revision triggers belong to the operational table, not artifact DDL.
        for operation in ('insert', 'update', 'delete'):
            connection.execute(text('DROP TRIGGER '+texts.TRIGGER+'_'+operation+
                (' ON transfer_dispatch_batches' if backend == 'postgres' else '')))
        texts.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=75'))
        before = models.state(connection)
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
    sql = []
    def capture(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally: event.remove(engine, 'before_cursor_execute', capture)
    with engine.connect() as connection:
        assert texts.ready(connection)
        assert models.state(connection) == before
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<75 ORDER BY version'))) == history
        for table in (texts.epochs, texts.documents, texts.fragments):
            assert connection.execute(select(table).limit(1)).first() is None
    assert not any(' from transfer_dispatch_batches ' in statement for statement in sql)
    assert not any(statement.startswith(('insert into console_completion_text_documents',
        'insert into console_completion_text_fragments', 'update console_read_control', 'insert into console_read_changes')) for statement in sql)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v72_adds_empty_series_tables_without_starting_work_and_translates_only_known_gc(backend, request):
    from app import console_source_series as series, console_generation_cleanup as cleanup
    from app import console_read_models as models
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, Base.metadata)
    old = len(cleanup.NAMESPACE_TABLES_V24)
    samples = [('tail', 'WORKING', cleanup.V24_TABLE_CONTRACT, old+1, '[9]'),
        ('namespace', 'PENDING', cleanup.V24_TABLE_CONTRACT, 2, '[9]'),
        ('done', 'DONE', cleanup.V24_TABLE_CONTRACT, old+1, '[9]'),
        ('future', 'WORKING', 'f'*64, old+1, '[9]'),
        ('bad', 'WORKING', cleanup.V24_TABLE_CONTRACT, old+2, '[9]'),
        ('bad-index', 'WORKING', cleanup.V24_TABLE_CONTRACT, old+len(cleanup.TAIL_V24), '[]')]
    with engine.begin() as connection:
        series.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=74'))
        before = models.state(connection)
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        for identity, state, contract, index, cursor in samples:
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity, namespace='old-series', purpose='RETIRED',
                state=state, table_index=index, cursor_json=cursor, table_contract=contract,
                not_before=models.now(), created_at=models.now(), updated_at=models.now()))
    sql = []
    def capture(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally: event.remove(engine, 'before_cursor_execute', capture)
    with engine.connect() as connection:
        assert models.state(connection) == before
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<74 ORDER BY version'))) == history
        assert all(connection.execute(select(table).limit(1)).first() is None for table in series.metadata.tables.values())
        checkpoints = {row['execution_id']:row for row in connection.execute(select(cleanup.checkpoints)).mappings()}
        for identity in ('tail', 'namespace'):
            assert checkpoints[identity]['table_contract'] == cleanup.TABLE_CONTRACT
        assert checkpoints['tail']['table_index'] == len(cleanup.TABLES)+1
        assert checkpoints['tail']['cursor_json'] == '[9]'
        assert checkpoints['namespace']['table_index'] == 2
        for identity in ('done', 'bad', 'bad-index'):
            assert checkpoints[identity]['table_contract'] == cleanup.V24_TABLE_CONTRACT
        assert checkpoints['future']['table_contract'] == 'f'*64
    assert not any(re.search(r'\b(?:from|join|update|into)\s+(?:objects|transfer_queue_items|waves|sources|transfer_lane_segments|transfer_lane_measurements|console_read_ledger)\b', item)
        for item in sql)
    assert not any(item.startswith(('insert into console_source_series_', 'update console_read_control',
        'insert into console_read_changes')) for item in sql)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v71_adds_only_empty_queue_tables_and_constant_progress_columns_preserving_legacy_jobs(backend, request):
    from app import console_source_completion_builds as builds, console_completion_queue_links as links
    from app import console_read_models as models, console_generation_cleanup as cleanup
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, Base.metadata)
    with engine.connect() as connection:
        default = next(column['default'] for column in inspect(connection).get_columns(builds.jobs.name)
            if column['name'] == 'link_parent_complete')
        assert str(default).lower() in {'false', '0'}  # SQL boolean, not quoted text 'false'.
    added = ('queue_cursor', 'link_queue_cursor', 'link_segment_cursor', 'link_parent_complete', 'prefix_cursor_at',
        'prefix_cursor_id', 'prefix_max_at', 'gap_cursor')
    old = len(cleanup.NAMESPACE_TABLES_V23)
    with engine.begin() as connection:
        links.metadata.drop_all(connection)
        builds.queues.drop(connection)
        for name in added: connection.execute(text(f'ALTER TABLE console_source_completion_builds DROP COLUMN {name}'))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=73'))
        before = models.state(connection)
        for version, generation in ((1, 'c'*32), (9, 'd'*32)):
            connection.execute(text("INSERT INTO console_source_completion_builds "
                "(tenant_id,generation,protocol,root_generation,source_id,state,phase,object_cursor,wave_cursor,summary_json) "
                "VALUES(:tenant,:generation,:version,:root,77,'BUILDING','CAPTURE_GEOMETRY',0,0,:summary)"),
                dict(tenant=before['tenant_id'], generation=generation, version=version,
                    root=before['generation'], summary='{"legacy_or_future":true}'))
        original = list(connection.execute(text('SELECT * FROM console_source_completion_builds ORDER BY generation')).mappings())
        for identity, state, contract, index, cursor in (
                ('tail', 'WORKING', cleanup.V23_TABLE_CONTRACT, old+1, '[4]'),
                ('done', 'DONE', cleanup.V23_TABLE_CONTRACT, old+1, '[4]'),
                ('bad', 'WORKING', cleanup.V23_TABLE_CONTRACT, old+2, '[4]'),
                ('future', 'WORKING', 'f'*64, old+1, '[4]')):
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity, namespace='old-idle', purpose='RETIRED',
                state=state, table_index=index, cursor_json=cursor, table_contract=contract,
                not_before=models.now(), created_at=models.now(), updated_at=models.now()))
    sql = []
    def capture(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally: event.remove(engine, 'before_cursor_execute', capture)
    with engine.connect() as connection:
        assert models.state(connection) == before
        actual = list(connection.execute(select(builds.jobs).order_by(builds.jobs.c.generation)).mappings())
        for left, right in zip(original, actual):
            assert dict(left) == {key:right[key] for key in left}
            assert all(right[name] == 0 for name in ('queue_cursor', 'link_queue_cursor', 'link_segment_cursor', 'gap_cursor'))
            assert right['link_parent_complete'] is False
        assert all(connection.execute(select(table).limit(1)).first() is None for table in (*links.metadata.tables.values(), builds.queues))
        checkpoints = {row['execution_id']:row for row in connection.execute(select(cleanup.checkpoints)).mappings()}
        assert checkpoints['tail']['table_contract'] == cleanup.TABLE_CONTRACT
        assert checkpoints['tail']['table_index'] == len(cleanup.TABLES)+1
        for identity in ('done', 'bad'): assert checkpoints[identity]['table_contract'] == cleanup.V23_TABLE_CONTRACT
        assert checkpoints['future']['table_contract'] == 'f'*64
    assert not any(re.search(r'\b(?:from|join|update|into)\s+(?:objects|transfer_queue_items|waves|sources|console_read_contributions|console_completion_geometry)\b', item)
        for item in sql)
    assert not any(item.startswith(('update console_source_completion_builds', 'insert into console_read_changes',
        'update console_read_control', 'insert into console_completion_queue_replays')) for item in sql)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v70_installs_only_empty_private_source_fold_tables_and_translates_known_gc(backend, request):
    from app import console_read_models as models, console_source_completion_builds as builds
    from app import console_generation_cleanup as cleanup
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, Base.metadata)
    old = len(cleanup.NAMESPACE_TABLES_V22)
    samples = [('working', 'WORKING', cleanup.V22_TABLE_CONTRACT, old+1, '[7]'),
        ('namespace', 'PENDING', cleanup.V22_TABLE_CONTRACT, 2, '[7]'),
        ('done', 'DONE', cleanup.V22_TABLE_CONTRACT, old+1, '[7]'),
        ('future', 'WORKING', 'f'*64, old+1, '[7]'),
        ('bad-index', 'WORKING', cleanup.V22_TABLE_CONTRACT, old+len(cleanup.TAIL_V22), '[]'),
        ('bad-tail', 'WORKING', cleanup.V22_TABLE_CONTRACT, old+2, '[7]')]
    with engine.begin() as connection:
        builds.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=72'))
        before = models.state(connection)
        for identity, state, contract, index, cursor in samples:
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity, namespace='legacy-producer',
                purpose='RETIRED', state=state, table_index=index, cursor_json=cursor, table_contract=contract,
                not_before=models.now(), created_at=models.now(), updated_at=models.now()))
    sql = []
    def capture(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally: event.remove(engine, 'before_cursor_execute', capture)
    with engine.connect() as connection:
        assert models.state(connection) == before
        assert all(connection.execute(select(table).limit(1)).first() is None for table in builds.metadata.tables.values())
        assert {'lane_cursor_at', 'lane_cursor_id', 'summary_json'} <= {
            column['name'] for column in inspect(connection).get_columns(builds.jobs.name)}
        assert 'ix_console_source_completion_ranges_time' in {
            index['name'] for index in inspect(connection).get_indexes(builds.ranges.name)}
        checkpoints = {row['execution_id']:row for row in connection.execute(select(cleanup.checkpoints)).mappings()}
        for identity, _state, contract, index, cursor in samples:
            updated = identity in {'working', 'namespace'}
            assert checkpoints[identity]['table_contract'] == (cleanup.TABLE_CONTRACT if updated else contract)
            assert checkpoints[identity]['table_index'] == index+(len(cleanup.TABLES)-old if identity == 'working' else 0)
            assert checkpoints[identity]['cursor_json'] == cursor
    assert not any(re.search(r'\b(?:from|join|update|into)\s+(?:objects|transfer_queue_items|waves|sources|console_read_contributions|console_completion_geometry)\b', statement)
        for statement in sql)
    assert not any(statement.startswith(('insert into console_read_changes', 'update console_read_control')) for statement in sql)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v69_installs_empty_context_frames_and_preserves_future_done_controls(backend, request):
    from app import console_read_models as models, console_completion_contexts as contexts, console_generation_cleanup as cleanup
    from app import console_completion_membership as membership
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        contexts.metadata.drop_all(connection)
        membership.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=71'))
        before = models.state(connection)
        for identity, state, contract in (('1'*32, 'WORKING', cleanup.V21_TABLE_CONTRACT),
                ('2'*32, 'DONE', cleanup.V21_TABLE_CONTRACT), ('3'*32, 'WORKING', 'f'*64)):
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity, namespace='old-context',
                purpose='RETIRED', state=state, table_index=len(cleanup.NAMESPACE_TABLES_V21)+1,
                cursor_json='[5]', table_contract=contract,
                not_before=models.now(), created_at=models.now(), updated_at=models.now()))
    sql = []
    def capture(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally: event.remove(engine, 'before_cursor_execute', capture)
    with engine.connect() as connection:
        assert models.state(connection) == before
        assert all(connection.execute(select(table).limit(1)).first() is None for table in contexts.metadata.tables.values())
        assert all(connection.execute(select(table).limit(1)).first() is None for table in membership.metadata.tables.values())
        assert {index['name'] for index in inspect(connection).get_indexes(membership.rows.name)} >= {
            'ix_console_completion_membership_source', 'ix_console_completion_membership_wave', 'ix_console_completion_membership_invalid'}
        assert {index['name'] for index in inspect(connection).get_indexes(contexts.copies.name)} >= {
            'ix_console_completion_context_owner', 'ix_console_completion_context_wave', 'ix_console_completion_context_members'}
        rows = {row['execution_id']:row for row in connection.execute(select(cleanup.checkpoints)).mappings()}
        assert rows['1'*32]['table_contract'] == cleanup.TABLE_CONTRACT
        assert rows['1'*32]['table_index'] == len(cleanup.TABLES)+1
        assert rows['1'*32]['cursor_json'] == '[5]'
        assert rows['2'*32]['table_contract'] == cleanup.V21_TABLE_CONTRACT
        assert rows['3'*32]['table_contract'] == 'f'*64
    assert not any(re.search(r'\b(?:from|join|update|into)\s+(?:objects|transfer_queue_items|waves|sources|console_read_contributions|console_completion_geometry)\b', statement)
        for statement in sql)
    assert not any(statement.startswith(('insert into console_read_changes', 'update console_read_control')) for statement in sql)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v68_installs_empty_private_temporal_frames_and_translates_known_gc_checkpoint(backend, request):
    from app import console_read_models as models, console_completion_frames as frames, console_generation_cleanup as cleanup
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        frames.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=70'))
        before = models.state(connection)
        connection.execute(cleanup.checkpoints.insert().values(execution_id='f'*32, namespace='old-frame',
            purpose='RETIRED', state='WORKING', table_index=len(cleanup.NAMESPACE_TABLES_V20)+1,
            cursor_json='[5]', table_contract=cleanup.V20_TABLE_CONTRACT,
            not_before=models.now(), created_at=models.now(), updated_at=models.now()))
    sql = []
    def capture(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally: event.remove(engine, 'before_cursor_execute', capture)
    with engine.connect() as connection:
        assert models.state(connection) == before
        assert all(connection.execute(select(table).limit(1)).first() is None for table in frames.metadata.tables.values())
        assert {index['name'] for index in inspect(connection).get_indexes(frames.copies.name)} >= {
            'ix_console_completion_frame_owner', 'ix_console_completion_frame_time', 'ix_console_completion_frame_positive_item'}
        row = connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert row['table_contract'] == cleanup.TABLE_CONTRACT
        assert row['table_index'] == len(cleanup.TABLES)+1 and row['cursor_json'] == '[5]'
    assert not any(re.search(r'\b(?:from|join|update|into)\s+(?:objects|transfer_queue_items|waves|sources|console_read_contributions|console_completion_geometry)\b', statement)
        for statement in sql)
    assert not any(statement.startswith(('insert into console_read_changes', 'update console_read_control')) for statement in sql)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v67_adds_exact_receipts_and_restarts_only_known_unfinished_legacy_pages(backend, request):
    from app import console_completion_geometry as geometry
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=69'))
        for tenant, protocol, cursor, enumerated, done in (
                ('working', 1, 7, False, False), ('done', 1, 10, True, True),
                ('future', 99, 7, False, False), ('corrupt', 1, -1, False, False)):
            connection.execute(geometry.replays.insert().values(tenant_id=tenant, entity_type='transfer_lane_segments',
                protocol=protocol, root_generation='a'*32, cursor_id=cursor, ceiling_id=10,
                enumerated=enumerated, done=done, waiting_json='[]'))
        connection.execute(text('ALTER TABLE console_completion_replays DROP COLUMN waiting_json'))
    sql = []
    def capture(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        with engine.connect() as connection:
            before = {row['tenant_id']:dict(row) for row in connection.execute(select(geometry.replays)).mappings()}
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally: event.remove(engine, 'before_cursor_execute', capture)
    with engine.connect() as connection:
        after = {row['tenant_id']:dict(row) for row in connection.execute(select(geometry.replays)).mappings()}
    assert before == after
    assert after['working']['protocol'] == geometry.REPLAY_VERSION
    assert after['working']['cursor_id'] == 0 and not after['working']['enumerated'] and not after['working']['done']
    assert after['done']['protocol'] == geometry.REPLAY_VERSION and after['done']['cursor_id'] == 10 and after['done']['done']
    assert after['future']['protocol'] == 99 and after['future']['cursor_id'] == 7
    assert after['corrupt']['protocol'] == 1 and after['corrupt']['cursor_id'] == -1
    assert all(row['waiting_json'] == '[]' for row in after.values())
    assert not any(re.search(r'\b(?:from|join|update|into)\s+(?:objects|transfer_queue_items|waves|sources|console_read_contributions|console_completion_geometry)\b', statement)
        for statement in sql)
    assert not any(statement.startswith(('insert into console_read_changes', 'update console_read_control')) for statement in sql)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v66_installs_empty_source_geometry_and_translates_only_known_gc_tail(backend, request):
    from app import console_read_models as models, console_completion_geometry as geometry
    from app import console_generation_cleanup as cleanup
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
        else request.getfixturevalue('pricing_postgres'))
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        geometry.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=68'))
        before = models.state(connection)
        old_columns = {column['name'] for column in inspect(connection).get_columns(models.report_records.records.name)}
        connection.execute(cleanup.checkpoints.insert().values(execution_id='e'*32, namespace='old-geometry',
            purpose='RETIRED', state='WORKING', table_index=len(cleanup.NAMESPACE_TABLES_V19)+1,
            cursor_json='[5]', table_contract=cleanup.V19_TABLE_CONTRACT,
            not_before=models.now(), created_at=models.now(), updated_at=models.now()))
    statements = []
    def record(_c, _cu, statement, *_a): statements.append(' '.join(statement.lower().split()))
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally: event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert models.state(connection) == before
        assert all(connection.execute(select(table).limit(1)).first() is None for table in geometry.metadata.tables.values())
        row = connection.execute(select(cleanup.checkpoints).where(cleanup.checkpoints.c.execution_id == 'e'*32)).mappings().one()
        assert row['table_contract'] == cleanup.TABLE_CONTRACT
        assert row['table_index'] == len(cleanup.TABLES)+1 and row['cursor_json'] == '[5]'
        assert {column['name'] for column in inspect(connection).get_columns(models.report_records.records.name)} == old_columns
    assert not any(re.search(r'\b(?:from|join|update|into)\s+(?:objects|transfer_queue_items|waves|sources|transfer_lane_segments|transfer_dispatch_batches)\b', statement)
        for statement in statements)
    assert not any(statement.startswith(('insert into console_read_changes', 'update console_read_control',
        'update console_read_ledger', 'update console_report_records')) for statement in statements)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v65_adds_constant_report_reset_checkpoint_without_enumerating_old_proofs(backend, request):
    from app import console_read_models as models, console_generation_validation as validation
    from app import console_report_validation_policy as policy, console_report_validation_tracking as tracking
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
        else request.getfixturevalue('pricing_postgres'))
    migrate(engine, Base.metadata)
    execution = 'f'*32
    with engine.begin() as connection:
        current = models.state(connection)
        validation.prepare(connection, execution)
        validation._enroll(connection, execution, [('ui/wave-report', 1)])
        connection.execute(update(validation.control).where(validation.control.c.execution_id == execution)
            .values(state='READY', seed_phase='DONE', ready_at=models.now()))
        connection.execute(update(validation.checks).values(status='MATCH', active_hash='a'*64, candidate_hash='a'*64))
        for name in ('report_policy_hash', 'report_reset_hash', 'report_reset_cursor', 'report_reset_ceiling', 'report_policy_required'):
            connection.execute(text('ALTER TABLE console_generation_validation_control DROP COLUMN '+name))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=67'))
    statements = []
    def record(_c, _cu, sql, *_a): statements.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        row = connection.execute(select(validation.control).where(validation.control.c.execution_id == execution)).mappings().one()
        assert row['state'] == 'READY' and row['ready_at'] is not None
        assert row['report_policy_hash'] is None and row['report_reset_hash'] is None
        assert row['report_reset_cursor'] == row['report_reset_ceiling'] == 0
        assert row['report_policy_required'] == 0
        assert connection.execute(select(validation.checks.c.status, validation.checks.c.active_hash)).one() == ('MATCH', 'a'*64)
        assert models.state(connection) == current and tracking.ready(connection)
        assert policy.fence(connection, dict(execution_id=execution, active_tenant=current['tenant_id'],
            candidate_tenant='candidate')) == 'REPORT_POLICY_PENDING'
    assert not any(sql.startswith(('select', 'update', 'delete')) and re.search(
        r'\b(?:from|join|update)\s+(?:objects|transfer_queue_items|waves|sources)\b', sql) for sql in statements)
    assert not any(sql.startswith('update console_generation_validation_checks') for sql in statements)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v62_adds_only_empty_current_frames_and_moves_known_cleanup_tail(backend, request):
    from app import console_wave_report_frames as frames, console_read_models as models
    from app import console_generation_cleanup as cleanup
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
        else request.getfixturevalue('pricing_postgres'))
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        frames.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=64'))
        before = models.state(connection)
        connection.execute(cleanup.checkpoints.insert().values(execution_id='e'*32, namespace='old-frame-test',
            purpose='CANCEL', state='WORKING', table_index=len(cleanup.NAMESPACE_TABLES_V18)+1, cursor_json='[5]',
            table_contract=cleanup.V18_TABLE_CONTRACT, not_before=datetime.now(timezone.utc),
            created_at=datetime.now(timezone.utc), updated_at=datetime.now(timezone.utc)))
    statements = []
    def record(_c, _cu, sql, *_a): statements.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert models.state(connection) == before
        assert all(connection.execute(select(table).limit(1)).first() is None for table in frames.metadata.tables.values())
        row = connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert row['table_contract'] == cleanup.TABLE_CONTRACT
        assert row['table_index'] == len(cleanup.TABLES)+1 and row['cursor_json'] == '[5]'
    assert not any(re.search(r'\b(?:from|join|update)\s+(?:objects|transfer_queue_items|waves|sources)\b', sql) for sql in statements)
    assert 'wave-report' in models.panels.READERS and 'wave-report' not in models.panels.FAMILIES


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v61_installs_empty_failure_groups_without_capture_or_original_reads(backend, request):
    from app import console_failure_groups as groups, console_read_models as models
    from app import console_generation_cleanup as cleanup
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
        else request.getfixturevalue('pricing_postgres'))
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        groups.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=63'))
        before = models.state(connection)
        connection.execute(cleanup.checkpoints.insert().values(execution_id='f'*32, namespace='old-failure-test',
            purpose='CANCEL', state='WORKING', table_index=len(cleanup.NAMESPACE_TABLES_V17)+1, cursor_json='[5]',
            table_contract=cleanup.V17_TABLE_CONTRACT, not_before=datetime.now(timezone.utc),
            created_at=datetime.now(timezone.utc), updated_at=datetime.now(timezone.utc)))
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert models.state(connection) == before
        assert all(connection.execute(select(table).limit(1)).first() is None for table in groups.metadata.tables.values())
        row = connection.execute(select(cleanup.checkpoints)).mappings().one()
        assert row['table_contract'] == cleanup.TABLE_CONTRACT
        assert row['table_index'] == len(cleanup.TABLES)+1 and row['cursor_json'] == '[5]'
    assert not any(re.search(r'\b(?:from|join|update)\s+(?:objects|transfer_queue_items|waves|sources)\b', sql) for sql in statements)
    assert 'wave-report' in models.panels.READERS and 'wave-report' not in models.panels.FAMILIES


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v60_installs_only_empty_failure_storage_preserving_projection_and_domain_flags(backend, request):
    from app import console_failure_artifacts as artifacts, console_read_models as models
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
        else request.getfixturevalue('pricing_postgres'))
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        for operation in ('insert', 'update', 'delete'):
            connection.execute(text(f'DROP TRIGGER IF EXISTS {artifacts.TRIGGER}_{operation}'+
                (' ON transfer_queue_items' if backend == 'postgres' else '')))
        artifacts.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=62'))
        before = models.state(connection)
    statements = []
    def record(_c, _cu, sql, *_a): statements.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally: event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert artifacts.ready(connection) and models.state(connection) == before
        for table in artifacts.metadata.tables.values():
            if table is artifacts.control: continue
            assert connection.execute(select(table).limit(1)).first() is None
        assert not artifacts.diagnostics(connection)['automatic_normalization']
    for sql in statements:
        if sql.startswith(('select ', 'update ', 'insert ', 'delete ')):
            assert not any(' from '+name+' ' in sql or sql.startswith('update '+name+' ')
                for name in ('objects', 'transfer_queue_items', 'waves', 'sources'))
    assert 'wave-report' in models.panels.READERS and 'wave-report' not in models.panels.FAMILIES


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v59_installs_empty_archive_storage_without_copying_legacy_texts(backend, request):
    from app import console_archive_index as archive, console_recovery_fragments as fragments
    from app import console_generation_cleanup as cleanup
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
        else request.getfixturevalue('pricing_postgres'))
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        archive.metadata.drop_all(connection)
        fragments.metadata.drop_all(connection)
        # Source revision trigger belongs to the original table, not the
        # dropped private storage. Restore the real schema-58 condition.
        if backend == 'postgres':
            connection.execute(text(f'DROP TRIGGER IF EXISTS {fragments.TRIGGER} ON wave_recovery_snapshots'))
        else:
            for operation in ('insert', 'update', 'delete'):
                connection.execute(text(f'DROP TRIGGER IF EXISTS {fragments.TRIGGER}_{operation}'))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=61'))
        connection.execute(cleanup.checkpoints.insert().values(execution_id='archive-upgrade', namespace='old-private',
            purpose='CANCEL', state='WORKING', table_index=len(cleanup.NAMESPACE_TABLES_V16), cursor_json='[]',
            table_contract=cleanup.V16_TABLE_CONTRACT, not_before=datetime.now(timezone.utc),
            created_at=datetime.now(timezone.utc), updated_at=datetime.now(timezone.utc)))
    statements = []
    def record(_connection, _cursor, statement, *_):
        statements.append(' '.join(statement.lower().split()))
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert fragments.ready(connection)
        for table in (fragments.documents, fragments.fragments, fragments.heads, archive.nodes, archive.jobs, archive.heads):
            assert connection.execute(table.select().limit(1)).first() is None
        row = connection.execute(cleanup.checkpoints.select()).mappings().one()
        assert row['table_contract'] == cleanup.TABLE_CONTRACT
        assert row['table_index'] == len(cleanup.TABLES)
    for statement in statements:
        if statement.startswith(('select ', 'update ', 'insert ', 'delete ')):
            assert not any(' from '+name+' ' in statement or statement.startswith('update '+name+' ')
                for name in ('objects', 'transfer_queue_items', 'wave_recovery_snapshots'))


def test_v38_installs_empty_validation_metadata_and_migrates_known_cleanup_cursor_without_rebuild():
    from app import console_read_models as models, console_generation_cleanup as cleanup
    from app import console_generation_validation as validation
    engine = create_engine('sqlite+pysqlite:///:memory:')
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        owner = models.state(connection)['tenant_id']
        connection.execute(models.snapshots.insert().values(tenant_id=owner, scope_type='source', scope_id=1,
            contract_version=2, generation='preserved', version=7, payload_json='{"retained":true}', computed_at=models.now()))
        connection.execute(cleanup.checkpoints.insert().values(execution_id='a'*32, namespace='private-fixture',
            purpose='CANCEL', state='WORKING', table_index=len(cleanup.NAMESPACE_TABLES_V1)+1, cursor_json='[]',
            table_contract=cleanup.V1_TABLE_CONTRACT, not_before=models.now(), created_at=models.now(), updated_at=models.now()))
        # Reproduce the real v37 shape, rather than relying on create_all
        # to treat an already-installed v38 database as an upgrade.
        for prefix in ('snapshot', 'flags'):
            for operation in ('insert', 'update', 'delete'):
                connection.execute(text(f'DROP TRIGGER console_validation_{prefix}_{operation}'))
        validation.metadata.drop_all(connection)
        from app.console_cost_units import metadata as cost_metadata
        cost_metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=40'))
    statements = []
    def record(_c, _cu, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert models.state(connection)['tenant_id'] == owner
        assert models.state(connection)['state'] == 'OFF'
        assert connection.execute(models.snapshots.select()).mappings().one()['payload_json'] == '{"retained":true}'
        row = connection.execute(cleanup.checkpoints.select()).mappings().one()
        assert row['table_contract'] == cleanup.TABLE_CONTRACT and row['table_index'] == len(cleanup.TABLES)+1
        assert connection.execute(validation.checks.select()).first() is None
        assert connection.execute(validation.control.select()).first() is None
    assert not any(' from objects' in sql or ' from transfer_queue_items' in sql or
        sql.lstrip().startswith(('update objects ', 'update transfer_queue_items ')) for sql in statements)


def test_v20_projection_foundation_stays_off_without_inventory_backfill():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    statements = []
    event.listen(engine, "before_cursor_execute", lambda _c, _cu, sql, *_: statements.append(sql.lower()))
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        assert connection.execute(text("SELECT state,capture_enabled FROM console_read_control")).one() == ("OFF", 0)
        for name in ("console_read_bootstrap", "console_read_changes", "console_read_snapshots", "console_read_routes",
                     "console_inventory_heads", "console_inventory_members", "console_inventory_live",
                     "console_inventory_bootstrap", "console_inventory_generations", "console_read_facts",
                     "console_read_facts_bootstrap", "console_read_panel_jobs", "console_read_panel_bootstrap",
                     "console_read_activation", "console_read_activation_sources", "console_read_scope_cursors",
                     "console_queue_positions", "console_membership_pending", "console_membership_bootstrap"):
            assert connection.execute(text(f"SELECT 1 FROM {name} LIMIT 1")).first() is None
    assert not any("select" in sql and " from objects" in sql for sql in statements)


def test_v39_installs_empty_cost_quantities_and_maps_old_gc_tail_without_inventory_reads():
    from app import console_read_models as models, console_cost_units as costs
    from app import console_generation_cleanup as cleanup
    engine = create_engine('sqlite+pysqlite:///:memory:')
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        before = dict(models.state(connection))
        costs.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=41'))
        connection.execute(cleanup.checkpoints.insert().values(execution_id='b'*32, namespace='old-namespace',
            purpose='RETIRED', state='WORKING', table_index=len(cleanup.NAMESPACE_TABLES_V2),
            cursor_json='[5]', table_contract=cleanup.V2_TABLE_CONTRACT,
            not_before=models.now(), created_at=models.now(), updated_at=models.now()))
    statements = []
    def record(_c, _cu, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert dict(models.state(connection)) == before
        for table in costs.metadata.sorted_tables:
            assert connection.execute(table.select()).first() is None
        row = connection.execute(cleanup.checkpoints.select()).mappings().one()
        assert row['table_contract'] == cleanup.TABLE_CONTRACT
        assert row['table_index'] == len(cleanup.TABLES) and row['cursor_json'] == '[5]'
    assert not any(' from objects' in sql or ' from transfer_queue_items' in sql or
        sql.lstrip().startswith(('update objects ', 'update transfer_queue_items ')) for sql in statements)


def test_recovery_tables_are_present_after_upgrade():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        assert connection.dialect.has_table(connection, "pipeline_recoveries")
        assert connection.dialect.has_table(connection, "wave_recovery_snapshots")


def test_v40_registers_only_price_metadata_checkpoints_and_preserves_published_inventory():
    from app import console_read_models as models, console_cost_inputs as inputs
    from app import console_flight_capacity_inputs as capacity
    engine = create_engine('sqlite+pysqlite:///:memory:')
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=42'))
        connection.execute(models.control.update().where(models.control.c.id == 1).values(
            capture_enabled=True, baseline_complete=True, state='SHADOW', version=7))
        before = dict(models.state(connection))
        connection.execute(models.snapshots.insert().values(tenant_id=before['tenant_id'],
            scope_type='source', scope_id=1, contract_version=models.CONTRACT_VERSION,
            generation=before['generation'], version=7, payload_json='{"retained":true}', computed_at=models.now()))
        # Reproduce only the v39 capture cohort; tables already existed before
        # financial change capture, but these two triggers/checkpoints did not.
        for kind in inputs.KINDS:
            for operation in ('insert', 'update', 'delete', 'old_identity'):
                connection.execute(text(f'DROP TRIGGER IF EXISTS console_capture_{kind}_{operation}'))
    statements = []
    def record(_c, _cu, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert dict(models.state(connection)) == before
        # migrate() also applies v116, whose independent metadata cohort adds
        # the runtime checkpoint when this fixture explicitly enables capture.
        # It must not enroll/replay the object or transfer inventories.
        checkpoints = list(connection.execute(models.bootstrap.select()).mappings())
        assert {row['entity_type'] for row in checkpoints} == set(inputs.KINDS) | {capacity.RUNTIME}
        runtime = next(row for row in checkpoints if row['entity_type'] == capacity.RUNTIME)
        assert runtime['cursor_id'] == 0 and not runtime['enumerated']
        assert connection.scalar(models.snapshots.select().with_only_columns(models.snapshots.c.payload_json)) == '{"retained":true}'
        assert connection.execute(models.changes.select()).first() is None
    assert not any(' from objects' in sql or ' from transfer_queue_items' in sql or
        sql.lstrip().startswith(('update objects ', 'update transfer_queue_items ')) for sql in statements)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v41_upgrades_real_old_panel_queue_and_preserves_pending_work_without_backfill(backend, request):
    from app import console_read_models as models, console_cost_publications as costs
    from app import console_generation_cleanup as cleanup
    from sqlalchemy import inspect
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        before = dict(models.state(connection))
        costs.metadata.drop_all(connection)
        models.facts.panel_jobs.drop(connection)
        connection.execute(text('CREATE TABLE console_read_panel_jobs ('
            'tenant_id VARCHAR(64) NOT NULL, family VARCHAR(32) NOT NULL, scope_id BIGINT NOT NULL, '
            'queued_at TIMESTAMP NOT NULL, due_at TIMESTAMP NOT NULL, attempts BIGINT NOT NULL, '
            'error_code VARCHAR(80), requested_version BIGINT NOT NULL, PRIMARY KEY(tenant_id,family,scope_id))'))
        connection.execute(text("INSERT INTO console_read_panel_jobs VALUES "
            "(:tenant,'source-summary',7,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,2,'RetainedError',9)"),
            {'tenant': before['tenant_id']})
        pending = list(connection.execute(text('SELECT * FROM console_read_panel_jobs')))
        connection.execute(cleanup.checkpoints.insert().values(execution_id='4'*32, namespace='retired-test',
            purpose='RETIRED', state='WORKING', table_index=len(cleanup.NAMESPACE_TABLES_V3), cursor_json='[7]',
            table_contract=cleanup.V3_TABLE_CONTRACT, not_before=models.now(), created_at=models.now(), updated_at=models.now()))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=43'))
    statements = []
    def record(_c, _cu, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert dict(models.state(connection)) == before
        assert list(connection.execute(text('SELECT tenant_id,family,scope_id,queued_at,due_at,attempts,'
            'error_code,requested_version FROM console_read_panel_jobs'))) == pending
        assert connection.scalar(text('SELECT first_requested_version FROM console_read_panel_jobs')) is None
        assert connection.execute(costs.broadcasts.select()).first() is None
        assert connection.execute(costs.publications.select()).first() is None
        row = connection.execute(cleanup.checkpoints.select()).mappings().one()
        assert row['table_contract'] == cleanup.TABLE_CONTRACT
        assert row['table_index'] == len(cleanup.TABLES) and row['cursor_json'] == '[7]'
        assert {item['name'] for item in inspect(connection).get_indexes('console_read_panel_jobs')} >= {
            'ix_console_panel_jobs_family_due', 'ix_console_cost_ready_jobs', 'ix_console_cost_retry_jobs'}
    assert not any(re.search(r'\b(?:from|join)\s+(?:objects|transfer_queue_items)\b', sql) or
        sql.lstrip().startswith(('update objects ', 'update transfer_queue_items ',
            'update console_read_panel_jobs ', 'insert into console_cost_')) for sql in statements)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v42_creates_empty_financial_frame_tables_without_touching_root_or_domain(backend, request):
    from app import console_read_models as models, console_generation_cleanup as cleanup
    from app import console_cost_frames as frames, console_cost_parent_builds as parents
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        before = dict(models.state(connection))
        frames.metadata.drop_all(connection)
        parents.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=44'))
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        connection.execute(cleanup.checkpoints.insert().values(execution_id='5'*32, namespace='old-namespace',
            purpose='RETIRED', state='WORKING', table_index=len(cleanup.NAMESPACE_TABLES_V4)+1,
            cursor_json='["source",7]', table_contract=cleanup.V4_TABLE_CONTRACT,
            not_before=models.now(), created_at=models.now(), updated_at=models.now()))
    statements = []
    def record(_c, _cu, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert dict(models.state(connection)) == before
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<44 ORDER BY version'))) == history
        for owner in (frames.metadata, parents.metadata):
            for table in owner.sorted_tables:
                assert connection.execute(table.select()).first() is None
        row = connection.execute(cleanup.checkpoints.select()).mappings().one()
        assert row['table_contract'] == cleanup.TABLE_CONTRACT
        assert row['table_index'] == len(cleanup.TABLES)+1
        assert row['cursor_json'] == '["source",7]'
    violations = [sql for sql in statements if re.search(r'\b(?:from|join)\s+(?:objects|transfer_queue_items)\b', sql) or
        sql.lstrip().startswith(('update objects ', 'update transfer_queue_items ',
            'update console_read_control ', 'insert into console_cost_'))]
    assert not violations, violations


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v43_upgrades_real_old_frame_header_and_requests_only_bounded_wave_metadata_replay(backend, request):
    from app import console_read_models as models, console_cost_frames as frames
    from app import console_cost_wave_frames as waves, console_generation_cleanup as cleanup
    from app.cost_wave_metadata import WaveMetadataUpgradePending
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        active = dict(models.state(connection))
        connection.execute(models.control.insert().values(**(active | dict(id=2, tenant_id='private-wave-upgrade'))))
        for tenant in (active['tenant_id'], 'private-wave-upgrade'):
            models._upsert(connection, models.facts.checkpoint,
                dict(tenant_id=tenant, entity_type='waves', cursor_id=123, done=True),
                ('tenant_id', 'entity_type'), ('cursor_id', 'done'))
        controls = list(connection.execute(models.control.select().order_by(models.control.c.id)))
        waves.metadata.drop_all(connection)
        frames.frames.drop(connection)
        kind = 'TIMESTAMPTZ' if backend == 'postgres' else 'TIMESTAMP'
        connection.execute(text('CREATE TABLE console_cost_frames ('
            'tenant_id VARCHAR(64) NOT NULL,generation VARCHAR(32) NOT NULL,basis_version VARCHAR(64) NOT NULL,'
            'quantity_generation VARCHAR(32) NOT NULL,part_mib INTEGER NOT NULL,policy_version INTEGER NOT NULL,'
            f'reference_at {kind} NOT NULL,state VARCHAR(16) NOT NULL,created_at {kind} NOT NULL,'
            f'ended_at {kind},error_code VARCHAR(80),PRIMARY KEY(tenant_id,generation))'))
        connection.execute(text('CREATE INDEX ix_console_cost_frame_state ON console_cost_frames '
            '(tenant_id,state,created_at,generation)'))
        connection.execute(text('INSERT INTO console_cost_frames '
            '(tenant_id,generation,basis_version,quantity_generation,part_mib,policy_version,reference_at,state,created_at,ended_at) '
            "VALUES(:tenant,:gen,:basis,:qty,64,1,CURRENT_TIMESTAMP,'SEALED',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)"),
            dict(tenant=active['tenant_id'], gen='a'*32, basis='b'*64, qty='c'*32))
        connection.execute(frames.quantities.insert().values(tenant_id=active['tenant_id'], generation='a'*32,
            scope_type='wave', scope_id=1, metrics_json='{"objects":1,"bytes":7,"oci_write_operations":1}'))
        connection.execute(cleanup.checkpoints.insert().values(execution_id='6'*32, namespace='old-namespace',
            purpose='RETIRED', state='WORKING', table_index=len(cleanup.NAMESPACE_TABLES_V5), cursor_json='[7]',
            table_contract=cleanup.V5_TABLE_CONTRACT, not_before=models.now(), created_at=models.now(), updated_at=models.now()))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=45'))
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
    statements = []
    def record(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        with engine.begin() as connection:
            rows = connection.execute(models.facts.checkpoint.select().where(
                models.facts.checkpoint.c.tenant_id.in_([active['tenant_id'], 'private-wave-upgrade']),
                models.facts.checkpoint.c.entity_type == 'waves')).mappings().all()
            assert len(rows) == 2 and all(row['cursor_id'] == 0 and not row['done'] for row in rows)
            # Simulate completed worker replay. Restarting the API/migrator
            # must not clear that progress and repeat the replay again.
            connection.execute(models.facts.checkpoint.update().where(
                models.facts.checkpoint.c.entity_type == 'waves').values(cursor_id=9, done=True))
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert list(connection.execute(models.control.select().order_by(models.control.c.id))) == controls
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<45 ORDER BY version'))) == history
        for tenant in (active['tenant_id'], 'private-wave-upgrade'):
            row = connection.execute(models.facts.checkpoint.select().where(
                models.facts.checkpoint.c.tenant_id == tenant, models.facts.checkpoint.c.entity_type == 'waves')).mappings().one()
            assert row['cursor_id'] == 9 and row['done']
        old = frames.get(connection, models.state(connection), 'a'*32)
        assert old['state'] == 'SEALED' and old['membership_version'] is None and old['wave_frontier'] is None
        assert frames.read_frozen(connection, models.state(connection), 'a'*32, 'wave', 1)['metrics']['bytes'] == 7
        with pytest.raises(WaveMetadataUpgradePending):
            waves.read_frozen(connection, models.state(connection), 'a'*32, 1)
        assert connection.execute(waves.copies.select()).first() is None
        row = connection.execute(cleanup.checkpoints.select()).mappings().one()
        assert row['table_contract'] == cleanup.TABLE_CONTRACT
        assert row['table_index'] == len(cleanup.TABLES) and row['cursor_json'] == '[7]'
    assert not any(re.search(r'\b(?:from|join)\s+(?:objects|transfer_queue_items)\b', sql) or
        sql.lstrip().startswith(('update objects ', 'update transfer_queue_items ', 'update console_read_control ',
            'insert into console_cost_frame_', 'update console_cost_frames ')) for sql in statements)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v44_installs_only_empty_parent_tables_without_enabling_jobs(backend, request):
    from app import console_read_models as models, console_cost_parent_state as parents
    from app import console_generation_cleanup as cleanup
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        controls = list(connection.execute(models.control.select().order_by(models.control.c.id)))
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<46 ORDER BY version')))
        parents.metadata.drop_all(connection)
        connection.execute(text('DROP TABLE console_cost_parent_parts'))
        connection.execute(text('CREATE TABLE console_cost_parent_parts (tenant_id VARCHAR(64) NOT NULL, '
            'generation VARCHAR(32) NOT NULL,wave_id BIGINT NOT NULL,packet_json TEXT NOT NULL,row_json TEXT NOT NULL,'
            'PRIMARY KEY(tenant_id,generation,wave_id))'))
        connection.execute(text("INSERT INTO console_cost_parent_parts VALUES('old-private','old-part',7,'{}','{}')"))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=46'))
        connection.execute(cleanup.checkpoints.insert().values(execution_id='v44-cursor', namespace='retired-before-44',
            purpose='RETIRED', state='WORKING', table_index=len(cleanup.NAMESPACE_TABLES_V6), cursor_json='[7]',
            table_contract=cleanup.V6_TABLE_CONTRACT, not_before=models.now(), created_at=models.now(), updated_at=models.now()))
    statements = []
    def record(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert list(connection.execute(models.control.select().order_by(models.control.c.id))) == controls
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<46 ORDER BY version'))) == history
        for table in parents.metadata.sorted_tables:
            assert connection.execute(table.select().limit(1)).first() is None
        assert tuple(connection.execute(text('SELECT packet_json,row_json,row_hash FROM console_cost_parent_parts')).one()) == ('{}', '{}', None)
        checkpoint = connection.execute(cleanup.checkpoints.select()).mappings().one()
        assert checkpoint['table_contract'] == cleanup.TABLE_CONTRACT
        assert checkpoint['table_index'] == len(cleanup.TABLES) and checkpoint['cursor_json'] == '[7]'
    assert not any(re.search(r'\b(?:from|join)\s+(?:objects|transfer_queue_items)\b', sql) or
        sql.lstrip().startswith(('insert into console_cost_parent_', 'update console_read_control ', 'update objects ')) for sql in statements)
    assert not any(re.search(r'\b(?:from|join)\s+console_cost_parent_parts\b', sql) or
        sql.lstrip().startswith('update console_cost_parent_parts ') for sql in statements)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v45_adds_only_empty_financial_comparison_metadata(backend, request):
    from app import console_cost_parent_state as parents
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<47 ORDER BY version')))
        parents.comparisons.drop(connection)
        connection.execute(text('ALTER TABLE console_cost_parent_control DROP COLUMN comparison_id'))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=47'))
    statements = []
    def record(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<47 ORDER BY version'))) == history
        assert connection.execute(parents.comparisons.select().limit(1)).first() is None
        assert 'comparison_id' in {column['name'] for column in connection.dialect.get_columns(connection, parents.control.name)}
    assert not any(re.search(r'\b(?:from|join)\s+(?:objects|transfer_queue_items)\b', sql) or
        sql.lstrip().startswith(('insert into console_cost_parent_', 'update console_cost_parent_', 'update console_read_control ')) for sql in statements)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v46_adds_empty_paged_reference_and_keeps_old_revision_unknown(backend, request):
    from app import console_read_models as models, console_cost_parent_state as parents
    from app import console_generation_cleanup as cleanup
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        controls = list(connection.execute(models.control.select().order_by(models.control.c.id)))
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<48 ORDER BY version')))
        parents.reference_cells.drop(connection)
        parents.references.drop(connection)
        for table in ('console_cost_parent_jobs', 'console_cost_parent_documents'):
            connection.execute(text(f'ALTER TABLE {table} DROP COLUMN input_revision'))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=48'))
        stamp = models.now()
        connection.execute(text("INSERT INTO console_cost_parent_documents (tenant_id,scope_type,scope_id,document_generation,"
            "frame_generation,version,epoch,quantity_generation,part_mib,policy_version,reference_at,published_at,header_json,"
            "header_hash,refresh_pending,applied_root_version) VALUES ('old-reference','source',7,:d,:f,1,0,:q,64,1,:at,:at,'{}',:h,false,1)"),
            dict(d='a'*32, f='b'*32, q='c'*32, at=stamp, h='d'*64))
        for execution, status, index, cursor in (('ref-move', 'WORKING', len(cleanup.NAMESPACE_TABLES_V7), '[7]'),
                ('ref-done', 'DONE', len(cleanup.NAMESPACE_TABLES_V7)+3, '[]'),
                ('ref-invalid', 'WORKING', len(cleanup.NAMESPACE_TABLES_V7)+3, '[9]')):
            connection.execute(cleanup.checkpoints.insert().values(execution_id=execution, namespace='retired-'+execution,
                purpose='RETIRED', state=status, table_index=index, cursor_json=cursor, table_contract=cleanup.V7_TABLE_CONTRACT,
                not_before=stamp, created_at=stamp, updated_at=stamp))
    statements = []
    def record(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert list(connection.execute(models.control.select().order_by(models.control.c.id))) == controls
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<48 ORDER BY version'))) == history
        assert connection.execute(parents.references.select().limit(1)).first() is None
        assert connection.execute(parents.reference_cells.select().limit(1)).first() is None
        row = connection.execute(parents.documents.select().where(parents.documents.c.tenant_id == 'old-reference')).mappings().one()
        assert row['input_revision'] is None and row['header_json'] == '{}' and row['document_generation'] == 'a'*32
        checkpoints = {row['execution_id']:row for row in connection.execute(cleanup.checkpoints.select()).mappings()}
        assert checkpoints['ref-move']['table_contract'] == cleanup.TABLE_CONTRACT
        assert checkpoints['ref-move']['table_index'] == len(cleanup.TABLES) and checkpoints['ref-move']['cursor_json'] == '[7]'
        for identity in ('ref-done', 'ref-invalid'):
            assert checkpoints[identity]['table_contract'] == cleanup.V7_TABLE_CONTRACT
            assert checkpoints[identity]['table_index'] == len(cleanup.NAMESPACE_TABLES_V7)+3
    assert not any(re.search(r'\b(?:from|join)\s+(?:objects|transfer_queue_items)\b', sql) or
        sql.lstrip().startswith(('insert into console_cost_parent_', 'update console_cost_parent_', 'update console_read_control ')) for sql in statements)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v47_requests_only_bounded_report_metadata_replay_in_all_namespaces(backend, request):
    from app import console_read_models as models, console_report_statistics as reports
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        controls = list(connection.execute(models.control.select().order_by(models.control.c.id)))
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<49 ORDER BY version')))
        for tenant in ('old-active', 'old-candidate'):
            connection.execute(models.facts.checkpoint.insert(), [dict(tenant_id=tenant, entity_type=kind,
                cursor_id=17, done=True) for kind in (*reports.KINDS, 'objects')])
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=49'))
    statements = []
    def capture(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    with engine.connect() as connection:
        assert list(connection.execute(models.control.select().order_by(models.control.c.id))) == controls
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<49 ORDER BY version'))) == history
        rows = connection.execute(models.facts.checkpoint.select().where(
            models.facts.checkpoint.c.tenant_id.in_(('old-active', 'old-candidate')))).mappings().all()
        assert len(rows) == 8
        for row in rows:
            assert row['cursor_id'] == (17 if row['entity_type'] == 'objects' else 0)
            assert bool(row['done']) == (row['entity_type'] == 'objects')
    assert not any(re.search(r'\b(?:from|join)\s+(?:objects|transfer_queue_items|restore_attempts|transfer_lane_segments|transfer_dispatch_batches)\b', sql)
        or sql.lstrip().startswith(('update objects ', 'update transfer_queue_items ', 'update console_read_control ',
            'insert into console_read_changes ', 'update console_read_cells ')) for sql in statements)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v48_installs_only_empty_private_vectors_and_translates_known_v8_gc_positions(backend, request):
    from app import console_read_models as models, console_report_vectors as vectors
    from app import console_generation_cleanup as cleanup
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        controls = list(connection.execute(models.control.select().order_by(models.control.c.id)))
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<50 ORDER BY version')))
        for table in reversed(vectors.metadata.sorted_tables):
            table.drop(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=50'))
        stamp = models.now()
        for identity, state, index, cursor in (('report-move', 'WORKING', len(cleanup.NAMESPACE_TABLES_V8), '[7]'),
                ('report-done', 'DONE', len(cleanup.NAMESPACE_TABLES_V8)+3, '[]'),
                ('report-unknown', 'WORKING', len(cleanup.NAMESPACE_TABLES_V8)+3, '[9]')):
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity, namespace='retired-'+identity,
                purpose='RETIRED', state=state, table_index=index, cursor_json=cursor,
                table_contract=cleanup.V8_TABLE_CONTRACT, not_before=stamp, created_at=stamp, updated_at=stamp))
    statements = []
    def capture(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    with engine.connect() as connection:
        assert list(connection.execute(models.control.select().order_by(models.control.c.id))) == controls
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<50 ORDER BY version'))) == history
        for table in vectors.metadata.tables.values():
            assert connection.execute(table.select().limit(1)).first() is None
        rows = {row['execution_id']:row for row in connection.execute(cleanup.checkpoints.select()).mappings()}
        assert rows['report-move']['table_contract'] == cleanup.TABLE_CONTRACT
        assert rows['report-move']['table_index'] == len(cleanup.TABLES) and rows['report-move']['cursor_json'] == '[7]'
        for identity in ('report-done', 'report-unknown'):
            assert rows[identity]['table_contract'] == cleanup.V8_TABLE_CONTRACT
    assert not any(re.search(r'\b(?:from|join)\s+(?:objects|transfer_queue_items|console_read_ledger|console_read_cells)\b', sql)
        or sql.lstrip().startswith(('insert into console_report_vector_', 'update console_read_control ',
            'update objects ', 'update transfer_queue_items ')) for sql in statements)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v49_installs_empty_batch_metadata_without_capture_or_domain_reads(backend, request):
    from app import console_read_models as models, console_batch_capture as capture
    from app import console_batch_recovery as owners, console_batch_reasons as reasons
    from app import console_generation_cleanup as cleanup
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        connection.execute(models.control.update().where(models.control.c.id == 1).values(
            capture_enabled=True, baseline_complete=True, state='SHADOW'))
        active = dict(connection.execute(models.control.select().where(models.control.c.id == 1)).mappings().one())
        connection.execute(models.control.insert().values(**(active | dict(id=2,
            tenant_id='batch-migration-candidate', generation='batch-candidate',
            state='BUILDING', baseline_complete=False))))
        controls = list(connection.execute(models.control.select().order_by(models.control.c.id)))
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<51 ORDER BY version')))
        for owner in (owners.metadata, reasons.metadata):
            for table in reversed(owner.sorted_tables):
                table.drop(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=51'))
        stamp = models.now()
        for identity, state, index, cursor in (('batch-move', 'WORKING', len(cleanup.NAMESPACE_TABLES_V9), '[7]'),
                ('batch-done', 'DONE', len(cleanup.NAMESPACE_TABLES_V9)+3, '[]'),
                ('batch-unknown', 'WORKING', len(cleanup.NAMESPACE_TABLES_V9)+3, '[9]')):
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity, namespace='retired-'+identity,
                purpose='RETIRED', state=state, table_index=index, cursor_json=cursor,
                table_contract=cleanup.V9_TABLE_CONTRACT, not_before=stamp, created_at=stamp, updated_at=stamp))
    statements = []
    def record(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert list(connection.execute(models.control.select().order_by(models.control.c.id))) == controls
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<51 ORDER BY version'))) == history
        for table in (*owners.metadata.tables.values(), reasons.groups):
            assert connection.execute(table.select().limit(1)).first() is None
        rows = {row['execution_id']:row for row in connection.execute(cleanup.checkpoints.select()).mappings()}
        assert rows['batch-move']['table_contract'] == cleanup.TABLE_CONTRACT
        assert rows['batch-move']['table_index'] == len(cleanup.TABLES)
        assert rows['batch-move']['cursor_json'] == '[7]'
        assert rows['batch-done']['table_contract'] == rows['batch-unknown']['table_contract'] == cleanup.V9_TABLE_CONTRACT
        assert capture.RESULTS not in models.ENTITY_TABLES
    # Later v52/v63/v65 install/recheck derived invalidations (SQLite emits
    # IF NOT EXISTS for unchanged count triggers) after the artificial DROP.
    # Only those derived metadata triggers/functions are allowed, never raw
    # provider capture or an operational-table read. V116 additionally installs
    # only the independent runtime measurement metadata hook, not inventory.
    forbidden = [sql for sql in statements if re.search(r'\b(?:from|join|update|into)\s+(?:objects|transfer_queue_items|restore_object_results|restore_attempts|waves)\b', sql)
        or sql.lstrip().startswith(('insert into console_batch_', 'update console_read_control ',
            'insert into console_read_changes '))
        or (sql.lstrip().startswith(('create trigger ', 'create or replace function '))
                and not re.match(r'create trigger (?:if not exists )?(?:console_batch_validation_(?:counts|reasons|history|archive)|console_report_page_revision_(?:counts|reasons))(?:\s|_)'
                        r'|create or replace function (?:console_batch_validation_(?:counts|reasons|history|archive)|console_report_page_revision_(?:counts|reasons))\(\)', sql.lstrip())
                and not _report_validation_ddl_allowed(sql)
                and not _capacity_metadata_capture_ddl_allowed(sql))]
    assert not forbidden, forbidden


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v50_adds_only_physical_capture_metadata_and_orphan_cursors_without_activation(backend, request):
    from app import console_read_models as models, console_batch_activation as activation
    from app import console_batch_recovery as owners, console_generation_cleanup as cleanup
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, Base.metadata)
    with engine.begin() as connection:
        connection.execute(models.control.update().where(models.control.c.id == 1).values(
            capture_enabled=True, baseline_complete=True, state='SHADOW'))
        before = dict(models.state(connection))
        connection.execute(models.control.insert().values(**(before | dict(id=2,
            tenant_id='physical-candidate', generation='candidate', state='BUILDING', baseline_complete=False))))
        controls = list(connection.execute(models.control.select().order_by(models.control.c.id)))
        for tenant in (before['tenant_id'], 'physical-candidate', 'retired-batch'):
            connection.execute(owners.bootstrap.insert().values(tenant_id=tenant,
                source_cursor=1, cursor_id=7, ceiling_id=20, enumerated=True,
                references_cursor_id=10, references_ceiling_id=30, references_done=True))
        previous = list(connection.execute(text('SELECT tenant_id,source_cursor,cursor_id,ceiling_id,enumerated '
            'FROM console_batch_owner_bootstrap ORDER BY tenant_id')))
        for name in ('references_cursor_id','references_ceiling_id','references_done'):
            connection.execute(text('ALTER TABLE console_batch_owner_bootstrap DROP COLUMN '+name))
        activation.control.drop(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=52'))
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        contract = cleanup.TABLE_CONTRACT
    statements = []
    def record(_c,_cu,sql,*_):
        statements.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert list(connection.execute(models.control.select().order_by(models.control.c.id))) == controls
        assert list(connection.execute(text('SELECT tenant_id,source_cursor,cursor_id,ceiling_id,enumerated '
            'FROM console_batch_owner_bootstrap ORDER BY tenant_id'))) == previous
        assert all(row.references_cursor_id == 0 and row.references_ceiling_id is None and not row.references_done
            for row in connection.execute(owners.bootstrap.select()))
        assert connection.execute(activation.control.select()).first() is None
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<52 ORDER BY version'))) == history
        # Later namespace additions advance the contract through v117. The
        # current in-process contract must remain unchanged by this upgrade.
        assert cleanup.TABLE_CONTRACT == contract == cleanup.V55_TABLE_CONTRACT
    # Latest upgrade also runs v51, whose only Batch write requests a replay
    # through these small checkpoints. It must not activate capture or touch
    # applied data/history; a repeated migrate must not issue it again.
    assert [sql for sql in statements if sql.startswith('update console_batch_')] == [
        'update console_batch_owner_bootstrap set references_cursor_id=0, references_ceiling_id=null, references_done=false']
    violations = [sql for sql in statements if re.search(r'\b(?:from|join|update|into)\s+(?:objects|transfer_queue_items|restore_object_results|restore_attempts|waves)\b', sql)
        or sql.startswith(('insert into console_batch_', 'update console_read_control ',
            'insert into console_read_changes ', 'create index '))
        or (sql.startswith(('create trigger ', 'create or replace function ')) and not re.match(
            r'create trigger if not exists console_batch_validation_(?:counts|reasons|history|archive)_(?:insert|update|delete)\b', sql)
            and not _report_validation_ddl_allowed(sql)
            and not _capacity_metadata_capture_ddl_allowed(sql))]
    assert not violations, violations
def test_v118_missing_csv_audit_is_additive_without_inventory_scan():
    engine=create_engine('sqlite+pysqlite:///:memory:')
    migrate(engine,Base.metadata)
    with engine.begin() as connection:
        before=connection.execute(text('SELECT version, checksum FROM raijin_schema_revisions WHERE version<118 ORDER BY version')).all()
        connection.execute(text('DROP TABLE import_missing_reports'))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=118'))
    statements=[]
    def observe(conn,cursor,statement,parameters,context,executemany):
        statements.append(statement.lower())
    event.listen(engine,'before_cursor_execute',observe)
    try:
        assert migrate(engine,Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine,'before_cursor_execute',observe)
    assert not any('from objects' in sql or 'from object_records' in sql for sql in statements)
    with engine.connect() as connection:
        assert connection.execute(text('SELECT count(*) FROM import_missing_reports')).scalar()==0
        assert connection.execute(text('SELECT version, checksum FROM raijin_schema_revisions WHERE version<118 ORDER BY version')).all()==before


def test_v17_adds_nullable_inventory_caches_without_scanning_existing_objects():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY, "
            "applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, description TEXT NOT NULL, checksum VARCHAR(64))"
        ))
        connection.execute(text("CREATE TABLE sources (id INTEGER PRIMARY KEY, name TEXT)"))
        connection.execute(text("INSERT INTO sources (id, name) VALUES (1, 'legacy')"))
        for version in range(1, 17):
            connection.execute(text(
                "INSERT INTO raijin_schema_revisions (version, description, checksum) "
                "VALUES (:version, :description, :checksum)"
            ), {"version": version, "description": MIGRATION_DESCRIPTIONS[version],
                "checksum": migration_checksum(version, MIGRATION_DESCRIPTIONS[version])})
    assert migrate(engine, MetaData()) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        assert connection.execute(text(
            "SELECT name, discovery_inventory_objects, discovery_storage_classes_json "
            "FROM sources WHERE id = 1"
        )).one() == ("legacy", None, None)


def test_v15_backfills_latest_permission_report_once_and_keeps_old_snapshot():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY, "
            "applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, description TEXT NOT NULL, checksum VARCHAR(64))"
        ))
        connection.execute(text(
            "CREATE TABLE project_aws_permission_reports (project_id INTEGER PRIMARY KEY, "
            "report_json TEXT NOT NULL, generated_at TIMESTAMP NOT NULL)"
        ))
        connection.execute(text(
            "INSERT INTO project_aws_permission_reports (project_id, report_json, generated_at) "
            "VALUES (:project_id, :report_json, :generated_at)"
        ), {"project_id": 7, "report_json": json.dumps({"project_id": 7, "counts": {"PASSED": 1}}),
            "generated_at": "2026-11-29 12:00:00"})
        for version in range(1, 15):
            connection.execute(text(
                "INSERT INTO raijin_schema_revisions (version, description, checksum) "
                "VALUES (:version, :description, :checksum)"
            ), {"version": version, "description": MIGRATION_DESCRIPTIONS[version],
                "checksum": migration_checksum(version, MIGRATION_DESCRIPTIONS[version])})
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        rows = connection.execute(text(
            "SELECT project_id, report_json, generated_at FROM project_aws_permission_report_runs"
        )).all()
        assert len(rows) == 1
        assert rows[0][0] == 7
        assert json.loads(rows[0][1])["counts"]["PASSED"] == 1
        assert str(rows[0][2]).startswith("2026-11-29 12:00:00")


def test_production_schema_checksum_detects_history_tampering():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    migrate(engine, MetaData())
    with engine.begin() as connection:
        connection.execute(text("UPDATE raijin_schema_revisions SET description = 'changed' WHERE version = 2"))
    try:
        migrate(engine, MetaData())
    except ProductionMigrationError as error:
        assert "checksum mismatch" in str(error)
    else:  # pragma: no cover
        raise AssertionError("tampered schema history must be rejected")


def test_v2_schema_expands_to_current_revision_without_recreating_control_plane_tables():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE raijin_schema_revisions ("
            "version INTEGER PRIMARY KEY, applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, description TEXT NOT NULL, checksum VARCHAR(64))"
        ))
        connection.execute(text("CREATE TABLE raijin_schema_metadata (key VARCHAR(128) PRIMARY KEY, value TEXT NOT NULL)"))
        for version in (1, 2):
            connection.execute(text(
                "INSERT INTO raijin_schema_revisions (version, description) VALUES (:version, :description)"
            ), {"version": version, "description": MIGRATION_DESCRIPTIONS[version]})
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        assert connection.execute(text("SELECT checksum FROM raijin_schema_revisions WHERE version = 3")).scalar_one() == migration_checksum(3, MIGRATION_DESCRIPTIONS[3])
        assert connection.execute(text("SELECT checksum FROM raijin_schema_revisions WHERE version = 4")).scalar_one() == migration_checksum(4, MIGRATION_DESCRIPTIONS[4])
        assert connection.execute(text("SELECT checksum FROM raijin_schema_revisions WHERE version = 5")).scalar_one() == migration_checksum(5, MIGRATION_DESCRIPTIONS[5])
        assert connection.dialect.has_table(connection, "import_pipeline_items")


def test_v6_adds_diagnostic_par_fields_to_an_existing_runtime_settings_table():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE raijin_schema_revisions ("
            "version INTEGER PRIMARY KEY, applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, description TEXT NOT NULL, checksum VARCHAR(64))"
        ))
        connection.execute(text("CREATE TABLE runtime_settings (id INTEGER PRIMARY KEY)"))
        for version in range(1, 6):
            connection.execute(text(
                "INSERT INTO raijin_schema_revisions (version, description) VALUES (:version, :description)"
            ), {"version": version, "description": MIGRATION_DESCRIPTIONS[version]})
    assert migrate(engine, MetaData()) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        columns = {column["name"] for column in connection.dialect.get_columns(connection, "runtime_settings")}
        assert "diagnostic_par_encrypted" in columns
        assert "diagnostic_par_prefix" in columns


def test_v7_adds_intelligent_tiering_archive_status_to_existing_objects_table():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE raijin_schema_revisions ("
            "version INTEGER PRIMARY KEY, applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, description TEXT NOT NULL, checksum VARCHAR(64))"
        ))
        connection.execute(text("CREATE TABLE objects (id INTEGER PRIMARY KEY)"))
        for version in range(1, 7):
            connection.execute(text(
                "INSERT INTO raijin_schema_revisions (version, description) VALUES (:version, :description)"
            ), {"version": version, "description": MIGRATION_DESCRIPTIONS[version]})
    assert migrate(engine, MetaData()) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        columns = {column["name"] for column in connection.dialect.get_columns(connection, "objects")}
        assert "archive_status" in columns


def test_v11_adds_discovery_progress_to_existing_jobs_without_losing_rows():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE raijin_schema_revisions ("
            "version INTEGER PRIMARY KEY, applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, description TEXT NOT NULL, checksum VARCHAR(64))"
        ))
        connection.execute(text("CREATE TABLE discovery_jobs (id INTEGER PRIMARY KEY, state VARCHAR(16))"))
        connection.execute(text("INSERT INTO discovery_jobs (id, state) VALUES (87, 'SUCCEEDED')"))
        for version in range(1, 11):
            connection.execute(text(
                "INSERT INTO raijin_schema_revisions (version, description, checksum) "
                "VALUES (:version, :description, :checksum)"
            ), {"version": version, "description": MIGRATION_DESCRIPTIONS[version],
                "checksum": migration_checksum(version, MIGRATION_DESCRIPTIONS[version])})
    assert migrate(engine, MetaData()) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        columns = {column["name"] for column in connection.dialect.get_columns(connection, "discovery_jobs")}
        assert {"checkpoint_bytes_observed", "checkpoint_prefix"} <= columns
        assert connection.execute(text(
            "SELECT state, checkpoint_bytes_observed, checkpoint_prefix FROM discovery_jobs WHERE id = 87"
        )).one() == ("SUCCEEDED", 0, None)


def test_v12_adds_optional_candidate_total_and_start_without_changing_old_jobs():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE raijin_schema_revisions ("
            "version INTEGER PRIMARY KEY, applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, "
            "description TEXT NOT NULL, checksum VARCHAR(64))"
        ))
        connection.execute(text("CREATE TABLE discovery_jobs (id INTEGER PRIMARY KEY, state VARCHAR(16))"))
        connection.execute(text("INSERT INTO discovery_jobs (id, state) VALUES (87, 'SUCCEEDED')"))
        for version in range(1, 12):
            connection.execute(text(
                "INSERT INTO raijin_schema_revisions (version, description, checksum) "
                "VALUES (:version, :description, :checksum)"
            ), {"version": version, "description": MIGRATION_DESCRIPTIONS[version],
                "checksum": migration_checksum(version, MIGRATION_DESCRIPTIONS[version])})
    assert migrate(engine, MetaData()) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        columns = {column["name"] for column in connection.dialect.get_columns(connection, "discovery_jobs")}
        assert {"checkpoint_target_objects", "processing_started_at"} <= columns
        assert connection.execute(text(
            "SELECT state, checkpoint_target_objects, processing_started_at "
            "FROM discovery_jobs WHERE id = 87"
        )).one() == ("SUCCEEDED", None, None)


def test_v13_counts_task_failures_without_inventing_historical_failures():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE raijin_schema_revisions ("
            "version INTEGER PRIMARY KEY, applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, "
            "description TEXT NOT NULL, checksum VARCHAR(64))"
        ))
        connection.execute(text("CREATE TABLE tasks (id INTEGER PRIMARY KEY, attempts INTEGER NOT NULL)"))
        connection.execute(text("INSERT INTO tasks (id, attempts) VALUES (42, 8)"))
        for version in range(1, 13):
            connection.execute(text(
                "INSERT INTO raijin_schema_revisions (version, description, checksum) "
                "VALUES (:version, :description, :checksum)"
            ), {"version": version, "description": MIGRATION_DESCRIPTIONS[version],
                "checksum": migration_checksum(version, MIGRATION_DESCRIPTIONS[version])})
    assert migrate(engine, MetaData()) == PRODUCTION_SCHEMA_VERSION
    assert migrate(engine, MetaData()) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        assert connection.execute(text(
            "SELECT attempts, failure_count FROM tasks WHERE id = 42"
        )).one() == (8, 0)


def test_v14_adds_sparse_oci_findings_without_inventing_historical_matches():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY, "
            "applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, description TEXT NOT NULL, checksum VARCHAR(64))"
        ))
        connection.execute(text("CREATE TABLE sources (id INTEGER PRIMARY KEY, destination_validation_status VARCHAR(16))"))
        connection.execute(text("CREATE TABLE objects (id INTEGER PRIMARY KEY)"))
        connection.execute(text("INSERT INTO sources (id, destination_validation_status) VALUES (5, 'VALID')"))
        for version in range(1, 14):
            connection.execute(text(
                "INSERT INTO raijin_schema_revisions (version, description, checksum) "
                "VALUES (:version, :description, :checksum)"
            ), {"version": version, "description": MIGRATION_DESCRIPTIONS[version],
                "checksum": migration_checksum(version, MIGRATION_DESCRIPTIONS[version])})
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        assert connection.execute(text(
            "SELECT destination_validation_status, destination_observation_at FROM sources WHERE id = 5"
        )).one() == ("VALID", None)
        assert connection.dialect.has_table(connection, "destination_validation_findings")


@pytest.mark.parametrize("legacy_columns", [False, True])
def test_v18_repairs_legacy_routing_once_without_overwriting_existing_routes(legacy_columns):
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY, "
            "description TEXT NOT NULL, checksum TEXT)"
        ))
        for version in range(1, 18):
            description = MIGRATION_DESCRIPTIONS[version]
            connection.execute(text(
                "INSERT INTO raijin_schema_revisions VALUES (:version, :description, :checksum)"
            ), dict(version=version, description=description, checksum=migration_checksum(version, description)))
        source_project = "" if legacy_columns else ", migration_project_id BIGINT"
        destination = "" if legacy_columns else ", destination_object_key TEXT"
        queue_project = "" if legacy_columns else ", project_id BIGINT"
        connection.execute(text(f"CREATE TABLE sources (id INTEGER PRIMARY KEY{source_project})"))
        connection.execute(text(f"CREATE TABLE objects (id INTEGER PRIMARY KEY, object_key TEXT{destination})"))
        connection.execute(text(f"CREATE TABLE transfer_queue_items (id INTEGER PRIMARY KEY, source_id INTEGER{queue_project})"))
        if legacy_columns:
            connection.execute(text("INSERT INTO sources VALUES (1)"))
            connection.execute(text("INSERT INTO objects VALUES (1, 'original')"))
            connection.execute(text("INSERT INTO transfer_queue_items VALUES (1, 1)"))
        else:
            connection.execute(text("INSERT INTO sources VALUES (1, 7), (2, NULL)"))
            connection.execute(text("INSERT INTO objects VALUES (1, 'original', ''), (2, 'second', NULL), (3, 'third', 'routed/third')"))
            connection.execute(text("INSERT INTO transfer_queue_items VALUES (1, 1, NULL), (2, 1, 9), (3, 2, NULL)"))
    assert migrate(engine, MetaData()) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        assert connection.execute(text("SELECT destination_object_key FROM objects WHERE id=1")).scalar_one() == "original"
        project = connection.execute(text("SELECT project_id FROM transfer_queue_items WHERE id=1")).scalar_one()
        assert project == (None if legacy_columns else 7)
        if not legacy_columns:
            assert connection.execute(text("SELECT destination_object_key FROM objects WHERE id=2")).scalar_one() == "second"
            assert connection.execute(text("SELECT destination_object_key FROM objects WHERE id=3")).scalar_one() == "routed/third"
            assert connection.execute(text("SELECT project_id FROM transfer_queue_items WHERE id=2")).scalar_one() == 9
            assert connection.execute(text("SELECT project_id FROM transfer_queue_items WHERE id=3")).scalar_one() is None
    statements = []
    event.listen(engine, "before_cursor_execute", lambda _c, _cursor, statement, *_args: statements.append(statement))
    assert migrate(engine, MetaData()) == PRODUCTION_SCHEMA_VERSION
    assert not any("UPDATE objects" in sql or "UPDATE transfer_queue_items" in sql for sql in statements)


def test_newer_production_schema_is_rejected():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    metadata = MetaData()
    migrate(engine, metadata)
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM raijin_schema_revisions"))
        connection.execute(text(
            "INSERT INTO raijin_schema_revisions (version, description) VALUES (999, 'future')"
        ))
    try:
        migrate(engine, metadata)
    except ProductionMigrationError:
        pass
    else:  # pragma: no cover
        raise AssertionError("newer schema must be rejected")
