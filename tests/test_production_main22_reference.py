"""Explicit convergence of two KNOWN receipts, never history relabeling."""
from pathlib import Path
import hashlib

import pytest
from sqlalchemy import event, inspect, select, text, update

from app import (main, console_read_models as rm,
    console_flight_board_inputs as board_inputs,
    console_flight_capacity_inputs as capacity_inputs)
from app.production_migrations import (migrate, current_revision, migration_checksum,
    MIGRATION_DESCRIPTIONS, PRODUCTION_SCHEMA_VERSION, LEGACY_FEATURE_22_DESCRIPTION,
    ProductionMigrationError, validate_existing_revision_history)
from test_production_main21_reference import main21
from test_cost_pricing_reads_postgres import pricing_postgres

MAIN22_COMMIT='c18d36e5ccd09bf29c92646135bb42badf20f246'


@pytest.fixture
def main22(main21):
    delta=Path('tests/fixtures/main22-upgrade.sql').read_text()
    assert MAIN22_COMMIT in delta.splitlines()[0]
    assert hashlib.sha256(delta.encode()).hexdigest()=='89eedb29f0d12736fb94b44c0f8360f817fabe93ac94bb9ee68a7277116678a2'
    with main21.begin() as connection:
        statements='\n'.join(line for line in delta.splitlines() if not line.startswith('--'))
        for statement in statements.split(';'):
            if statement.strip():connection.exec_driver_sql(statement)
        connection.execute(text("UPDATE waves SET status='COMPLETED',restore_monitor_dismissed_at='2026-12-06 18:01:00' WHERE id=1"))
    return main21


def original_rows(connection):
    result = {}
    for name in ('objects','sources','waves','tasks','events','dynamic_pipeline_runs','wave_creation_configurations'):
        rows = connection.execute(text('SELECT * FROM "'+name+'" ORDER BY 1')).mappings()
        result[name] = []
        for row in rows:
            values = dict(row)
            if name == 'objects':
                # v161 adds a nullable marker; historical rows must not acquire an upload.
                assert values.pop('multipart_upload_marker', None) is None
            result[name].append(values)
    return result


def test_real_main22_upgrades_preserving_receipts_dismissals_and_domain_and_keeps_readers_off(main22):
    assert current_revision(main22)==22
    with main22.connect() as connection:
        before=original_rows(connection)
        history=list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
        assert 'console_read_control' not in inspect(connection).get_table_names()
        assert history[-1].description==MIGRATION_DESCRIPTIONS[22]
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(main22,'before_cursor_execute',observe)
    try:
        assert migrate(main22,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(main22,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(main22,'before_cursor_execute',observe)
    with main22.connect() as connection:
        assert original_rows(connection)==before
        assert list(connection.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<=22 ORDER BY version')))==history
        control=rm.state(connection)
        assert control['state']=='OFF' and not control['capture_enabled'] and not control['baseline_complete']
        assert connection.execute(select(rm.routes)).first() is None
        assert connection.execute(select(rm.changes)).first() is None
    assert not any(sql.startswith(('update objects ','insert into objects ','delete from objects ',
        'update sources ','update waves ','delete from waves ','insert into waves ')) for sql in statements)
    assert not any(sql.startswith('select ') and (' from objects' in sql or ' from transfer_queue_items' in sql) for sql in statements)


@pytest.mark.parametrize('checksum',['known','null'])
def test_known_private100_receipt_is_preserved_and_only_missing_checksum_is_normalized(main21,checksum):
    # The known private100 metadata is identical except for the new nullable
    # canonical field; all original derived tables/capture/readers already exist.
    assert migrate(main21,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with main21.begin() as connection:
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=101'))
        expected=migration_checksum(22,LEGACY_FEATURE_22_DESCRIPTION)
        connection.execute(text('UPDATE raijin_schema_revisions SET description=:d,checksum=:c WHERE version=22'),
            {'d':LEGACY_FEATURE_22_DESCRIPTION,'c':expected if checksum=='known' else None})
        connection.execute(text('ALTER TABLE waves DROP COLUMN restore_monitor_dismissed_at'))
        before=original_rows(connection)
        history=list(connection.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<>22 ORDER BY version')))
        control=rm.state(connection)
    assert current_revision(main21)==100
    assert migrate(main21,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    assert migrate(main21,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with main21.connect() as connection:
        assert list(connection.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<>22 AND version<101 ORDER BY version')))==history
        receipt=connection.execute(text('SELECT description,checksum FROM raijin_schema_revisions WHERE version=22')).one()
        assert tuple(receipt)==(LEGACY_FEATURE_22_DESCRIPTION,expected)
        assert rm.state(connection)==control
        upgraded=original_rows(connection)
        for wave in upgraded['waves']:
            assert wave.pop('restore_monitor_dismissed_at') is None
        assert upgraded==before
        assert connection.scalar(text('SELECT restore_monitor_dismissed_at FROM waves WHERE id=1')) is None


@pytest.mark.parametrize('corruption',['unknown-description','wrong-lineage-checksum','old-experiment20','wrong-column-type'])
def test_unknown_or_mixed_receipts_and_unknown_column_type_fail_before_any_repair(main22,corruption):
    with main22.begin() as connection:
        if corruption=='unknown-description':
            description=MIGRATION_DESCRIPTIONS[22]+' future'
            connection.execute(text('UPDATE raijin_schema_revisions SET description=:d,checksum=:c WHERE version=22'),
                {'d':description,'c':migration_checksum(22,description)})
        elif corruption=='wrong-lineage-checksum':
            connection.execute(text('UPDATE raijin_schema_revisions SET checksum=:c WHERE version=22'),
                {'c':migration_checksum(22,LEGACY_FEATURE_22_DESCRIPTION)})
        elif corruption=='old-experiment20':
            connection.execute(text('UPDATE raijin_schema_revisions SET description=:d,checksum=:c WHERE version=20'),
                {'d':LEGACY_FEATURE_22_DESCRIPTION,'c':migration_checksum(20,LEGACY_FEATURE_22_DESCRIPTION)})
        else:
            connection.execute(text('ALTER TABLE waves DROP COLUMN restore_monitor_dismissed_at'))
            connection.execute(text('ALTER TABLE waves ADD COLUMN restore_monitor_dismissed_at INTEGER'))
        history=list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
        tables=set(inspect(connection).get_table_names())
        before=original_rows(connection)
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(main22,'before_cursor_execute',observe)
    try:
        with pytest.raises(ProductionMigrationError):migrate(main22,main.Base.metadata)
    finally:event.remove(main22,'before_cursor_execute',observe)
    with main22.connect() as connection:
        assert list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))==history
        assert set(inspect(connection).get_table_names())==tables
        assert original_rows(connection)==before
    assert not any(sql.startswith(('alter ','update ','insert ','delete ','create index ')) for sql in statements)


def test_private100_upgrade_requests_bounded_queue_republication_without_replaying_inventory_or_changing_flags(main21):
    assert migrate(main21, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with main21.begin() as connection:
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=101'))
        connection.execute(text('UPDATE raijin_schema_revisions SET description=:d,checksum=:c WHERE version=22'),
            dict(d=LEGACY_FEATURE_22_DESCRIPTION,c=migration_checksum(22,LEGACY_FEATURE_22_DESCRIPTION)))
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(capture_enabled=True,
            baseline_complete=True,state='SHADOW',version=41))
        first=dict(rm.state(connection)); second={**first,'id':2,'tenant_id':'replacement-private100'}
        connection.execute(rm.control.insert().values(**second))
        for control in (first,second):
            connection.execute(rm.routes.insert().values(tenant_id=control['tenant_id'],route='transfer-queue',
                scope_id=0,enabled=True,verified_version=41,verified_at=rm.now()))
            connection.execute(rm.facts.panel_bootstrap.insert().values(tenant_id=control['tenant_id'],
                source_cursor=123,project_cursor=456,wave_cursor=789,sources_done=True,projects_done=True,waves_done=True))
        flags=list(connection.execute(select(rm.routes).order_by(rm.routes.c.tenant_id)))
        original=original_rows(connection)
        checkpoints={
            (row['tenant_id'],row['entity_type']):(row['cursor_id'],row['done'])
            for row in connection.execute(select(rm.facts.checkpoint)).mappings()}
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(main21,'before_cursor_execute',observe)
    try:
        assert migrate(main21,main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(main21,main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:event.remove(main21,'before_cursor_execute',observe)
    with main21.connect() as connection:
        assert original_rows(connection)==original
        assert list(connection.execute(select(rm.routes).order_by(rm.routes.c.tenant_id)))==flags
        migrated_checkpoints={
            (row['tenant_id'],row['entity_type']):(row['cursor_id'],row['done'])
            for row in connection.execute(select(rm.facts.checkpoint)).mappings()}
        expected_checkpoints=dict(checkpoints)
        expected_checkpoints.update({
            (control['tenant_id'],rm.queue_index.TIER_REPLAY):(0,False)
            for control in (first,second)})
        expected_checkpoints.update({
            (control['tenant_id'],'runtime_lane_measurements'):(0,True)
            for control in (first,second)})
        assert migrated_checkpoints==expected_checkpoints
        assert dict(rm.state(connection))==first
        for control in (first,second):
            row=connection.execute(select(rm.facts.panel_bootstrap).where(
                rm.facts.panel_bootstrap.c.tenant_id==control['tenant_id'])).mappings().one()
            # Upgrade now also crosses105: its existing pipeline-history
            # contract replays source and wave metadata in paid Root pages.
            # This is not an inventory rewind or a side effect of main23.
            assert (row['source_cursor'],row['sources_done'],row['wave_cursor'],row['waves_done'])==(0,False,0,False)
            assert (row['project_cursor'],row['projects_done'])==(0,False)
            jobs=list(connection.execute(select(rm.facts.panel_jobs).where(
                rm.facts.panel_jobs.c.tenant_id==control['tenant_id'])).mappings())
            expected_jobs={('transfer-queue',0,41)}
            expected_jobs.update((family,0,41) for family in (
                board_inputs.REPLAY, board_inputs.ATTEMPT_REPLAY,
                board_inputs.REPLAYS['transfer_lane_segments'][2],
                board_inputs.REPLAYS['transfer_queue_items'][2],
                capacity_inputs.FAMILY))
            assert {(job['family'],job['scope_id'],job['requested_version'])
                    for job in jobs}==expected_jobs
        assert connection.execute(select(rm.changes)).first() is None
    assert not any(sql.startswith('select ') and (' from objects' in sql or ' from transfer_queue_items' in sql
        or ' from migration_projects' in sql or ' from waves' in sql) for sql in statements)
