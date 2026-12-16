"""Project membership coverage is explicit, transactional and opt-in."""
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest
from sqlalchemy import inspect, insert, select, text, update
from sqlalchemy.orm import Session

import test_maintenance_http  # Initialise isolated application settings.
from app import console_project_source_membership_epoch as membership
from app import console_source_raw_epochs as raw
from app import main, console_project_summary_pages as pages, console_read_models as rm
from test_cost_pricing_reads_postgres import pricing_postgres


def admitted(connection):
    connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic() + 30)


def test_membership_tracking_requires_admission_and_detects_moves_and_rollback(pricing_postgres):
    engine = pricing_postgres
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE sources(id bigint PRIMARY KEY, migration_project_id bigint, name text)'))
        connection.execute(text("INSERT INTO sources VALUES (1, 1, 'one'), (2, NULL, 'two')"))
        assert not membership.ready(connection)
        with pytest.raises(raw.Unavailable, match='EXPLICIT_ADMISSION'):
            membership.install(connection)
        assert not inspect(connection).has_table(membership.control.name)
    with engine.begin() as connection:
        admitted(connection)
        membership.install(connection)
        for project in (1, 2):
            assert membership.enroll(connection, project)['revision'] == 0
    with engine.begin() as connection:
        connection.execute(text("UPDATE sources SET name='renamed' WHERE id=1"))
        assert membership.stamp(connection, 1)['revision'] == 0
    with engine.connect() as connection:
        tx = connection.begin()
        connection.execute(text('UPDATE sources SET migration_project_id=2 WHERE id=1'))
        assert membership.stamp(connection, 1)['revision'] == 1
        assert membership.stamp(connection, 2)['revision'] == 1
        tx.rollback()
    with engine.connect() as reader:
        before = membership.stamp(reader, 1)
        with engine.begin() as writer:
            writer.execute(text('UPDATE sources SET migration_project_id=2 WHERE id=1'))
        assert membership.stamp(reader, 1)['revision'] == before['revision'] + 1
        assert membership.stamp(reader, 2)['revision'] == 1
    with engine.begin() as connection:
        connection.execute(text('INSERT INTO sources VALUES (3, 1, NULL)'))
        connection.execute(text('DELETE FROM sources WHERE id=1'))
        connection.execute(text('UPDATE sources SET migration_project_id=1 WHERE id=2'))
        assert membership.stamp(connection, 1)['revision'] == 3
        assert membership.stamp(connection, 2)['revision'] == 2
    with engine.connect() as connection:
        tx = connection.begin()
        connection.execute(text(f'ALTER TABLE sources DISABLE TRIGGER {membership.TRIGGER}'))
        assert not membership.ready(connection)
        tx.rollback()
    with engine.connect() as connection:
        assert membership.ready(connection)
        with pytest.raises(raw.Unavailable, match='PROJECT_MEMBERSHIP_EPOCH_UNAVAILABLE'):
            membership.stamp(connection, 99)
    with engine.begin() as connection:
        connection.execute(text('INSERT INTO sources VALUES (10, 1, NULL), (11, 2, NULL)'))
        first = membership.stamp(connection, 1)['revision']
        second = membership.stamp(connection, 2)['revision']
    start = Barrier(2)
    def swap(source, project):
        with engine.begin() as connection:
            connection.execute(text("SET LOCAL lock_timeout='5s'"))
            start.wait(timeout=5)
            connection.execute(text('UPDATE sources SET migration_project_id=:project WHERE id=:source'),
                {'source': source, 'project': project})
    with ThreadPoolExecutor(max_workers=2) as pool:
        jobs = [pool.submit(swap, 10, 2), pool.submit(swap, 11, 1)]
        for job in jobs:
            job.result(timeout=15)
    with engine.connect() as connection:
        assert membership.stamp(connection, 1)['revision'] == first + 2
        assert membership.stamp(connection, 2)['revision'] == second + 2


def test_membership_change_refuses_old_checkpoint_in_real_postgres(pricing_postgres, monkeypatch):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_project_wave_source_id ON waves (source_id, id)'))
        connection.execute(insert(main.MigrationProject), [{'id':7, 'name':'first'}, {'id':8, 'name':'second'}])
        connection.execute(insert(main.Source).values(id=1, name='a', s3_bucket='a', aws_region='us-east-1',
            destination_bucket='a', migration_project_id=7))
        connection.execute(insert(main.Wave), [dict(id=i, source_id=1, name=f'w{i}', max_bytes=10,
            restore_days=3, restore_tier='BULK', status='DRAFT') for i in (1, 2)])
        admitted(connection)
        membership.install(connection)
        receipt = membership.enroll(connection, 7)
    current = {'tenant_id':'local', 'generation':'a'*32}
    wave = {'source_id':1, 'marker':'synthetic-wave-coverage'}
    monkeypatch.setattr(pages, 'wave_fence_unchanged', lambda *_args: True)
    with engine.begin() as connection:
        first = pages.advance_project_fenced_checkpoint(connection, current, 7, 1, requested_version=1,
            wave_receipt=wave, project_receipt=receipt, limit=1)
        assert not first['done']
    with engine.begin() as connection:
        connection.execute(update(main.Source).where(main.Source.id == 1).values(migration_project_id=8))
    with engine.begin() as connection:
        before = connection.scalar(select(rm.snapshots.c.payload_json))
        with pytest.raises(pages.CheckpointChanged):
            pages.advance_project_fenced_checkpoint(connection, current, 7, 1, requested_version=1,
                wave_receipt=wave, project_receipt=receipt, limit=1)
        assert connection.scalar(select(rm.snapshots.c.payload_json)) == before


def test_membership_change_refuses_source_page_checkpoint(pricing_postgres):
    engine=pricing_postgres
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_project_source_cursor ON sources (migration_project_id,id)'))
        connection.execute(insert(main.MigrationProject),[{'id':7,'name':'first'},{'id':8,'name':'second'}])
        connection.execute(insert(main.Source),[dict(id=i,name=f's{i}',s3_bucket=f's{i}',aws_region='us-east-1',
            destination_bucket=f's{i}',migration_project_id=7) for i in (1,2)])
        admitted(connection);membership.install(connection);receipt=membership.enroll(connection,7)
    current={'tenant_id':'local','generation':'a'*32}
    with Session(engine) as session:
        first=pages.advance_membership_fenced_source_checkpoint(session,current,7,requested_version=1,receipt=receipt,limit=1)
        assert first['source_count']==1 and not first['done']
        session.commit()
    with engine.begin() as writer:
        writer.execute(update(main.Source).where(main.Source.id==2).values(migration_project_id=8))
    with Session(engine) as session:
        before=session.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/7'))
        with pytest.raises(pages.CheckpointChanged):
            pages.advance_membership_fenced_source_checkpoint(session,current,7,requested_version=1,receipt=receipt,limit=1)
        assert session.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/7'))==before
