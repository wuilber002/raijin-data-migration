"""Source-field marker is transactional, explicit and not a full fence."""
import time
import hashlib
import json
import statistics
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from contextlib import nullcontext
import pytest
from sqlalchemy import event, inspect, insert, select, text, update
from sqlalchemy.orm import Session
from sqlalchemy.exc import DBAPIError

import test_maintenance_http
from app import console_project_source_fields_epoch as fields, console_source_raw_epochs as raw
from app import main, console_project_source_membership_epoch as membership, console_project_summary_pages as pages, console_read_models as rm
from test_cost_pricing_reads_postgres import pricing_postgres


def revision(connection,project):return sum(fields.stamp(connection,project)['revisions'])


def test_synthetic_source_write_cost_with_opt_in_trackers(pricing_postgres):
    """Report local overhead; do not impose a production latency threshold."""
    engine=pricing_postgres
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE sources(id bigint PRIMARY KEY, migration_project_id bigint, name text, '
            'status text, discovery_completed_at timestamptz, discovery_elapsed_seconds double precision, '
            'discovery_generation integer, discovery_inventory_objects bigint, discovery_objects_inserted bigint, discovery_size_bytes bigint)'))
        connection.execute(text("INSERT INTO sources(id,migration_project_id,name,status) VALUES (1,7,'x','CONFIGURED')"))
    def sample(start):
        values=[]
        for value in range(start,start+64):
            before=time.perf_counter()
            with engine.begin() as connection:
                connection.execute(text('UPDATE sources SET discovery_inventory_objects=:value WHERE id=1'),{'value':value})
            values.append((time.perf_counter()-before)*1000)
        return values
    sample(-64)  # warm connection and filesystem before both measurements
    baseline_before=sample(0)
    with engine.begin() as connection:
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        membership.install(connection);fields.install(connection)
        membership.enroll(connection,7);fields.enroll(connection,7)
    tracked_before=sample(64)
    tracked_after=sample(128)
    # Reverse the ordering in the same disposable schema. Disabling applies
    # only to this isolated fixture, never to an operational database.
    with engine.begin() as connection:
        connection.execute(text(f'ALTER TABLE sources DISABLE TRIGGER {fields.TRIGGER}'))
        connection.execute(text(f'ALTER TABLE sources DISABLE TRIGGER {membership.TRIGGER}'))
    try:
        baseline_after=sample(192)
    finally:
        with engine.begin() as connection:
            connection.execute(text(f'ALTER TABLE sources ENABLE TRIGGER {fields.TRIGGER}'))
            connection.execute(text(f'ALTER TABLE sources ENABLE TRIGGER {membership.TRIGGER}'))
    with engine.connect() as connection:
        assert revision(connection,7)==128
        assert membership.stamp(connection,7)['revision']==0
    def measure(values):
        ordered=sorted(values)
        return {'p50_ms':round(statistics.median(values),3),'p95_ms':round(ordered[60],3),
                'total_ms':round(sum(values),3)}
    print('source_marker_synthetic='+json.dumps({'samples_per_round':64,
        'baseline_first':measure(baseline_before),'tracked_first':measure(tracked_before),
        'tracked_second':measure(tracked_after),'baseline_last':measure(baseline_after)},sort_keys=True))


def test_synthetic_concurrent_source_write_contention(pricing_postgres):
    """Compare four local writers; not a production capacity estimate."""
    engine=pricing_postgres
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE sources(id bigint PRIMARY KEY, migration_project_id bigint, name text, '
            'status text, discovery_completed_at timestamptz, discovery_elapsed_seconds double precision, '
            'discovery_generation integer, discovery_inventory_objects bigint, discovery_objects_inserted bigint, discovery_size_bytes bigint)'))
        connection.execute(text("INSERT INTO sources(id,migration_project_id,name,status) "
            "SELECT n,7,'source-'||n,'CONFIGURED' FROM unnest(ARRAY[1,2,3,4,33,65,97]) n"))
    def run(ids,round_id):
        barrier=Barrier(4,timeout=10)
        def writer(item):
            slot,identity=item;durations=[];barrier.wait()
            for number in range(16):
                started=time.perf_counter()
                with engine.begin() as connection:
                    connection.execute(text("SET LOCAL lock_timeout='3s'"))
                    connection.execute(text('UPDATE sources SET discovery_inventory_objects=:value WHERE id=:identity'),
                        {'value':round_id*10000+slot*100+number,'identity':identity})
                durations.append((time.perf_counter()-started)*1000)
            return durations
        started=time.perf_counter()
        with ThreadPoolExecutor(max_workers=4) as pool:
            values=[value for result in pool.map(writer,enumerate(ids)) for value in result]
        ordered=sorted(values)
        return {'p50_ms':round(statistics.median(values),3),'p95_ms':round(ordered[60],3),
                'wall_ms':round((time.perf_counter()-started)*1000,3)}
    distinct=[1,2,3,4];same_stripe=[1,33,65,97]
    baseline_distinct=run(distinct,1);baseline_same=run(same_stripe,2)
    with engine.begin() as connection:
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        membership.install(connection);fields.install(connection)
        membership.enroll(connection,7);fields.enroll(connection,7)
    tracked_distinct=run(distinct,3);tracked_same=run(same_stripe,4)
    with engine.connect() as connection:
        assert revision(connection,7)==128
        assert membership.stamp(connection,7)['revision']==0
    print('source_marker_concurrent='+json.dumps({'writers':4,'transactions_per_writer':16,
        'baseline_distinct':baseline_distinct,'baseline_same':baseline_same,
        'tracked_distinct':tracked_distinct,'tracked_same':tracked_same},sort_keys=True))


def test_discard_preserves_concurrent_checkpoint_replacement(pricing_postgres):
    engine=pricing_postgres;rm.metadata.create_all(engine)
    current={'tenant_id':'local','generation':'a'*32};scope='build/psc/7';old='{"old":true}'
    with engine.begin() as connection:
        connection.execute(insert(rm.snapshots).values(tenant_id='local',scope_type=scope,scope_id=0,
            generation=current['generation'],contract_version=rm.CONTRACT_VERSION,version=3,
            payload_json=old,computed_at=rm.now()))
    with engine.connect() as reader,engine.connect() as writer:
        transaction=reader.begin();changed=[]
        def replace_before_delete(connection,_cursor,sql,_params,_context,_many):
            if connection is reader and sql.lstrip().lower().startswith('delete from console_read_snapshots') and not changed:
                with writer.begin():
                    writer.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type==scope).values(payload_json='{"new":true}'))
                changed.append(True)
        event.listen(engine,'before_cursor_execute',replace_before_delete)
        try:
            removed=pages.discard_source_checkpoint(reader,current,7,requested_version=3,
                expected_payload_sha256=hashlib.sha256(old.encode()).hexdigest())
        finally:event.remove(engine,'before_cursor_execute',replace_before_delete)
        assert changed and not removed
        transaction.commit()
    with engine.connect() as connection:
        assert connection.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type==scope))=='{"new":true}'


def test_field_marker_tracks_only_changed_inputs_and_rollbacks(pricing_postgres):
    engine=pricing_postgres
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE sources(id bigint PRIMARY KEY, migration_project_id bigint, name text, '
            'status text, discovery_completed_at timestamptz, discovery_elapsed_seconds double precision, '
            'discovery_generation integer, discovery_inventory_objects bigint, discovery_objects_inserted bigint, discovery_size_bytes bigint)'))
        connection.execute(text("INSERT INTO sources(id,migration_project_id,name,status) VALUES (1,7,'x','CONFIGURED')"))
        with pytest.raises(raw.Unavailable,match='EXPLICIT_ADMISSION'):fields.install(connection)
        assert not inspect(connection).has_table(fields.control.name)
    with engine.begin() as connection:
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        fields.install(connection)
        for project in (7,8):assert sum(fields.enroll(connection,project)['revisions'])==0
        connection.execute(text("UPDATE sources SET name='other' WHERE id=1"))
        connection.execute(text("UPDATE sources SET status='CONFIGURED' WHERE id=1"))
        assert revision(connection,7)==0
        for column in fields.FIELDS:
            if column=='id':continue
            value="'2026-01-01T00:00:00Z'" if column=='discovery_completed_at' else "'DISCOVERED'" if column=='status' else '1'
            connection.execute(text(f'UPDATE sources SET "{column}"={value} WHERE id=1'))
        connection.execute(text('UPDATE sources SET id=33 WHERE id=1'))
        assert revision(connection,7)==len(fields.FIELDS)
        before=fields.stamp(connection,7)['revisions']
        connection.execute(text('UPDATE sources SET id=34 WHERE id=33'))
        after=fields.stamp(connection,7)['revisions']
        assert after[1]==before[1]+1 and after[2]==before[2]+1
    with engine.connect() as connection:
        transaction=connection.begin()
        connection.execute(text("UPDATE sources SET status='DISCOVERING' WHERE id=34"))
        assert revision(connection,7)==len(fields.FIELDS)+3
        transaction.rollback()
    with engine.begin() as connection:
        assert revision(connection,7)==len(fields.FIELDS)+2
        connection.execute(text("UPDATE sources SET migration_project_id=8,status='DISCOVERING' WHERE id=34"))
        assert revision(connection,7)==len(fields.FIELDS)+3
        assert revision(connection,8)==1
    with engine.connect() as connection:
        transaction=connection.begin()
        connection.execute(text(f'ALTER TABLE sources DISABLE TRIGGER {fields.TRIGGER}'))
        assert not fields.ready(connection)
        with pytest.raises(raw.Unavailable):fields.stamp(connection,7)
        transaction.rollback()
    with engine.connect() as connection:
        transaction=connection.begin()
        connection.execute(text('DELETE FROM console_project_source_fields_epochs WHERE project_id=7 AND stripe=12'))
        with pytest.raises(raw.Unavailable,match='PROJECT_SOURCE_FIELDS_EPOCH_UNAVAILABLE'):fields.stamp(connection,7)
        transaction.rollback()


def test_field_change_refuses_source_checkpoint(pricing_postgres):
    engine=pricing_postgres;main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_project_source_cursor ON sources(migration_project_id,id)'))
        connection.execute(insert(main.MigrationProject).values(id=7,name='project'))
        connection.execute(insert(main.Source),[dict(id=i,name=f's{i}',s3_bucket=f's{i}',aws_region='us-east-1',
            destination_bucket=f's{i}',migration_project_id=7) for i in (1,2)])
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        membership.install(connection);fields.install(connection)
        mr=membership.enroll(connection,7);fr=fields.enroll(connection,7)
    current={'tenant_id':'local','generation':'a'*32}
    with Session(engine) as session:
        result=pages.advance_source_fields_fenced_checkpoint(session,current,7,requested_version=1,
            membership_receipt=mr,fields_receipt=fr,limit=1)
        assert result['source_count']==1 and not result['done'];session.commit()
    with engine.begin() as writer:
        writer.execute(update(main.Source).where(main.Source.id==2).values(discovery_inventory_objects=50))
    with Session(engine) as session:
        before=session.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/7'))
        with pytest.raises(pages.CheckpointChanged):
            pages.advance_source_fields_fenced_checkpoint(session,current,7,requested_version=1,
                membership_receipt=mr,fields_receipt=fr,limit=1)
        assert session.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/7'))==before


def test_committed_change_during_page_rolls_back_checkpoint(pricing_postgres,monkeypatch):
    engine=pricing_postgres;main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_project_source_cursor ON sources(migration_project_id,id)'))
        connection.execute(insert(main.MigrationProject).values(id=7,name='project'))
        connection.execute(insert(main.Source),[dict(id=i,name=f's{i}',s3_bucket=f's{i}',aws_region='us-east-1',
            destination_bucket=f's{i}',migration_project_id=7) for i in (1,2,3)])
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        membership.install(connection);fields.install(connection)
        mr=membership.enroll(connection,7);fr=fields.enroll(connection,7)
    current={'tenant_id':'local','generation':'a'*32}
    with Session(engine) as session:
        pages.advance_source_fields_fenced_checkpoint(session,current,7,requested_version=1,
            membership_receipt=mr,fields_receipt=fr,limit=1)
        session.commit()
    original=pages.project_source_page
    def mutate_after_read(*args,**kwargs):
        result=original(*args,**kwargs)
        with engine.begin() as writer:
            writer.execute(update(main.Source).where(main.Source.id==2).values(discovery_size_bytes=500))
        return result
    monkeypatch.setattr(pages,'project_source_page',mutate_after_read)
    with Session(engine) as session:
        before=session.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/7'))
        with pytest.raises(pages.CheckpointChanged):
            pages.advance_source_fields_fenced_checkpoint(session,current,7,requested_version=1,
                membership_receipt=mr,fields_receipt=fr,limit=1)
        assert session.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/7'))==before
        session.commit()
    with Session(engine) as session:
        assert session.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/7'))==before


def test_final_fence_lock_covers_commit_and_refuses_active_writer(pricing_postgres):
    engine=pricing_postgres;main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_project_source_cursor ON sources(migration_project_id,id)'))
        connection.execute(insert(main.MigrationProject).values(id=7,name='project'))
        connection.execute(insert(main.Source).values(id=1,name='s1',s3_bucket='s1',aws_region='us-east-1',
            destination_bucket='s1',migration_project_id=7))
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        membership.install(connection);fields.install(connection)
        mr=membership.enroll(connection,7);fr=fields.enroll(connection,7)
    current={'tenant_id':'local','generation':'a'*32}
    with engine.connect() as writer:
        pending=writer.begin()
        writer.execute(update(main.Source).where(main.Source.id==1).values(discovery_size_bytes=99))
        with Session(engine) as reader:
            with pytest.raises(pages.CheckpointChanged,match='busy'):
                pages.advance_source_fields_fenced_checkpoint(reader,current,7,requested_version=1,
                    membership_receipt=mr,fields_receipt=fr)
            assert reader.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/7')) is None
            reader.rollback()
        pending.rollback()
    with Session(engine) as reader,engine.connect() as writer:
        result=pages.advance_source_fields_fenced_checkpoint(reader,current,7,requested_version=1,
            membership_receipt=mr,fields_receipt=fr)
        assert result['done']
        blocked=writer.begin();writer.execute(text("SET LOCAL lock_timeout='150ms'"))
        with pytest.raises(DBAPIError) as error:
            writer.execute(update(main.Source).where(main.Source.id==1).values(discovery_size_bytes=100))
        assert getattr(error.value.orig,'sqlstate',None)=='55P03'
        blocked.rollback();reader.commit()
        with writer.begin():
            writer.execute(update(main.Source).where(main.Source.id==1).values(discovery_size_bytes=100))


def test_page_owner_commits_and_releases_fence_before_return(pricing_postgres,monkeypatch):
    from app import console_generation_admin
    engine=pricing_postgres;main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_project_source_cursor ON sources(migration_project_id,id)'))
        connection.execute(insert(main.MigrationProject).values(id=7,name='project'))
        connection.execute(insert(main.Source).values(id=1,name='s1',s3_bucket='s1',aws_region='us-east-1',
            destination_bucket='s1',migration_project_id=7))
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        membership.install(connection);fields.install(connection)
        mr=membership.enroll(connection,7);fr=fields.enroll(connection,7)
    current={'tenant_id':'local','generation':'a'*32,'capture_enabled':True,'state':'SHADOW'}
    monkeypatch.setattr(console_generation_admin,'admitted',lambda *_args,**_kwargs:nullcontext())
    monkeypatch.setattr(rm,'state',lambda _connection:current)
    expected={'tenant_id':'local','generation':'a'*32}
    with engine.connect() as blocker:
        tx=blocker.begin();blocker.execute(text('SELECT pg_advisory_xact_lock(:key)'),{'key':rm.LOCK_ID})
        assert pages.run_source_fields_checkpoint_page(engine,expected,7,requested_version=1,
            membership_receipt=mr,fields_receipt=fr)=={'state':'BUSY'}
        tx.rollback()
    result=pages.run_source_fields_checkpoint_page(engine,expected,7,requested_version=1,
        membership_receipt=mr,fields_receipt=fr)
    assert result['state']=='DONE' and result['checkpoint']['source_count']==1
    with engine.begin() as writer:
        writer.execute(text("SET LOCAL lock_timeout='150ms'"))
        writer.execute(update(main.Source).where(main.Source.id==1).values(discovery_size_bytes=100))
        assert writer.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/7')) is not None


def test_budget_expiry_after_lock_rolls_back_page(pricing_postgres,monkeypatch):
    engine=pricing_postgres;main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_project_source_cursor ON sources(migration_project_id,id)'))
        connection.execute(insert(main.MigrationProject).values(id=7,name='project'))
        connection.execute(insert(main.Source).values(id=1,name='s1',s3_bucket='s1',aws_region='us-east-1',
            destination_bucket='s1',migration_project_id=7))
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        membership.install(connection);fields.install(connection)
        mr=membership.enroll(connection,7);fr=fields.enroll(connection,7)
    original=fields.stamp;calls=[]
    def slow_after_lock(connection,project):
        value=original(connection,project);calls.append(True)
        if len(calls)==2:time.sleep(2.1)
        return value
    monkeypatch.setattr(fields,'stamp',slow_after_lock)
    with Session(engine) as session:
        connection=session.connection()
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
        try:
            with pytest.raises(pages.CheckpointChanged,match='budget exhausted'):
                pages.advance_source_fields_fenced_checkpoint(session,{'tenant_id':'local','generation':'a'*32},7,
                    requested_version=1,membership_receipt=mr,fields_receipt=fr)
            assert len(calls)==2
            assert session.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/7')) is None
        finally:
            connection.info.pop('console_projection_budget',None)


def test_field_writers_contend_only_in_the_same_project_stripe(pricing_postgres):
    engine=pricing_postgres;main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(insert(main.MigrationProject),[{'id':7,'name':'first'},{'id':8,'name':'second'}])
        connection.execute(insert(main.Source),[dict(id=i,name=f's{i}',s3_bucket=f's{i}',aws_region='us-east-1',
            destination_bucket=f's{i}',migration_project_id=8 if i==3 else 7) for i in (1,2,3,33)])
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        fields.install(connection)
        fields.enroll(connection,7);fields.enroll(connection,8)
    with engine.connect() as first,engine.connect() as second:
        tx=first.begin()
        first.execute(update(main.Source).where(main.Source.id==1).values(discovery_inventory_objects=10))
        with second.begin():
            second.execute(text("SET LOCAL lock_timeout='150ms'"))
            second.execute(update(main.Source).where(main.Source.id==3).values(discovery_inventory_objects=30))
            second.execute(update(main.Source).where(main.Source.id==2).values(discovery_inventory_objects=20))
        blocked=second.begin()
        second.execute(text("SET LOCAL lock_timeout='150ms'"))
        with pytest.raises(DBAPIError) as error:
            second.execute(update(main.Source).where(main.Source.id==33).values(discovery_inventory_objects=33))
        assert getattr(error.value.orig,'sqlstate',None)=='55P03'
        blocked.rollback();tx.commit()
        with second.begin():
            second.execute(update(main.Source).where(main.Source.id==33).values(discovery_inventory_objects=33))
        assert revision(second,7)==3
        assert revision(second,8)==1
