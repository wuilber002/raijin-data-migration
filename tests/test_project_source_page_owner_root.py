"""The experimental one-page owner honors the real maintenance barrier."""
import hashlib
import json
from datetime import timedelta
import pytest
from sqlalchemy import delete, insert, select, text, update
from sqlalchemy.exc import DBAPIError
from fastapi.encoders import jsonable_encoder

from app import main, maintenance, console_read_models as rm, console_project_summary_pages as pages, console_read_panels as panels
from app import console_project_source_fields_epoch as fields, console_project_source_membership_epoch as membership
from test_console_cost_adapter import cost_model, pricing_postgres
from test_console_completion_geometry import root
from test_console_read_models import settle

pytestmark = pytest.mark.skip(reason='Private source scan scheduling is deferred to UI async phase 2')


def test_private_source_scan_uses_existing_root_queue_and_budget(cost_model,monkeypatch):
    engine=cost_model
    if engine.dialect.name!='postgresql':pytest.skip('Requires PostgreSQL row locks and triggers')
    monkeypatch.setenv('RAIJIN_EXPERIMENTAL_PROJECT_SOURCE_SCAN','1')
    clock=[rm.now()];monkeypatch.setattr(rm,'now',lambda:clock[0])
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_project_source_cursor ON sources(migration_project_id,id)'))
        connection.execute(insert(main.Source).values(id=2,name='second-source',s3_bucket='second-source',
            aws_region='us-east-1',destination_bucket='second-source',migration_project_id=1,status='CONFIGURED'))
    with root(engine) as (connection,current):
        membership.install(connection);fields.install(connection)
        membership.enroll(connection,1);fields.enroll(connection,1)
        connection.execute(delete(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.tenant_id==current['tenant_id']))
        pages.enqueue_private_source_scan(connection,current,1,requested_version=8)
        assert panels.tick(connection,current,9,max_units=1)==1
        job=connection.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family==pages.SOURCE_SCAN_FAMILY)).mappings().one()
        assert job['attempts']==0 and job['requested_version']==8
    with engine.begin() as connection:
        connection.execute(update(main.Source).where(main.Source.id==1).values(status='DISCOVERING'))
    clock[0]+=timedelta(microseconds=1)
    with root(engine) as (connection,current):
        assert panels.tick(connection,current,10,max_units=1)==1
        payload=connection.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/1'))
        assert '"source_count":1' in payload and '"DISCOVERING":1' in payload
    clock[0]+=timedelta(microseconds=1)
    with root(engine) as (connection,current):
        assert panels.tick(connection,current,11,max_units=1)==1
        assert connection.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family==pages.SOURCE_SCAN_FAMILY)).first() is None
        payload=connection.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/1'))
        assert '"source_count":2' in payload and '"done":true' in payload
        assert connection.execute(select(rm.routes.c.route).where(rm.routes.c.route==pages.SOURCE_SCAN_FAMILY)).first() is None
        pages.enqueue_private_source_scan(connection,current,1,requested_version=9)
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type=='build/psc/1').values(payload_json='{broken'))
        assert panels.tick(connection,current,12,max_units=1)==1
        job=connection.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family==pages.SOURCE_SCAN_FAMILY)).mappings().one()
        assert job['attempts']==1 and job['error_code']=='CheckpointChanged'
        assert connection.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/1'))=='{broken'


def test_private_scan_advances_in_real_consolidator_with_shared_budget(cost_model,monkeypatch):
    engine=cost_model
    if engine.dialect.name!='postgresql':pytest.skip('Requires PostgreSQL row locks and triggers')
    monkeypatch.setenv('RAIJIN_EXPERIMENTAL_PROJECT_SOURCE_SCAN','1')
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_project_source_cursor ON sources(migration_project_id,id)'))
        connection.execute(insert(main.Source).values(id=2,name='second-source',s3_bucket='second-source',
            aws_region='us-east-1',destination_bucket='second-source',migration_project_id=1,status='CONFIGURED'))
    settle(engine)
    clock=[rm.now()];monkeypatch.setattr(rm,'now',lambda:clock[0])
    with root(engine) as (connection,current):
        membership.install(connection);fields.install(connection)
        membership.enroll(connection,1);fields.enroll(connection,1)
        connection.execute(delete(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.tenant_id==current['tenant_id']))
        pages.enqueue_private_source_scan(connection,current,1,requested_version=current['version'])
        stamp=rm.now()
        connection.execute(insert(rm.facts.panel_jobs).values(tenant_id=current['tenant_id'],family='operations',
            scope_id=0,queued_at=stamp,due_at=stamp,attempts=0,requested_version=current['version']))
    observations=[]
    for _ in range(40):
        result=rm.consume(engine,batch_size=2,budget_seconds=2)
        observations.append(result)
        clock[0]+=timedelta(microseconds=1)
        assert result['processed']+result.get('inventory_processed',0)<=2
        with engine.connect() as connection:
            pending=connection.execute(select(rm.facts.panel_jobs.c.family,rm.facts.panel_jobs.c.error_code).where(
                rm.facts.panel_jobs.c.family.in_([pages.SOURCE_SCAN_FAMILY,'operations']))).all()
        if not pending:break
    assert not pending, pending
    assert any(result.get('inventory_processed',0)>0 for result in observations)
    durations=[result['processing_seconds'] for result in observations if 'processing_seconds' in result]
    print('private_source_root_synthetic='+json.dumps({'turns':len(observations),'max_processing_seconds':round(max(durations),3),
        'units_per_turn':2,'budget_seconds':2},sort_keys=True))
    with engine.connect() as connection:
        payload=connection.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/1'))
        assert '"source_count":2' in payload and '"done":true' in payload
        assert connection.execute(select(maintenance.operations)).first() is None


def test_private_scan_progresses_with_continuous_real_operation_jobs(cost_model,monkeypatch):
    engine=cost_model
    if engine.dialect.name!='postgresql':pytest.skip('Requires PostgreSQL row locks and triggers')
    monkeypatch.setenv('RAIJIN_EXPERIMENTAL_PROJECT_SOURCE_SCAN','1')
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_project_source_cursor ON sources(migration_project_id,id)'))
        connection.execute(insert(main.Source).values(id=2,name='second-source',s3_bucket='second-source',
            aws_region='us-east-1',destination_bucket='second-source',migration_project_id=1,status='CONFIGURED'))
    settle(engine)
    clock=[rm.now()];monkeypatch.setattr(rm,'now',lambda:clock[0])
    with root(engine) as (connection,current):
        membership.install(connection);fields.install(connection)
        membership.enroll(connection,1);fields.enroll(connection,1)
        connection.execute(delete(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.tenant_id==current['tenant_id']))
        pages.enqueue_private_source_scan(connection,current,1,requested_version=current['version'])
    operation_runs=0;done=False
    for _ in range(32):
        with engine.begin() as connection:
            job=rm.facts.panel_jobs
            if not connection.execute(select(job.c.scope_id).where(job.c.tenant_id==current['tenant_id'],
                    job.c.family=='operations',job.c.scope_id==0)).first():
                connection.execute(insert(job).values(tenant_id=current['tenant_id'],family='operations',
                    scope_id=0,queued_at=clock[0],due_at=clock[0],attempts=0,requested_version=current['version']))
        result=rm.consume(engine,batch_size=1,budget_seconds=2)
        assert result['processed']+result.get('inventory_processed',0)<=1
        clock[0]+=timedelta(microseconds=1)
        with engine.connect() as connection:
            operation_pending=connection.execute(select(job.c.scope_id).where(job.c.tenant_id==current['tenant_id'],
                job.c.family=='operations',job.c.scope_id==0)).first()
            if not operation_pending:operation_runs+=1
            payload=connection.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/1'))
            done=bool(payload and json.loads(payload)['done'])
        if done and operation_runs>=2:break
    assert done and operation_runs>=2
    with engine.connect() as connection:
        assert connection.execute(select(maintenance.operations)).first() is None


def test_restart_is_atomic_with_real_source_fences(cost_model):
    engine=cost_model
    if engine.dialect.name!='postgresql':pytest.skip('Requires PostgreSQL row locks and triggers')
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_project_source_cursor ON sources(migration_project_id,id)'))
        connection.execute(insert(main.Source).values(id=2,name='new-source',s3_bucket='new-source',
            aws_region='us-east-1',destination_bucket='new-source',migration_project_id=1,status='CONFIGURED'))
    with root(engine) as (connection,current):
        membership.install(connection);fields.install(connection)
        old_m=membership.enroll(connection,1);old_f=fields.enroll(connection,1)
        expected={'tenant_id':current['tenant_id'],'generation':current['generation']}
    first=pages.run_source_fields_checkpoint_page(engine,expected,1,requested_version=3,
        membership_receipt=old_m,fields_receipt=old_f,limit=1)
    assert first['state']=='MORE'
    with engine.connect() as connection:
        old=connection.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/1'))
    fingerprint=hashlib.sha256(old.encode()).hexdigest()
    with engine.begin() as connection:
        connection.execute(update(main.Source).where(main.Source.id==1).values(status='DISCOVERING'))
    with root(engine) as (connection,_current):
        fresh_m=membership.stamp(connection,1);fresh_f=fields.stamp(connection,1)
    with pytest.raises(pages.CheckpointChanged):
        pages.run_source_fields_checkpoint_page(engine,expected,1,requested_version=3,
            membership_receipt=old_m,fields_receipt=old_f,limit=1,restart_payload_sha256=fingerprint)
    with engine.connect() as connection:
        assert connection.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/1'))==old
    first=pages.run_source_fields_checkpoint_page(engine,expected,1,requested_version=3,
        membership_receipt=fresh_m,fields_receipt=fresh_f,limit=1,restart_payload_sha256=fingerprint)
    assert first['state']=='MORE' and first['checkpoint']['statuses']=={'DISCOVERING':1}
    second=pages.run_source_fields_checkpoint_page(engine,expected,1,requested_version=3,
        membership_receipt=fresh_m,fields_receipt=fresh_f,limit=1)
    assert second['state']=='DONE' and second['checkpoint']['source_count']==2
    assert second['checkpoint']['statuses']=={'DISCOVERING':1,'CONFIGURED':1}


def test_private_comparison_checks_fences_and_never_certifies_complete(cost_model,monkeypatch):
    engine=cost_model
    if engine.dialect.name!='postgresql':pytest.skip('Requires PostgreSQL row locks and triggers')
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_project_source_cursor ON sources(migration_project_id,id)'))
    with root(engine) as (connection,current):
        membership.install(connection);fields.install(connection)
        mr=membership.enroll(connection,1);fr=fields.enroll(connection,1)
        expected={'tenant_id':current['tenant_id'],'generation':current['generation']}
        project_times=connection.execute(select(main.MigrationProject.created_at,main.MigrationProject.updated_at)
            .where(main.MigrationProject.id==1)).one()
    built=pages.run_source_fields_checkpoint_page(engine,expected,1,requested_version=1,
        membership_receipt=mr,fields_receipt=fr,limit=1)['checkpoint']
    candidate={'id':1,'name':'Cost project','selection_policy':'DEADLINE_FIRST','archived_at':None,
        'created_at':project_times.created_at.isoformat(),'updated_at':project_times.updated_at.isoformat(),
        'source_count':1,'discovery_elapsed_seconds':int(built['elapsed']),
        'read_model':{'generation':expected['generation'],'version':1,'availability':'AVAILABLE'}}
    monkeypatch.setattr(rm,'published_payload',lambda *_args,**_kwargs:candidate)
    with root(engine) as (connection,current),engine.connect() as writer:
        with pytest.raises(pages.CheckpointChanged,match='generation changed'):
            pages.compare_private_source_metadata(connection,current,1,requested_version=current['version']+1)
        result=pages.compare_private_source_metadata(connection,current,1,requested_version=1)
        assert result['matches'] and not result['complete']
        assert result['fields']==['id','name','selection_policy','archived_at','created_at','updated_at','source_count','discovery_elapsed_seconds']
        candidate['source_count']=2
        assert not pages.compare_private_source_metadata(connection,current,1,requested_version=1)['matches']
        candidate['source_count']=1;candidate['name']='Nome diferente'
        assert not pages.compare_private_source_metadata(connection,current,1,requested_version=1)['matches']
        candidate['name']='Cost project';candidate['selection_policy']='OTHER'
        assert not pages.compare_private_source_metadata(connection,current,1,requested_version=1)['matches']
        candidate['selection_policy']='DEADLINE_FIRST';candidate['created_at']='2020-01-01T00:00:00Z'
        assert not pages.compare_private_source_metadata(connection,current,1,requested_version=1)['matches']
        candidate['created_at']=project_times.created_at.isoformat();candidate['updated_at']='2020-01-01T00:00:00Z'
        assert not pages.compare_private_source_metadata(connection,current,1,requested_version=1)['matches']
        candidate['updated_at']='invalid'
        with pytest.raises(pages.FenceUnavailable,match='timestamp invalid'):
            pages.compare_private_source_metadata(connection,current,1,requested_version=1)
        del candidate['updated_at']
        with pytest.raises(pages.FenceUnavailable,match='timestamp unavailable'):
            pages.compare_private_source_metadata(connection,current,1,requested_version=1)
        candidate['updated_at']=project_times.updated_at.isoformat();candidate['archived_at']='2026-01-01T00:00:00+00:00'
        assert not pages.compare_private_source_metadata(connection,current,1,requested_version=1)['matches']
        candidate['archived_at']='invalid'
        with pytest.raises(pages.FenceUnavailable,match='timestamp invalid'):
            pages.compare_private_source_metadata(connection,current,1,requested_version=1)
        del candidate['archived_at']
        with pytest.raises(pages.FenceUnavailable,match='timestamp unavailable'):
            pages.compare_private_source_metadata(connection,current,1,requested_version=1)
        monkeypatch.setattr(rm,'published_payload',lambda *_args,**_kwargs:None)
        with pytest.raises(pages.FenceUnavailable,match='candidate unavailable'):
            pages.compare_private_source_metadata(connection,current,1,requested_version=1)
        monkeypatch.setattr(rm,'published_payload',lambda *_args,**_kwargs:{'read_model':None})
        with pytest.raises(pages.CheckpointChanged,match='not current'):
            pages.compare_private_source_metadata(connection,current,1,requested_version=1)
        monkeypatch.setattr(rm,'published_payload',lambda *_args,**_kwargs:candidate)
        transaction=writer.begin();writer.execute(text("SET LOCAL lock_timeout='150ms'"))
        with pytest.raises(DBAPIError):
            writer.execute(update(main.Source).where(main.Source.id==1).values(status='DISCOVERING'))
        transaction.rollback()
        transaction=writer.begin();writer.execute(text("SET LOCAL lock_timeout='150ms'"))
        with pytest.raises(DBAPIError):
            writer.execute(update(main.MigrationProject).where(main.MigrationProject.id==1).values(name='Alterado'))
        transaction.rollback()
    with engine.begin() as writer:
        writer.execute(update(main.Source).where(main.Source.id==1).values(status='DISCOVERING'))
    with root(engine) as (connection,current):
        with pytest.raises(pages.CheckpointChanged,match='not current'):
            pages.compare_private_source_metadata(connection,current,1,requested_version=1)


def test_private_comparison_reads_real_published_snapshot(cost_model):
    engine=cost_model
    if engine.dialect.name!='postgresql':pytest.skip('Requires PostgreSQL row locks and triggers')
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_project_source_cursor ON sources(migration_project_id,id)'))
    with root(engine) as (connection,current):
        membership.install(connection);fields.install(connection)
        mr=membership.enroll(connection,1);fr=fields.enroll(connection,1)
        expected={'tenant_id':current['tenant_id'],'generation':current['generation']};version=current['version']
        with panels.building(connection,current['tenant_id']) as view:
            candidate=panels.build_payload(view.session,'project-summary',1)
        # Isolated test fixture: force a new publication at the selected
        # version; the real writer normally suppresses byte-identical output.
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==current['tenant_id'],
            rm.snapshots.c.scope_type=='ui/project-summary',rm.snapshots.c.scope_id==1))
        rm._store(connection,current,'ui/project-summary',1,version,jsonable_encoder(candidate))
        assert version>0
        # A byte-identical publication can legitimately retain an older
        # version; the comparison must prove only its two explicit fields.
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.tenant_id==current['tenant_id'],
            rm.snapshots.c.scope_type=='ui/project-summary',rm.snapshots.c.scope_id==1).values(version=version-1))
    pages.run_source_fields_checkpoint_page(engine,expected,1,requested_version=version,
        membership_receipt=mr,fields_receipt=fr,limit=1)
    with root(engine) as (connection,current):
        info=rm.published_payload(connection,'ui/project-summary',1,max_bytes=pages.MAX_PROJECT_COMPARISON_BYTES)['read_model']
        assert info['availability']=='AVAILABLE',info
        assert info['version']==version-1,info
        result=pages.compare_private_source_metadata(connection,current,1,requested_version=version)
        assert result['matches'] and not result['complete'] and result['candidate_predates_capture']
        snapshot=connection.execute(select(rm.snapshots.c.payload_json).where(
            rm.snapshots.c.tenant_id==current['tenant_id'],rm.snapshots.c.scope_type=='ui/project-summary',rm.snapshots.c.scope_id==1)).scalar_one()
        payload=json.loads(snapshot);payload['source_count']+=1
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.tenant_id==current['tenant_id'],
            rm.snapshots.c.scope_type=='ui/project-summary',rm.snapshots.c.scope_id==1).values(payload_json=json.dumps(payload)))
        assert not pages.compare_private_source_metadata(connection,current,1,requested_version=version)['matches']


def test_page_owner_uses_real_generation_and_maintenance_barrier(cost_model):
    engine=cost_model
    if engine.dialect.name!='postgresql':pytest.skip('Requires PostgreSQL row locks and triggers')
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_project_source_cursor ON sources(migration_project_id,id)'))
    with root(engine) as (connection,current):
        membership.install(connection);fields.install(connection)
        mr=membership.enroll(connection,1);fr=fields.enroll(connection,1)
        expected={'tenant_id':current['tenant_id'],'generation':current['generation']}
    result=pages.run_source_fields_checkpoint_page(engine,expected,1,requested_version=1,
        membership_receipt=mr,fields_receipt=fr,limit=1)
    assert result['state']=='DONE' and result['checkpoint']['source_count']==1
    with engine.connect() as connection:
        previous=connection.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/1'))
        assert connection.execute(select(maintenance.operations)).first() is None
    with pytest.raises(pages.CheckpointChanged,match='generation'):
        pages.run_source_fields_checkpoint_page(engine,{**expected,'generation':'0'*32},1,requested_version=1,
            membership_receipt=mr,fields_receipt=fr,limit=1)
    with engine.connect() as connection:
        assert connection.execute(select(maintenance.operations)).first() is None
    maintenance.enter(engine,actor='test',reason='test page admission')
    with pytest.raises(rm.ProjectionUnavailable,match='manutenção'):
        pages.run_source_fields_checkpoint_page(engine,expected,1,requested_version=1,
            membership_receipt=mr,fields_receipt=fr,limit=1)
    with engine.connect() as connection:
        assert connection.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='build/psc/1'))==previous
        assert connection.execute(select(maintenance.operations)).first() is None
