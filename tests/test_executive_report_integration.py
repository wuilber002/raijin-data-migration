"""Combined file over real published points; no mocked producer or cloud calls."""
import csv
import io
from uuid import uuid4
from sqlalchemy import event,select
from app import main,executive_automation_store as legacy,executive_report_store as store
from app import executive_report_worker as worker,executive_exports as exports
from app import executive_summary_automation as preparation,executive_automation as publisher
from app import console_read_models as producer,maintenance
from app.executive_automation_recovery import recover_publication
from test_executive_summary_view import summary_service
from test_maintenance_http import http_runtime
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import settle
from test_executive_report_configurations import reports,automated,service,session,create,queue,cfg,finish,job,CIPHER,URL,Remote
from datetime import timedelta


def test_real_two_project_points_generate_one_file_without_inventory_reads(summary_service):
    engine,_=summary_service
    with main.SessionLocal.begin() as s:
        p=main.MigrationProject(id=8,name='Segundo projeto')
        s.add(main.Source(id=18,name='empty-source',migration_project=p,s3_bucket='empty',destination_bucket='dest-empty',
            aws_region='sa-east-1',status='DISCOVERED',discovery_completed_at=main.utcnow(),discovery_objects_inserted=0))
    with engine.begin() as c:legacy.install(c)
    assert preparation.prepare(engine);settle(engine)
    row=create(engine);queued=queue(engine,row)
    statements=[]
    def guard(_c,_cursor,sql,*_a):
        normalized=' '.join(sql.lower().split());statements.append(normalized)
        assert not any('from '+name+' ' in normalized or 'join '+name+' ' in normalized for name in ('objects','transfer_queue_items','console_read_contributions'))
    event.listen(engine,'before_cursor_execute',guard)
    try:finish(engine)
    finally:event.remove(engine,'before_cursor_execute',guard)
    assert job(engine,queued['id'])['state']=='SUCCEEDED'
    with engine.connect() as c:body=c.scalar(select(store.configs.c.file_body).where(store.configs.c.id==row['id']))
    rows=list(csv.reader(io.StringIO(body.decode('utf-8-sig'))));assert len(rows)==3
    assert [r[0] for r in rows[1:]]==['7','8'] and all(len(r)==16 for r in rows)
    assert rows[1][7]=='2' and rows[1][10]=='1' and rows[2][7]=='0'


def test_guarded_restart_recovery_handles_combined_publisher(reports):
    row=create(reports,par_url=URL);queued=queue(reports,row);finish(reports)
    token=maintenance.admit(reports,publisher.UPLOAD_COMPONENT)
    with publisher.publication_lock(reports):worker._claim(reports,token)
    maintenance.enter(reports,actor='test',reason='owner restarted')
    with reports.begin() as c:
        c.execute(maintenance.control.update().where(maintenance.control.c.id==1).values(state='ERROR_PAUSED'))
        c.execute(maintenance.operations.update().where(maintenance.operations.c.id==token).values(process_id='a'*32,started_at=exports.now()-timedelta(minutes=2)))
        c.execute(store.jobs.update().where(store.jobs.c.id==queued['id']).values(process_id='a'*32))
        execution=c.scalar(select(maintenance.control.c.execution_id))
    for component in maintenance.COMPONENTS:maintenance.admit(reports,component,worker=True)
    args=dict(execution_id=execution,operation_id=token,process_id='a'*32,owner_restarted_at=exports.now()-timedelta(minutes=1))
    assert not recover_publication(reports,**args)['confirmed'] and job(reports,queued['id'])['state']=='UPLOADING'
    assert recover_publication(reports,**args,confirmed=True)['confirmed']
    assert job(reports,queued['id'])['state']=='READY'
    with reports.connect() as c:
        assert c.scalar(select(maintenance.control.c.active)) and c.execute(select(maintenance.operations)).first() is None
