"""Automatic subscribed points use real Root admission, never request builds."""
from datetime import timedelta
import json

import pytest
from sqlalchemy import event,select,update
from sqlalchemy.orm import Session

from app import main,console_read_models as rm, console_source_completion_driver as driver
from app import console_source_completion_watch as watch
from test_console_source_completion_driver import model,report_model,cost_model,pricing_postgres,prepared_geometry,root


def until(engine,monkeypatch,predicate,steps=400,source=1):
    clock=rm.now()
    for tick in range(steps):
        monkeypatch.setattr(rm,'now',lambda tick=tick:clock+timedelta(seconds=tick+1))
        result=rm.consume(engine,batch_size=30,budget_seconds=30)
        assert result['processed']+result['inventory_processed']<=30
        with engine.connect() as connection:
            ctx=rm.state(connection); status=driver.status(connection,ctx,source)
        if predicate(status): return status
    pytest.fail('Subscribed Root job did not finish: '+json.dumps(status,default=str))


def test_explicit_watch_completes_then_waits_on_rediscovery_preserving_last_complete_point(model,monkeypatch):
    before=watch.configure(model,1,enable=True)
    assert before['state']=='DIRTY'
    with model.connect() as connection:
        assert connection.execute(select(driver.jobs)).first() is None
    first=until(model,monkeypatch,lambda row:row['subscription']['state']=='CURRENT')
    old=first['last_generation']
    with model.connect() as connection:
        ctx=rm.state(connection)
        assert driver.document.result(connection,ctx,old)['statistics']['available']
        assert connection.execute(select(watch.dependencies).where(watch.dependencies.c.generation==old,
            watch.dependencies.c.entity_type==watch.MARKER)).first() is not None
        requests=connection.scalar(select(driver.jobs.c.request_version))
    with Session(model) as session:
        session.execute(update(main.Source).where(main.Source.id==1).values(status='DISCOVERING'))
        session.commit()
    waiting=until(model,monkeypatch,lambda row:row['subscription']['state']=='WAITING')
    assert waiting['last_generation']==old
    with model.connect() as connection:
        assert connection.scalar(select(driver.jobs.c.request_version))==requests
        assert driver.document.result(connection,rm.state(connection),old)['statistics']['available']
    driver.request(model,1)  # Explicit private partial report, not enrollment or a GET.
    with model.connect() as connection:
        from app import console_source_completion_publication as publication
        published_before=list(connection.execute(select(rm.snapshots).where(rm.snapshots.c.scope_type==publication.SCOPE)))
    partial=until(model,monkeypatch,lambda row:row['state']=='IDLE' and row['last_generation']!=old
        and row['subscription']['state']=='WAITING')
    assert partial['subscription']['last_generation']==old
    with model.connect() as connection:
        ctx=rm.state(connection)
        assert list(connection.execute(select(rm.snapshots).where(rm.snapshots.c.scope_type==publication.SCOPE)))==published_before
        assert not driver.document.result(connection,ctx,partial['last_generation'])['statistics']['available']
        assert driver.document.result(connection,ctx,old)['statistics']['available']
        assert connection.execute(select(driver.retention.retired).where(driver.retention.retired.c.generation==old)).first() is None
    # Returning to a complete applied source starts one coalesced new point.
    with Session(model) as session:
        session.execute(update(main.Source).where(main.Source.id==1).values(status='DISCOVERED'))
        session.commit()
    last=until(model,monkeypatch,lambda row:row['subscription']['state']=='CURRENT' and row['last_generation']!=old)
    assert last['subscription']['last_revision']==last['subscription']['desired_revision']
    with model.connect() as connection:
        assert connection.execute(select(driver.retention.retired).where(driver.retention.retired.c.generation==old)).first() is not None
    assert watch.configure(model,1,enable=False)['state']=='DISABLED'
    with Session(model) as session:
        session.execute(update(main.Source).where(main.Source.id==1).values(completion_estimated_transfer_seconds=123.))
        session.commit()
    disabled=until(model,monkeypatch,lambda row:row['subscription']['state']=='DISABLED')
    assert disabled['last_generation']==last['last_generation']


def test_automatic_queued_job_rechecks_completion_before_capturing_history(model,monkeypatch):
    watch.configure(model,1,enable=True)
    queued=until(model,monkeypatch,lambda row:row['state']=='WORKING' and row.get('phase')=='QUEUED')
    assert queued['generation'] is None
    with Session(model) as session:
        session.execute(update(main.Source).where(main.Source.id==1).values(status='DISCOVERING'))
        session.commit()
    waiting=until(model,monkeypatch,lambda row:row['subscription']['state']=='WAITING')
    assert waiting['state']=='CANCELLED' and waiting['generation'] is None
    with model.connect() as connection:
        assert connection.execute(select(driver.builds.jobs)).first() is None
        assert connection.execute(select(watch.dependencies)).first() is None


def test_only_actual_capturing_dependency_lookups_enroll_interest_and_sealed_gets_never_write(model,monkeypatch):
    watch.configure(model,1,enable=True)
    started=until(model,monkeypatch,lambda row:row.get('generation') is not None)
    generation=started['generation']
    with root(model) as (connection,ctx):
        assert driver.builds.contexts.lookup(connection,ctx,generation,'objects',[99999])=={99999:None}
        assert connection.execute(select(watch.dependencies).where(watch.dependencies.c.generation==generation,
            watch.dependencies.c.entity_type=='objects',watch.dependencies.c.entity_id==99999)).first() is not None
    complete=until(model,monkeypatch,lambda row:row['subscription']['state']=='CURRENT')
    statements=[]
    def capture(_c,_cu,sql,*_a): statements.append(' '.join(sql.lower().split()))
    event.listen(model,'before_cursor_execute',capture)
    try:
        with root(model) as (connection,ctx):
            doc=driver.document.result(connection,ctx,complete['last_generation'])
            assert doc['statistics']['available']
            assert driver.builds.contexts.lookup(connection,ctx,complete['last_generation'],'sources',[1])[1] is not None
    finally: event.remove(model,'before_cursor_execute',capture)
    # root() itself takes a local advisory lock, but reads cannot enroll, dirty,
    # normalize, refresh, rebuild or repair any persisted point.
    assert not any(sql.startswith(('insert ','update ','delete ')) for sql in statements)


def test_verified_source_without_waves_waits_after_one_unavailable_point_instead_of_rebuilding_forever(model,monkeypatch):
    from test_console_read_models import settle
    with Session(model) as session:
        session.add(main.Source(id=2,name='No waves',s3_bucket='no-waves',destination_bucket='dest',
            aws_connection_id=1,aws_region='sa-east-1',migration_project_id=1,status='DISCOVERED'))
        session.flush()
        session.add(main.ObjectRecord(id=9999,source_id=2,object_key='one-verified',size_bytes=1,
            storage_class='STANDARD',is_current_revision=True,state='VERIFIED',delivery_integrity_status='OCI_ACCEPTED'))
        session.commit()
    settle(model)
    watch.configure(model,2,enable=True)
    finished=until(model,monkeypatch,lambda row:row['state']=='IDLE' and row['subscription']['state']=='WAITING',source=2)
    assert finished['subscription']['last_generation'] is None
    with model.connect() as connection:
        assert driver.document.result(connection,rm.state(connection),finished['last_generation'])['statistics']==dict(
            available=False,reason=driver.document.NO_WAVES)
    for _ in range(5):
        result=rm.consume(model,batch_size=30,budget_seconds=30)
        assert result['source_completion_processed']==0
    with model.connect() as connection:
        assert driver.status(connection,rm.state(connection),2)['request_version']==1
