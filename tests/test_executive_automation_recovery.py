"""A crashed publisher needs attested owner death, never a heartbeat timeout."""
from datetime import timedelta
from uuid import uuid4
import pytest
from sqlalchemy import select
from app import maintenance, executive_automation as automation
from app import executive_automation_store as store, executive_exports as exports
from app.executive_automation_recovery import recover_publication
from test_executive_automation import automated, service, session, attach, ready, item


def crashed(engine):
    attach(engine);ready(engine)
    token=maintenance.admit(engine,automation.UPLOAD_COMPONENT)
    with automation.publication_lock(engine): automation._claim(engine,token)
    maintenance.enter(engine,actor='test',reason='owner crashed')
    with engine.begin() as c:
        c.execute(maintenance.control.update().where(maintenance.control.c.id==1).values(state='ERROR_PAUSED'))
        c.execute(maintenance.operations.update().where(maintenance.operations.c.id==token).values(
            process_id='a'*32,started_at=exports.now()-timedelta(minutes=2)))
        c.execute(store.work.update().where(store.work.c.project_id==7).values(process_id='a'*32))
        execution=c.scalar(select(maintenance.control.c.execution_id))
    for role in maintenance.COMPONENTS:maintenance.admit(engine,role,worker=True)
    return dict(execution_id=execution,operation_id=token,process_id='a'*32,
        owner_restarted_at=exports.now()-timedelta(minutes=1))


def test_preview_and_confirm_keep_maintenance_and_require_head_reconciliation(automated):
    engine=automated;args=crashed(engine)
    preview=recover_publication(engine,**args)
    assert not preview['confirmed'] and item(engine)['state']=='UPLOADING'
    assert recover_publication(engine,**args,confirmed=True)['confirmed']
    assert item(engine)['state']=='PENDING'
    with engine.connect() as c:
        assert c.scalar(select(maintenance.control.c.active))
        assert c.execute(select(maintenance.operations)).first() is None
        assert c.execute(select(exports.jobs)).first() is None


@pytest.mark.parametrize('field,value',[('execution_id','b'*32),('process_id','b'*32),
    ('owner_restarted_at',None),('operation_id','b'*32)])
def test_mismatched_evidence_cannot_clear_operation(automated,field,value):
    engine=automated;args=crashed(engine);args[field]=value
    with pytest.raises(maintenance.MaintenanceActive):recover_publication(engine,**args,confirmed=True)
    assert item(engine)['state']=='UPLOADING'


def test_live_publisher_lock_prevents_recovery_even_with_attestation(automated):
    engine=automated;args=crashed(engine)
    with automation.publication_lock(engine):
        with pytest.raises(maintenance.MaintenanceActive):recover_publication(engine,**args,confirmed=True)
    assert item(engine)['state']=='UPLOADING'
