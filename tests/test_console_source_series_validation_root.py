"""Actual Root rebuild/cutover preserves paused historical throughput parents."""
import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from app import main,console_read_models as rm,console_source_series_driver as driver,console_source_series_publication as publication
from app import console_source_series_reader as reader
from app import console_source_series_validation as comparison,console_generation_rebuild as rebuild
from app import console_generation_cutover as cutover,console_generation_cleanup as cleanup
from test_console_completion_geometry import report_model,cost_model,pricing_postgres,prepared_geometry,root


def test_real_root_validates_partial_paused_matrix_and_switches_only_after_atomic_proof(report_model,monkeypatch):
    driver.configure(report_model,1)
    for _ in range(1000):
        output=rm.consume(report_model,batch_size=100,budget_seconds=2)
        assert output['processed']+output['inventory_processed']<=100
        with report_model.connect() as connection:state=driver.status(connection,rm.state(connection),1)
        assert state['state']!='BLOCKED',state
        if state['resolution']>=26:break
    else:pytest.fail('Root did not publish the initial partial matrix')
    driver.configure(report_model,1,enable=False)
    # This fixture seeds an already-existing flag to test preservation, not
    # native promotion. The full ORIGINAL admission has its own real Root test.
    with root(report_model) as (connection,current):
        rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(current),route=reader.FAMILY,scope_id=1,
            enabled=True,verified_version=current['version'],verified_at=rm.now()),('tenant_id','route','scope_id'),
            ('enabled','verified_version','verified_at'))
    with Session(report_model) as session:opened=main.source_throughput_samples(1,buckets=24,session=session)
    assert opened['read_model']['availability']=='STALE'
    with report_model.connect() as connection:
        original=rm.state(connection)
        before={row.resolution:row for row in connection.execute(select(driver.parents))}
    assert before and len(before)<337
    requested=rebuild.request(report_model)
    for _ in range(1500):
        output=rm.consume(report_model,batch_size=100,budget_seconds=2)
        assert output['processed']+output['inventory_processed']<=100
        with report_model.connect() as connection:job=dict(rebuild.current(connection))
        assert job['state']!='FAILED',job
        assert not job['candidate_failures'],job
        if job['state']=='READY':break
    else:
        with report_model.connect() as connection:
            checks=list(connection.execute(select(comparison.validation.checks)))
        pytest.fail('Root did not validate the throughput replacement: '+str(checks))
    with report_model.connect() as connection:
        row=connection.execute(select(comparison.validation.checks).where(
            *comparison._check_key(job,1))).mappings().one()
        assert row['status']=='MATCH' and row['active_hash']==row['candidate_hash']
        assert comparison.fence(connection,job) is None
    notify=cutover._notify_resync
    def fail(*_args):raise RuntimeError('LOCAL_TEST_SWITCH_ROLLBACK')
    monkeypatch.setattr(cutover,'_notify_resync',fail)
    with pytest.raises(RuntimeError,match='LOCAL_TEST_SWITCH_ROLLBACK'):
        cutover.promote(report_model,requested['execution_id'],grace_seconds=60)
    with report_model.connect() as connection:
        assert rm.state(connection)['tenant_id']==original['tenant_id']
        assert rebuild.current(connection)['state']=='READY'
        assert connection.execute(select(cleanup.checkpoints)).first() is None
    monkeypatch.setattr(cutover,'_notify_resync',notify)
    cutover.promote(report_model,requested['execution_id'],grace_seconds=60)
    with report_model.connect() as connection:
        current=rm.state(connection)
        assert current['tenant_id']==requested['candidate_tenant']
        carried=driver._row(connection,current,1)
        assert carried['state']=='DISABLED' and not carried['enabled']
        after={row.resolution:row for row in connection.execute(select(driver.parents).where(
            driver.parents.c.tenant_id==current['tenant_id']))}
        assert after.keys()==before.keys()
        for resolution,row in after.items():
            assert row.payload_json==before[resolution].payload_json
            assert row.sampled_at==before[resolution].sampled_at and row.generation!=before[resolution].generation
            body,signed=publication.read_parent(connection,current,1,resolution)
            assert body['source_id']==1 and signed['signature_protocol']==publication.VERSION
            assert signed['published_version']<=current['version'] and signed['signature']!=before[resolution].signature
        assert rm.route_enabled(connection,reader.FAMILY,1,fallback_global=False)
    with Session(report_model) as session:carried_read=main.source_throughput_samples(1,buckets=24,session=session)
    assert carried_read['points']==opened['points']
    assert carried_read['read_model']['availability']=='STALE'
    assert carried_read['read_model']['generation']!=opened['read_model']['generation']
    assert carried_read[reader.FIELD]['generation']!=opened[reader.FIELD]['generation']
