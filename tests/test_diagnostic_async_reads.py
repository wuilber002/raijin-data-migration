"""The bundle exposes fixed global read metadata, never inventory or bodies."""
from datetime import datetime, timezone

from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import Session

from app import console_read_facts as facts, console_read_models as models, diagnostic_async_reads as diagnostic
from app.diagnostic_collection import Collector
from test_cost_pricing_reads_postgres import pricing_postgres


def test_missing_control_is_reported_without_inventing_route_state():
    engine=create_engine('sqlite+pysqlite:///:memory:')
    models.control.create(engine)
    with Session(engine) as session:
        assert diagnostic.snapshot(session)=={'available':False,'reason':'READ_MODEL_CONTROL_UNAVAILABLE'}
    engine.dispose()


def test_global_metadata_is_bounded_readonly_and_does_not_expose_payloads(monkeypatch):
    engine=create_engine('sqlite+pysqlite:///:memory:')
    for table in (models.control,models.routes,models.snapshots,facts.panel_jobs):table.create(engine)
    now=datetime(2026,12,19,0,0,tzinfo=timezone.utc)
    monkeypatch.setattr(models,'now',lambda: now.replace(second=27))
    with engine.begin() as c:
        c.execute(models.control.insert().values(id=1,tenant_id='physical',capture_tenant_id='logical',
            capture_enabled=True,baseline_complete=True,state='SHADOW',generation='a'*32,version=20,
            updated_at=now,last_error_code='STATEMENT_CANCELED',consecutive_failures=0))
        c.execute(models.routes.insert(),[
            dict(tenant_id='logical',route='operations',scope_id=0,enabled=True,verified_version=17,verified_at=now),
            dict(tenant_id='physical',route='operations',scope_id=0,enabled=False,verified_version=1,verified_at=now),
            dict(tenant_id='logical',route='transfer-queue',scope_id=0,enabled=False,verified_version=9,verified_at=now),
            dict(tenant_id='logical',route='deep-audits',scope_id=7,enabled=True,verified_version=18,verified_at=now),
            dict(tenant_id='logical',route='unrelated',scope_id=0,enabled=True,verified_version=18,verified_at=now)])
        c.execute(models.snapshots.insert(),[
            dict(tenant_id='physical',scope_type='ui/operations',scope_id=0,contract_version=models.CONTRACT_VERSION,
                generation='a'*32,version=19,computed_at=now,payload_json='secret snapshot contents'),
            dict(tenant_id='physical',scope_type='ui/transfer-queue',scope_id=0,contract_version=999,
                generation='b'*32,version=3,computed_at=now,payload_json='other secret'),
            dict(tenant_id='physical',scope_type='ui/deep-audits',scope_id=7,contract_version=models.CONTRACT_VERSION,
                generation='a'*32,version=19,computed_at=now,payload_json='scoped secret')])
        c.execute(facts.panel_jobs.insert(),[
            dict(tenant_id='physical',family='operations',scope_id=0,queued_at=now,due_at=now,attempts=2,
                error_code='MEMBERSHIP_PENDING',requested_version=20),
            dict(tenant_id='physical',family='transfer-queue',scope_id=0,queued_at=now,due_at=now,attempts=1,
                error_code='sensitive unrecognised text',requested_version=20),
            dict(tenant_id='physical',family='deep-audits',scope_id=7,queued_at=now,due_at=now,attempts=1,
                error_code=None,requested_version=20)])
    statements=[]
    def trace(_connection,_cursor,statement,*_args):statements.append(statement.lower())
    event.listen(engine,'before_cursor_execute',trace)
    try:
        with Session(engine) as session: result=diagnostic.snapshot(session)
    finally:event.remove(engine,'before_cursor_execute',trace)
    assert result['available'] and result['control']['last_error_code']=='STATEMENT_CANCELED'
    panels={row['family']:row for row in result['panels']}
    assert tuple(panels)==diagnostic.FAMILIES
    operations=panels['operations']
    assert operations['route_policy']=='ON' and operations['route_verified_version']==17
    assert operations['snapshot_present'] and operations['snapshot_version']==19
    assert operations['pending_seconds']==27
    assert panels['deep-audits']['pending_seconds'] is None
    assert operations['snapshot_generation_matches'] and operations['snapshot_contract_matches']
    assert operations['pending_job']['error_code']=='MEMBERSHIP_PENDING'
    queue=panels['transfer-queue']
    assert queue['route_policy']=='OFF' and not queue['snapshot_generation_matches'] and not queue['snapshot_contract_matches']
    assert queue['pending_job']['error_code']=='OTHER'
    assert panels['deep-audits']['route_policy']=='UNSET' and not panels['deep-audits']['snapshot_present']
    assert panels['deep-audits']['pending_job'] is None
    assert 'secret' not in str(result).lower() and 'physical' not in str(result) and 'logical' not in str(result)
    assert not result['project_panels']['truncated']
    project, = result['project_panels']['items']
    assert (project['project_id'],project['family'],project['pending_seconds'])==(7,'deep-audits',27)
    assert project['snapshot_version']==19 and project['requested_version']==20
    assert result['monitor_route_policy']=='UNSET'
    assert result['project_route_overrides']==dict(truncated=False,items=[
        dict(project_id=7,family='deep-audits',policy='ON')])
    assert len(statements)==7 and all(sql.lstrip().startswith('select') for sql in statements)
    assert not any('payload_json' in sql or ' from objects' in sql for sql in statements)
    assert all('limit' in sql for sql in statements[1:])
    engine.dispose()


def test_diagnostic_preserves_explicit_monitor_opt_outs_and_flags_truncated_overrides():
    engine=create_engine('sqlite+pysqlite:///:memory:')
    for table in (models.control,models.routes,models.snapshots,facts.panel_jobs):table.create(engine)
    now=models.now()
    with engine.begin() as c:
        c.execute(models.control.insert().values(id=1,tenant_id='physical',capture_tenant_id='logical',
            capture_enabled=True,baseline_complete=True,state='SHADOW',generation='a'*32,version=20,updated_at=now))
        c.execute(models.routes.insert(),[
            dict(tenant_id='logical',route='restore-monitor',scope_id=i,enabled=False,
                 verified_version=0,verified_at=now) for i in range(302)])
    with Session(engine) as session:
        report=diagnostic.snapshot(session)
    assert report['monitor_route_policy']=='OFF'
    assert report['project_route_overrides']['truncated'] is True
    assert report['project_route_overrides']['items']==[
        dict(project_id=i,family='restore-monitor',policy='OFF') for i in range(1,301)]
    engine.dispose()


def test_postgres_locked_metadata_does_not_block_other_diagnostic_evidence(pricing_postgres):
    engine=pricing_postgres
    for table in (models.control,models.routes,models.snapshots,facts.panel_jobs):table.create(engine)
    now=datetime(2026,12,19,0,0,tzinfo=timezone.utc)
    with engine.begin() as c:
        c.execute(models.control.insert().values(id=1,tenant_id='physical',capture_enabled=True,
            baseline_complete=True,state='SHADOW',generation='a'*32,version=20,updated_at=now))
    with engine.connect() as blocker:
        transaction=blocker.begin()
        blocker.execute(text('LOCK TABLE console_read_routes IN ACCESS EXCLUSIVE MODE'))
        with Session(engine) as session:
            collector=Collector(session)
            result=collector.get('async-read-metadata.json',lambda:diagnostic.snapshot(session))
            assert not result['available'] and result['reason']=='DIAGNOSTIC_DATASET_UNAVAILABLE'
            assert collector.get('next.json',lambda:{'answer':session.scalar(text('SELECT 42'))})=={'answer':42}
        transaction.rollback()
    with Session(engine) as session:
        collector=Collector(session)
        result=collector.get('async-read-metadata.json',lambda:diagnostic.snapshot(session))
        assert result['available'] and all(row['route_policy']=='UNSET' for row in result['panels'])
