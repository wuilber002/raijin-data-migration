"""Producer acceptance for the executive CSV consumer; no scheduler or cloud.

Exercise the public promoted summary, common serializer and legacy redirect.
The automation must consume these integers/identity/reference fields rather
than rediscovering objects or trusting presentation percentages as inputs.
"""
from datetime import datetime,timedelta,timezone
import re

import pytest
from fastapi import HTTPException
from sqlalchemy import event,select,update

from app import main,console_read_models as rm,executive_summary_csv as executive_csv
from app import executive_export_policy
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_cost_pricing_reads_postgres import pricing_postgres


AT=datetime(2026,12,7,9,10,11,999999,tzinfo=timezone(timedelta(hours=5,minutes=30)))
LARGE=2**53+7
ADOPTED=5*1000**4


@pytest.fixture(params=['fixture','pipeline_postgres'])
def executive(request):
    engine,factory,_project,_source=request.getfixturevalue(request.param)
    with engine.begin() as c:
        executive_export_policy.install(c)
    with factory() as session:
        connection=main.AwsConnection(id=27,label='executive-dummy',secret_ocid='never-read',
            aws_account_id='001234567890',default_region='sa-east-1',control_bucket='dummy')
        project=main.MigrationProject(name='Executive consumer acceptance')
        session.add_all([connection,project]);session.flush()
        sources=[main.Source(name=name,s3_bucket='bucket-'+str(n),aws_region='sa-east-1',
            destination_bucket='dest-'+str(n),migration_project_id=project.id,aws_connection_id=connection.id,
            status='DISCOVERED',discovery_completed_at=AT.astimezone(timezone.utc),discovery_generation=1)
            for n,name in enumerate(('02-copied','01-empty','03-adopted'))]
        session.add_all(sources);session.flush()
        records=[main.ObjectRecord(source_id=sources[0].id,object_key=key,size_bytes=size,storage_class=tier,
            state=state,transferred_at=stamp.astimezone(timezone.utc) if stamp else None) for key,size,tier,state,stamp in (
                ('copied',LARGE,'GLACIER','TRANSFERRED',AT),
                ('verified',1,'GLACIER','VERIFIED',AT-timedelta(hours=1)),
                ('adopted',ADOPTED,'STANDARD','PRESENT_IN_DESTINATION',None),
                ('pending',13,'DEEP_ARCHIVE','DISCOVERED',None))]
        records.append(main.ObjectRecord(source_id=sources[2].id,object_key='already-there',size_bytes=17,
            storage_class='STANDARD',state='PRESENT_IN_DESTINATION'))
        session.add_all(records);session.commit()
        ids=[s.id for s in sources];objects=[r.id for r in records];project_id=project.id
    settle(engine)
    assert rm.promote_executive(engine,project_id)['matches']
    return engine,factory,project_id,ids,objects


def summary(executive):
    _engine,factory,project,_sources,_objects=executive
    with factory() as session:return main.migration_project_executive_summary(project,session=session)


def check_shared_executive_contract_supplies_every_csv_input_exactly_without_inventory_reads(executive):
    engine,factory,project,ids,_objects=executive
    expected=summary(executive)
    rows={r['source_id']:r for r in expected['sources']}
    copied,empty,adopted=(rows[i] for i in ids)
    assert [r['source_id'] for r in expected['sources']]==[ids[1],ids[0],ids[2]]
    assert expected['inventory_available'] is True
    assert expected['total_files']==5 and expected['total_oci_files']==4
    assert expected['total_size_bytes']==LARGE+ADOPTED+31
    assert expected['total_oci_size_bytes']==LARGE+ADOPTED+18
    assert type(copied['aws']['bucket_size_bytes']) is int and copied['aws']['bucket_size_bytes']==LARGE+ADOPTED+14
    assert copied['oci']['bucket_size_bytes']==LARGE+ADOPTED+1
    assert copied['aws']['account_id']=='001234567890'
    assert copied['aws']['region']=='sa-east-1' and copied['aws']['bucket_name']=='bucket-0'
    assert copied['aws']['bucket_tier']=='DEEP_ARCHIVE / GLACIER / STANDARD'
    assert type(copied['source_last_transfer_unix_timestamp']) is int
    assert copied['source_last_transfer_unix_timestamp']==int(AT.timestamp())
    assert empty['aws']['bucket_files']==empty['aws']['bucket_size_bytes']==empty['oci']['bucket_files']==empty['oci']['bucket_size_bytes']==0
    assert empty['inventory_status']=='COMPLETE' and empty['source_last_transfer_unix_timestamp'] is None
    assert adopted['aws']['bucket_files']==adopted['oci']['bucket_files']==1
    assert adopted['aws']['bucket_size_bytes']==adopted['oci']['bucket_size_bytes']==17
    assert adopted['source_last_transfer_unix_timestamp'] is None
    for row in expected['sources']:
        assert row['inventory_generation'] and row['inventory_completed_at']
        assert row['partial_inventory']['awaiting_publication'] is False
        assert row['partial_inventory']['is_rediscovery'] is False
    point=expected['read_model']
    assert point['contract_version']==rm.CONTRACT_VERSION and point['generation'] and point['version']>0 and point['computed_at']
    assert point['availability']=='AVAILABLE'
    statements=[]
    with engine.connect() as c:
        transaction=c.begin()
        if c.dialect.name=='postgresql':c.exec_driver_sql('SET TRANSACTION READ ONLY')
        def guard(_c,_cursor,sql,*_args):
            sql=' '.join(sql.lower().split());statements.append(sql)
            # Optional raw-capture metadata is probed inside a savepoint so
            # an incompatible receipt cannot poison this READ ONLY txn.
            # Transaction framing is not DML/preparation; keep every other
            # statement disallowed, including arbitrary PRAGMAs and DDL.
            assert sql.startswith('select ') or sql in {
                "set local lock_timeout='250ms'", "set local statement_timeout='2s'"} or re.fullmatch(
                    r'(?:savepoint|release savepoint|rollback to savepoint) sa_savepoint_\d+',sql)
            assert not any('from '+name+' ' in sql or 'join '+name+' ' in sql for name in (
                'objects','transfer_queue_items','transfer_lane_segments','console_read_contributions',
                'console_read_cells','console_read_ledger','aws_connections'))
        event.listen(c,'before_cursor_execute',guard)
        try:
            with main.Session(bind=c,join_transaction_mode='rollback_only') as session:
                actual=main.migration_project_executive_summary(project,session=session)
                current_csv=main.export_migration_project_executive_summary(project,session=session)
                future_artifact=executive_csv.render(actual)
            assert actual==expected and current_csv.status_code==303
            assert future_artifact.rows==3 and future_artifact.generation==actual['read_model']['generation']
            assert future_artifact.version==actual['read_model']['version']
            assert future_artifact.body==executive_csv.render(expected).body
            assert transaction.is_active
        finally:event.remove(c,'before_cursor_execute',guard);transaction.rollback()
    assert statements


def check_stale_missing_and_wrong_generation_never_generate_fake_current_executive_data(executive):
    engine,_factory,project,_sources,_objects=executive
    original=summary(executive)
    with engine.begin() as c:c.execute(update(rm.control).where(rm.control.c.id==1).values(state='SUSPENDED'))
    stale=summary(executive)
    assert stale['sources']==original['sources'] and stale['read_model']['availability']=='STALE'
    assert stale['read_model']['generation']==original['read_model']['generation']
    assert stale['read_model']['version']==original['read_model']['version']
    assert 'SUSPENDED' in stale['read_model']['reason_codes']
    with engine.begin() as c:
        c.execute(update(rm.control).where(rm.control.c.id==1).values(state='SHADOW'))
        condition=(rm.snapshots.c.scope_type=='executive')&(rm.snapshots.c.scope_id==project)
        before=dict(c.execute(select(rm.snapshots).where(condition)).mappings().one())
    for field,value in (('generation','f'*32),('contract_version',999),('payload_json','not json')):
        with engine.begin() as c:c.execute(update(rm.snapshots).where(condition).values(**{field:value}))
        with pytest.raises(HTTPException) as failure:summary(executive)
        assert failure.value.status_code==503
        with engine.begin() as c:c.execute(update(rm.snapshots).where(condition).values(**{field:before[field]}))
    with engine.begin() as c:c.execute(rm.snapshots.delete().where(condition))
    preparing=summary(executive)
    assert preparing['state']=='PREPARING'
    assert preparing['read_model']['availability']=='PREPARING'
    assert 'total_files' not in preparing and 'total_oci_size_bytes' not in preparing


def check_rediscovery_and_reprocessing_keep_last_complete_denominator_and_copy_evidence(executive):
    engine,factory,_project,ids,objects=executive
    before=summary(executive)
    with factory() as session:
        source=session.get(main.Source,ids[0]);source.status='DISCOVERING';source.discovery_completed_at=None
        source.discovery_requested_at=AT+timedelta(days=1)
        copied=session.get(main.ObjectRecord,objects[0]);copied.state='DISCOVERED';copied.transferred_at=None
        session.add(main.ObjectRecord(source_id=ids[0],object_key='new-discovery-object',size_bytes=777,
            storage_class='STANDARD',state='DISCOVERED'))
        session.commit()
    settle(engine)
    during=summary(executive)
    row=next(r for r in during['sources'] if r['source_id']==ids[0])
    assert during['total_size_bytes'] is None and during['coverage']['state']=='PARTIAL'
    assert row['inventory_generation'] is None and row['summary']['state']=='PREPARING'
    assert row['source_last_transfer_unix_timestamp'] is None
    assert row['oci']['bucket_size_bytes'] is None
    last=row['last_complete_inventory']
    assert last['generation']==next(r for r in before['sources'] if r['source_id']==ids[0])['inventory_generation']
    assert last['source_last_transfer_unix_timestamp']==int(AT.timestamp())
    assert last['oci_bytes']==ADOPTED+1
    # A retained, dated generation remains accessible but is not current.
    assert row['inventory_status']=='UNKNOWN'


def check_unknown_inventory_is_not_an_empty_row_or_a_downloadable_zero_csv(executive):
    engine,factory,project,_sources,_objects=executive
    with factory() as session:
        unknown=main.Source(name='00-not-discovered',s3_bucket='unknown',aws_region='sa-east-1',
            destination_bucket='unknown',migration_project_id=project,status='NEW')
        session.add(unknown);session.commit();identity=unknown.id
    settle(engine)
    data=summary(executive)
    row=next(r for r in data['sources'] if r['source_id']==identity)
    assert data['inventory_available'] is False and data['total_size_bytes'] is None
    assert row['inventory_status']=='UNKNOWN'
    assert row['aws']['bucket_files'] is None and row['aws']['bucket_size_bytes'] is None
    assert row['oci']['bucket_files'] is None and row['oci']['bucket_size_bytes'] is None
    assert row['source_last_transfer_unix_timestamp'] is None
    artifact=executive_csv.render(data)
    assert artifact.rows==data['source_count'] and b'PREPARING' in artifact.body
    with factory() as session:
        assert main.export_migration_project_executive_summary(project,session=session).status_code==303


def test_executive_consumer_acceptance_flow(executive):
    # One setup per backend: all four states are consecutive points of the
    # SAME project, rather than recreating the full schema for every assert.
    checks=(check_shared_executive_contract_supplies_every_csv_input_exactly_without_inventory_reads,
        check_rediscovery_and_reprocessing_keep_last_complete_denominator_and_copy_evidence,
        check_unknown_inventory_is_not_an_empty_row_or_a_downloadable_zero_csv,
        check_stale_missing_and_wrong_generation_never_generate_fake_current_executive_data)
    for check in checks:
        check(executive)
