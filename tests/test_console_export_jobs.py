"""Private lifecycle with synthetic frozen inputs, not native Root admission.

No schema/runtime enrollment or HTTP endpoint is exercised/implied here. The
test verifier owns its explicit immutable fixture and refuses incomplete EOF.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime,timedelta,timezone
import hashlib
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine,event,select,update,delete

from app import console_export_jobs as jobs,console_export_store as files
from test_cost_pricing_reads_postgres import pricing_postgres

KEY='b'*64
KEY_GENERATION='c'*32
AT=datetime(2026,12,5,18,tzinfo=timezone.utc)


@pytest.fixture(params=['sqlite','postgresql'])
def fixture(request,tmp_path,monkeypatch):
    engine=(create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite'
            else request.getfixturevalue('pricing_postgres'))
    jobs.metadata.create_all(engine)
    monkeypatch.setattr(jobs,'now',lambda:AT)
    store=files.Store(tmp_path/'generated');store.initialize()
    arguments=dict(tenant='fixture-tenant',owner=7,kind='source-report',scope=11,
        request_key=uuid4().hex,byte_limit=1024**2,retention_seconds=3600)
    with engine.begin() as connection:row=jobs.request(connection,**arguments)
    store.create_job(row['job_id'])
    bodies=(b'"id","name"\r\n"1","first"\r\n',b'"2","second"\r\n')
    point=dict(protocol=1,tenant_id=arguments['tenant'],kind=arguments['kind'],scope_id=arguments['scope'],
        root_namespace='physical-point-namespace',root_generation='d'*32,root_version=17,input_id='e'*32,
        input_sha256=hashlib.sha256(b''.join(bodies)).hexdigest(),sampled_at=AT.isoformat(),rows=2)
    def verifier(_connection,candidate,checkpoint,*,complete):
        return candidate==point and (not complete or checkpoint=={'row':2})
    value=SimpleNamespace(engine=engine,store=store,row=row,arguments=arguments,point=point,
        verifier=verifier,bodies=bodies,backend=request.param)
    yield value
    if request.param=='sqlite':engine.dispose()


def acquired(fixture):
    with fixture.engine.begin() as connection:
        lease=jobs.claim(connection,fixture.row['job_id'])
        return jobs.bind_point(connection,lease,fixture.point,verifier=fixture.verifier)


def part(ordinal,body):return files.Part(ordinal,len(body),hashlib.sha256(body).hexdigest())


def ready(fixture):
    lease=acquired(fixture)
    for ordinal,body in enumerate(fixture.bodies):
        with fixture.engine.begin() as connection:
            lease=jobs.plan_part(connection,lease,part(ordinal,body),{'row':ordinal+1})
        with fixture.engine.begin() as connection:
            lease=jobs.commit_part(connection,lease,fixture.store,body,verifier=fixture.verifier)
    with fixture.engine.begin() as connection:
        return jobs.finish(connection,lease,verifier=fixture.verifier,signing_key=KEY,signing_generation=KEY_GENERATION)


def test_request_idempotency_is_per_owner_and_all_parameters_are_frozen(fixture):
    with fixture.engine.begin() as connection:
        same=jobs.request(connection,**fixture.arguments)
        assert same==fixture.row
        other=jobs.request(connection,**dict(fixture.arguments,owner=8))
        assert other['job_id']!=same['job_id']
    for changes in (dict(scope=12),dict(kind='source-inventory'),dict(byte_limit=999),dict(retention_seconds=60)):
        with fixture.engine.begin() as connection:
            with pytest.raises(jobs.Unavailable,match='REQUEST_CONFLICT'):
                jobs.request(connection,**dict(fixture.arguments,**changes))
    with fixture.engine.connect() as connection:
        assert jobs.get(connection,fixture.row['job_id'],tenant='other-tenant',owner=7) is None
        assert jobs.get(connection,fixture.row['job_id'],tenant='fixture-tenant',owner=8) is None


def test_pending_job_can_bind_new_physical_namespace_without_changing_logical_owner(fixture):
    fixture.point.update(root_namespace='rebuilt-physical-namespace',root_generation='f'*32,root_version=21)
    row=ready(fixture)
    assert row['tenant_id']=='fixture-tenant'
    assert row['point']['root_namespace']=='rebuilt-physical-namespace'
    changed=dict(row)
    point=json.loads(row['point_json']);point['root_namespace']='different-namespace'
    changed['point_json']=jobs._point(row,point)
    with pytest.raises(jobs.Unavailable,match='INTEGRITY'):
        jobs.verify_ready(changed,signing_key=KEY,signing_generation=KEY_GENERATION)


def test_status_is_readonly_metadata_without_filesystem_or_input_queries(fixture):
    statements=[]
    def record(_c,_cu,sql,*_a):statements.append(sql.strip().lower())
    with fixture.engine.connect() as connection:
        transaction=connection.begin()
        if fixture.backend=='postgresql':connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        else:connection.exec_driver_sql('PRAGMA query_only=ON')
        event.listen(connection,'before_cursor_execute',record)
        assert jobs.get(connection,fixture.row['job_id'],tenant='fixture-tenant',owner=7)['state']=='PREPARING'
        event.remove(connection,'before_cursor_execute',record)
        if fixture.backend=='sqlite':connection.exec_driver_sql('PRAGMA query_only=OFF')
        transaction.rollback()
    assert len(statements)==2 and all(sql.startswith('select ') for sql in statements)
    assert all('console_export_jobs' in sql for sql in statements)


def test_coordinator_finishes_and_streams_only_synthetic_frozen_bytes_without_open_tx_across_yield(fixture):
    row=ready(fixture)
    assert row['state']=='READY' and row['lease_token'] is None
    assert jobs._time(row['completed_at'])==AT and jobs._time(row['updated_at'])==AT
    assert row['point']==fixture.point and row['size_bytes']==sum(map(len,fixture.bodies))
    assert jobs.verify_ready(row,signing_key=KEY,signing_generation=KEY_GENERATION)
    checked_out=set()
    def out(_db,record,_proxy):checked_out.add(id(record))
    def inside(_db,record):checked_out.discard(id(record))
    event.listen(fixture.engine,'checkout',out);event.listen(fixture.engine,'checkin',inside)
    try:
        stream=jobs.output(fixture.engine,fixture.store,row,signing_key=KEY,signing_generation=KEY_GENERATION)
        assert next(stream)==fixture.bodies[0]
        assert not checked_out
        assert next(stream)==fixture.bodies[1]
        assert not checked_out
        with pytest.raises(StopIteration):next(stream)
    finally:
        event.remove(fixture.engine,'checkout',out);event.remove(fixture.engine,'checkin',inside)


def test_same_transaction_cannot_publish_an_uncommitted_intent(fixture):
    lease=acquired(fixture);body=fixture.bodies[0]
    with fixture.engine.begin() as connection:
        planned=jobs.plan_part(connection,lease,part(0,body),{'row':1})
        with pytest.raises(jobs.Unavailable,match='PLAN_NOT_COMMITTED'):
            jobs.commit_part(connection,planned,fixture.store,body,verifier=fixture.verifier)
        assert list((fixture.store.root/lease.job_id).glob('*.part'))==[]
    with fixture.engine.begin() as connection:
        jobs.commit_part(connection,planned,fixture.store,body,verifier=fixture.verifier)


def test_committed_intent_survives_rollback_after_file_publication_and_resumes_without_rewrite(fixture):
    lease=acquired(fixture);body=fixture.bodies[0]
    with fixture.engine.begin() as connection:lease=jobs.plan_part(connection,lease,part(0,body),{'row':1})
    with pytest.raises(RuntimeError,match='interrupt after fsync'):
        with fixture.engine.begin() as connection:
            jobs.commit_part(connection,lease,fixture.store,body,verifier=fixture.verifier)
            raise RuntimeError('interrupt after fsync')
    filename=fixture.store.root/lease.job_id/(f'{0:020d}.part');before=filename.stat()
    with fixture.engine.connect() as connection:
        assert connection.scalar(select(jobs.parts.c.state))=='PLANNED'
        assert jobs.get(connection,lease.job_id,tenant='fixture-tenant',owner=7)['next_part']==0
    with fixture.engine.begin() as connection:
        after=jobs.commit_part(connection,lease,fixture.store,body,verifier=fixture.verifier)
    assert after.revision==lease.revision+1
    assert (before.st_ino,before.st_mtime_ns)==(filename.stat().st_ino,filename.stat().st_mtime_ns)


def test_different_replay_or_checkpoint_never_replaces_committed_plan(fixture):
    lease=acquired(fixture);body=fixture.bodies[0]
    with fixture.engine.begin() as connection:lease=jobs.plan_part(connection,lease,part(0,body),{'row':1})
    with fixture.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable,match='REPLAY_CONFLICT'):
            jobs.commit_part(connection,lease,fixture.store,b'changed',verifier=fixture.verifier)
        with pytest.raises(jobs.Unavailable,match='PLAN_CONFLICT'):
            jobs.plan_part(connection,lease,part(0,body),{'row':99})
    assert list((fixture.store.root/lease.job_id).glob('*.part'))==[]


@pytest.mark.parametrize('change',[dict(scope_id=99),dict(tenant_id='other'),dict(protocol=True),
    dict(protocol=2),dict(input_sha256='f'),dict(sampled_at='2026-12-05'),dict(rows=True)])
def test_wrong_or_future_point_cannot_bind(fixture,change):
    with fixture.engine.begin() as connection:lease=jobs.claim(connection,fixture.row['job_id'])
    with fixture.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable):jobs.bind_point(connection,lease,dict(fixture.point,**change),verifier=fixture.verifier)
    assert list((fixture.store.root/lease.job_id).glob('*.part'))==[]


def test_missing_verification_and_incomplete_eof_cannot_publish_ready(fixture):
    with fixture.engine.begin() as connection:
        lease=jobs.claim(connection,fixture.row['job_id'])
        with pytest.raises(jobs.Unavailable,match='UNPROVEN'):
            jobs.bind_point(connection,lease,fixture.point,verifier=None)
        lease=jobs.bind_point(connection,lease,fixture.point,verifier=fixture.verifier)
        with pytest.raises(jobs.Unavailable,match='UNPROVEN'):
            jobs.finish(connection,lease,verifier=fixture.verifier,signing_key=KEY,signing_generation=KEY_GENERATION)
    with fixture.engine.connect() as connection:
        assert jobs.get(connection,lease.job_id,tenant='fixture-tenant',owner=7)['state']=='BUILDING'


def test_expired_worker_reclaim_preserves_point_and_plan_but_old_lease_cannot_write(fixture,monkeypatch):
    lease=acquired(fixture);body=fixture.bodies[0]
    with fixture.engine.begin() as connection:lease=jobs.plan_part(connection,lease,part(0,body),{'row':1})
    monkeypatch.setattr(jobs,'now',lambda:AT+timedelta(seconds=31))
    with fixture.engine.begin() as connection:new=jobs.claim(connection,lease.job_id)
    assert new and new.token!=lease.token
    with fixture.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable,match='LEASE_STALE'):
            jobs.commit_part(connection,lease,fixture.store,body,verifier=fixture.verifier)
        jobs.commit_part(connection,new,fixture.store,body,verifier=fixture.verifier)


def test_cancel_preserves_intent_for_retention_and_fences_all_old_writes(fixture):
    lease=acquired(fixture);body=fixture.bodies[0]
    with fixture.engine.begin() as connection:lease=jobs.plan_part(connection,lease,part(0,body),{'row':1})
    with fixture.engine.begin() as connection:
        assert not jobs.cancel(connection,lease.job_id,tenant='fixture-tenant',owner=8)
        assert jobs.cancel(connection,lease.job_id,tenant='fixture-tenant',owner=7)
        assert not jobs.cancel(connection,lease.job_id,tenant='fixture-tenant',owner=7)
    with fixture.engine.begin() as connection:
        assert jobs.claim(connection,lease.job_id) is None
        with pytest.raises(jobs.Unavailable,match='STALE'):
            jobs.commit_part(connection,lease,fixture.store,body,verifier=fixture.verifier)
        intent=connection.execute(select(jobs.parts)).mappings().one()
        assert intent['state']=='PLANNED' and intent['sha256']==part(0,body).sha256


def test_per_job_byte_admission_does_not_truncate_or_publish_partial_csv(fixture):
    lease=acquired(fixture)
    with fixture.engine.begin() as connection:
        connection.execute(update(jobs.jobs).where(jobs.jobs.c.job_id==lease.job_id).values(byte_limit=1))
        with pytest.raises(jobs.Unavailable,match='ADMISSION_EXCEEDED'):
            jobs.plan_part(connection,lease,part(0,b'too much'),{'row':1})
        assert connection.execute(select(jobs.parts)).first() is None
    assert list((fixture.store.root/lease.job_id).glob('*.part'))==[]


def test_ready_signature_binds_owner_point_order_size_and_expiry(fixture):
    row=ready(fixture)
    for field,value in [('owner_id',8),('scope_id',12),('chain_sha256','f'*64),('size_bytes',1),
                        ('expires_at',AT+timedelta(days=2)),('point_json','{}'),
                        ('completed_at',AT+timedelta(seconds=1)),('checkpoint_json','{}'),('request_key','f'*32)]:
        with pytest.raises(jobs.Unavailable):
            jobs.verify_ready(dict(row,**{field:value}),signing_key=KEY,signing_generation=KEY_GENERATION)
    with pytest.raises(jobs.Unavailable):jobs.verify_ready(row,signing_key='f'*64,signing_generation=KEY_GENERATION)


def test_missing_or_substituted_last_part_is_withheld_even_when_its_file_hash_matches(fixture):
    row=ready(fixture)
    other=b'X'*len(fixture.bodies[1]);descriptor=part(1,other)
    # Intentional out-of-band tampering fixture; no production repair function.
    filename=fixture.store.root/row['job_id']/(f'{1:020d}.part')
    filename.chmod(0o600);filename.write_bytes(other);filename.chmod(0o400)
    with fixture.engine.begin() as connection:
        connection.execute(update(jobs.parts).where(jobs.parts.c.ordinal==1).values(sha256=descriptor.sha256))
    stream=jobs.output(fixture.engine,fixture.store,row,signing_key=KEY,signing_generation=KEY_GENERATION)
    assert next(stream)==fixture.bodies[0]
    with pytest.raises(jobs.Unavailable,match='CHAIN_CHANGED'):next(stream)


def test_future_job_and_part_protocols_are_preserved_not_repaired(fixture):
    with fixture.engine.begin() as connection:
        connection.execute(update(jobs.jobs).values(protocol=999))
        assert jobs.claim(connection,fixture.row['job_id']) is None
        with pytest.raises(jobs.Unavailable,match='INCOMPATIBLE'):
            jobs.get(connection,fixture.row['job_id'],tenant='fixture-tenant',owner=7)
        assert connection.scalar(select(jobs.jobs.c.protocol))==999


def test_failure_records_only_a_stable_code_and_releases_writer(fixture):
    lease=acquired(fixture)
    with fixture.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable,match='ERROR_CODE_INVALID'):
            jobs.fail(connection,lease,'ProviderError private/path credential')
        jobs.fail(connection,lease,'EXPORT_STORE_IO')
    with fixture.engine.connect() as connection:
        row=jobs.get(connection,lease.job_id,tenant='fixture-tenant',owner=7)
        assert row['state']=='FAILED' and row['error_code']=='EXPORT_STORE_IO' and row['lease_token'] is None


def test_parallel_exact_claims_have_one_owner_and_do_not_scan_locked_prefixes(fixture):
    if fixture.backend!='postgresql':pytest.skip('PostgreSQL row-lock concurrency')
    def acquire(_):
        with fixture.engine.begin() as connection:return jobs.claim(connection,fixture.row['job_id'])
    with ThreadPoolExecutor(max_workers=4) as pool:results=list(pool.map(acquire,range(8)))
    assert sum(result is not None for result in results)==1


@pytest.mark.parametrize('checkpoint',[{'x':float('nan')},{'x':-1},{'x':'a'*9000},{'x':list(range(65))},[]])
def test_invalid_checkpoint_is_rejected_before_intent_or_filesystem_write(fixture,checkpoint):
    lease=acquired(fixture)
    with fixture.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable):jobs.plan_part(connection,lease,part(0,b'x'),checkpoint)
        assert connection.execute(select(jobs.parts)).first() is None


def test_writer_never_commits_the_callers_outer_transaction_including_sqlite_legacy(fixture):
    key=uuid4().hex
    with pytest.raises(RuntimeError,match='outer rollback'):
        with fixture.engine.begin() as connection:
            jobs.request(connection,**dict(fixture.arguments,request_key=key))
            raise RuntimeError('outer rollback')
    with fixture.engine.connect() as connection:
        assert connection.scalar(select(jobs.jobs.c.job_id).where(jobs.jobs.c.request_key==key)) is None


def test_expiry_during_fsync_rolls_back_ack_even_if_outer_root_catches_error(fixture,monkeypatch):
    lease=acquired(fixture);body=fixture.bodies[0]
    with fixture.engine.begin() as connection:lease=jobs.plan_part(connection,lease,part(0,body),{'row':1})
    class SlowStore:
        def write_part(self,*arguments):
            result=fixture.store.write_part(*arguments)
            monkeypatch.setattr(jobs,'now',lambda:AT+timedelta(seconds=31))
            return result
    with fixture.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable,match='LEASE_STALE'):
            jobs.commit_part(connection,lease,SlowStore(),body,verifier=fixture.verifier)
        assert connection.scalar(select(jobs.parts.c.state))=='PLANNED'
        assert jobs.get(connection,lease.job_id,tenant='fixture-tenant',owner=7)['next_part']==0
    with fixture.engine.begin() as connection:
        new=jobs.claim(connection,lease.job_id)
        jobs.commit_part(connection,new,fixture.store,body,verifier=fixture.verifier)


def test_failed_plan_cas_has_no_partial_intent_when_root_catches_error(fixture,monkeypatch):
    lease=acquired(fixture);transaction=jobs._transaction
    def expire(connection):
        tag=transaction(connection)
        monkeypatch.setattr(jobs,'now',lambda:AT+timedelta(seconds=31))
        return tag
    monkeypatch.setattr(jobs,'_transaction',expire)
    with fixture.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable,match='LEASE_STALE'):
            jobs.plan_part(connection,lease,part(0,b'x'),{'row':1})
        assert connection.execute(select(jobs.parts)).first() is None


def test_released_savepoint_is_not_a_committed_intent(fixture):
    lease=acquired(fixture);body=fixture.bodies[0]
    with fixture.engine.begin() as connection:
        with connection.begin_nested():lease=jobs.plan_part(connection,lease,part(0,body),{'row':1})
        with pytest.raises(jobs.Unavailable,match='PLAN_NOT_COMMITTED'):
            jobs.commit_part(connection,lease,fixture.store,body,verifier=fixture.verifier)
        assert connection.scalar(select(jobs.parts.c.state))=='PLANNED'


def test_release_and_reclaim_reuses_committed_plan_without_relabelling_its_transaction(fixture):
    lease=acquired(fixture);body=fixture.bodies[0]
    with fixture.engine.begin() as connection:lease=jobs.plan_part(connection,lease,part(0,body),{'row':1})
    with fixture.engine.begin() as connection:
        original=connection.scalar(select(jobs.parts.c.planned_transaction))
        jobs.release(connection,lease)
    with fixture.engine.begin() as connection:
        new=jobs.claim(connection,lease.job_id)
        assert jobs.plan_part(connection,new,part(0,body),{'row':1})==new
        assert connection.scalar(select(jobs.parts.c.planned_transaction))==original
        jobs.commit_part(connection,new,fixture.store,body,verifier=fixture.verifier)


def test_future_part_protocol_is_not_adopted_or_repaired(fixture):
    lease=acquired(fixture);body=fixture.bodies[0]
    with fixture.engine.begin() as connection:lease=jobs.plan_part(connection,lease,part(0,body),{'row':1})
    with fixture.engine.begin() as connection:
        connection.execute(update(jobs.parts).values(protocol=999))
        with pytest.raises(jobs.Unavailable,match='INTENT_INCOMPATIBLE'):
            jobs.commit_part(connection,lease,fixture.store,body,verifier=fixture.verifier)
        assert connection.scalar(select(jobs.parts.c.protocol))==999
    assert list((fixture.store.root/lease.job_id).glob('*.part'))==[]


def test_missing_last_part_metadata_is_never_returned_as_complete_output(fixture):
    row=ready(fixture)
    with fixture.engine.begin() as connection:connection.execute(delete(jobs.parts).where(jobs.parts.c.ordinal==1))
    stream=jobs.output(fixture.engine,fixture.store,row,signing_key=KEY,signing_generation=KEY_GENERATION)
    assert next(stream)==fixture.bodies[0]
    with pytest.raises(jobs.Unavailable,match='METADATA_MISSING'):next(stream)


def test_verifier_cannot_mutate_the_journal_by_changing_its_arguments(fixture):
    def mutates(_connection,point,checkpoint,*,complete):
        point['rows']=999;checkpoint['bad']='do not persist'
        return True
    with fixture.engine.begin() as connection:
        lease=jobs.claim(connection,fixture.row['job_id'])
        lease=jobs.bind_point(connection,lease,fixture.point,verifier=mutates)
    with fixture.engine.connect() as connection:
        row=jobs.get(connection,lease.job_id,tenant='fixture-tenant',owner=7)
        assert row['point']==fixture.point and row['checkpoint']=={}


def test_expired_artifact_cannot_be_claimed_or_served_and_is_not_implicitly_deleted(fixture,monkeypatch):
    row=ready(fixture)
    monkeypatch.setattr(jobs,'now',lambda:AT+timedelta(hours=2))
    with fixture.engine.begin() as connection:assert jobs.claim(connection,row['job_id']) is None
    with pytest.raises(jobs.Unavailable):
        list(jobs.output(fixture.engine,fixture.store,row,signing_key=KEY,signing_generation=KEY_GENERATION))
    assert len(list((fixture.store.root/row['job_id']).glob('*.part')))==2


def test_parallel_duplicate_requests_keep_one_identity_without_changing_expiry(fixture):
    if fixture.backend!='postgresql':pytest.skip('PostgreSQL unique-key concurrency')
    def requested(_):
        with fixture.engine.begin() as connection:
            return jobs.request(connection,**fixture.arguments)['job_id']
    with ThreadPoolExecutor(max_workers=4) as pool:results=list(pool.map(requested,range(8)))
    assert set(results)=={fixture.row['job_id']}


def test_revisions_do_not_overflow_or_write_files(fixture):
    with fixture.engine.begin() as connection:
        connection.execute(update(jobs.jobs).values(revision=2**63-1))
        with pytest.raises(jobs.Unavailable,match='REVISION_EXHAUSTED'):
            jobs.claim(connection,fixture.row['job_id'])
        assert connection.scalar(select(jobs.jobs.c.revision))==2**63-1


@pytest.mark.parametrize('value',[{}, {'after':[None,True,False,0,2**63-1]},
    {'key':'"\\\b\f\n\r\t\x00\x7fé😀'}, {'cursor':[['a'],{'state':'done'}]},
    {'field':'x'*8000}])
def test_checkpoint_byte_admission_matches_canonical_json_exactly(value):
    expected=json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=True)
    assert jobs._checkpoint(value)==expected


@pytest.mark.parametrize('value',[{'cursor':['😀'*3000]*64},{'cursor':'\ud800'},
    {'cursor':list(range(65))},{'cursor':['x'*8000]*64}])
def test_oversized_or_invalid_checkpoint_is_rejected_before_json_allocation(monkeypatch,value):
    monkeypatch.setattr(jobs.json,'dumps',lambda *_a,**_k:pytest.fail('JSON allocation preceded byte admission'))
    with pytest.raises(jobs.Unavailable):jobs._checkpoint(value)
