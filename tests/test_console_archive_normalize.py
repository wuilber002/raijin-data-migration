"""Explicit admitted legacy conversion, never a GET/startup compatibility load."""

from datetime import datetime,timezone
import json
from types import SimpleNamespace
from uuid import uuid4
from concurrent.futures import ThreadPoolExecutor
import threading
import os
from pathlib import Path
import re
import selectors
import subprocess
import sys

import pytest
from sqlalchemy import event,func,select,text,update,delete,insert
from sqlalchemy.exc import DBAPIError

from app import main,maintenance,console_read_models as rm
from app import console_archive_normalize as normalize,console_recovery_fragments as source
from app import console_archive_reads as reads,console_archive_index as index
from test_restored_transfer_priority import session
from test_console_archive_index import finish
from test_console_batch_driver import isolated_database_advisory_key


@pytest.fixture(autouse=True)
def conversion_lock(monkeypatch):monkeypatch.setattr(normalize,'LOCK_ID',int(uuid4().hex[:14],16))


@pytest.fixture
def legacy(session):
    engine=session.bind
    with engine.begin()as connection:rm.install(connection)
    session.add(main.RuntimeSettings(id=1,cost_estimation_enabled=False))
    session.add(main.Source(id=1,name='legacy-source',s3_bucket='bucket',aws_region='us-east-1',destination_bucket='dest'))
    session.flush()
    session.add(main.DynamicPipelineRun(id=1,source_id=1,target_max_bytes=1000000,target_transfer_seconds=3600,max_objects=100,
        restore_days=4,restore_tier='BULK',restore_horizon_waves=2))
    session.add(main.Wave(id=1,source_id=1,name='legacy-wave',max_bytes=1000000,restore_days=4,restore_tier='BULK',status='SUPERSEDED'))
    session.flush()
    rows=[dict(id=i,key='a/😀/'+str(i),size_bytes=2**55+i,state='WAVE_ASSIGNED',etag=None,storage_class='DEEP_ARCHIVE')for i in range(1,13)]
    bodies=dict(report_json=json.dumps(dict(wave_id=1,objects=len(rows),bytes=sum(row['size_bytes']for row in rows),
        summary=dict(transferred_files=0,transferred_bytes=0),tasks=[dict(id=1,error='saved 😀\\"\n'*2500)]),ensure_ascii=False),
        objects_json=json.dumps(rows,ensure_ascii=False),manifest_csv='bucket,a%2Fkey\n'*900)
    session.add(main.WaveRecoverySnapshot(wave_id=1,successor_run_id=1,created_at=datetime(2026,12,3,tzinfo=timezone.utc),**bodies))
    session.commit()
    return SimpleNamespace(engine=engine,bodies=bodies)


def totals(value):
    with value.engine.connect()as connection:
        return tuple(connection.scalar(select(func.count()).select_from(table))for table in(source.documents,source.fragments,source.heads))


def raw_queries(statements):
    return [sql for sql in statements if sql.startswith('select wave_recovery_snapshots.report_json,')]


def test_size_admission_is_readonly_and_rejection_never_fetches_a_body(legacy):
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(legacy.engine,'before_cursor_execute',record)
    try:
        inspected=normalize.inspect_archive(legacy.engine,1)
        denied=normalize.normalize(legacy.engine,1,max_bytes=1,budget_seconds=10)
    finally:event.remove(legacy.engine,'before_cursor_execute',record)
    assert inspected['state']=='LEGACY'and inspected['size_bytes']=={key:len(value.encode('utf-8'))for key,value in legacy.bodies.items()}
    assert denied['state']=='ADMISSION_REQUIRED'and denied['changed']is False
    assert not raw_queries(statements)and totals(legacy)==(0,0,0)
    assert not any('substr('in sql for sql in statements if 'wave_recovery_snapshots'in sql)


def test_one_original_read_atomic_heads_exact_unicode_and_retry_uses_only_checkpoint_metadata(legacy):
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(legacy.engine,'before_cursor_execute',record)
    try:result=normalize.normalize(legacy.engine,1,budget_seconds=10)
    finally:event.remove(legacy.engine,'before_cursor_execute',record)
    assert result['state']=='NORMALIZED'and result['changed']is True and len(raw_queries(statements))==1
    assert totals(legacy)[::2]==(3,3)
    with legacy.engine.connect()as connection:
        bundle=source.bundle(connection,1)
        for field,document in bundle['fields'].items():
            assert ''.join(source.part(connection,document,n)[0]for n in range(document['parts']))==legacy.bodies[field]
        assert not connection.execute(select(maintenance.operations)).first()
        assert not connection.scalar(select(rm.control.c.capture_enabled).where(rm.control.c.id==1))
    previous=totals(legacy);statements.clear()
    event.listen(legacy.engine,'before_cursor_execute',record)
    try:
        repeated=normalize.normalize(legacy.engine,1,budget_seconds=10)
        inspection=normalize.inspect_archive(legacy.engine,1)
    finally:event.remove(legacy.engine,'before_cursor_execute',record)
    assert repeated['state']=='NORMALIZED'and repeated['changed']is False and inspection['state']=='NORMALIZED'
    assert not raw_queries(statements)and totals(legacy)==previous
    assert not any('octet_length('in sql for sql in statements)


@pytest.mark.parametrize('boundary',['fragments','documents','heads'])
def test_failure_at_each_publication_boundary_rolls_back_all_canonical_changes(legacy,boundary):
    target={'fragments':source.fragments.name,'documents':source.documents.name,'heads':source.heads.name}[boundary]
    def interrupt(_c,_cu,sql,*_):
        if sql.lower().startswith('insert into '+target):raise RuntimeError('injected conversion crash')
    event.listen(legacy.engine,'after_cursor_execute',interrupt)
    try:
        with pytest.raises(RuntimeError,match='injected'):normalize.normalize(legacy.engine,1,budget_seconds=10)
    finally:event.remove(legacy.engine,'after_cursor_execute',interrupt)
    assert totals(legacy)==(0,0,0)
    with legacy.engine.connect()as connection:
        original=connection.execute(select(*(main.WaveRecoverySnapshot.__table__.c[field]for field in source.FIELDS))).mappings().one()
        assert dict(original)==legacy.bodies and not connection.execute(select(maintenance.operations)).first()
    assert normalize.normalize(legacy.engine,1,budget_seconds=10)['state']=='NORMALIZED'


def test_budget_guard_rolls_back_after_first_written_batch(legacy,monkeypatch):
    body=json.loads(legacy.bodies['report_json']);body['padding']='x'*(source.PART_CHARS*65)
    legacy.bodies['report_json']=json.dumps(body,ensure_ascii=False)
    with legacy.engine.begin()as connection:
        connection.execute(update(main.WaveRecoverySnapshot).values(report_json=legacy.bodies['report_json']))
    clock=[0.0];monkeypatch.setattr(normalize,'_clock',lambda:clock[0])
    def expire(_c,_cu,sql,*_):
        if sql.lower().startswith('insert into '+source.fragments.name):clock[0]=11
    event.listen(legacy.engine,'after_cursor_execute',expire)
    try:
        with pytest.raises(rm.ProjectionUnavailable,match='Orçamento'):normalize.normalize(legacy.engine,1,budget_seconds=10)
    finally:event.remove(legacy.engine,'after_cursor_execute',expire)
    assert totals(legacy)==(0,0,0)


def test_active_maintenance_rejects_conversion_and_invalid_options_do_no_sql(legacy):
    for wave,max_bytes,seconds in ((True,1,1),(0,1,1),(2**63,1,1),(1,True,1),(1,0,1),
            (1,normalize.MAX_BYTES+1,1),(1,1,True),(1,1,float('nan')),(1,1,normalize.MAX_SECONDS+1),(1,1,10**1000)):
        statements=[]
        def record(_c,_cu,sql,*_):statements.append(sql)
        event.listen(legacy.engine,'before_cursor_execute',record)
        try:
            with pytest.raises(ValueError):normalize.normalize(legacy.engine,wave,max_bytes=max_bytes,budget_seconds=seconds)
        finally:event.remove(legacy.engine,'before_cursor_execute',record)
        assert not statements
    for invalid in(1,None,'yes'):
        statements=[]
        event.listen(legacy.engine,'before_cursor_execute',record)
        try:
            with pytest.raises(ValueError):normalize.normalize(legacy.engine,1,rebuild=invalid)
        finally:event.remove(legacy.engine,'before_cursor_execute',record)
        assert not statements
    maintenance.enter(legacy.engine,actor='fixture',reason='pause')
    with pytest.raises(rm.ProjectionUnavailable):normalize.normalize(legacy.engine,1,budget_seconds=10)
    assert totals(legacy)==(0,0,0)


def test_root_consumes_new_normalized_input_and_never_reads_original_texts(legacy):
    rm.start_bootstrap(legacy.engine,source_id=1)
    # Root first sees the old capture, but cannot build from a growing Text.
    for _ in range(20):
        rm.consume(legacy.engine,batch_size=100,budget_seconds=30)
        with legacy.engine.connect()as connection:
            if connection.scalar(select(index.jobs.c.wave_id).limit(1))is not None:break
    normalize.normalize(legacy.engine,1,budget_seconds=10)
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(legacy.engine,'before_cursor_execute',record)
    try:finish(legacy)
    finally:event.remove(legacy.engine,'before_cursor_execute',record)
    assert not raw_queries(statements)
    with legacy.engine.connect()as connection,reads.View(connection,rm.state(connection),1)as view:
        assert view.summary()['objects']==12


def test_stale_capture_is_replaced_but_future_protocol_is_preserved_without_body_read(legacy):
    normalize.normalize(legacy.engine,1,budget_seconds=10)
    with legacy.engine.begin()as connection:
        connection.execute(update(main.WaveRecoverySnapshot).values(manifest_csv='new,manifest\n'))
    assert normalize.inspect_archive(legacy.engine,1)['state']=='LEGACY'
    assert normalize.normalize(legacy.engine,1,budget_seconds=10)['changed']is True
    # New unknown protocol must never be downgraded/overwritten by conversion.
    with legacy.engine.begin()as connection:connection.execute(update(source.control).values(protocol=999))
    previous=totals(legacy);statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(legacy.engine,'before_cursor_execute',record)
    try:
        with pytest.raises(rm.ProjectionUnavailable):normalize.normalize(legacy.engine,1,budget_seconds=10)
        with pytest.raises(rm.ProjectionUnavailable):normalize.normalize(legacy.engine,1,budget_seconds=10,rebuild=True)
    finally:event.remove(legacy.engine,'before_cursor_execute',record)
    assert not raw_queries(statements)and totals(legacy)==previous


def test_explicit_rebuild_uses_original_evidence_and_preserves_all_old_immutable_versions(legacy):
    normalize.normalize(legacy.engine,1,budget_seconds=10)
    with legacy.engine.begin()as connection:
        # Emulate a known-version producer bug without changing the original.
        # Readiness is metadata-only; only explicit reconstruction re-reads it.
        wrong=dict(legacy.bodies,manifest_csv='incorrect,known-mirror\n')
        source.record(connection,1,wrong,rm.now())
        previous=source.bundle(connection,1)
    assert normalize.normalize(legacy.engine,1,budget_seconds=10)['changed']is False
    result=normalize.normalize(legacy.engine,1,budget_seconds=10,rebuild=True)
    assert result['changed']is True and result['state']=='NORMALIZED'
    with legacy.engine.connect()as connection:
        current=source.bundle(connection,1)
        for field,document in current['fields'].items():
            assert document['artifact_id']!=previous['fields'][field]['artifact_id']
            assert ''.join(source.part(connection,document,n)[0]for n in range(document['parts']))==legacy.bodies[field]
        old=previous['fields']['manifest_csv']
        assert ''.join(source.part(connection,old,n)[0]for n in range(old['parts']))==wrong['manifest_csv']


def test_partial_heads_and_future_document_protocol_are_not_silently_replaced(legacy):
    normalize.normalize(legacy.engine,1,budget_seconds=10)
    with legacy.engine.begin()as connection:
        artifact=uuid4().hex
        connection.execute(insert(source.documents).values(artifact_id=artifact,wave_id=1,kind='report_json',protocol=999,
            stamp_json=rm.dumps(source.stamp(connection,1)),chars=0,bytes=0,parts=0,checksum=source.INITIAL_CHAIN,created_at=rm.now()))
        connection.execute(update(source.heads).where(source.heads.c.kind=='report_json').values(artifact_id=artifact))
    previous=totals(legacy);statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(legacy.engine,'before_cursor_execute',record)
    try:
        with pytest.raises(rm.ProjectionUnavailable):normalize.normalize(legacy.engine,1,budget_seconds=10)
    finally:event.remove(legacy.engine,'before_cursor_execute',record)
    assert not raw_queries(statements)and totals(legacy)==previous
    with legacy.engine.begin()as connection:
        connection.execute(delete(source.heads).where(source.heads.c.kind=='report_json'))
    previous=totals(legacy)
    with pytest.raises(rm.ProjectionUnavailable):normalize.normalize(legacy.engine,1,budget_seconds=10)
    assert totals(legacy)==previous


def test_global_converter_lock_admits_no_second_body_or_fragment_writer(legacy):
    if legacy.engine.dialect.name!='postgresql':pytest.skip('PostgreSQL advisory serialization')
    with legacy.engine.begin()as blocker:
        blocker.execute(text('SELECT pg_advisory_xact_lock(:key)'),dict(key=normalize.LOCK_ID))
        assert normalize.normalize(legacy.engine,1,budget_seconds=10)['state']=='BUSY'
    assert totals(legacy)==(0,0,0)


def test_concurrent_reparent_is_detected_without_locking_the_operational_wave(legacy):
    if legacy.engine.dialect.name!='postgresql':pytest.skip('PostgreSQL concurrent owner update')
    with legacy.engine.begin()as connection:
        connection.execute(insert(main.Source).values(id=2,name='other-owner',s3_bucket='other',aws_region='us-east-1',destination_bucket='dest'))
    changed=[]
    def reparent(_c,_cu,sql,*_):
        if not changed and raw_queries([' '.join(sql.lower().split())]):
            with legacy.engine.begin()as connection:
                connection.execute(text("SET LOCAL lock_timeout='100ms'"))
                connection.execute(update(main.Wave).where(main.Wave.id==1).values(source_id=2))
            changed.append(True)
    event.listen(legacy.engine,'after_cursor_execute',reparent)
    try:
        with pytest.raises(rm.ProjectionUnavailable,match='dono'):normalize.normalize(legacy.engine,1,budget_seconds=10)
    finally:event.remove(legacy.engine,'after_cursor_execute',reparent)
    assert changed and totals(legacy)==(0,0,0)


def test_original_write_and_maintenance_wait_for_the_registered_atomic_unit(legacy):
    if legacy.engine.dialect.name!='postgresql':pytest.skip('PostgreSQL concurrent conversion')
    entered,released=threading.Event(),threading.Event()
    def wait_before_body(_c,_cu,sql,*_):
        if raw_queries([' '.join(sql.lower().split())]):
            entered.set()
            assert released.wait(10),'Conversion fixture was not released'
    event.listen(legacy.engine,'before_cursor_execute',wait_before_body)
    try:
        with ThreadPoolExecutor(max_workers=1)as executor:
            future=executor.submit(normalize.normalize,legacy.engine,1,budget_seconds=20)
            try:
                assert entered.wait(10),'Conversion never reached the admitted original read'
                maintenance.enter(legacy.engine,actor='fixture',reason='wait for converter')
                status=maintenance.status(legacy.engine,inspect_work=False)
                assert any(item['component']==normalize.COMPONENT for item in status['operations'])
                assert any(normalize.COMPONENT in item for item in status['blockers'])
                with pytest.raises(DBAPIError)as locked:
                    with legacy.engine.begin()as writer:
                        writer.execute(text("SET LOCAL lock_timeout='100ms'"))
                        writer.execute(update(main.WaveRecoverySnapshot).values(manifest_csv='concurrent,change\n'))
                assert locked.value.orig.sqlstate=='55P03'
            finally:released.set()
            assert future.result(timeout=20)['state']=='NORMALIZED'
    finally:event.remove(legacy.engine,'before_cursor_execute',wait_before_body)
    with legacy.engine.connect()as connection:
        assert not connection.execute(select(maintenance.operations)).first()
        assert connection.scalar(select(main.WaveRecoverySnapshot.manifest_csv))==legacy.bodies['manifest_csv']


def test_killed_converter_publishes_no_partial_input_and_never_silently_acknowledges_maintenance(legacy):
    if legacy.engine.dialect.name!='postgresql':pytest.skip('PostgreSQL isolated subprocess crash')
    with legacy.engine.connect()as connection:schema=connection.scalar(text('SELECT current_schema()'))
    assert re.fullmatch('restore_priority_test_[0-9a-f]+',schema)
    script='''import json,sys,threading
from sqlalchemy import create_engine,event
from app import console_archive_normalize as normalize,console_recovery_fragments as source
payload=json.load(sys.stdin)
normalize.LOCK_ID=payload['lock']
engine=create_engine(payload['url'],connect_args={'options':'-c search_path='+payload['schema']})
def pause(_c,_cu,sql,*_):
    if sql.lower().startswith('insert into '+source.fragments.name):
        print('uncommitted-parts',flush=True)
        threading.Event().wait(30)
event.listen(engine,'after_cursor_execute',pause)
try:normalize.normalize(engine,1,budget_seconds=30)
except BaseException as error:
    print('child-error:'+type(error).__name__,flush=True)
    raise SystemExit(2)
'''
    environment={'PATH':os.environ['PATH'],'DATABASE_URL':'sqlite+pysqlite:///:memory:',
        'POSTGRES_PASSWORD_FILE':os.environ.get('POSTGRES_PASSWORD_FILE','/tmp/raijin-test-password')}
    child=subprocess.Popen([sys.executable,'-c',script],cwd=Path(__file__).resolve().parents[1],
        env=environment,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    try:
        child.stdin.write(json.dumps(dict(url=legacy.engine.url.render_as_string(hide_password=False),schema=schema,lock=normalize.LOCK_ID)))
        child.stdin.close()
        with selectors.DefaultSelector()as ready:
            ready.register(child.stdout,selectors.EVENT_READ)
            assert ready.select(timeout=15),'Owned converter child did not reach its checkpoint'
        assert child.stdout.readline().strip()=='uncommitted-parts'
        assert totals(legacy)==(0,0,0)  # Another session sees no private parts.
        maintenance.enter(legacy.engine,actor='fixture',reason='crash checkpoint')
        child.kill();child.wait(timeout=10)
        assert child.returncode<0 and totals(legacy)==(0,0,0)
        with legacy.engine.begin()as connection:
            # NOWAIT proves the dead connection released the original row,
            # rather than merely checking invisible uncommitted tuples.
            assert connection.scalar(select(main.WaveRecoverySnapshot.wave_id).where(
                main.WaveRecoverySnapshot.wave_id==1).with_for_update(nowait=True))==1
        status=maintenance.status(legacy.engine,inspect_work=False)
        assert status['active']and any(item['component']==normalize.COMPONENT for item in status['operations'])
        assert any(normalize.COMPONENT in item for item in status['blockers'])
        # No product orphan reaper expires this unknown/crashed admission. An
        # operator must reconcile it under the existing maintenance protocol.
    finally:
        if child.poll()is None:child.kill();child.wait(timeout=10)
        child.stdout.close();child.stderr.close()
