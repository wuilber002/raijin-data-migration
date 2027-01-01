"""Incident-driven evidence: useful, bounded, redacted and observational only."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from types import SimpleNamespace
import subprocess
import time

import pytest
from sqlalchemy import Column, Integer, LargeBinary, MetaData, String, Table, Text, create_engine, event, insert, select, text
from sqlalchemy.orm import Session

from app import diagnostic_host as host, diagnostic_evidence as evidence, diagnostic_http, main
from app.diagnostic_collection import Collector
from test_maintenance_postgres import postgres
from test_maintenance_http import http_runtime, client_for


def test_sql_projection_caps_cells_rows_and_excludes_csv_body():
    engine=create_engine('sqlite://')
    table=Table('artifact_test', MetaData(), Column('id',Integer,primary_key=True),
        Column('error',Text), Column('body',LargeBinary))
    table.create(engine)
    with engine.begin() as connection:
        connection.execute(insert(table), [dict(id=i,error='x'*10000,body=b'secret CSV') for i in range(4)])
    statements=[]
    event.listen(engine,'before_cursor_execute',lambda _a,_b,sql,*args:statements.append(sql))
    with Session(engine) as session:
        result=evidence.rows(session,table,('id','error','missing_field'),limit=2)
    assert result['coverage']==dict(returned=2,limit=2,more=True,order='id_desc',
        cell_limit_chars=8192,truncated_fields=['error'],missing_fields=['missing_field'])
    assert [row['id'] for row in result['rows']]==[3,2]
    assert all(len(row['error'])==8192 for row in result['rows'])
    assert 'substr(' in statements[0] and 'body' not in statements[0] and 'count(' not in statements[0].lower()


def test_nested_secrets_and_signed_urls_are_redacted_but_aws_evidence_survives():
    secret='https://objectstorage.example/p/private-token/n/ns/b/bucket/o/'
    value=dict(code='AccessDenied',request_id='AWS-123',http_status=403,
        aws_message='Access Denied',authorization='Bearer private',par_url=secret,
        nested=json.dumps(dict(session_token='private-token',url=secret)),
        error='token=private-token signature=private password=private AKIA1234567890ABCDEF')
    result=evidence.clean(value)
    assert 'private' not in json.dumps(result) and 'AKIA1234567890ABCDEF' not in str(result)
    assert result['aws_message']=='Access Denied' and result['request_id']=='AWS-123'
    assert evidence.clean('{"password":"my private secret '+('x'*8192))=='[UNPARSEABLE_OR_TRUNCATED_JSON]'
    assert evidence.clean('[Errno 13] Permission denied')=='[Errno 13] Permission denied'
    captured=Collector(None).get('metadata',lambda:value,database=False)
    assert 'private' not in json.dumps(captured)


def test_host_probe_is_single_bounded_whitelist_and_keeps_restart_evidence(tmp_path):
    proc=tmp_path/'proc'; proc.mkdir()
    (proc/'42').mkdir()
    (proc/'42/status').write_text('VmRSS:\t1024 kB\nVmSwap:\t256 kB\nVmHWM:\t2048 kB\nThreads:\t10\n')
    (proc/'42/stat').write_text('42 (python worker) '+' '.join(['S']+['0']*18+['12345']))
    (proc/'42/cgroup').write_text('0::/test\n')
    cg=tmp_path/'cgroups'; (cg/'test').mkdir(parents=True)
    for name,value in {'memory.current':'2048','memory.peak':'4096','memory.max':'8192',
            'memory.swap.current':'512','memory.swap.max':'1024',
            'cpu.max':'320000 100000','cpu.stat':'nr_throttled 12\nother 3',
            'memory.stat':'anon 300\nfile 1300\nshmem 5\nother 8',
            'memory.events':'oom 1\noom_kill 1\nmax 20\n'}.items():
        (cg/'test'/name).write_text(value)
    calls=[]
    def run(args,**kw):
        calls.append((args,kw))
        if args[0]=='journalctl':
            return SimpleNamespace(returncode=0,stdout=b'')
        if args[0]=='timedatectl':
            return SimpleNamespace(returncode=0,stdout=b'Timezone=America/Sao_Paulo\nNTPSynchronized=yes\nNTP=yes\n')
        return SimpleNamespace(returncode=0,stdout=json.dumps(dict(name='/raijin-app',pid=42,
            state='running',restart_count=1,oom_killed=True,memory_limit_bytes=8192)).encode())
    result=host.snapshot(run,proc,cg)
    assert len(calls)==3 and calls[2][1]['timeout']==4
    args=calls[2][0]
    assert args[:3]==['podman','inspect','--format'] and args[4:]==list(host.CONTAINERS)
    assert '.Config.Env' not in args[3] and '{{json .}}' not in args[3]
    row=result['containers'][0]
    assert row['oom_killed'] is True and row['restart_count']==1
    assert row['process']==dict(rss_bytes=1048576,swap_bytes=262144,peak_rss_bytes=2097152,threads=10,start_ticks=12345)
    assert row['cgroup']['memory.events']['oom_kill']==1
    assert row['cgroup']['memory.max']==8192
    assert row['cgroup']['cpu.max']==3.2
    assert row['cgroup']['cpu.stat']=={'nr_throttled':12}
    assert row['cgroup']['memory.stat']=={'anon':300,'file':1300,'shmem':5}
    assert result['clock']['NTPSynchronized']=='yes'


@pytest.mark.parametrize('kind',['timeout','missing','huge'])
def test_host_probe_failure_is_partial_not_a_host_status_failure(tmp_path,kind):
    def run(*args,**kwargs):
        if kind=='timeout':raise subprocess.TimeoutExpired('podman',4)
        if kind=='missing':raise FileNotFoundError()
        return SimpleNamespace(returncode=0,stdout=b'x'*32769)
    result=host.snapshot(run,tmp_path,tmp_path)
    assert result['available'] and result['partial'] and result['containers']==[]
    assert result['errors']['containers']=='CONTAINER_PROBE_UNAVAILABLE'


def test_file_evidence_absent_corrupt_oversized_and_stale_are_distinct(tmp_path):
    path=tmp_path/'evidence.json'
    assert evidence.file_snapshot(path)['reason']=='HOST_EVIDENCE_NOT_YET_COLLECTED'
    path.write_text('{bad')
    assert evidence.file_snapshot(path)['reason']=='EVIDENCE_FILE_UNREADABLE'
    path.write_text('x'*100)
    assert evidence.file_snapshot(path,cap=10)['reason']=='EVIDENCE_FILE_TOO_LARGE'
    path.write_text(json.dumps(dict(state='ERROR_PAUSED',updated_at='2026-12-01',par_url='secret')))
    result=evidence.file_snapshot(path,('state','updated_at'))
    assert result['evidence']==dict(state='ERROR_PAUSED',updated_at='2026-12-01')


def test_invalid_browser_context_never_blocks_upload_or_retains_payload():
    sample=dict(at='2026-12-08T12:00:00Z',source_id=34,reason='PREVIEW_PENDING',blocked=True,
        method='import-pipeline',storage_class='DEEP_ARCHIVE',build_revision='a'*40,
        file_content='secret patient list',par_url='secret')
    request=main.DiagnosticBundleRequest(start_at=main.utcnow(),end_at=main.utcnow(),
        client_context=[sample,dict(sample,reason='secret'),dict(sample,storage_class='secret')])
    assert len(request.client_context)==1
    assert 'secret' not in json.dumps(request.client_context)
    request=main.DiagnosticBundleRequest(start_at=main.utcnow(),end_at=main.utcnow(),client_context='corrupt')
    assert request.client_context==[]


def test_activity_is_correlated_and_does_not_log_raw_input(http_runtime, capfd):
    response = client_for('ADMIN').get('/api/sources/29/wave-configurations?key=private-key')
    records = [json.loads(line.split(' ', 1)[1]) for line in capfd.readouterr().out.splitlines()
               if line.startswith('HTTP_ACTIVITY ')]
    assert [r['phase'] for r in records] == ['BEGIN', 'END']
    assert {r['request_id'] for r in records} == {response.headers['x-raijin-request-id']}
    assert len({r['instance'] for r in records}) == 1
    assert records[0]['path'] == '/api/sources/{source_id}/wave-configurations'
    assert records[0]['resource_ids'] == {'source_id': 29}
    assert records[1]['elapsed_ms'] >= 0
    assert 'private-key' not in json.dumps(records)


def test_unexpected_exit_keeps_begin_without_a_finalizer():
    import sys
    # Simulate loss of the interpreter without sending a signal or touching the server.
    result = subprocess.run([sys.executable, '-c', """
import os
from app import diagnostic_http
diagnostic_http.boundary('BEGIN','a'*32,template='/api/waves/{wave_id}/cost-estimate',
    scope={'method':'GET','path_params':{'wave_id':'149','key':'private'}})
os._exit(7)
"""], capture_output=True, check=False)
    assert result.returncode == 7
    assert result.stdout.startswith(b'HTTP_ACTIVITY ')
    event = json.loads(result.stdout.split(b' ', 1)[1])
    assert event['phase'] == 'BEGIN' and event['resource_ids'] == {'wave_id': 149}
    assert b'private' not in result.stdout


def test_http_validation_failure_is_correlatable_without_input_or_exception_text(http_runtime):
    engine,_=http_runtime
    client=client_for('ADMIN')
    response=client.post('/api/admin/diagnostic-bundle',json=dict(start_at='private-secret',end_at='private-secret'))
    assert response.status_code==422
    request_id=response.headers['x-raijin-request-id']
    row=next(row for row in diagnostic_http.snapshot()['samples'] if row['request_id']==request_id)
    assert row['path']=='/api/admin/diagnostic-bundle'
    assert row['exception_type']=='RequestValidationError' and row['validation']
    assert 'private-secret' not in json.dumps(row)


def test_postgres_graph_captures_idle_blocker_and_waiter_without_sql(postgres):
    with postgres.begin() as connection:
        connection.execute(text('CREATE TABLE graph_fixture(id integer PRIMARY KEY, value text)'))
        connection.execute(text("INSERT INTO graph_fixture VALUES (1,'private-secret')"))
    blocker=postgres.connect(); blocker.begin()
    blocker.execute(text('SELECT * FROM graph_fixture WHERE id=1 FOR UPDATE'))
    blocker_pid=blocker.scalar(text('SELECT pg_backend_pid()'))
    waiter=postgres.connect(); waiter.begin()
    waiter_pid=waiter.scalar(text('SELECT pg_backend_pid()'))
    waiter.execute(text("SET LOCAL statement_timeout='10s'"))
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending=pool.submit(waiter.execute,text("UPDATE graph_fixture SET value='private-secret' WHERE id=1"))
        try:
            deadline=time.monotonic()+5
            while time.monotonic()<deadline:
                with postgres.connect() as check:
                    ids=check.scalar(text('SELECT pg_blocking_pids(:pid)'),dict(pid=waiter_pid))
                if blocker_pid in ids:break
                time.sleep(.02)
            else:pytest.fail('Waiter did not block')
            with Session(postgres) as session:
                result=main.postgres_diagnostic_snapshot(session)
            rows={row['pid']:row for row in result['queries']['blocking_sessions']}
            assert blocker_pid in rows[waiter_pid]['blocked_by']
            assert rows[blocker_pid]['state']=='idle in transaction'
            assert rows[waiter_pid]['statement_kind']=='UPDATE'
            assert rows[blocker_pid]['backend_start'] and rows[blocker_pid]['xact_start']
            assert 'private-secret' not in json.dumps(result,default=str)
            from app.production_migrations import PRODUCTION_SCHEMA_VERSION
            assert result['expected_schema_revision']==PRODUCTION_SCHEMA_VERSION
            assert result['error_details']['schema_receipts']['sqlstate']=='42P01'
        finally:
            blocker.rollback(); pending.result(timeout=10)
            waiter.rollback(); waiter.close(); blocker.close()


def test_capacity_compares_current_samples_and_exports_only_known_inputs(http_runtime, monkeypatch):
    from app import diagnostic_capacity, console_read_models, main
    from datetime import timedelta
    now = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    data = dict(reason='OBSERVED', valid_until=now-timedelta(seconds=2), sample_at=now-timedelta(seconds=32),
                sample_basis=[[i, now.isoformat(), 500] for i in range(3)],
                occupancy=dict(leased_objects=1, batches={'1': 4}, secret='private-value'),
                rate_inputs=dict(active_forecast_mbps=700, hidden='private-value'),
                windows=[dict(expires_at=now, remaining_bytes=100, private='private-value')])
    monkeypatch.setattr(console_read_models, 'read_snapshot',
                        lambda *args, **kw: dict(availability='AVAILABLE', payload=data))
    with Session(http_runtime[0]) as session:
        result = diagnostic_capacity.capacity(session)
    assert result['remaining_s'] == -2 and result['sample_age_s'] == 32
    assert not result['basis_matches'] and 'private-value' not in str(result)
    assert result['accounted_batches'] == [dict(queue_item_id=1, batch_id=4)]
    assert diagnostic_capacity.limits()['express']['max_batch_parts'] == 4


def test_operational_metadata_does_not_read_inventory_or_artifact_bodies(http_runtime):
    engine,_=http_runtime
    statements=[]
    event.listen(engine,'before_cursor_execute',lambda _a,_b,sql,*args:statements.append(sql))
    with Session(engine) as session:
        capture=Collector(session)
        result=evidence.operational_snapshots(session,capture)
    assert {'restore-attempts.json','restore-preparations.json','import-missing-receipts.json','executive-csv-pending.json',
        'executive-report-configurations.json','executive-report-jobs.json','executive-report-projects.json'} <= result.keys()
    sql='\n'.join(s for s in statements if s.lstrip().upper().startswith('SELECT')).lower()
    assert 'from objects' not in sql and '.body' not in sql and '.csv_body' not in sql
    assert '.par_encrypted' not in sql and '.file_body' not in sql
    assert 'parameters_json' not in sql and 'owner_label' not in sql and 'request_key' not in sql
    assert 'restore_submission_preparations.context_json' not in sql
    assert all(item['available'] for item in result.values()),capture.errors
    assert result['express-discovery.json'] == {'available': True, 'runs': {}}


def test_discovery_dataset_preserves_runs_and_isolates_failures(http_runtime, monkeypatch):
    from app import express_discovery
    engine, _ = http_runtime
    name = 'express-discovery.json'
    with Session(engine) as session:
        monkeypatch.setattr(express_discovery, 'summaries', lambda db: {42: {'enabled': True}})
        data = evidence.operational_snapshots(session, Collector(session))[name]
        assert json.loads(json.dumps(data)) == {'available': True, 'runs': {'42': {'enabled': True}}}

        def unavailable(db):
            raise RuntimeError('private-provider-message')
        monkeypatch.setattr(express_discovery, 'summaries', unavailable)
        capture = Collector(session)
        result = evidence.operational_snapshots(session, capture)
        assert not result[name]['available'] and name in capture.errors
        assert 'private-provider-message' not in str(result[name])
        assert result['raiju-display-samples.json']['available']


def test_collection_errors_expose_sqlstate_not_sql_or_binds():
    from sqlalchemy.exc import OperationalError
    original=RuntimeError('password=private-secret SQL')
    original.sqlstate='55P03'
    def fail():raise OperationalError('secret SQL',{'password':'private-secret'},original)
    capture=Collector(None)
    result=capture.get('blocked',fail)
    assert result['sqlstate']=='55P03' and 'private' not in str(capture.errors)
    assert capture.coverage['blocked']['available'] is False


def test_kernel_oom_evidence_survives_restart_without_copying_kernel_message():
    value=dict(MESSAGE='Out of memory: Killed process 3539438 (uvicorn) total-vm:999kB anon-rss:123kB file-rss:1kB shmem-rss:0kB private-path=/private/patient',
        __REALTIME_TIMESTAMP='1796763777000000',_BOOT_ID='a'*32,PRIVATE='secret')
    def run(args,**options):
        assert options['timeout']==2 and '--lines=40' in args and '_TRANSPORT=kernel' in args
        return SimpleNamespace(returncode=0,stdout=json.dumps(value).encode())
    result=host.kernel_memory_events(run)
    row=result['events'][0]
    assert row['event']=='OOM_KILL' and row['pid']==3539438 and row['process_name']=='uvicorn'
    assert row['anon_rss_bytes']==123*1024 and row['at'] and row['boot_id']=='a'*32
    assert 'private' not in json.dumps(result) and 'secret' not in json.dumps(result)


@pytest.mark.parametrize('detail,code,line',[
    ('Line 15 must use the s3://bucket/key format','IMPORT_URI_FORMAT',15),
    ("Line 17 belongs to bucket 'private-source', but the selected source uses 'private-other'",'IMPORT_BUCKET_MISMATCH',17),
    ('The import contains no S3 object URIs','IMPORT_EMPTY',None),
    ('Storage class private-class is not available in the current source discovery','STORAGE_CLASS_UNAVAILABLE',None)])
def test_known_http_errors_classify_reason_without_retaining_user_values(detail,code,line):
    import asyncio
    from fastapi import HTTPException
    request=SimpleNamespace(state=SimpleNamespace())
    response=asyncio.run(diagnostic_http.http_exception(request,HTTPException(422,detail)))
    assert response.status_code==422
    assert request.state.diagnostic_error['error_code']==code
    assert request.state.diagnostic_error.get('input_line')==line
    assert 'private' not in str(request.state.diagnostic_error)
