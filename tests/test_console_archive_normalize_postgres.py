"""Real admission query on toasted legacy Texts; never load denied bodies."""

from datetime import datetime,timezone
import json
import time
import tracemalloc

import pytest
from sqlalchemy import event,insert,text,update

from app import main,console_archive_normalize as normalize
from test_console_archive_normalize import legacy,session,conversion_lock,raw_queries,totals
from test_console_batch_driver import isolated_database_advisory_key


def test_utf8_toasted_admission_uses_natural_pk_and_size_headers_not_body_size_work(legacy):
    if legacy.engine.dialect.name!='postgresql':pytest.skip('PostgreSQL TOAST admission plan')
    count=2000
    with legacy.engine.begin()as connection:
        connection.execute(insert(main.Wave),[dict(id=n,source_id=1,name='extra-'+str(n),max_bytes=1,
            restore_days=4,restore_tier='BULK',status='SUPERSEDED')for n in range(2,count+2)])
        connection.execute(insert(main.WaveRecoverySnapshot),[dict(wave_id=n,successor_run_id=1,
            created_at=datetime(2026,12,3,tzinfo=timezone.utc),report_json='{}',objects_json='[]',manifest_csv='')
            for n in range(2,count+2)])
        connection.execute(text('ANALYZE wave_recovery_snapshots'))
    original=json.loads(legacy.bodies['report_json']);evidence=[]
    for size in (1_000_000,16_000_000,32_000_000):
        body=json.dumps(dict(original,padding='x'*size),ensure_ascii=False)
        with legacy.engine.begin()as connection:
            connection.execute(update(main.WaveRecoverySnapshot).where(main.WaveRecoverySnapshot.wave_id==1).values(report_json=body))
        queries=[]
        def record(_c,_cu,sql,parameters,*_):queries.append((sql,dict(parameters)if isinstance(parameters,dict)else parameters))
        event.listen(legacy.engine,'before_cursor_execute',record)
        tracemalloc.start();started=time.monotonic()
        try:
            inspection=normalize.inspect_archive(legacy.engine,1)
            denied=normalize.normalize(legacy.engine,1,max_bytes=1,budget_seconds=10)
            peak=tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop();event.remove(legacy.engine,'before_cursor_execute',record)
        elapsed=time.monotonic()-started
        assert inspection['size_bytes']['report_json']==len(body.encode('utf-8'))
        assert denied['state']=='ADMISSION_REQUIRED'and not raw_queries([' '.join(sql.lower().split())for sql,_ in queries])
        assert peak<4_000_000  # Python-only incremental peak, not whole PostgreSQL/RSS.
        sql,parameters=next((sql,parameters)for sql,parameters in queries if sql.lower().startswith('select octet_length(wave_recovery_snapshots.report_json)'))
        with legacy.engine.connect()as connection:
            plan=connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql,parameters).scalar()[0]['Plan']
        blocks=sum(plan.get(kind+' '+action+' Blocks',0)for kind in('Shared','Local')for action in('Hit','Read'))
        assert plan['Node Type']=='Index Scan'and plan['Actual Rows']==1
        assert plan.get('Rows Removed by Filter',0)==0 and blocks<30
        evidence.append(dict(input_bytes=size,blocks=blocks,query_ms=plan['Actual Total Time'],
            inspect_and_deny_seconds=round(elapsed,4),python_peak_bytes=peak))
    assert totals(legacy)==(0,0,0)
    print('Admission evidence:',json.dumps(evidence))


def test_admitted_multi_megabyte_conversion_has_one_body_read_and_no_growing_encoded_copy(legacy):
    if legacy.engine.dialect.name!='postgresql':pytest.skip('PostgreSQL conversion resource measurement')
    original=json.loads(legacy.bodies['report_json'])
    body=json.dumps(dict(original,padding='x'*(8*1024*1024)),ensure_ascii=False)
    with legacy.engine.begin()as connection:
        connection.execute(update(main.WaveRecoverySnapshot).where(main.WaveRecoverySnapshot.wave_id==1).values(report_json=body))
    measured=normalize.inspect_archive(legacy.engine,1)
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(legacy.engine,'before_cursor_execute',record)
    tracemalloc.start();started=time.monotonic()
    try:
        result=normalize.normalize(legacy.engine,1,budget_seconds=30)
        peak=tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop();event.remove(legacy.engine,'before_cursor_execute',record)
    elapsed=time.monotonic()-started
    assert result['state']=='NORMALIZED'and result['changed']is True
    assert len(raw_queries(statements))==1 and result['capture']['fields']['report_json']['bytes']==len(body.encode('utf-8'))
    # Python Unicode can itself use four bytes per character. The byte
    # admission is not an RSS quota; this measures incremental Python memory.
    assert peak<8*measured['total_bytes']
    assert totals(legacy)[::2]==(3,3)
    print('Conversion evidence:',json.dumps(dict(total_bytes=measured['total_bytes'],seconds=round(elapsed,4),python_peak_bytes=peak)))
