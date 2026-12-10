"""Opt-in measured scheduler comparison over the real bounded Root and SQL.

Run both variants, sequentially, with RAIJIN_KEI_BENCHMARK=1. The baseline
uses the retained combined scheduler, not an old binary/container. Resources
are a fixed test admission sample; cloud consumers are absent in BOTH cases.
Actual Event.wait delays are measured, not estimated or replaced by a fake clock.
"""
import json
import os
import resource
import hashlib
import platform
from pathlib import Path
import time
from collections import Counter
from threading import Event

import pytest
from sqlalchemy import event

from test_maintenance_http import http_runtime
from test_cost_pricing_reads_postgres import pricing_postgres
from test_executive_summary_view import summary_service
from test_executive_preparation_quantum import quantum_db
from app import console_read_models as rm, console_read_worker as worker, host_resources

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_KEI_BENCHMARK')!='1',reason='Opt-in measured Kei benchmark')


@pytest.mark.parametrize('position,mode',[
    ('AB1','combined'),('AB2','producer'),('BA1','producer'),('BA2','combined')])
def test_initial_executive_publication(quantum_db,monkeypatch,record_property,position,mode):
    engine,_client=quantum_db
    budget=worker.Budget(batch_size=200,max_batch_size=200)
    sample=host_resources.Snapshot(total_bytes=8*host_resources.GIB,
        available_bytes=4*host_resources.GIB,own_limit_bytes=host_resources.GIB,
        own_used_bytes=256*host_resources.MIB,load_ratio=0,io_wait_ratio=0)
    def admitted(self):
        self.sample=sample
        return True
    monkeypatch.setattr(worker.automation.Admission,'allowed',admitted)
    consumer_calls=[]
    def no_consumer_work(_engine):
        consumer_calls.append(True)
        return False
    for owner,name in ((worker.executive_exports,'advance'),(worker.scheduled,'advance'),
            (worker.scheduled,'publish'),(worker.reports,'advance'),(worker.reports,'publish')):
        monkeypatch.setattr(owner,name,no_consumer_work)
    stop=Event()
    actual_wait=stop.wait
    waits=[]
    def wait(seconds):
        started=time.perf_counter()
        result=actual_wait(seconds)
        waits.append(time.perf_counter()-started)
        return result
    monkeypatch.setattr(stop,'wait',wait)
    statements=[]
    def sql(_c,_cursor,statement,*_args):statements.append(statement.split(None,1)[0].upper())
    units,points=[],{}
    consume=rm.consume_if_enabled
    started=time.perf_counter()
    cpu_started=time.process_time()
    def measure_unit(*args,**kwargs):
        result=consume(*args,**kwargs)
        units.append(dict(lane=result.get('preparation_lane'),processed=result.get('processed',0),
            inventory_processed=result.get('inventory_processed',0),
            processing_seconds=result.get('processing_seconds',0)))
        # Completion is published user-visible data, not a numeric cursor ID.
        with engine.connect() as connection:
            for project in (1,7):
                try:point=rm.published_payload(connection,'executive',project,isolate_sources=True)
                except rm.ProjectionPreparing:continue
                if all(row['summary']['state']=='AVAILABLE' for row in point['sources']):
                    points[project]=point
        if len(points)==2:
            stop.set()
        assert len(units)<=80 and time.perf_counter()-started<180,'Initial publication did not finish within benchmark bounds'
        return result
    failures=[]
    def measured(*args,**kwargs):
        try:return measure_unit(*args,**kwargs)
        except BaseException as error:
            # The production worker retries ordinary failures. A benchmark
            # must stop and fail, not hide a broken assertion in that loop.
            failures.append(type(error).__name__)
            stop.set()
            raise
    monkeypatch.setattr(rm,'consume_if_enabled',measured)
    event.listen(engine,'before_cursor_execute',sql)
    try:
        worker.start(engine,mode=mode,budget=budget,stop=stop,blocking=True)
    finally:
        event.remove(engine,'before_cursor_execute',sql)
    elapsed=time.perf_counter()-started
    assert not failures,failures
    semantic={str(key):{name:point[name] for name in
        ('source_count','total_files','total_size_bytes','total_oci_files','total_oci_size_bytes')}
        for key,point in points.items()}
    assert semantic=={'1':dict(source_count=1,total_files=1000,total_size_bytes=10000,
        total_oci_files=0,total_oci_size_bytes=0),'7':dict(source_count=1,total_files=2,
        total_size_bytes=400,total_oci_files=1,total_oci_size_bytes=100)}
    report=dict(protocol=1,scenario='initial_1000_and_2_objects',variant=mode,position=position,
        backend=engine.dialect.name,batch_size=200,unit_budget_seconds=2,
        python=platform.python_version(),logical_cpu_count=os.cpu_count(),
        code_sha256={name:hashlib.sha256(Path(name).read_bytes()).hexdigest() for name in (
            'app/console_read_worker.py','app/console_read_models.py','app/console_executive_readiness.py',
            'tests/test_statistics_benchmark.py')},
        admission='fixed_test_sample_not_container_limits',consumer_work='absent',
        baseline='retained_combined_scheduler_not_old_binary',
        metrics=dict(wall_seconds=round(elapsed,6),cpu_seconds=round(time.process_time()-cpu_started,6),
            actual_poll_wait_seconds=round(sum(waits),6),sql_statements=len(statements),
            sql_verbs=dict(Counter(statements)),root_units=len(units),
            root_lanes=dict(Counter(unit['lane'] or 'GENERAL' for unit in units)),
            objects_published=1002,objects_per_wall_second=round(1002/elapsed,3),
            consumer_probes=len(consumer_calls),
            process_peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024),
        semantic=semantic,limitations=['small synthetic inventory','same Root in both variants',
            'no cloud traffic or transfer contention','RSS is process-wide high-water mark including setup',
            'completion observations included in measured wall time and SQL count'])
    record_property('kei_benchmark',json.dumps(report,sort_keys=True))
    print('KEI_BENCHMARK '+json.dumps(report,sort_keys=True))
