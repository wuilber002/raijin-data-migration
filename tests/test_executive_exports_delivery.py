"""Publication gates: additive migration, concurrent intent and bounded scale."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
import tracemalloc
from uuid import uuid4

import pytest
from sqlalchemy import event, select, text

from app import executive_exports as exports, main, console_read_models as producer
from app.production_migrations import migrate, PRODUCTION_SCHEMA_VERSION, ProductionMigrationError
from test_executive_exports import service, queue, state, age_out
from test_executive_summary_csv import source, point, parsed
from test_restored_transfer_priority import session


def test_revision119_is_additive_and_does_not_activate_or_replay_readers(service):
    migrate(service,main.Base.metadata)
    with service.begin() as c:
        exports.metadata.drop_all(c)
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=119'))
        receipts=c.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')).all()
        current=producer.state(c)
        routes=c.execute(select(producer.routes)).all()
    statements=[]
    def trace(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(service,'before_cursor_execute',trace)
    try:
        assert migrate(service,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(service,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(service,'before_cursor_execute',trace)
    with service.connect() as c:
        assert producer.state(c)==current and c.execute(select(producer.routes)).all()==routes
        assert c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<119 ORDER BY version')).all()==receipts
        assert c.execute(select(exports.jobs)).first() is None
        assert c.execute(select(exports.artifacts)).first() is None
        assert c.scalar(select(exports.control.c.artifact_bytes))==0
    assert not any(' from '+name+' ' in sql for sql in statements for name in (
        'objects','transfer_queue_items','console_read_cells','console_read_ledger'))
    assert not any(sql.startswith(('update console_read_', 'delete from console_read_')) for sql in statements)


def test_receipted119_missing_table_is_rejected_before_any_repair(service):
    migrate(service,main.Base.metadata)
    with service.begin() as c:
        exports.jobs.drop(c)
    statements=[]
    def trace(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(service,'before_cursor_execute',trace)
    try:
        with pytest.raises(ProductionMigrationError):migrate(service,main.Base.metadata)
    finally:event.remove(service,'before_cursor_execute',trace)
    assert not any(sql.startswith(('create ','alter ','insert ','update ','delete ')) for sql in statements)


def test_simultaneous_identical_intents_share_one_durable_job(service):
    key=uuid4().hex
    if service.dialect.name=='postgresql':
        barrier=Barrier(2)
        def request():
            barrier.wait(timeout=5)
            return queue(service,key)['id']
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures=[pool.submit(request) for _ in range(2)]
            ids=[future.result(timeout=10) for future in futures]
    else:
        # The SQLite fixture shares one DBAPI connection, unlike production.
        ids=[queue(service,key)['id'] for _ in range(2)]
    assert len(set(ids))==1
    with service.connect() as c:assert len(c.execute(select(exports.jobs)).all())==1


def test_maximum_source_count_has_bounded_memory_independent_of_object_counts(service,monkeypatch,record_property):
    raw=point([source(i+1,name=f'source-{i:05d}',count=7_654_322,delivered=3_000_000,
        size=10**15,confirmed=5*10**14) for i in range(exports.MAX_SOURCES)])
    tracemalloc.start()
    try:
        artifact=exports.csv.render(raw)
        _,peak=tracemalloc.get_traced_memory()
    finally:tracemalloc.stop()
    record_property('renderer_peak_bytes',peak)
    record_property('source_rows',artifact.rows)
    assert peak<32*1024**2 and len(artifact.body)<exports.MAX_BODY
    assert artifact.rows==5000 and len(parsed(artifact))==5001
    monkeypatch.setattr(producer,'published_payload',lambda *_a,**_kw:raw)
    row=queue(service)
    assert exports.advance(service) and state(service,row)['rows']==5000
    too_many=point(raw['sources']+[source(5001,name='extra')])
    monkeypatch.setattr(producer,'published_payload',lambda *_a,**_kw:too_many)
    age_out(monkeypatch)
    rejected=queue(service);assert exports.advance(service)
    assert state(service,rejected)['state']=='FAILED'
    assert state(service,rejected)['error_code']=='EXECUTIVE_EXPORT_SOURCE_LIMIT'
    assert state(service,row)['state']=='READY'
