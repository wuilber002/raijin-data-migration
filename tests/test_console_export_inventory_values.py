"""Bounded original inventory header, not frozen export membership or bodies."""
import json

import pytest
from sqlalchemy import event,select,update,delete

from app import console_export_inventory_values as values,console_export_original_versions as versions
from app import console_export_inputs as inputs,console_export_jobs as jobs
from test_console_export_original_versions import original,pricing_postgres,unit,prepare,AT


def read(engine,identity=1,**options):
    with unit(engine,**options) as (connection,budget):return values.object_header(connection,identity,budget)


def test_watched_fields_and_header_strings_match_the_real_domain_models():
    from app import main
    from sqlalchemy import String
    for kind,fields in versions.TRACKED.items():
        assert set(fields)<=set(main.Base.metadata.tables[kind].c.keys())
    assert all(isinstance(main.ObjectRecord.__table__.c[field].type,String) for field in values.STRINGS)


def test_header_preserves_all_scalar_csv_values_and_exact_unicode_byte_sizes(original):
    engine,tables=original;prepare(engine,('objects',))
    table=tables['objects'];body='{"key":"😀,\"quoted\"\nvalue"}'*10000
    with engine.begin() as connection:
        connection.execute(update(table).values(object_key='ação/😀,"file\n.txt',destination_object_key='',
            metadata_json=body,tags_json='{}',size_bytes=5*1024**4,is_current_revision=True))
    packet=read(engine)
    assert packet['stamp']['kind']=='objects' and packet['stamp']['identity_id']==1
    assert packet['values']['object_key']=='ação/😀,"file\n.txt' and packet['values']['destination_object_key']==''
    assert packet['values']['source_id']==packet['values']['wave_id']==11
    assert packet['values']['size_bytes']==5*1024**4 and packet['values']['is_current_revision'] is True
    assert packet['text_bytes']==dict(metadata_json=len(body.encode('utf-8')),tags_json=2)
    assert set(packet['values'])=={'id','source_id','wave_id','is_current_revision','size_bytes',*values.STRINGS,*values.DATES}
    assert packet['values']['last_modified'].startswith(AT.isoformat()[:19])
    assert 'metadata_json' not in packet['values'] and body[:100] not in json.dumps(packet)
    assert len(json.dumps(packet).encode('utf-8'))<values.HEADER_BYTES


def test_single_native_query_keeps_values_and_stamp_together_without_reading_bodies(original):
    engine,tables=original;prepare(engine,('objects',))
    statements=[]
    def observe(_c,_cur,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:before=read(engine)
    finally:event.remove(engine,'before_cursor_execute',observe)
    sql=[query for query in statements if 'from objects ' in query]
    assert len(sql)==1 and 'console_export_original_epochs' in sql[0] and 'console_export_original_control' in sql[0]
    assert not any(token in sql[0] for token in ('objects.metadata_json,','objects.tags_json,','count(','sum('))
    with engine.begin() as connection:
        connection.execute(update(tables['objects']).values(source_id=12,state='changed',tags_json='new'))
    after=read(engine)
    assert before['stamp']['revision']!=after['stamp']['revision']
    assert after['values']['source_id']==12 and after['values']['state']=='changed' and after['text_bytes']['tags_json']==3


def test_nullables_empty_values_historical_membership_and_missing_rows_remain_explicit(original):
    engine,tables=original;prepare(engine,('objects',))
    with engine.begin() as connection:
        connection.execute(update(tables['objects']).values(wave_id=None,is_current_revision=False,
            version_id=None,etag=None,storage_class=None,archive_status=None,delivery_integrity_status=None,
            last_modified=None,delivery_integrity_verified_at=None,metadata_json='',tags_json=''))
    packet=read(engine)
    assert packet['values']['is_current_revision'] is False and packet['values']['wave_id'] is None
    assert all(packet['values'][field] is None for field in (*values.NULLABLE,*values.DATES))
    assert packet['text_bytes']==dict(metadata_json=0,tags_json=0)
    with engine.begin() as connection:connection.execute(delete(tables['objects']))
    assert read(engine) is None  # Absence is not a zero-sized frozen row.


def test_missing_tracking_or_exhausted_budget_never_reads_original_values(original):
    engine,_tables=original
    with pytest.raises(jobs.Unavailable,match='GUARD_UNAVAILABLE'):read(engine)
    prepare(engine,('objects',))
    statements=[]
    def observe(_c,_cur,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        with pytest.raises(inputs.Deferred):read(engine,bytes=versions.VERIFY_BYTES)
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert not any('from objects ' in query for query in statements)


def test_oversized_original_varchar_is_rejected_not_truncated_or_materialized(original):
    engine,tables=original;prepare(engine,('objects',))
    with engine.begin() as connection:connection.execute(update(tables['objects']).values(object_key='x'*1000000))
    with pytest.raises(jobs.Unavailable,match='SCALARS_INCOMPATIBLE'):read(engine)


def test_deadline_after_native_read_refuses_header_and_removes_sql_guard(original):
    import time
    from sqlalchemy import text
    engine,_tables=original;prepare(engine,('objects',))
    with unit(engine) as (connection,budget):
        def expire(_c,_cursor,sql,*_a):
            if 'from objects ' in ' '.join(sql.lower().split()):budget.deadline=time.monotonic()-1
        event.listen(connection,'after_cursor_execute',expire)
        try:
            with pytest.raises(inputs.Deferred):values.object_header(connection,1,budget)
        finally:event.remove(connection,'after_cursor_execute',expire)
        assert connection.scalar(text('SELECT 1'))==1


def test_postgres_native_header_buffers_do_not_follow_large_toasted_metadata_body(original):
    from sqlalchemy import text
    engine,_tables=original
    if engine.dialect.name!='postgresql':pytest.skip('PostgreSQL TOAST and actual buffer accounting')
    prepare(engine,('objects',))
    def buffers():
        with engine.connect() as connection:
            query=str(values._statement(connection,1).compile(dialect=connection.dialect,
                compile_kwargs={'literal_binds':True}))
            plan=connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+query).scalar()[0]['Plan']
            return plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0)
    small=buffers()
    with engine.begin() as connection:
        # Explicit local fixture work, not a producer/HTTP aggregate. This
        # yields2MiB of poorly compressible valid JSON without fetching it.
        connection.execute(text("UPDATE objects SET metadata_json='{\"v\":\"'||"
            "(SELECT string_agg(md5(n::text),'') FROM generate_series(1,65536) n)||'\"}' WHERE id=1"))
    large=read(engine)
    assert large['text_bytes']['metadata_json']==2*1024**2+8
    assert buffers()<=small+16
