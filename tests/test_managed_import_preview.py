"""Cross-batch comparison against the existing import-planning contract."""
import random
from urllib.parse import quote

import pytest
from sqlalchemy import create_engine, event, select, text, update
from sqlalchemy.orm import Session, sessionmaker

from test_maintenance_http import http_runtime  # Configure isolated application imports.
from test_cost_pricing_reads_postgres import pricing_postgres
from app import main, managed_import_preview


@pytest.mark.parametrize('backend',['sqlite','pricing_postgres'])
def test_varied_order_and_chunk_boundaries_preserve_complete_preview(request,backend,monkeypatch):
    engine=(create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite'
            else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    factory=sessionmaker(bind=engine,expire_on_commit=False)
    monkeypatch.setattr(main,'PRIORITIZED_WAVE_IMPORT_QUERY_CHUNK',7)
    with factory.begin() as session:
        source=main.Source(name='batch-reference',s3_bucket='preview-bucket',aws_region='us-east-1',destination_bucket='dest')
        session.add(source);session.flush();identity=source.id
        for i in range(35):
            session.add(main.ObjectRecord(source_id=identity,object_key=f'chave-{i:02}-á&',
                size_bytes=[0,1,7,8,9,16,100][i%7],storage_class=['STANDARD','GLACIER'][i%2],
                state='WAVE_ASSIGNED' if i%5==0 else 'DISCOVERED',is_current_revision=True,
                version_id=f'v-{i}' if i%3 else None,etag=f'tag-{i}' if i%4 else None))
    try:
        for seed in range(24):
            rng=random.Random(seed)
            keys=[f'chave-{i:02}-á&' for i in range(35)]+[f'ausente-{i:02}-ç' for i in range(15)]
            rng.shuffle(keys);keys+=rng.sample(keys,10)
            payload=main.PrioritizedWaveImport(content='\n'.join('s3://preview-bucket/'+quote(key,safe='') for key in keys),
                max_bytes=[1,7,8,16,100][seed%5],restore_days=3,restore_tier='BULK',
                storage_class=['','GLACIER','STANDARD'][seed%3])
            with factory() as session:
                source=session.get(main.Source,identity)
                reference=main.prioritized_wave_import_response(main.prioritized_wave_import_preview(session,source,payload))
            with factory() as session:
                source=session.get(main.Source,identity)
                actual=managed_import_preview.calculate(session,source,payload)
                assert not any(isinstance(item,main.ObjectRecord) for item in session.identity_map.values())
            assert actual==reference, f'mismatch for input seed {seed}'
    finally:
        if backend=='sqlite':engine.dispose()


def test_managed_preview_uses_one_postgres_snapshot_during_concurrent_change(pricing_postgres,monkeypatch):
    from fastapi import HTTPException
    engine=pricing_postgres;main.Base.metadata.create_all(engine)
    factory=sessionmaker(bind=engine,expire_on_commit=False)
    monkeypatch.setattr(main,'PRIORITIZED_WAVE_IMPORT_QUERY_CHUNK',1)
    with factory.begin() as session:
        source=main.Source(name='preview-snapshot',s3_bucket='snapshot-bucket',aws_region='us-east-1',destination_bucket='dest')
        session.add(source);session.flush();source_id=source.id
        a=main.ObjectRecord(source_id=source_id,object_key='a',size_bytes=1,storage_class='STANDARD',state='DISCOVERED',is_current_revision=True)
        b=main.ObjectRecord(source_id=source_id,object_key='b',size_bytes=2,storage_class='STANDARD',state='DISCOVERED',is_current_revision=True)
        session.add_all([a,b]);session.flush();second_id=b.id
    payload=main.PrioritizedWaveImport(content='s3://snapshot-bucket/a\ns3://snapshot-bucket/b',
        max_bytes=1000,restore_days=3,restore_tier='BULK')
    changed=[]
    def after_read(_connection,_cursor,sql,_params,_context,_many):
        if changed or 'from objects' not in ' '.join(sql.lower().split()):return
        changed.append(True)
        with engine.begin() as writer:
            writer.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==second_id).values(size_bytes=100))
    event.listen(engine,'after_cursor_execute',after_read)
    try:
        with factory() as session:
            response=main.preview_prioritized_wave_import(source_id,payload,session=session,managed_read=True)
            assert response['objects']==2 and response['bytes']==3
            connection=session.connection()
            assert connection.get_isolation_level()=='REPEATABLE READ'
            assert connection.scalar(text('SHOW transaction_read_only'))=='on'
        assert changed
        with factory() as verify:
            assert verify.scalar(select(main.ObjectRecord.size_bytes).where(main.ObjectRecord.id==second_id))==100
    finally:event.remove(engine,'after_cursor_execute',after_read)
    # The helper must never roll back or change an inherited read/write session.
    with factory() as session:
        session.execute(text('SELECT 1'))
        assert session.in_transaction()
        with pytest.raises(HTTPException) as failed:
            managed_import_preview.open_snapshot(session)
        assert failed.value.status_code==503 and session.in_transaction()
        session.rollback()


def test_managed_preview_budget_expires_before_next_batch(monkeypatch):
    from fastapi import HTTPException
    from types import SimpleNamespace
    source=SimpleNamespace(id=7,s3_bucket='bucket')
    payload=main.PrioritizedWaveImport(content='s3://bucket/key',max_bytes=10,restore_days=3,restore_tier='BULK')
    monkeypatch.setattr(main.import_discovery,'validate',lambda *_args,**_kwargs:None)
    monkeypatch.setattr(main,'require_discovered_storage_class',lambda *_args:'')
    monkeypatch.setattr(main,'prioritized_wave_import_selection',lambda *_args,**_kwargs:pytest.fail('Expired budget queried objects'))
    with pytest.raises(HTTPException) as failed:
        managed_import_preview.calculate(None,source,payload,deadline=0)
    assert failed.value.status_code==503


def test_database_cancellation_is_explicit_and_not_reported_as_waiting(monkeypatch):
    from fastapi import HTTPException
    from sqlalchemy.exc import DBAPIError
    class Cancelled(Exception):sqlstate='57014'
    payload=main.PrioritizedWaveImport(content='s3://bucket/key',max_bytes=10,restore_days=3,restore_tier='BULK')
    monkeypatch.setattr(managed_import_preview,'open_snapshot',lambda *_:None)
    monkeypatch.setattr(main.console_read_admission,'try_admit',lambda *_:True)
    monkeypatch.setattr(main,'active_source_or_409',lambda *_:object())
    monkeypatch.setattr(main,'require_non_overlapping_source_scope',lambda *_:None)
    monkeypatch.setattr(main.import_discovery,'validate',lambda *_args,**_kwargs:None)
    def cancelled(*_args,**_kwargs):raise DBAPIError('SELECT',{},Cancelled(),False)
    monkeypatch.setattr(managed_import_preview,'calculate',cancelled)
    with pytest.raises(HTTPException) as failed:
        main.preview_prioritized_wave_import(7,payload,session=None,managed_read=True)
    assert failed.value.status_code==503
    assert failed.value.headers['X-Raijin-Error-Code']=='IMPORT_PREVIEW_DATABASE_CANCELLED'


def test_postgres_statement_budget_respects_stricter_limit_and_cleans_up(pricing_postgres):
    import time
    from sqlalchemy.exc import DBAPIError
    engine=pricing_postgres
    with Session(engine) as session:
        connection=managed_import_preview.open_snapshot(session)
        connection.execute(text("SET LOCAL statement_timeout='250ms'"))
        with managed_import_preview.statement_budget(connection,time.monotonic()+30):
            assert connection.scalar(text('SHOW statement_timeout'))=='250ms'
        session.rollback()
    with Session(engine) as session:
        connection=managed_import_preview.open_snapshot(session)
        started=time.monotonic()
        with pytest.raises(DBAPIError) as cancelled:
            with managed_import_preview.statement_budget(connection,time.monotonic()+0.1):
                connection.execute(text('SELECT pg_sleep(1.5)'))
        assert getattr(cancelled.value.orig,'sqlstate',None)=='57014'
        assert time.monotonic()-started<2.5
        session.rollback()
        assert session.scalar(text('SELECT 1'))==1
