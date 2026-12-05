"""Actual Root consume/flush while metadata/object writes stay continuous."""
import csv
import io
from datetime import datetime,timezone
from uuid import uuid4

import pytest
from sqlalchemy import select, update
from sqlalchemy.orm import sessionmaker

from app import main, maintenance, console_read_models as rm, console_export_runtime as runtime
from app import console_export_resources as resources, console_export_jobs as jobs, console_export_store as files
from app import console_export_report_snapshot as frozen, console_export_report_integrity as integrity
from test_console_read_models_integration import fixture
from test_console_read_models import settle
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture(params=['sqlite','postgresql'])
def root(request):
    if request.param=='sqlite':
        yield request.getfixturevalue('fixture')
        return
    engine=request.getfixturevalue('pricing_postgres')
    factory=sessionmaker(bind=engine,expire_on_commit=False)
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        maintenance.locked_control(connection)
        rm.install(connection)
    with factory.begin() as session:
        session.add(main.RuntimeSettings(id=1))
        project=main.MigrationProject(name='Native report fixture');session.add(project);session.flush()
        source=main.Source(name='source',s3_bucket='dummy',aws_region='us-east-1',destination_bucket='dummy',
            migration_project_id=project.id,status='DISCOVERED',discovery_completed_at=datetime.now(timezone.utc))
        session.add(source);session.flush()
        session.add_all([main.ObjectRecord(source_id=source.id,object_key=key,size_bytes=size,storage_class='STANDARD',state=state,
            transferred_at=datetime.now(timezone.utc) if state=='TRANSFERRED' else None)
            for key,size,state in [('copied',1000,'TRANSFERRED'),('adopted',500,'PRESENT_IN_DESTINATION'),('waiting',500,'DISCOVERED')]])
        project_id,source_id=project.id,source.id
    rm.start_bootstrap(engine);settle(engine)
    yield engine,factory,project_id,source_id


def test_actual_root_starts_at_quiet_boundary_and_copies_before_flush_during_continuous_changes(root,tmp_path,monkeypatch):
    engine,factory,project_id,source_id=root
    with factory.begin() as session:
        wave=main.Wave(source_id=source_id,name='native-wave',max_bytes=1024**4,restore_days=7,restore_tier='BULK')
        session.add(wave);session.flush();wave_id=wave.id
        objects=list(session.scalars(select(main.ObjectRecord).where(main.ObjectRecord.source_id==source_id).order_by(main.ObjectRecord.id)))
        objects[0].wave_id=objects[1].wave_id=wave_id
        object_id=objects[0].id
    settle(engine)
    store=files.Store(tmp_path/'root-native');store.initialize();store.bind_identity('e'*32)
    config=runtime.Config(store,'a'*64,'d'*32,'e'*32)
    monkeypatch.setattr(runtime,'configured',lambda:config)
    with engine.begin() as connection:
        assert integrity.install(connection)
        resources.configure(connection,tenant='root-owner',binding=config.binding,enabled=True,
            policy=resources.Policy(min_free_bytes=1))
        job=resources.request(connection,binding=config.binding,owner=7,kind='source-report',scope=source_id,
            request_key=uuid4().hex,byte_limit=4*1024**2,input_limit=16*1024**2,retention_seconds=3600)
        current=rm.state(connection)
        point_version=(current['version']//32+1)*32+24
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=point_version))
    with factory.begin() as session:
        session.get(main.ObjectRecord,object_id).size_bytes=2000
    first=rm._consume(engine,batch_size=8,budget_seconds=10)
    assert first['processed']==0 and first['export_processed']==1
    with engine.connect() as connection:
        captured=frozen._frame(connection,job['job_id'])
        assert captured is not None and captured['state']=='CAPTURING' and captured['root_version']==point_version
    saw_copy=False
    for iteration in range(100):
        with factory.begin() as session:
            session.get(main.Source,source_id).name=f'source-busy-{iteration}'
            session.get(main.ObjectRecord,object_id).size_bytes+=1
        result=rm._consume(engine,batch_size=64,budget_seconds=10)
        assert result['processed']+result['inventory_processed']<=64
        saw_copy |= result['export_cow_processed']>0
        with engine.connect() as connection:
            ready=jobs.get(connection,job['job_id'],tenant='root-owner',owner=7)
            assert ready['state'] not in {'FAILED','CANCELLED','EXPIRED'},ready['error_code']
            if ready['state']=='READY':break
    else:
        raise AssertionError('Continuous object/metadata traffic starved native export')
    assert saw_copy
    body=b''.join(jobs.output(engine,store,ready,signing_key=config.signing_key,signing_generation=config.signing_generation))
    rows=list(csv.reader(io.StringIO(body.decode('utf-8'))))
    assert len(rows)==2 and rows[1][0]=='source' and rows[1][2]=='native-wave'
    assert rows[1][4:9]==['2','1500','1','1000','0']
    assert ready['point']['root_version']==point_version
    # A caller can run more than one logical unit in one outer transaction.
    # A marker from an earlier empty unit MUST NOT bless a later dirty flush.
    with rm.projection_transaction(engine) as connection:
        assert rm._lock(connection)
        second=resources.request(connection,binding=config.binding,owner=7,kind='source-report',scope=source_id,
            request_key=uuid4().hex,byte_limit=4*1024**2,input_limit=16*1024**2,retention_seconds=3600)
        current=rm.state(connection)
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(
            version=current['version']+(25-current['version']%32)%32))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==object_id)
            .values(size_bytes=main.ObjectRecord.size_bytes+1))
        connection.info['console_export_capture_boundary']=connection.get_transaction()
        dirty=rm._consume(engine,batch_size=1000,budget_seconds=10,_connection=connection,_scheduled=True)
        assert dirty['processed']>0
        assert frozen._frame(connection,second['job_id']) is None
        assert resources.reservation(connection,second['job_id'])['wait_code']=='EXPORT_REPORT_BOUNDARY_PENDING'
