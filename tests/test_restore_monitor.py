"""Persistent display acknowledgement, real API authorization, no provider I/O."""
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import MetaData, create_engine, event, select, text

from app import main
from app.production_migrations import MIGRATION_DESCRIPTIONS, PRODUCTION_SCHEMA_VERSION, migrate, migration_checksum
from test_maintenance_http import http_runtime, client_for
from test_maintenance_postgres import postgres


@pytest.fixture
def samples(http_runtime):
    with main.SessionLocal() as session:
        project=main.MigrationProject(name='monitor-project')
        other=main.MigrationProject(name='another-project')
        session.add_all([project,other]);session.flush()
        source=main.Source(name='all-waves',s3_bucket='dummy',aws_region='us-east-1',destination_bucket='dummy',migration_project_id=project.id)
        second=main.Source(name='other-waves',s3_bucket='other',aws_region='us-east-1',destination_bucket='other',migration_project_id=other.id)
        session.add_all([source,second]);session.flush()
        waves=[]
        for status in ('DRAFT','PLANNED','RESTORE_SCHEDULED','RESTORING','PAUSED','FAILED','SUPERSEDED','COMPLETED'):
            wave=main.Wave(source_id=source.id,name='wave-'+status,status=status,max_bytes=1024,restore_days=3,restore_tier='BULK')
            session.add(wave);session.flush();waves.append(wave.id)
        session.add(main.Wave(source_id=second.id,name='outside',status='COMPLETED',max_bytes=1,restore_days=3,restore_tier='BULK'))
        session.add_all([
            main.ObjectRecord(source_id=source.id,wave_id=waves[-1],object_key='one',size_bytes=722,state=main.ObjectState.TRANSFERRED),
            main.ObjectRecord(source_id=source.id,wave_id=waves[-1],object_key='two',size_bytes=2*1024**4,state=main.ObjectState.VERIFIED),
        ])
        session.commit()
        return {'project':project.id,'other':other.id,'source':source.id,'waves':waves}


def test_all_states_without_tasks_are_present_and_completed_stats_are_preserved(samples):
    result=client_for('VIEWER').get(f"/api/restore-monitor?project_id={samples['project']}")
    assert result.status_code==200,result.text
    rows=result.json()['items']
    assert [row['wave_id'] for row in rows]==list(reversed(samples['waves']))
    assert [row['wave_id'] for row in rows if row['can_dismiss']]==samples['waves'][-1:]
    completed=rows[0]
    assert completed['transferred_files']==completed['total_files']==2
    assert completed['transferred_bytes']==completed['total_bytes']==722+2*1024**4
    assert result.json()['next_after_id'] is None


def test_removal_is_global_persistent_idempotent_and_does_not_delete_or_reprocess(samples):
    identity=samples['waves'][-1];path=f'/api/waves/{identity}/restore-monitor/dismiss'
    operator=client_for('OPERATOR')
    for _ in range(2):
        response=operator.post(path,json={'confirmed':True})
        assert response.status_code==200,response.text
        assert response.json()=={'wave_id':identity,'dismissed':True,'wave_preserved':True}
    rows=client_for('ADMIN').get('/api/restore-monitor').json()['items']
    assert identity not in [row['wave_id'] for row in rows]
    with main.SessionLocal() as session:
        wave=session.get(main.Wave,identity)
        assert wave.status=='COMPLETED' and wave.restore_monitor_dismissed_at
        assert len(list(session.scalars(select(main.ObjectRecord))))==2
        assert list(session.scalars(select(main.Task)))==[]
        assert list(session.scalars(select(main.RestoreAttempt)))==[]
        assert len(list(session.scalars(select(main.Event).where(main.Event.kind=='WAVE_RESTORE_MONITOR_DISMISSED'))))==1
        assert main.runtime_settings(session).continuous_transfer_drain_requested


def test_completed_is_checked_in_backend_and_confirmation_role_csrf_are_required(samples):
    completed=samples['waves'][-1]
    path=f'/api/waves/{completed}/restore-monitor/dismiss'
    assert TestClient(main.app).post(path,json={'confirmed':True}).status_code==401
    assert client_for('VIEWER').post(path,json={'confirmed':True}).status_code==403
    operator=client_for('OPERATOR')
    assert operator.post(path,json={'confirmed':True},headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    assert operator.post(path,json={'confirmed':False}).status_code==409
    assert operator.post(path,json={'confirmed':'true'}).status_code==422
    assert operator.post(path+f"?project_id={samples['other']}",json={'confirmed':True}).status_code==404
    for identity in samples['waves'][:-1]:
        assert operator.post(f'/api/waves/{identity}/restore-monitor/dismiss',json={'confirmed':True}).status_code==409
    with main.SessionLocal() as session:
        assert all(session.get(main.Wave,identity).restore_monitor_dismissed_at is None for identity in samples['waves'])


def test_pagination_covers_every_wave_without_silent_limit_and_rejects_invalid_cursor(samples):
    client=client_for('VIEWER');after=0;found=[]
    while True:
        response=client.get(f"/api/restore-monitor?project_id={samples['project']}&after_id={after}&limit=3")
        assert response.status_code==200,response.text
        data=response.json();found.extend(row['wave_id'] for row in data['items'])
        if data['next_after_id'] is None:break
        after=data['next_after_id']
    assert found==list(reversed(samples['waves']))
    for query in ('after_id=-1','after_id=9223372036854775808','limit=26','limit=0'):
        assert client.get('/api/restore-monitor?'+query).status_code==422


def test_reopened_wave_is_visible_even_with_an_old_display_acknowledgement(samples):
    identity=samples['waves'][-1]
    client_for('OPERATOR').post(f'/api/waves/{identity}/restore-monitor/dismiss',json={'confirmed':True})
    with main.SessionLocal() as session:
        session.get(main.Wave,identity).status='TRANSFER_DRAINING';session.commit()
    row=next(row for row in client_for('VIEWER').get('/api/restore-monitor').json()['items'] if row['wave_id']==identity)
    assert row['status']=='TRANSFER_DRAINING' and not row['can_dismiss']


def test_promoted_queue_cannot_fall_back_to_the_new_live_monitor_aggregate(samples,http_runtime):
    from app import console_read_models as rm
    engine,_=http_runtime
    with engine.begin() as connection:
        connection.execute(rm.control.insert().values(id=1,tenant_id='monitor-pilot',capture_enabled=True,
            baseline_complete=True,generation='a'*32,version=1,state='SHADOW',updated_at=main.utcnow(),consecutive_failures=0))
        connection.execute(rm.routes.insert().values(tenant_id='monitor-pilot',route='transfer-queue',scope_id=0,
            enabled=True,verified_version=1,verified_at=main.utcnow()))
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(sql.lower())
    event.listen(engine,'before_cursor_execute',observe)
    try:
        response=client_for('VIEWER').get(f"/api/restore-monitor?project_id={samples['project']}")
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert response.status_code==503,response.text
    assert 'persistido' in response.json()['detail']
    assert not any(' from objects' in sql or ' join objects' in sql for sql in statements)


@pytest.mark.parametrize('backend',['sqlite','postgresql'])
def test_v22_upgrade_is_additive_idempotent_and_never_reads_objects(backend,request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('postgres')
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE waves (id INTEGER PRIMARY KEY,status VARCHAR(32))'))
        connection.execute(text("INSERT INTO waves VALUES (109,'COMPLETED')"))
        connection.execute(text('CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY,description TEXT NOT NULL,checksum VARCHAR(64))'))
        for version in range(1,22):
            connection.execute(text('INSERT INTO raijin_schema_revisions VALUES (:v,:d,:c)'),
                {'v':version,'d':MIGRATION_DESCRIPTIONS[version],'c':migration_checksum(version,MIGRATION_DESCRIPTIONS[version])})
    statements=[]
    def observe(_c,_cur,sql,*_args):statements.append(sql.lower())
    event.listen(engine,'before_cursor_execute',observe)
    try:
        assert migrate(engine,MetaData())==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,MetaData())==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',observe)
    with engine.connect() as connection:
        assert tuple(connection.execute(text('SELECT * FROM waves')).one())==(109,'COMPLETED',None)
    assert not any(' objects ' in sql for sql in statements)
