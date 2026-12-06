"""Real native job selection -> snapshot -> signed CSV -> proven retirement."""
from datetime import timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import delete, event, select, text, update
from sqlalchemy.exc import SQLAlchemyError

from app import main, maintenance
from app import console_export_jobs as jobs, console_export_resources as resources
from app import console_export_lifecycle as lifecycle, console_export_runtime as runtime
from app import console_export_pg_supervisor as supervisor, console_export_pg_attempts as attempts
from app import console_export_pg_snapshot as snapshots
from app import console_export_pg_retention as retention
from test_console_export_pg_csv import csv_database, data, legacy
from test_console_export_pg_worker import worker_database, service, state, output
from test_console_export_pg_attempts import publish


@pytest.fixture
def native(service):
    lifecycle.metadata.create_all(service.engine)
    with service.engine.begin() as connection:
        # Base.metadata supplies empty derived tables, not their migration
        # guards/markers. Install the real known-empty optional families as
        # production migrations do; the supervisor must NOT repair them.
        retention.inputs.install(connection)
        assert retention.inputs.harden_retirement_guard(connection)
        assert retention.report_integrity.install(connection)
        assert retention.objects.install(connection)
        assert retention.inventory_integrity.install(connection)
        assert retention.spool_integrity.install(connection)
        connection.execute(delete(lifecycle.pins))
        connection.execute(delete(lifecycle.retirements))
    return service


def due(service):
    with service.engine.begin() as connection:
        connection.execute(update(resources.reservations).where(resources.reservations.c.state != 'RELEASED')
            .values(next_at=jobs.now()-timedelta(seconds=1)))


def tick(service):
    due(service)
    return supervisor.run_once(service.engine, service.config)


def finish(service, identity, expected):
    for _ in range(25):
        result = tick(service)
        if result.state == expected:
            return result
    pytest.fail(f'Supervisor did not reach {expected}: {result.state}/{result.code}')


def test_default_off_and_stopped_do_not_connect_or_install_schema():
    class NoDatabase:
        @property
        def dialect(self):
            raise AssertionError('Default-OFF must not touch a database')
    assert supervisor.run_once(NoDatabase(), None).state == 'OFF'
    engine=SimpleNamespace(dialect=SimpleNamespace(name='postgresql', driver='psycopg'))
    assert supervisor.run_once(engine, object(), stop=lambda:True).state == 'STOPPED'


@pytest.mark.parametrize('setting,value',[
    ('ENABLED','yes'),('BATCH_ROWS','0'),('LIFETIME_SECONDS','nan'),('RATE_BYTES_PER_SECOND','-1'),
    ('POLL_SECONDS','0'),('PHASE_SECONDS','inf'),('IDLE_SECONDS','1000000'),('LOCK_MS','999999'),
])
def test_service_configuration_fails_closed_before_loading_a_database(monkeypatch,capsys,setting,value):
    monkeypatch.setenv('RAIJIN_CONSOLE_EXPORT_NATIVE_ENABLED','1')
    monkeypatch.setenv('RAIJIN_CONSOLE_EXPORT_NATIVE_'+setting,value)
    class NoDatabase:
        @property
        def dialect(self):raise AssertionError('Invalid settings must not access DB')
    assert supervisor.main(['--once'],engine=NoDatabase())==2
    assert 'EXPORT_NATIVE_SERVICE_CONFIGURATION_INVALID' in capsys.readouterr().err


def test_service_default_off_and_help_do_not_load_application_engine(monkeypatch,capsys):
    monkeypatch.delenv('RAIJIN_CONSOLE_EXPORT_NATIVE_ENABLED',raising=False)
    assert supervisor.main([],engine=object())==0
    assert 'OFF' in capsys.readouterr().out
    with pytest.raises(SystemExit) as done:supervisor.main(['--help'],engine=object())
    assert done.value.code==0


def test_explicit_service_once_executes_an_enrolled_job_and_does_not_leak_configuration(native,monkeypatch,capsys):
    import json
    from app.update_readiness import heartbeat_ready
    identity=native.enroll()
    # The private library fixture deliberately has no production receipt.
    # Exercise that refusal before installing an explicit deployment proof.
    monkeypatch.setenv('RAIJIN_CONSOLE_EXPORT_NATIVE_ENABLED','1')
    path=native.store.root.parent/'console-detailed-export.json'
    monkeypatch.setenv('RAIJIN_COMPONENT_HEARTBEAT_FILE',str(path))
    monkeypatch.setenv('RAIJIN_BUILD_REVISION','b'*40)
    monkeypatch.setattr(runtime,'configured',lambda:native.config)
    assert supervisor.main(['--once'],engine=native.engine)==2
    assert json.loads(path.read_text())['state']=='STOPPED'
    assert state(native,identity)[0]['state']=='PREPARING'
    assert 'PREFLIGHT_UNAVAILABLE' in capsys.readouterr().err
    from app.production_migrations import PRODUCTION_SCHEMA_VERSION, MIGRATION_DESCRIPTIONS, migration_checksum
    with native.engine.begin() as connection:
        connection.execute(text('CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY,description TEXT NOT NULL,checksum TEXT NOT NULL)'))
        for version in sorted({103, PRODUCTION_SCHEMA_VERSION}):
            connection.execute(text('INSERT INTO raijin_schema_revisions VALUES (:v,:d,:c)'),
                {'v':version,'d':MIGRATION_DESCRIPTIONS[version],'c':migration_checksum(version,MIGRATION_DESCRIPTIONS[version])})
    execute=supervisor.worker.execute
    def while_ready(*args,**kwargs):
        assert heartbeat_ready(path,'console-detailed-export','b'*40)
        return execute(*args,**kwargs)
    monkeypatch.setattr(supervisor.worker,'execute',while_ready)
    try:
        assert supervisor.main(['--once'],engine=native.engine)==0
    finally:
        with native.engine.begin() as connection:connection.execute(text('DROP TABLE raijin_schema_revisions'))
    captured=capsys.readouterr()
    assert 'READY' in captured.out and identity in captured.out
    assert native.config.signing_key not in captured.out+captured.err
    assert json.loads(path.read_text())['state']=='STOPPED'
    assert output(native,state(native,identity)[0])==legacy(native.data,'source-inventory',1)


@pytest.mark.parametrize('kind',sorted(supervisor.worker.csv.point.KINDS))
def test_selects_each_real_csv_provider_without_root_turn_or_test_publication_helpers(native,kind):
    identity=native.enroll(kind,0 if kind in {'tasks','events'} else 1)
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(native.engine,'before_cursor_execute',observe)
    try:result=supervisor.run_once(native.engine,native.config)
    finally:event.remove(native.engine,'before_cursor_execute',observe)
    assert result==supervisor.Result('READY',identity),result
    job,attempt,quota=state(native,identity)
    assert output(native,job)==legacy(native.data,kind,0 if kind in {'tasks','events'} else 1)
    assert attempt['state']=='DONE' and quota['reserved_jobs']==1
    assert not any(sql.startswith(('create ','alter ','drop ','truncate ')) for sql in statements)
    assert not any(sql.startswith(verb+' '+table+' ') for sql in statements
        for verb in ('insert into','update','delete from') for table in ('objects','sources','waves','tasks','events'))


def test_root_and_native_heads_are_partitioned_before_produce_gc_or_pin_selection(native):
    identity=native.enroll()
    with native.engine.begin() as connection:
        old=resources.request(connection,binding=native.config.binding,owner=7,kind='source-report',scope=1,
            request_key=uuid4().hex,byte_limit=1,input_limit=attempts.META_BYTES,retention_seconds=3600)['job_id']
        owner=resources.state(connection)
        assert resources.next_job(connection,owner,jobs.now(),native=True)==identity
        assert resources.next_job(connection,owner,jobs.now(),native=False)==old
        for job in (identity,old):
            resources.cancel(connection,job,owner=7)
            resources.served(connection,job,next_at=jobs.now(),retiring=True)
        assert lifecycle.retiring_job(connection,owner,jobs.now(),native=True)==identity
        assert lifecycle.retiring_job(connection,owner,jobs.now(),native=False)==old
        assert resources.next_job(connection,owner,jobs.now(),native=True) is None


def test_ready_is_parked_preserved_and_never_regenerated_then_expiry_reclaims_only_after_proof(native,monkeypatch):
    identity=native.enroll()
    assert tick(native).state=='READY'
    original=state(native,identity)
    body=output(native,original[0])
    assert supervisor.run_once(native.engine,native.config).state=='IDLE'
    assert tick(native).state=='READY'
    current=state(native,identity)
    assert current[:2]==original[:2]
    assert all(current[2][key]==original[2][key] for key in ('reserved_jobs','output_bytes','input_bytes'))
    assert output(native,state(native,identity)[0])==body
    # Retention terms are signed: advance time, never tamper with expires_at.
    future=jobs.now()+timedelta(hours=2)
    monkeypatch.setattr(jobs,'now',lambda:future)
    result=tick(native)
    assert result.state=='RETIRING',result
    assert state(native,identity)[2]['reserved_jobs']==1
    assert finish(native,identity,'RELEASED').job_id==identity
    assert state(native,identity)[2]['reserved_jobs']==0
    assert native.store.job_absent(identity,native.config.storage_identity)


def test_partial_write_crash_cleans_committed_intent_and_restarts_at_zero_with_same_reservation(native,monkeypatch):
    identity=native.enroll()
    write=native.store.write_part
    def crash(*args):
        write(*args)
        raise RuntimeError('private SQL/credentials/CSV body')
    monkeypatch.setattr(native.store,'write_part',crash)
    result=tick(native)
    assert result.state=='WAITING' and result.code=='EXPORT_NATIVE_EXECUTION_FAILED'
    job,attempt,quota=state(native,identity)
    assert attempt['state']=='RETIRING' and job['next_part']==0
    with native.engine.connect() as connection:
        assert jobs._intent(connection,identity,0)['state']=='PLANNED'
    monkeypatch.setattr(native.store,'write_part',write)
    finish(native,identity,'READY')
    job,attempt,current=state(native,identity)
    assert attempt['epoch']==2 and current['reserved_jobs']==quota['reserved_jobs']==1
    assert current['output_bytes']==quota['output_bytes']
    assert output(native,job)==legacy(native.data,'source-inventory',1)


def test_a_live_snapshot_is_not_fenced_just_because_its_lease_expired(native):
    identity=native.enroll()
    with native.engine.begin() as connection:participant=attempts.begin(connection,identity,native.config)
    with snapshots.Snapshot(native.engine,participant=participant):
        with native.engine.begin() as connection:
            connection.execute(update(jobs.jobs).where(jobs.jobs.c.job_id==identity)
                .values(lease_until=jobs.now()-timedelta(seconds=1)))
        result=tick(native)
        assert result.state=='WAITING' and result.code=='EXPORT_SNAPSHOT_STILL_ACTIVE'
        assert state(native,identity)[1]['state']=='READING'
        with native.engine.connect() as connection:
            assert len(list(connection.execute(select(maintenance.operations))))==1
    finish(native,identity,'READY')
    assert state(native,identity)[1]['epoch']==2


@pytest.mark.parametrize('ready',[False,True])
def test_maintenance_acknowledges_only_proven_closed_backend_without_touching_files_quota_or_ready(native,monkeypatch,ready):
    identity=native.enroll();native.identity=identity
    with native.engine.begin() as connection:participant=attempts.begin(connection,identity,native.config)
    def lost_ack(*_args):raise SQLAlchemyError('private SQL MUST NOT escape')
    monkeypatch.setattr(participant,'closed',lost_ack)
    with pytest.raises(snapshots.Unavailable,match='ACK_PENDING'):
        with snapshots.Snapshot(native.engine,participant=participant):
            publish(native,participant,b'committed\n',rows=1)
            if ready:
                with native.engine.begin() as connection:
                    participant.finish(connection,rows=1,size_bytes=10,config=native.config)
    before=state(native,identity)
    with native.engine.connect() as connection:
        assert connection.execute(select(maintenance.operations.c.id)).first() is not None
    maintenance.enter(native.engine,actor='test',reason='test closed snapshot recovery')
    def no_delete(*_args):raise AssertionError('Maintenance must not remove files')
    monkeypatch.setattr(native.store,'cleanup_part',no_delete)
    if not ready:assert tick(native).state=='RECOVERING'  # Commit fence before acknowledgement.
    result=tick(native)
    assert result.state==('READY' if ready else 'HELD'),result
    job,attempt,quota=state(native,identity)
    assert attempt['operation_id'] is None and attempt['state']==('DONE' if ready else 'RETIRING')
    assert job['state']==before[0]['state'] and job['size_bytes']==before[0]['size_bytes']
    assert quota['reserved_jobs']==before[2]['reserved_jobs']==1
    assert not native.store.job_absent(identity,native.config.storage_identity)
    with native.engine.connect() as connection:
        assert connection.execute(select(maintenance.operations.c.id)).first() is None
        assert connection.scalar(select(maintenance.control.c.active)) is True
        assert jobs._intent(connection,identity,0)['state']=='CONFIRMED'


def test_disabled_admission_still_retires_cancelled_output_without_new_reader(native,monkeypatch):
    identity=native.enroll()
    with native.engine.begin() as connection:
        resources.cancel(connection,identity,owner=7)
        connection.execute(update(resources.control).values(enabled=False))
    def no_read(*_args,**_kwargs):raise AssertionError('Disabled admission must not start snapshot')
    monkeypatch.setattr(supervisor.worker,'execute',no_read)
    finish(native,identity,'RELEASED')
    assert state(native,identity)[2]['reserved_jobs']==0


def test_reader_slot_busy_does_not_even_open_a_queued_attempt(native):
    identity=native.enroll()
    with native.engine.begin() as connection:
        assert connection.scalar(select(supervisor.func.pg_try_advisory_xact_lock(supervisor.worker.SLOT_KEY)))
        result=tick(native)
        assert result.state=='WAITING' and result.code=='EXPORT_NATIVE_READER_BUSY'
        assert state(native,identity)[1]['epoch']==0
        with native.engine.connect() as control:
            assert control.execute(select(maintenance.operations.c.id)).first() is None
    assert tick(native).state=='READY'


def test_native_pin_reaper_preserves_a_live_download_and_recovers_its_lost_close_when_disabled(native,monkeypatch):
    identity=native.enroll()
    assert tick(native).state=='READY'
    download=lifecycle.Download(native.engine,native.config,identity,7)
    try:
        future=jobs.now()+timedelta(seconds=61)
        monkeypatch.setattr(jobs,'now',lambda:future)
        with native.engine.begin() as connection:
            connection.execute(update(resources.control).values(enabled=False))
        result=supervisor.run_once(native.engine,native.config)
        assert result.state=='PIN_CHECKED',result
        with native.engine.connect() as connection:
            assert lifecycle._pin(connection,download.pin_id) is not None
        def lost_close(*_args):raise jobs.Unavailable('EXPORT_TEST_CLOSE_LOST')
        monkeypatch.setattr(lifecycle,'close_download',lost_close)
        download.close()  # OS lock is released; the durable pin intentionally remains.
        with native.engine.begin() as connection:
            connection.execute(update(lifecycle.pins).values(next_at=future-timedelta(seconds=1)))
        result=supervisor.run_once(native.engine,native.config)
        assert result.state=='PIN_CHECKED',result
        with native.engine.connect() as connection:
            assert lifecycle._pin(connection,download.pin_id) is None
        assert state(native,identity)[2]['reserved_jobs']==1
    finally:
        download.close()


def test_future_attempt_metadata_is_never_repaired_adopted_or_sent_to_root(native):
    identity=native.enroll()
    with native.engine.begin() as connection:
        connection.execute(update(attempts.attempts).where(attempts.attempts.c.job_id==identity).values(protocol=999))
        before=dict(connection.execute(select(attempts.attempts)).mappings().one())
        assert resources.next_job(connection,resources.state(connection),jobs.now(),native=False) is None
    result=tick(native)
    assert result.state=='WAITING' and result.code=='EXPORT_NATIVE_ATTEMPT_INCOMPATIBLE'
    with native.engine.connect() as connection:
        assert dict(connection.execute(select(attempts.attempts)).mappings().one())==before
        assert jobs._get(connection,identity)['state']=='PREPARING'


@pytest.mark.parametrize('corruption',['retirement-flag','stopped-attempt'])
def test_ready_job_cannot_undo_a_retirement_or_adopt_contradictory_attempt_state(native,corruption):
    identity=native.enroll()
    assert tick(native).state=='READY'
    before=state(native,identity)
    with native.engine.begin() as connection:
        if corruption=='retirement-flag':
            connection.execute(update(resources.reservations).where(resources.reservations.c.job_id==identity)
                .values(state='RETIRING'))
        else:
            connection.execute(update(attempts.attempts).where(attempts.attempts.c.job_id==identity)
                .values(state='STOPPED',provenance_json=None,eof_bytes=None,eof_rows=None))
    result=tick(native)
    expected='EXPORT_NATIVE_RETENTION_NOT_DUE' if corruption=='retirement-flag' else 'EXPORT_NATIVE_JOB_STATE_MISMATCH'
    assert result.state=='WAITING' and result.code==expected,result
    with native.engine.connect() as connection:
        assert jobs._get(connection,identity)==before[0]
        allocation=resources.reservation(connection,identity)
        assert allocation['state']==('RETIRING' if corruption=='retirement-flag' else 'LIVE')
        assert resources.state(connection)['reserved_jobs']==1
    assert not native.store.job_absent(identity,native.config.storage_identity)
