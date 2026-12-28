"""Wave timeline equality and bounded applied selectors, without cloud calls."""

from datetime import datetime,timedelta,timezone
import json

import pytest
from sqlalchemy import delete,event,insert,select,text,update
from sqlalchemy.orm import Session

from app import main,console_read_models as rm,console_read_panels as panels
from app import console_read_facts as facts,console_report_timeline as timeline
from app import production_migrations as migrations
from test_restored_transfer_priority import session
from test_console_read_models import settle
from test_console_batch_driver import isolated_database_advisory_key
from test_console_batch_validation import pair

AT=datetime(2026,12,3,12,tzinfo=timezone.utc)


@pytest.fixture
def model(session,monkeypatch):
    engine=session.bind
    monkeypatch.setattr(main,'utcnow',lambda:AT)
    monkeypatch.setattr(rm,'now',lambda:AT)
    with engine.begin() as connection:rm.install(connection)
    session.add(main.RuntimeSettings(id=1,cost_estimation_enabled=False))
    session.add(main.Source(id=1,name='timeline',s3_bucket='source',aws_region='us-east-1',destination_bucket='target'))
    session.flush()
    session.add_all([main.Wave(id=i,source_id=1,name='wave-'+str(i),max_bytes=100,restore_days=7,
        restore_tier='BULK',created_at=AT) for i in (1,2)])
    session.flush()
    session.add_all([main.RestoreAttempt(id=1,wave_id=1,aws_region='us-east-1',manifest_key='private/manifest',job_id='job-1'),
        main.RestoreAttempt(id=2,wave_id=1,aws_region='us-east-1'),
        main.RestoreAttempt(id=3,wave_id=2,aws_region='us-east-1',job_id='other-job')])
    session.add_all([main.DiscoveryJob(id=i,source_id=1,state=state,mode=mode,completed_at=AT+timedelta(hours=offset))
        for i,state,mode,offset in ((1,'SUCCEEDED','REMOTE_LIST',-5),(2,'SUCCEEDED',timeline.PROBE,-1),
            (3,'READY','REMOTE_LIST',-3),(4,'SUCCEEDED','REMOTE_LIST',1))])
    session.add_all([main.Event(id=i,wave_id=1,kind=kind,message='not-copied',created_at=AT+timedelta(minutes=offset))
        for i,kind,offset in ((1,'BATCH_RESTORE_SUBMITTED',-10),(2,'BATCH_RESTORE_SUBMITTED',-20),
            (3,'RESTORE_REQUEST_ACCEPTED',-5),(4,'RESTORE_REQUEST_FAILED',-30))])
    session.commit()
    rm.start_bootstrap(engine)
    settle(engine)
    return engine


def read(engine):
    with engine.begin() as connection,panels.building(connection,rm.state(connection)['tenant_id']) as view:
        return timeline.inputs(view,view.session.get(main.Wave,1))


def rendered(session):
    wave=session.get(main.Wave,1)
    attempts=list(session.scalars(select(main.RestoreAttempt).where(main.RestoreAttempt.wave_id==1)
        .order_by(main.RestoreAttempt.id.desc()))) if panels.current(session) is None else []
    return main.wave_operational_timeline(session,wave,requires_restore=True,attempts=attempts,
        timing=dict(requested_at=AT-timedelta(minutes=10),requested_objects=3,available_objects=2,
            first_available_at=AT-timedelta(minutes=1)),transfer_started_at=None,transfer_completed_at=None,
        transferred_files=0,adopted_files=0,total_objects=3,integrity_verified=0,integrity_failed=0,
        integrity_last_at=None)


def normalized(value):
    if isinstance(value,datetime):return facts.timestamp(value).isoformat()
    if isinstance(value,dict):return {key:normalized(item) for key,item in value.items()}
    if isinstance(value,list):return [normalized(item) for item in value]
    return value


def test_sparse_selectors_keep_legacy_timestamps_and_latest_nonempty_attempt(model):
    result=read(model)
    assert result['event_times']['BATCH_RESTORE_SUBMITTED']==(AT-timedelta(minutes=20),AT-timedelta(minutes=10))
    assert result['discovery_at']==AT-timedelta(hours=5)
    assert result['manifested'] and result['submitted'].id==1
    with Session(model) as session:expected=rendered(session)
    with model.begin() as connection,panels.building(connection,rm.state(connection)['tenant_id']) as view:
        actual=rendered(view.session)
    assert normalized(actual)==normalized(expected)


@pytest.mark.parametrize('kind',timeline.KINDS)
def test_packet_contains_only_small_timeline_flags_not_provider_evidence(kind):
    packet=timeline.encode(kind,dict(state='SUCCEEDED',mode='REMOTE_LIST',completed_at=AT,
        manifest_key='private/manifest',job_id='private/job-id',secret_ocid='secret',failure_summary='secret'))
    assert packet['report_timeline_version']==timeline.VERSION
    assert not any(value in rm.dumps(packet) for value in ('private/manifest','private/job-id','secret'))


@pytest.mark.parametrize('mode,state,completed,expected',[(None,'SUCCEEDED',AT,False),
    (timeline.PROBE,'SUCCEEDED',AT,False),('REMOTE_LIST','FAILED',AT,False),
    ('REMOTE_LIST','SUCCEEDED',None,False),('REMOTE_LIST','SUCCEEDED',AT,True)])
def test_inventory_completion_selector_preserves_sql_null_and_probe_predicates(mode,state,completed,expected):
    assert timeline.encode('discovery_jobs',dict(mode=mode,state=state,completed_at=completed))[
        'report_inventory_complete'] is expected


def test_correction_reparent_and_delete_replace_aliases_instead_of_accumulating_history(model):
    with model.begin() as connection:
        connection.execute(update(main.Event).where(main.Event.id==2).values(wave_id=2))
        connection.execute(update(main.Event).where(main.Event.id==3).values(kind='OTHER_EVENT'))
        connection.execute(delete(main.Event).where(main.Event.id==4))
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id==1).values(wave_id=2))
        connection.execute(update(main.DiscoveryJob).where(main.DiscoveryJob.id==1).values(mode=timeline.PROBE))
    settle(model)
    result=read(model)
    assert result['event_times']['BATCH_RESTORE_SUBMITTED']==(AT-timedelta(minutes=10),)*2
    assert result['event_times']['RESTORE_REQUEST_ACCEPTED']==(None,None)
    assert result['event_times']['RESTORE_REQUEST_FAILED']==(None,None)
    assert result['discovery_at'] is None and not result['manifested'] and result['submitted'] is None


def test_job_id_changed_before_application_is_unavailable_not_mixed_with_old_dates(model):
    with model.begin() as connection:
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id==1).values(job_id='new-job'))
    with pytest.raises(rm.ProjectionUnavailable,match='mesma revisão'):read(model)
    settle(model)
    assert read(model)['submitted'].job_id=='new-job'


def test_unknown_coverage_does_not_fall_back_to_operational_history(model):
    with model.begin() as connection:
        connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.entity_type=='events').values(done=False))
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(model,'before_cursor_execute',record)
    try:
        with pytest.raises(rm.ProjectionUnavailable,match='consolidação completa'):read(model)
    finally:event.remove(model,'before_cursor_execute',record)
    assert not any(' from '+name in sql for sql in statements for name in ('events','discovery_jobs','restore_attempts'))


def test_timeline_read_is_bounded_readonly_and_never_aggregates_original_history(model):
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    with model.begin() as connection:
        if connection.dialect.name=='postgresql':connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection,'before_cursor_execute',record)
        try:
            with panels.building(connection,rm.state(connection)['tenant_id']) as view:
                assert timeline.inputs(view,view.session.get(main.Wave,1))['submitted'].job_id=='job-1'
        finally:event.remove(connection,'before_cursor_execute',record)
    assert statements and all(sql.startswith('select ') for sql in statements)
    assert not any(' from '+name in sql or ' join '+name in sql for sql in statements
        for name in ('objects','transfer_queue_items','events','discovery_jobs'))
    assert not any(token in sql for sql in statements for token in ('count(', 'sum(', 'min(', 'max(', 'group by'))
    attempts=[sql for sql in statements if ' from restore_attempts ' in sql]
    assert len(attempts)==1 and 'where restore_attempts.id =' in attempts[0]
    assert 'failure_summary' not in attempts[0] and 'manifest_key' not in attempts[0]


def test_timeline_upgrade_requests_only_metadata_replay_and_never_resets_twice(session):
    # Seed the old metadata checkpoints only. Bootstrapping a current worker
    # first would create private post-v55 capacity data without its receipts.
    model = session.bind
    migrations.migrate(model,main.Base.metadata)
    with model.begin() as connection:
        tenant = rm.state(connection)['tenant_id']
        connection.execute(insert(facts.checkpoint), [
            dict(tenant_id=tenant, entity_type=kind, cursor_id=17, done=True)
            for kind in timeline.KINDS])
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=55'))
        before={table.name:list(connection.execute(select(table))) for table in (rm.control,rm.ledger,facts.facts)}
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(model,'before_cursor_execute',record)
    try:
        assert migrations.migrate(model,main.Base.metadata)==migrations.PRODUCTION_SCHEMA_VERSION
        with model.begin() as connection:
            assert not timeline.ready(connection,rm.state(connection))
            assert sorted(connection.execute(select(facts.checkpoint.c.entity_type,
                facts.checkpoint.c.cursor_id, facts.checkpoint.c.done).where(
                facts.checkpoint.c.tenant_id==tenant, facts.checkpoint.c.entity_type.in_(timeline.KINDS)))
                ) == sorted((kind, 0, False) for kind in timeline.KINDS)
            connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.entity_type=='events').values(cursor_id=2))
        assert migrations.migrate(model,main.Base.metadata)==migrations.PRODUCTION_SCHEMA_VERSION
    finally:event.remove(model,'before_cursor_execute',record)
    with model.connect() as connection:
        for table in (rm.control,rm.ledger,facts.facts):assert list(connection.execute(select(table)))==before[table.name]
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<55 ORDER BY version')))==history
        assert connection.scalar(select(facts.checkpoint.c.cursor_id).where(facts.checkpoint.c.entity_type=='events'))==2
    assert not any(' from '+name in sql or ' join '+name in sql for sql in statements
        for name in ('objects','transfer_queue_items','events','discovery_jobs','restore_attempts'))


def test_legacy_packets_replay_through_root_before_missing_milestones_can_mean_absence(model):
    with model.begin() as connection:
        tenant=rm.state(connection)['tenant_id']
        rows=list(connection.execute(select(rm.ledger.c.entity_type,rm.ledger.c.entity_id,rm.ledger.c.payload_json)
            .where(rm.ledger.c.tenant_id==tenant,rm.ledger.c.entity_type.in_(timeline.KINDS))))
        for kind,identity,raw in rows:
            payload=json.loads(raw)
            payload={key:value for key,value in payload.items() if key not in {
                'report_timeline_version','report_inventory_complete','report_manifested','report_submitted','report_job_digest'}}
            connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id==tenant,
                rm.ledger.c.entity_type==kind,rm.ledger.c.entity_id==identity).values(payload_json=rm.dumps(payload)))
        connection.execute(delete(facts.facts).where(facts.facts.c.tenant_id==tenant,
            facts.facts.c.entity_type.in_((*timeline.EVENTS.values(),timeline.INVENTORY,timeline.MANIFESTED,timeline.SUBMITTED))))
        timeline.prepare_upgrade(connection)
    with pytest.raises(rm.ProjectionUnavailable,match='consolidação completa'):read(model)
    settle(model)
    result=read(model)
    assert result['discovery_at']==AT-timedelta(hours=5) and result['manifested'] and result['submitted'].id==1
    assert result['event_times']['BATCH_RESTORE_SUBMITTED'][0]==AT-timedelta(minutes=20)
    with model.connect() as connection:
        for raw in connection.scalars(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id==tenant,
                rm.ledger.c.entity_type.in_(timeline.KINDS))):
            assert json.loads(raw)['report_timeline_version']==timeline.VERSION


def test_alias_replacement_and_old_evidence_roll_back_with_the_root_transaction(model):
    with model.connect() as connection:
        tenant=rm.state(connection)['tenant_id']
        before=list(connection.execute(select(facts.facts).where(facts.facts.c.tenant_id==tenant)))
        packet=json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id==tenant,
            rm.ledger.c.entity_type=='events',rm.ledger.c.entity_id==1)))
    with pytest.raises(RuntimeError,match='crash'):
        with model.begin() as connection:
            assert rm._lock(connection)
            packet['kind']='RESTORE_REQUEST_FAILED'
            facts.sync(connection,tenant,{('events',1):packet})
            assert connection.execute(select(facts.facts).where(facts.facts.c.tenant_id==tenant,
                facts.facts.c.entity_type==timeline.EVENTS['RESTORE_REQUEST_FAILED'],facts.facts.c.entity_id==1)).first()
            raise RuntimeError('crash')
    with model.connect() as connection:
        assert list(connection.execute(select(facts.facts).where(facts.facts.c.tenant_id==tenant)))==before


def test_timeline_extrema_keep_natural_index_bounds_with_large_derived_history(model):
    if model.dialect.name!='postgresql':pytest.skip('PostgreSQL natural READ ONLY plans')
    with model.begin() as connection:
        tenant=rm.state(connection)['tenant_id']
        common=dict(tenant_id=tenant,source_id=1,wave_id=1,attempted=False,pending=False,scheduled=False,expiry_accounted=True)
        for alias in (*timeline.EVENTS.values(),timeline.INVENTORY,'unrelated_history'):
            connection.execute(insert(facts.facts),[dict(common,entity_type=alias,entity_id=i,
                observed_at=AT-timedelta(seconds=i),completed_at=AT-timedelta(seconds=i)) for i in range(100,5100)])
        connection.execute(text('ANALYZE console_read_facts'))
    queries=[]
    def record(_c,_cu,sql,params,*_):
        if 'from console_read_facts ' in ' '.join(sql.lower().split()):queries.append((sql,params))
    with model.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection,'before_cursor_execute',record)
        try:
            with panels.building(connection,tenant) as view:
                assert timeline.inputs(view,view.session.get(main.Wave,1))['submitted'].id==1
        finally:event.remove(connection,'before_cursor_execute',record)
        assert len(queries)==9
        def nodes(node):
            yield node
            for child in node.get('Plans',[]):yield from nodes(child)
        for sql,params in queries:
            plan=connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql,params).scalar()[0]['Plan']
            scans=[node for node in nodes(plan) if node.get('Relation Name')==facts.facts.name]
            assert len(scans)==1 and scans[0]['Node Type'] in {'Index Scan','Index Only Scan'}
            assert scans[0]['Actual Rows']<=1 and scans[0].get('Rows Removed by Filter',0)==0
            assert plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0)<40
            assert not any(node['Node Type'] in {'Seq Scan','Sort','Aggregate'} for node in nodes(plan))


def test_sparse_aliases_follow_existing_namespace_cleanup_budget_and_protect_active(pair):
    from app import console_generation_cleanup as cleanup,console_generation_rebuild as rebuild
    with pair.engine.begin() as connection:
        for tenant in (pair.left,pair.right):
            connection.execute(insert(facts.facts),[dict(tenant_id=tenant,entity_type=alias,entity_id=i,
                source_id=1,wave_id=1,attempted=False,pending=False,scheduled=False,expiry_accounted=True,
                observed_at=AT,completed_at=AT) for alias in (*timeline.EVENTS.values(),timeline.INVENTORY,
                    timeline.MANIFESTED,timeline.SUBMITTED) for i in range(1,6)])
        before=list(connection.execute(select(facts.facts).where(facts.facts.c.tenant_id==pair.left)))
    cleanup.cancel(pair.engine,pair.job['execution_id'])
    for _ in range(200):
        with pair.engine.begin() as connection:
            assert rm._lock(connection)
            assert 0<cleanup.advance(connection,rm.state(connection),rebuild.current(connection),5)<=5
            if rebuild.current(connection)['state']=='CANCELLED':break
    else:pytest.fail('Alias cleanup did not finish')
    with pair.engine.connect() as connection:
        assert not connection.execute(select(facts.facts).where(facts.facts.c.tenant_id==pair.right)).first()
        assert list(connection.execute(select(facts.facts).where(facts.facts.c.tenant_id==pair.left)))==before
