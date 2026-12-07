"""Public evidence pages, independent rollout and bounded operational Text."""
from datetime import timedelta
import runpy

import pytest
from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from sqlalchemy import delete,event,select,text,update

from app import main,console_read_models as rm,console_read_panels as panels
from app import console_observability_details as details,console_observability_details_gate as gate
from app import console_observability_navigation as nav
from test_console_observability_navigation import seed
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_cost_pricing_reads_postgres import pricing_postgres
from test_maintenance_http import client_for,http_runtime


def approve(engine):
    value=panels.configure_reader(engine,details.FAMILY,0,promote=True)
    assert value['matches'] and value['promoted']
    return value


@pytest.mark.parametrize('action',['validate-panel','promote-panel','demote-panel'])
def test_cli_registers_global_reader_and_dispatches_existing_admin_commands(monkeypatch,action):
    cli=runpy.run_path('scripts/console-read-models.py')['main'];observed=[]
    monkeypatch.setitem(cli.__globals__,'engine',object())
    monkeypatch.setattr(panels,'configure_reader',lambda _engine,family,identity,**kwargs:
        observed.append((family,identity,kwargs)) or dict(ok=True))
    monkeypatch.setattr('sys.argv',['console-read-models.py',action,'--panel',details.FAMILY,'--scope-id','0','--confirm'])
    assert cli()==0
    assert observed==[(details.FAMILY,0,dict(promote=action=='promote-panel',demote=action=='demote-panel'))]


@pytest.mark.parametrize('options',[['--scope-id','1','--confirm'],['--scope-id','0']])
def test_cli_rejects_partial_scope_or_missing_confirmation_before_admission(monkeypatch,options):
    cli=runpy.run_path('scripts/console-read-models.py')['main']
    monkeypatch.setattr(panels,'configure_reader',lambda *_a,**_kw:pytest.fail('Unsafe CLI reached admission'))
    monkeypatch.setattr('sys.argv',['console-read-models.py','promote-panel','--panel',details.FAMILY,*options])
    with pytest.raises(SystemExit) as error:cli()
    assert error.value.code==2


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_public_pages_match_all_original_categories_and_are_readonly(backend,request):
    engine,factory,_project,source=request.getfixturevalue(backend)
    at=rm.now()
    a,task=seed(factory,source)
    seed(factory,source,state='READY',failure=4)
    with factory() as session:
        session.add_all([
            main.ObjectRecord(source_id=source,wave_id=a,object_key='stalled',size_bytes=44,state='TRANSFERRING',
                transfer_progress_at=at-timedelta(minutes=20),transfer_progress_bytes=12,multipart_upload_id=''),
            main.ObjectRecord(source_id=source,wave_id=a,object_key='no-clock',size_bytes=10,state='DISCOVERED',multipart_upload_id='part'),
            main.Event(wave_id=a,kind='TRANSFER_FAILED',message='failed',created_at=at-timedelta(hours=1)),
            main.Event(kind='SETUP_FAILED',message='global',created_at=at),
        ]);session.commit()
    settle(engine)
    with factory() as session:
        original={kind:jsonable_encoder(main.observability_details(kind,session=session))['rows'] for kind in details.CATEGORIES if kind!='disk_space'}
        if backend=='pipeline_postgres':
            assert session.connection().get_isolation_level()=='READ COMMITTED'
            assert session.scalar(text('SHOW transaction_read_only'))=='off'
    proof=approve(engine)
    assert proof['rows_checked']==9
    if backend=='pipeline_postgres':
        # A real HTTP-style Session owns a readonly repeatable snapshot. Root
        # may commit concurrently without either starvation or a mixed page.
        with factory() as session:
            first=main.observability_details('failed_tasks',session=session)
            assert session.connection().get_isolation_level()=='REPEATABLE READ'
            assert session.scalar(text('SHOW transaction_read_only'))=='on'
            with engine.begin() as writer:
                writer.execute(update(rm.control).where(rm.control.c.id==1).values(version=rm.control.c.version+1))
            second=main.observability_details('failed_tasks',session=session)
            assert second['read_model']['version']==first['read_model']['version']
            assert second['rows']==first['rows']
    queries=[]
    def observe(_c,_cur,sql,*_args):queries.append(' '.join(sql.lower().split()))
    with engine.connect() as connection:
        if backend=='pipeline_postgres':connection.execute(text('SET TRANSACTION READ ONLY'))
        from sqlalchemy.orm import Session
        with Session(bind=connection,autoflush=False) as session:
            event.listen(connection,'before_cursor_execute',observe)
            try:
                for kind in details.CATEGORIES:
                    value=main.observability_details(kind,session=session)
                    assert value['read_model']['availability']=='AVAILABLE'
                    assert not value['has_more'] and value['next_cursor'] is None
                    if kind!='disk_space':
                        actual=[{key:item for key,item in row.items() if key not in ('message_truncated','text_url')} for row in jsonable_encoder(value)['rows']]
                        # Equal-time ties have a deterministic ID tiebreaker.
                        assert sorted(map(rm.dumps,panels._canonical(actual)))==sorted(map(rm.dumps,panels._canonical(original[kind])))
                assert main.task_details(task,session)['id']==task
            finally:event.remove(connection,'before_cursor_execute',observe)
            assert not session.dirty and not session.new
    assert not any(marker in sql for sql in queries for marker in ('max(','count(','sum(','group by','insert into','update ','delete from'))
    assert not any(('from '+table in sql or 'join '+table in sql) and 'substr(' not in sql for sql in queries for table in ('objects','tasks','events'))
    assert not any('from console_read_cells' in sql or 'from console_read_activation_sources' in sql for sql in queries)


def test_cursor_all_pages_ties_nulls_and_cross_category_rejection(fixture):
    engine,factory,_project,source=fixture
    wave,_task=seed(factory,source)
    at=rm.now()
    with factory() as session:
        for number in range(9):session.add(main.ObjectRecord(source_id=source,wave_id=wave,
            object_key=f'key-{number}',size_bytes=1,multipart_upload_id='',transfer_progress_at=at if number%2 else None))
        session.commit()
    settle(engine);approve(engine)
    cursor='';found=[];first=None
    for count in (3,3,3):
        with factory() as session:value=main.observability_details('multipart_checkpoints',limit=3,session=session,after=cursor)
        assert len(value['rows'])==count
        found.extend(row['object_id'] for row in value['rows']);cursor=value['next_cursor']
        if first is None:first=cursor
    assert len(set(found))==9 and cursor is None
    with factory() as session:
        for invalid in ('broken',first):
            with pytest.raises(HTTPException) as error:main.observability_details('failed_tasks',session=session,after=invalid)
            assert error.value.status_code==422


def test_deletion_or_source_move_between_selection_and_metadata_never_shortens_a_page(fixture):
    engine,factory,_project,source=fixture
    wave,_task=seed(factory,source)
    with factory() as session:
        other=main.Source(name='other',s3_bucket='other',destination_bucket='other',aws_region='us-east-1')
        item=main.ObjectRecord(source_id=source,wave_id=wave,object_key='moving',size_bytes=1,multipart_upload_id='')
        session.add_all([other,item]);session.commit();identity=item.id;other_id=other.id
    settle(engine);approve(engine)
    with engine.connect() as connection:
        current=rm.state(connection)
        selected=nav.select_page(connection,current,'multipart_checkpoints')['items']
    with factory() as session:
        session.get(main.ObjectRecord,identity).source_id=other_id;session.commit()
    with engine.connect() as connection:
        with pytest.raises(rm.ProjectionUnavailable,match='pertencimento'):
            details.hydrate(connection,current,'multipart_checkpoints',selected)
    with factory() as session:
        session.delete(session.get(main.ObjectRecord,identity));session.commit()
    with engine.connect() as connection:
        with pytest.raises(rm.ProjectionUnavailable,match='pertencimento'):
            details.hydrate(connection,current,'multipart_checkpoints',selected)


def test_inherited_weaker_snapshot_never_labels_a_mixed_revision_available(fixture,monkeypatch):
    engine,factory,_project,source=fixture
    seed(factory,source);settle(engine);approve(engine)
    original=details.hydrate
    def changed(connection,current,*args,**kwargs):
        result=original(connection,current,*args,**kwargs)
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=current['version']+1))
        return result
    monkeypatch.setattr(details,'hydrate',changed)
    with factory() as session:
        with pytest.raises(HTTPException) as error:main.observability_details('failed_tasks',session=session)
        assert error.value.status_code==503 and 'revisão' in error.value.detail


def test_complete_unicode_text_is_explicitly_chunked_and_current_not_an_immutable_export(fixture):
    engine,factory,_project,source=fixture
    original='🙂á<&>'*3500
    wave,task=seed(factory,source,error=original)
    with factory() as session:
        item=main.Event(wave_id=wave,kind='TRANSFER_FAILED',message=original)
        session.add(item);session.commit();identity=item.id
    settle(engine);approve(engine)
    with factory() as session:
        value=main.task_details(task,session)
        assert value['error']==original[:details.PREVIEW] and value['error_truncated']
        assert value['text_url']==f'/api/observability/text/tasks/{task}'
        for kind,ident in (('tasks',task),('events',identity)):
            category='failed_tasks' if kind=='tasks' else 'failures_24h'
            row=main.observability_details(category,session=session)['rows'][0]
            assert row['message_truncated'] and row['message']==original[:details.PREVIEW]
            offset=0;parts=[]
            while True:
                part=main.observability_text(kind,ident,offset=offset,limit=4000,session=session)
                assert part['consistency']=='CURRENT_CHUNK_ONLY' and len(part['text'])<=4000
                parts.append(part['text']);offset=part['next_offset']
                if offset is None:break
            assert ''.join(parts)==original
    with factory() as session:
        session.get(main.Task,task).error='changed';session.commit()
    with factory() as session:assert main.observability_text('tasks',task,session=session)['text']=='changed'


def test_nonempty_deadlines_and_expiry_compare_independently_and_use_published_clock(fixture,monkeypatch):
    engine,factory,_project,source=fixture
    at=rm.now();monkeypatch.setattr(rm,'now',lambda:at)
    wave,_task=seed(factory,source,status='RESTORE_SCHEDULED')
    with factory() as session:
        session.get(main.Wave,wave).restore_submission_deadline_at=at-timedelta(minutes=5)
        session.get(main.RuntimeSettings,1).max_throughput_mbps=8
        session.add(main.ObjectRecord(source_id=source,wave_id=wave,object_key='expiry',size_bytes=10**12,
            state='RESTORED',storage_class='GLACIER',restore_expires_at=at+timedelta(minutes=1)))
        session.commit()
    settle(engine)
    with factory() as session,panels.at_time(at):
        original={kind:jsonable_encoder(main.observability_details(kind,session=session))['rows']
            for kind in ('restore_deadlines','restore_expiry')}
    assert original['restore_deadlines'] and original['restore_expiry']
    def forbidden(*_a,**_kw):raise AssertionError('Whole legacy DTO loaded by gate/GET')
    monkeypatch.setattr(main,'observability',forbidden)
    approve(engine)
    at+=timedelta(minutes=10)
    with factory() as session:
        for kind in original:
            value=main.observability_details(kind,session=session)
            assert jsonable_encoder(value)['rows']==original[kind]
            assert value['read_model']['availability']=='STALE'


@pytest.mark.parametrize('damage',['missing-proof','generation','replay','guard','oversized-parent'])
def test_enabled_incomplete_family_is_503_without_any_legacy_fallback(fixture,damage,monkeypatch):
    engine,factory,_project,source=fixture
    seed(factory,source);settle(engine);approve(engine)
    with engine.begin() as connection:
        current=rm.state(connection)
        if damage=='missing-proof':connection.execute(delete(rm.routes).where(rm.routes.c.route==details.proof_route(current)))
        elif damage=='generation':connection.execute(update(rm.control).where(rm.control.c.id==1).values(generation='a'*32))
        elif damage=='replay':connection.execute(update(nav.jobs).where(nav.jobs.c.kind=='replay').values(done=False))
        elif damage=='guard':nav._enqueue(connection,current,'guard',0,rm.now(),reset=True)
        else:connection.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type=='ui/observability').values(payload_json=' '* (details.MAX_PARENT+1)))
    def forbidden(*_args,**_kwargs):raise AssertionError('Legacy fallback')
    monkeypatch.setattr(main,'observability',forbidden)
    with factory() as session:
        with pytest.raises(HTTPException) as error:main.observability_details('restore_expiry' if damage=='oversized-parent' else 'failed_tasks',session=session)
        assert error.value.status_code==503


def test_independent_comparison_detects_missing_middle_and_extra_tail_not_only_first_page(fixture):
    engine,factory,_project,source=fixture
    wave,_task=seed(factory,source)
    with factory() as session:
        session.add_all(main.Event(wave_id=wave,kind='TRANSFER_FAILED',message=f'event-{n}') for n in range(105))
        session.commit()
    settle(engine)
    with engine.begin() as connection:
        connection.execute(delete(nav.rows).where(nav.rows.c.category=='failures_24h',nav.rows.c.entity_id==1))
    report=panels.configure_reader(engine,details.FAMILY,0)
    assert not report['matches'] and not report['promoted']
    with pytest.raises(rm.ProjectionUnavailable):approve(engine)
    with engine.connect() as connection:assert not rm.route_enabled(connection,details.FAMILY,0)


def test_rollback_is_independent_preserves_parent_and_generation_proof(fixture):
    engine,factory,_project,source=fixture
    seed(factory,source);settle(engine);approve(engine)
    panels.configure_reader(engine,'observability',0,promote=True)
    panels.configure_reader(engine,details.FAMILY,0,demote=True)
    with engine.connect() as connection:
        current=rm.state(connection)
        assert rm.route_enabled(connection,'observability',0) and rm.route_enabled(connection,details.proof_route(current),0)
        assert not rm.route_enabled(connection,details.FAMILY,0)
    with factory() as session:
        assert 'read_model' not in main.observability_details('failed_tasks',session=session)
        with pytest.raises(HTTPException):main.observability_text('tasks',1,session=session)


def test_comparison_respects_maintenance_budget_and_detects_version_change_before_promotion(fixture,monkeypatch):
    engine,factory,_project,source=fixture
    seed(factory,source);settle(engine)
    monkeypatch.setattr(gate,'MAX_BYTES',1)
    with pytest.raises(rm.ProjectionUnavailable):approve(engine)
    monkeypatch.setattr(gate,'MAX_BYTES',16*1024*1024)
    original=gate.reference_page;changed=False
    def changing(connection,current,*args,**kwargs):
        nonlocal changed
        value=original(connection,current,*args,**kwargs)
        if not changed:
            changed=True
            # Simulate a Root publication between the read and final fence.
            # SQLite shares its in-memory connection; the fixed proof must
            # still never approve a revision other than the compared one.
            connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=current['version']+1))
        return value
    # The actual reference guard must refuse even this test injection write.
    monkeypatch.setattr(gate,'reference_page',changing)
    with pytest.raises(RuntimeError,match='attempted a write'):approve(engine)
    with engine.connect() as connection:assert not rm.route_enabled(connection,details.FAMILY,0)
    monkeypatch.setattr(gate,'reference_page',original)
    from contextlib import contextmanager
    transaction=panels._comparison_transaction
    @contextmanager
    def changed_after_snapshot(engine):
        with transaction(engine) as connection:yield connection
        with engine.begin() as connection:
            connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=rm.control.c.version+1))
    monkeypatch.setattr(panels,'_comparison_transaction',changed_after_snapshot)
    with pytest.raises(rm.ProjectionUnavailable,match='revisão mudou'):approve(engine)
    with engine.connect() as connection:assert not rm.route_enabled(connection,details.FAMILY,0)
    from app import maintenance
    maintenance.enter(engine,actor='test',reason='no rollout in maintenance')
    with pytest.raises(rm.ProjectionUnavailable,match='manutenção'):approve(engine)


def test_registered_http_rbac_headers_paging_and_text_do_not_mutate_domain(http_runtime,monkeypatch):
    from fastapi.testclient import TestClient
    from sqlalchemy.orm import sessionmaker
    engine,_path=http_runtime
    factory=sessionmaker(bind=engine,expire_on_commit=False)
    with engine.begin() as connection:rm.install(connection)
    with factory() as session:
        source=main.Source(name='http-source',s3_bucket='dummy',destination_bucket='dummy',aws_region='us-east-1')
        session.add(source);session.commit();identity=source.id
    _wave,task=seed(factory,identity,error='HTTP🙂'*1000)
    rm.start_bootstrap(engine);settle(engine);approve(engine)
    base='/api/observability/details/failed_tasks'
    assert TestClient(main.app).get(base).status_code==401
    assert TestClient(main.app).get(f'/api/observability/text/tasks/{task}').status_code==401
    queries=[]
    def observe(_c,_cur,sql,*_args):queries.append(' '.join(sql.lower().split()))
    def forbidden(*_a,**_kw):raise AssertionError('Legacy parent called by evidence GET')
    monkeypatch.setattr(main,'observability',forbidden)
    event.listen(engine,'before_cursor_execute',observe)
    try:
        for role in ('VIEWER','OPERATOR','ADMIN'):
            client=client_for(role);response=client.get(base)
            assert response.status_code==200,response.text
            assert response.headers['cache-control']=='no-store' and 'x-raijin-read-version' in response.headers
            assert response.json()['rows'][0]['message_truncated']
            assert client.get(base+'?after=bad').status_code==422
            result=client.get(f'/api/observability/text/tasks/{task}?offset=2&limit=4')
            assert result.status_code==200 and result.json()['text']==('HTTP🙂'*1000)[2:6]
            assert client.get(f'/api/observability/text/tasks/{task}?offset=-1').status_code==422
            assert client.get(f'/api/observability/text/tasks/{task}?limit=8193').status_code==422
            assert client.get('/api/observability/text/credentials/1').status_code==422
            assert client.get('/api/observability/text/tasks/99999999').status_code==404
            assert client.get(f'/api/task-details/{task}').status_code==200
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert not any(sql.startswith(('insert into console_read','update console_read','delete from console_read',
        'insert into objects','update objects','delete from objects','update tasks')) for sql in queries)
