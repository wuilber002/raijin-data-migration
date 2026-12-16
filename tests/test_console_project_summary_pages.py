"""Original metadata paging is bounded and does not claim snapshot validity."""
import test_maintenance_http  # initialise isolated application settings

import json
import hashlib
import pytest
from sqlalchemy import create_engine, event, insert, select, text, update
from sqlalchemy.orm import Session

from app import main, console_project_summary_pages as pages, console_read_models as rm
from test_restored_transfer_priority import session
from test_cost_pricing_reads_postgres import pricing_postgres


def test_private_archive_evidence_is_explicit_valid_and_utc_normalized():
    assert pages.candidate_archive_timestamp({'archived_at':None}) is None
    first=pages.candidate_archive_timestamp({'archived_at':'2026-12-15T12:00:00-03:00'})
    second=pages.candidate_archive_timestamp({'archived_at':'2026-12-15T15:00:00Z'})
    assert first==second
    for candidate in ({},{'archived_at':0},{'archived_at':False},{'archived_at':'invalid'}):
        with pytest.raises(pages.FenceUnavailable):
            pages.candidate_archive_timestamp(candidate)


@pytest.mark.parametrize('payload',[
    '{"after_id":1,"after_id":1,"counts":{"DRAFT":1},"done":true,"fence_sha256":"f"}',
    '{"after_id":true,"counts":{"DRAFT":1},"done":true,"fence_sha256":"f"}',
    '{"after_id":1,"counts":{"DRAFT":true},"done":true,"fence_sha256":"f"}',
    '{"after_id":1,"counts":{"DRAFT":1},"done":true,"fence_sha256":"other"}',
    '{"after_id":1,"counts":{"DRAFT":2},"done":true,"fence_sha256":"f"}',
])
def test_wave_checkpoint_decoder_rejects_corruption(payload):
    with pytest.raises(pages.CheckpointChanged,match='checkpoint invalid'):
        pages._decode_wave_checkpoint(payload,'f')


def test_wave_checkpoint_decoder_accepts_completed_empty_capture():
    state=pages._decode_wave_checkpoint('{"after_id":0,"counts":{},"done":true,"fence_sha256":"f"}','f')
    assert state['done'] is True and state['counts']=={}


def test_project_timestamp_evidence_requires_parseable_explicit_value():
    assert pages.candidate_project_timestamp({'created_at':'2026-12-15T12:00:00-03:00'},'created_at') == pages.candidate_project_timestamp({'created_at':'2026-12-15T15:00:00Z'},'created_at')
    for candidate in ({},{'created_at':None},{'created_at':0},{'created_at':''},{'created_at':'invalid'}):
        with pytest.raises(pages.FenceUnavailable):
            pages.candidate_project_timestamp(candidate,'created_at')


@pytest.mark.parametrize('overrides,expected',[
    ({'discovery_inventory_objects':7},7),
    ({'discovery_inventory_objects':0},0),
    ({'status':'DISCOVERED','discovery_objects_inserted':5},5),
    ({'discovery_completed_at':'present','discovery_size_bytes':0},0),
    ({'status':'DISCOVERED','discovery_objects_inserted':0},None),
    ({'status':'DISCOVERED','discovery_objects_inserted':5,'discovery_generation':2},None),
    ({'discovery_size_bytes':None},None),
])
def test_private_inventory_reference_is_independent_from_renderer(monkeypatch,overrides,expected):
    item={'discovery_inventory_objects':None,'discovery_generation':0,'discovery_objects_inserted':0,
          'discovery_completed_at':None,'discovery_size_bytes':None,'status':'CONFIGURED',**overrides}
    monkeypatch.setattr(main,'source_cached_inventory_count',lambda *_:pytest.fail('Reference used renderer'))
    assert pages._reference_inventory_count(item)==expected


@pytest.mark.parametrize('field', ['discovery_inventory_objects','discovery_generation','discovery_objects_inserted'])
def test_private_inventory_reference_refuses_invalid_negative_values(field):
    item={'discovery_inventory_objects':None,'discovery_generation':0,'discovery_objects_inserted':0,
          'discovery_completed_at':None,'discovery_size_bytes':None,'status':'CONFIGURED'}
    item[field]=-1
    with pytest.raises(pages.CheckpointChanged):pages._reference_inventory_count(item)


def test_project_source_pages_require_full_index_and_keep_unknown_values():
    engine=create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_source_partial ON sources (migration_project_id,id) WHERE discovery_size_bytes IS NOT NULL'))
    with Session(engine) as session:
        first=main.MigrationProject(name='first');other=main.MigrationProject(name='other')
        session.add_all([first,other]);session.flush()
        for i in range(7):
            session.add(main.Source(name=f'page-{i}',s3_bucket=f'page-{i}',aws_region='us-east-1',
                destination_bucket=f'page-{i}',migration_project=first if i%2==0 else other,
                discovery_size_bytes=0 if i==0 else None))
        session.commit();project=first.id
        with pytest.raises(pages.AccessPathUnavailable):pages.project_source_page(session,project,limit=2)
        session.execute(text('CREATE INDEX test_project_source_page ON sources (migration_project_id,id)'))
        one=pages.project_source_page(session,project,limit=2)
        two=pages.project_source_page(session,project,after_id=one['after_id'],limit=2)
        assert one['has_more'] and not two['has_more']
        assert len(one['sources'])==len(two['sources'])==2
        assert one['sources'][0]['discovery_size_bytes']==0
        assert one['sources'][1]['discovery_size_bytes'] is None
        assert [item['id'] for item in one['sources']+two['sources']]==sorted(item['id'] for item in one['sources']+two['sources'])
    engine.dispose()


@pytest.mark.parametrize('kwargs',[{'project_id':0},{'project_id':True},{'project_id':1,'after_id':-1},
    {'project_id':1,'limit':0},{'project_id':1,'limit':257}])
def test_invalid_project_source_page_fails_before_database(kwargs):
    with pytest.raises(ValueError):pages.project_source_page(None,**kwargs)


def test_project_source_page_preserves_unknown_in_isolated_database(session):
    session.execute(text('CREATE INDEX test_project_source_id ON sources (migration_project_id,id)'))
    project=main.MigrationProject(name='page-isolated');session.add(project);session.flush()
    session.add_all([main.Source(name=f'isolated-{i}',s3_bucket=f'isolated-{i}',aws_region='us-east-1',
        destination_bucket=f'isolated-{i}',migration_project=project,discovery_size_bytes=None) for i in range(3)])
    session.commit()
    first=pages.project_source_page(session,project.id,limit=2)
    second=pages.project_source_page(session,project.id,after_id=first['after_id'],limit=2)
    assert first['has_more'] and not second['has_more']
    assert len(first['sources'])==2 and len(second['sources'])==1
    assert all(row['discovery_size_bytes'] is None for row in first['sources']+second['sources'])


def test_source_checkpoint_resumes_and_keeps_unknown_values(session):
    rm.metadata.create_all(session.connection())
    session.execute(text('CREATE INDEX test_project_source_id ON sources (migration_project_id,id)'))
    project=main.MigrationProject(name='checkpoint-project');session.add(project);session.flush()
    session.add_all([main.Source(name=f'checkpoint-{i}',s3_bucket=f'checkpoint-{i}',aws_region='us-east-1',
        destination_bucket=f'checkpoint-{i}',migration_project=project,status='DISCOVERED',
        discovery_inventory_objects=i,discovery_size_bytes=None if i==2 else i*10) for i in range(3)])
    session.commit();current={'tenant_id':'local','generation':'a'*32}
    first=pages.advance_source_checkpoint(session,current,project.id,requested_version=5,limit=2)
    assert first['source_count']==2 and not first['done'] and first['objects']==1 and first['bytes']==10
    session.commit()
    second=pages.advance_source_checkpoint(session,current,project.id,requested_version=5,limit=2)
    assert second['done'] and second['source_count']==3 and second['objects']==3 and second['bytes'] is None
    session.rollback()
    again=pages.advance_source_checkpoint(session,current,project.id,requested_version=5,limit=2)
    assert again==second
    with pytest.raises(pages.CheckpointChanged):
        pages.advance_source_checkpoint(session,{**current,'generation':'b'*32},project.id,requested_version=5)
    with pytest.raises(pages.CheckpointChanged):
        pages.advance_source_checkpoint(session,current,project.id,requested_version=6)
    session.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type==f'build/psc/{project.id}')
        .values(payload_json='{"after_id":0,"after_id":1}'))
    with pytest.raises(pages.CheckpointChanged):
        pages.advance_source_checkpoint(session,current,project.id,requested_version=5)


def test_managed_project_summary_does_not_claim_partial_large_project(session):
    project=main.MigrationProject(name='large-project');session.add(project);session.flush()
    session.add_all([main.Source(name=f'large-{i}',s3_bucket=f'large-{i}',aws_region='us-east-1',
        destination_bucket=f'large-{i}',migration_project_id=project.id,status='DISCOVERED',
        discovery_inventory_objects=1,discovery_size_bytes=2) for i in range(257)])
    session.commit()
    calls=[]
    def capture(_c,_cursor,sql,_params,_context,_many):calls.append(' '.join(sql.lower().split()))
    event.listen(session.get_bind(),'before_cursor_execute',capture)
    try:
        result=main.migration_project_operational_summary(session,project,managed_read=True)
    finally:
        event.remove(session.get_bind(),'before_cursor_execute',capture)
    assert result['incomplete_reason']=='SOURCE_SCOPE_LIMIT'
    assert result['source_count'] is None and result['status']=='UNKNOWN'
    assert result['inventory']['objects'] is None and result['inventory']['bytes'] is None
    assert result['discovery_elapsed_seconds'] is None and result['waves']['total'] is None
    assert any('from sources' in sql and 'limit' in sql for sql in calls)
    assert not any('from waves' in sql or 'from objects' in sql for sql in calls)
    legacy=main.migration_project_operational_summary(session,project)
    assert legacy['source_count']==257 and legacy['inventory']['objects']==257


@pytest.mark.parametrize('after_id,count,done',[(0,0,False),(4,0,True),(1,2,True)])
def test_source_checkpoint_rejects_impossible_cursor_state(session,after_id,count,done):
    rm.metadata.create_all(session.connection())
    session.execute(text('CREATE INDEX test_project_source_id ON sources (migration_project_id,id)'))
    project=main.MigrationProject(name='corrupt-cursor');session.add(project);session.flush()
    current={'tenant_id':'local','generation':'a'*32}
    pages.advance_source_checkpoint(session,current,project.id,requested_version=1)
    scope=f'build/psc/{project.id}'
    payload=dict(after_id=after_id,done=done,source_count=count,
        statuses={'DISCOVERED':count} if count else {},objects=0,bytes=0,elapsed=0.0,fence_sha256=None)
    session.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type==scope).values(payload_json=json.dumps(payload)))
    with pytest.raises(pages.CheckpointChanged):
        pages.advance_source_checkpoint(session,current,project.id,requested_version=1)


def test_discard_source_checkpoint_never_deletes_replacement_or_other_generation(session):
    rm.metadata.create_all(session.connection())
    session.execute(text('CREATE INDEX test_project_source_id ON sources (migration_project_id,id)'))
    project=main.MigrationProject(name='checkpoint-restart');session.add(project);session.flush()
    current={'tenant_id':'local','generation':'a'*32}
    pages.advance_source_checkpoint(session,current,project.id,requested_version=3)
    query=select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type==f'build/psc/{project.id}')
    payload=session.scalar(query);fingerprint=hashlib.sha256(payload.encode()).hexdigest()
    assert not pages.discard_source_checkpoint(session.connection(),{**current,'generation':'b'*32},project.id,
        requested_version=3,expected_payload_sha256=fingerprint)
    assert not pages.discard_source_checkpoint(session.connection(),current,project.id,
        requested_version=4,expected_payload_sha256=fingerprint)
    changed=payload+' '
    session.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type==f'build/psc/{project.id}').values(payload_json=changed))
    assert not pages.discard_source_checkpoint(session.connection(),current,project.id,
        requested_version=3,expected_payload_sha256=fingerprint)
    assert session.scalar(query)==changed
    new_fingerprint=hashlib.sha256(changed.encode()).hexdigest()
    assert pages.discard_source_checkpoint(session.connection(),current,project.id,
        requested_version=3,expected_payload_sha256=new_fingerprint)
    assert session.scalar(query) is None


@pytest.mark.parametrize('unknown',[True,False])
def test_source_checkpoint_matches_independent_operational_inventory(session,unknown,monkeypatch):
    rm.metadata.create_all(session.connection())
    session.execute(text('CREATE INDEX test_project_source_id ON sources (migration_project_id,id)'))
    project=main.MigrationProject(name='compare-project');session.add(project);session.flush()
    inputs=[dict(status='DISCOVERED',discovery_inventory_objects=0,discovery_size_bytes=0),
        dict(status='DISCOVERED',discovery_inventory_objects=10,discovery_size_bytes=100),
        dict(status='DISCOVERED',discovery_generation=1,discovery_objects_inserted=3,discovery_size_bytes=20),
        dict(status='CONFIGURED',discovery_inventory_objects=None if unknown else 2,discovery_size_bytes=None if unknown else 30)]
    for i,values in enumerate(inputs):
        session.add(main.Source(name=f'compare-{i}',s3_bucket=f'compare-{i}',aws_region='us-east-1',
            destination_bucket=f'compare-{i}',migration_project=project,discovery_elapsed_seconds=i+0.25,**values))
    session.commit();current={'tenant_id':'local','generation':'a'*32}
    expected=main.migration_project_operational_summary(session,project,managed_read=True)
    monkeypatch.setattr(main,'source_cached_inventory_count',lambda *_:pytest.fail('Private checkpoint reused renderer'))
    cursor=pages.advance_source_checkpoint(session,current,project.id,requested_version=1,limit=2)
    session.commit()
    assert not cursor['done']
    cursor=pages.advance_source_checkpoint(session,current,project.id,requested_version=1,limit=2)
    assert cursor['done'] and cursor['source_count']==expected['source_count']
    assert cursor['objects']==expected['inventory']['objects']
    assert cursor['bytes']==expected['inventory']['bytes']
    assert cursor['objects']==(None if unknown else 15)
    assert cursor['bytes']==(None if unknown else 150)
    assert int(cursor['elapsed'])==expected['discovery_elapsed_seconds']
    assert cursor['statuses']=={'CONFIGURED':1,'DISCOVERED':3}


def test_source_checkpoint_membership_fence_rolls_back_and_binds_receipt(session,monkeypatch):
    from app import console_project_source_membership_epoch as membership
    rm.metadata.create_all(session.connection())
    session.execute(text('CREATE INDEX test_project_source_id ON sources (migration_project_id,id)'))
    project=main.MigrationProject(name='fenced-project');session.add(project);session.flush()
    session.add(main.Source(name='fenced-source',s3_bucket='fenced',aws_region='us-east-1',
        destination_bucket='fenced',migration_project=project));session.commit()
    current={'tenant_id':'local','generation':'a'*32}
    receipt={'project_id':project.id,'revision':1};changed={**receipt,'revision':2}
    values=iter([receipt,changed]);monkeypatch.setattr(membership,'stamp',lambda *_:next(values))
    with pytest.raises(pages.CheckpointChanged):
        pages.advance_membership_fenced_source_checkpoint(session,current,project.id,requested_version=1,receipt=receipt)
    assert session.execute(select(rm.snapshots.c.scope_id).where(rm.snapshots.c.scope_type==f'build/psc/{project.id}')).first() is None
    monkeypatch.setattr(membership,'stamp',lambda *_:receipt)
    result=pages.advance_membership_fenced_source_checkpoint(session,current,project.id,requested_version=1,receipt=receipt)
    assert result['done'] and result['source_count']==1 and result['fence_sha256']
    monkeypatch.setattr(membership,'stamp',lambda *_:changed)
    with pytest.raises(pages.CheckpointChanged):
        pages.advance_membership_fenced_source_checkpoint(session,current,project.id,requested_version=1,receipt=changed)


def test_project_source_page_postgres_uses_scoped_index_in_synthetic_data(session):
    if session.bind.dialect.name!='postgresql':pytest.skip('PostgreSQL execution plan')
    session.execute(text('CREATE INDEX test_project_source_id ON sources (migration_project_id,id)'))
    first=main.MigrationProject(name='indexed-target');other=main.MigrationProject(name='indexed-other')
    session.add_all([first,other]);session.flush()
    session.execute(insert(main.Source),[dict(name=f'indexed-{i}',s3_bucket=f'indexed-{i}',
        aws_region='us-east-1',destination_bucket=f'indexed-{i}',
        migration_project_id=first.id if i%50==0 else other.id) for i in range(5000)])
    session.execute(text('ANALYZE sources'))
    session.commit()
    with pages._bounded_source_planner(session):
        plan=session.execute(text('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '
            'SELECT id FROM sources WHERE migration_project_id>=:project AND migration_project_id<=:project '
            'AND id>:cursor ORDER BY migration_project_id,id LIMIT 33'),
            {'project':first.id,'cursor':0}).scalar_one()[0]['Plan']
    def nodes(node):
        yield node
        for child in node.get('Plans',[]):yield from nodes(child)
    index_nodes=[node for node in nodes(plan) if node.get('Index Name')=='test_project_source_id']
    assert index_nodes and index_nodes[0]['Actual Rows']<=33, __import__('json').dumps(plan)
    result=pages.project_source_page(session,first.id,limit=32)
    assert len(result['sources'])==32 and result['has_more']


def test_project_source_planner_restores_settings_after_failure(session):
    if session.bind.dialect.name!='postgresql':pytest.skip('PostgreSQL planner settings')
    sql=text("SELECT current_setting('enable_seqscan'),current_setting('enable_bitmapscan'),"
             "current_setting('enable_incremental_sort'),current_setting('enable_sort')")
    before=session.execute(sql).one()
    with pytest.raises(RuntimeError):
        with pages._bounded_source_planner(session):
            assert tuple(session.execute(sql).one())==('off','off','off','off')
            raise RuntimeError('simulated page failure')
    assert session.execute(sql).one()==before


def test_wave_pages_resume_with_bounded_memory_and_no_inventory_reads():
    engine=create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        source=main.Source(name='a',s3_bucket='a',aws_region='us-east-1',destination_bucket='a')
        other=main.Source(name='b',s3_bucket='b',aws_region='us-east-1',destination_bucket='b')
        session.add_all([source,other]);session.flush()
        session.execute(insert(main.Wave),[dict(source_id=source.id if i%2 else other.id,
            name=f'wave-{i}',max_bytes=10,restore_days=3,restore_tier='BULK',
            status='RESTORING' if i%4==1 else 'COMPLETED') for i in range(1030)])
        session.commit();identity=source.id
    statements=[]
    def capture(_conn,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with Session(engine) as session:
            cursor=0;totals={};sizes=[]
            while True:
                result=pages.wave_page(session,identity,after_id=cursor,limit=100)
                sizes.append(result['rows']);cursor=result['after_id']
                for state,count in result['counts'].items():totals[state]=totals.get(state,0)+count
                if not result['has_more']:break
            assert not any(isinstance(value,main.Wave) for value in session.identity_map.values())
        assert totals=={'RESTORING':258,'COMPLETED':257}
        assert sizes==[100,100,100,100,100,15]
        assert not any('from objects' in sql or 'join objects' in sql for sql in statements)
        assert sum('limit' in sql for sql in statements)==len(sizes)
    finally:
        event.remove(engine,'before_cursor_execute',capture)
        engine.dispose()


@pytest.mark.parametrize('kwargs',[{'source_id':0},{'source_id':True},{'source_id':1,'after_id':-1},
    {'source_id':1,'limit':0},{'source_id':1,'limit':257}])
def test_invalid_page_limits_fail_before_query(kwargs):
    with pytest.raises(ValueError):pages.wave_page(None,**kwargs)


def test_checkpoint_is_atomic_resumable_and_fails_closed_on_changed_generation():
    engine=create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        assert not pages.wave_index_ready(connection)
        with pytest.raises(pages.AccessPathUnavailable):
            pages.advance_checkpoint(connection,{'tenant_id':'local','generation':'a'*32},7,1,requested_version=4)
        connection.execute(text("CREATE INDEX test_wave_partial ON waves (source_id, id) WHERE status='COMPLETED'"))
        connection.execute(text('CREATE INDEX test_wave_reversed ON waves (id, source_id)'))
        assert not pages.wave_index_ready(connection)
        connection.execute(text('CREATE INDEX test_wave_source_id ON waves (source_id, id)'))
        assert pages.wave_index_ready(connection)
    current={'tenant_id':'local','generation':'a'*32}
    with Session(engine) as session:
        source=main.Source(name='a',s3_bucket='a',aws_region='us-east-1',destination_bucket='a')
        session.add(source);session.flush();identity=source.id
        session.execute(insert(main.Wave),[dict(source_id=identity,name=f'wave-{i}',max_bytes=10,
            restore_days=3,restore_tier='BULK',status='RESTORING' if i%2 else 'COMPLETED') for i in range(5)])
        session.commit()
    with engine.connect() as connection:
        transaction=connection.begin()
        first=pages.advance_checkpoint(connection,current,7,identity,requested_version=4,limit=2)
        assert first['counts']=={'COMPLETED':1,'RESTORING':1} and not first['done']
        transaction.rollback()
    with engine.connect() as connection:
        assert connection.scalar(select(rm.snapshots.c.scope_id)) is None
    with engine.begin() as connection:
        first=pages.advance_checkpoint(connection,current,7,identity,requested_version=4,limit=2)
    with engine.begin() as connection:
        with pytest.raises(pages.CheckpointChanged):
            pages.advance_checkpoint(connection,current,7,identity,requested_version=5,limit=2)
        with pytest.raises(pages.CheckpointChanged):
            pages.advance_checkpoint(connection,{**current,'generation':'b'*32},7,identity,requested_version=4,limit=2)
        pages.discard_checkpoint(connection,{**current,'generation':'b'*32},7,identity)
        assert connection.scalar(select(rm.snapshots.c.scope_id))==identity
        second=pages.advance_checkpoint(connection,current,7,identity,requested_version=4,limit=2)
        assert second['after_id']>first['after_id'] and not second['done']
    with engine.begin() as connection:
        complete=pages.advance_checkpoint(connection,current,7,identity,requested_version=4,limit=2)
        assert complete['done'] and complete['counts']=={'COMPLETED':3,'RESTORING':2}
        assert pages.advance_checkpoint(connection,current,7,identity,requested_version=4,limit=2)==complete
        pages.discard_checkpoint(connection,current,7,identity)
        assert connection.scalar(select(rm.snapshots.c.scope_id)) is None
    engine.dispose()


def test_corrupt_checkpoint_is_not_silently_replaced():
    engine=create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_wave_source_id ON waves (source_id, id)'))
    current={'tenant_id':'local','generation':'a'*32}
    with engine.begin() as connection:
        pages.advance_checkpoint(connection,current,7,1,requested_version=4,limit=2)
        connection.execute(update(rm.snapshots).values(payload_json='{"after_id":0,"after_id":1}'))
        with pytest.raises(pages.CheckpointChanged):
            pages.advance_checkpoint(connection,current,7,1,requested_version=4,limit=2)
        assert connection.scalar(select(rm.snapshots.c.payload_json))=='{"after_id":0,"after_id":1}'
    engine.dispose()


@pytest.mark.parametrize('after_id,counts,done',[(0,{},False),(4,{},True),(1,{'COMPLETED':2},True)])
def test_wave_checkpoint_rejects_impossible_cursor_state(after_id,counts,done):
    engine=create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_wave_source_id ON waves (source_id,id)'))
        current={'tenant_id':'local','generation':'a'*32}
        pages.advance_checkpoint(connection,current,7,1,requested_version=4)
        payload=dict(after_id=after_id,counts=counts,done=done,fence_sha256=None)
        connection.execute(update(rm.snapshots).values(payload_json=json.dumps(payload)))
        with pytest.raises(pages.CheckpointChanged):
            pages.advance_checkpoint(connection,current,7,1,requested_version=4)
    engine.dispose()


def test_wave_fence_fails_closed_when_membership_is_not_tracked(monkeypatch):
    from app import console_source_raw_epochs as raw, console_source_raw_closure as closure
    monkeypatch.setitem(raw.TRACKED,'waves',('restore_tier',))
    monkeypatch.setattr(closure,'receipt',lambda *_args:pytest.fail('Incomplete tracking must fail before requesting a receipt'))
    with pytest.raises(pages.FenceUnavailable,match='membership'):
        pages.wave_fence(object(),{},7)
    with pytest.raises(pages.FenceUnavailable,match='membership'):
        pages.wave_fence_unchanged(object(),{}, {'source_id':7})


def test_current_original_tracking_requires_a_separate_status_marker(monkeypatch):
    from app import console_source_raw_epochs as raw
    from app import console_source_raw_closure as closure, console_project_wave_status_epoch as status_epoch
    assert 'status' not in raw.TRACKED['waves']
    monkeypatch.setattr(closure,'receipt',lambda *_args:{'source_id':7})
    monkeypatch.setattr(closure,'validate_receipt',lambda value,*_args:value)
    monkeypatch.setattr(status_epoch,'stamp',lambda *_args:(_ for _ in ()).throw(raw.Unavailable('not installed')))
    with pytest.raises(pages.FenceUnavailable):pages.wave_fence(object(),{},7)


def test_wave_fence_requires_covered_receipt_and_detects_changes(monkeypatch):
    from app import console_source_raw_epochs as raw, console_source_raw_closure as closure
    from app import console_project_wave_status_epoch as status_epoch
    monkeypatch.setitem(raw.TRACKED,'waves',('source_id',))
    current={'generation':'a'*32};receipt={'source_id':7,'marker':'known'}
    monkeypatch.setattr(closure,'receipt',lambda _connection,_current,_source:receipt)
    def validate(value,_current,source):
        if value!=receipt or source!=7:raise ValueError('invalid')
        return value
    monkeypatch.setattr(closure,'validate_receipt',validate)
    monkeypatch.setattr(closure,'unchanged',lambda _connection,_current,value:False)
    monkeypatch.setattr(status_epoch,'stamp',lambda _connection,_source:{'revision':1})
    combined=pages.wave_fence(object(),current,7)
    assert combined['membership']==receipt and combined['status']=={'revision':1}
    assert pages.wave_fence_unchanged(object(),current,combined) is False
    with pytest.raises(pages.FenceUnavailable):pages.wave_fence_unchanged(object(),current,{'source_id':8})
    monkeypatch.setattr(closure,'receipt',lambda *_args:(_ for _ in ()).throw(ValueError('not covered')))
    with pytest.raises(pages.FenceUnavailable):pages.wave_fence(object(),current,7)


def test_fenced_page_rolls_back_if_fence_changes_and_cannot_switch_receipts(monkeypatch):
    engine=create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_wave_source_id ON waves (source_id, id)'))
    current={'tenant_id':'local','generation':'a'*32};receipt={'source_id':1,'marker':'first'}
    responses=iter([True,False])
    monkeypatch.setattr(pages,'wave_fence_unchanged',lambda *_args:next(responses))
    with engine.begin() as connection:
        with pytest.raises(pages.CheckpointChanged):
            pages.advance_fenced_checkpoint(connection,current,7,1,requested_version=4,receipt=receipt)
        assert connection.scalar(select(rm.snapshots.c.scope_id)) is None
    monkeypatch.setattr(pages,'wave_fence_unchanged',lambda *_args:True)
    monkeypatch.setattr(pages,'wave_fences_unchanged',lambda *_args:True)
    with engine.begin() as connection:
        original=pages.advance_fenced_checkpoint(connection,current,7,1,requested_version=4,receipt=receipt)
        assert original['done'] and original['fence_sha256']
        with pytest.raises(pages.CheckpointChanged):
            pages.advance_fenced_checkpoint(connection,current,7,1,requested_version=4,
                receipt={'source_id':1,'marker':'other'})
        assert pages.advance_fenced_checkpoint(connection,current,7,1,requested_version=4,receipt=receipt)==original
    engine.dispose()


def test_project_fenced_checkpoint_checks_ownership_and_rolls_back_on_membership_change(monkeypatch):
    from app import console_project_source_membership_epoch as membership
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_wave_source_id ON waves (source_id, id)'))
        connection.execute(insert(main.Source).values(id=1, name='a', s3_bucket='a',
            aws_region='us-east-1', destination_bucket='a', migration_project_id=7))
    current = {'tenant_id':'local', 'generation':'a'*32}
    wave = {'source_id':1, 'marker':'wave'}
    project = {'project_id':7, 'revision':1}
    monkeypatch.setattr(pages, 'wave_fence_unchanged', lambda *_args: True)
    stamps = iter([project, {'project_id':7, 'revision':2}])
    monkeypatch.setattr(membership, 'stamp', lambda *_args: next(stamps))
    with engine.begin() as connection:
        with pytest.raises(pages.CheckpointChanged):
            pages.advance_project_fenced_checkpoint(connection, current, 7, 1, requested_version=1,
                wave_receipt=wave, project_receipt=project)
        assert connection.scalar(select(rm.snapshots.c.scope_id)) is None
    monkeypatch.setattr(membership, 'stamp', lambda *_args: project)
    with engine.begin() as connection:
        result = pages.advance_project_fenced_checkpoint(connection, current, 7, 1, requested_version=1,
            wave_receipt=wave, project_receipt=project)
        assert result['done'] and result['fence_sha256']
        with pytest.raises(pages.FenceUnavailable):
            pages.advance_project_fenced_checkpoint(connection, current, 8, 1, requested_version=1,
                wave_receipt=wave, project_receipt=project)
        connection.execute(update(main.Source).where(main.Source.id == 1).values(migration_project_id=8))
        with pytest.raises(pages.CheckpointChanged):
            pages.advance_project_fenced_checkpoint(connection, current, 7, 1, requested_version=1,
                wave_receipt=wave, project_receipt=project)
    engine.dispose()


@pytest.mark.parametrize('backend',['sqlite','pricing_postgres'])
def test_private_project_wave_capture_requires_every_completed_fenced_source(monkeypatch,request,backend):
    from app import console_project_source_membership_epoch as membership, console_source_raw_epochs as raw
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue(backend)
    main.Base.metadata.create_all(engine)
    current={'tenant_id':'local','generation':'a'*32,'version':5,'capture_enabled':True,'state':'SHADOW'}
    project={'project_id':7,'revision':1};receipts=[{'source_id':1,'marker':'a'},{'source_id':2,'marker':'b'}]
    monkeypatch.setattr(raw,'_admitted',lambda *_args:None)
    monkeypatch.setattr(rm,'_lock',lambda *_args:True)
    monkeypatch.setattr(rm,'state',lambda *_args:current)
    monkeypatch.setattr(membership,'stamp',lambda *_args:project)
    monkeypatch.setattr(pages,'wave_fence_unchanged',lambda *_args:True)
    monkeypatch.setattr(pages,'wave_fences_unchanged',lambda *_args:True)
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_wave_source_id ON waves (source_id,id)'))
        connection.execute(text('CREATE INDEX test_source_project_id ON sources (migration_project_id,id)'))
        connection.execute(insert(main.MigrationProject).values(id=7,name='project-seven'))
        connection.execute(insert(main.Source),[dict(id=i,name=f's{i}',s3_bucket=f'b{i}',aws_region='us-east-1',
            destination_bucket='dest',migration_project_id=7) for i in (1,2)])
        connection.execute(insert(main.Wave),[dict(id=i,source_id=i,name=f'w{i}',max_bytes=10,restore_days=3,
            restore_tier='BULK',status='DRAFT' if i==1 else 'RESTORING') for i in (1,2)])
        pages.advance_project_fenced_checkpoint(connection,current,7,1,requested_version=1,
            wave_receipt=receipts[0],project_receipt=project)
        with pytest.raises(pages.CheckpointChanged,match='incomplete'):
            pages.read_private_wave_checkpoints(connection,current,7,requested_version=1,
                project_receipt=project,wave_receipts=receipts)
        pages.advance_project_fenced_checkpoint(connection,current,7,2,requested_version=1,
            wave_receipt=receipts[1],project_receipt=project)
        with pytest.raises(pages.FenceUnavailable,match='scope incomplete'):
            pages.read_private_wave_checkpoints(connection,current,7,requested_version=1,
                project_receipt=project,wave_receipts=receipts[:1])
        with pytest.raises(ValueError,match='Duplicate'):
            pages.read_private_wave_checkpoints(connection,current,7,requested_version=1,
                project_receipt=project,wave_receipts=[receipts[0],receipts[0]])
        statements=[]
        def capture(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',capture)
        try:
            result=pages.read_private_wave_checkpoints(connection,current,7,requested_version=1,
                project_receipt=project,wave_receipts=receipts)
        finally:event.remove(connection,'before_cursor_execute',capture)
        assert result=={'total':2,'by_status':{'DRAFT':1,'RESTORING':1},'complete':False}
        assert sum('from console_read_snapshots' in statement for statement in statements)==1
        assert not any('from waves' in statement or 'join waves' in statement for statement in statements)
        assert not any(statement.startswith(('insert ', 'update ', 'delete ')) for statement in statements)
        candidate={'read_model':{'generation':current['generation'],'version':1,'availability':'AVAILABLE'},
                   'waves':{'total':2,'by_status':{'DRAFT':1,'RESTORING':1}}}
        monkeypatch.setattr(rm,'published_payload',lambda *_args,**_kwargs:candidate)
        comparison=pages.compare_private_project_waves(connection,current,7,requested_version=1,
            project_receipt=project,wave_receipts=receipts)
        assert comparison['matches'] and comparison['complete'] is False
        candidate['waves']={'total':2,'by_status':{'DRAFT':2}}
        assert not pages.compare_private_project_waves(connection,current,7,requested_version=1,
            project_receipt=project,wave_receipts=receipts)['matches']
        candidate['waves']={'total':2,'by_status':{'DRAFT':1}}
        with pytest.raises(pages.FenceUnavailable,match='candidate unavailable'):
            pages.compare_private_project_waves(connection,current,7,requested_version=1,
                project_receipt=project,wave_receipts=receipts)
        candidate['waves']={'total':True,'by_status':{'DRAFT':1}}
        with pytest.raises(pages.FenceUnavailable,match='candidate unavailable'):
            pages.compare_private_project_waves(connection,current,7,requested_version=1,
                project_receipt=project,wave_receipts=receipts)
        candidate['waves']={'total':65,'by_status':{f'STATE_{i}':1 for i in range(65)}}
        with pytest.raises(pages.FenceUnavailable,match='candidate unavailable'):
            pages.compare_private_project_waves(connection,current,7,requested_version=1,
                project_receipt=project,wave_receipts=receipts)
        candidate['waves']={'total':2,'by_status':{'DRAFT':1,'RESTORING':1}}
        candidate['read_model']['generation']='other'
        with pytest.raises(pages.CheckpointChanged,match='not current'):
            pages.compare_private_project_waves(connection,current,7,requested_version=1,
                project_receipt=project,wave_receipts=receipts)
        candidate['read_model']['generation']=current['generation']
        def change_membership_during_candidate(*_args,**_kwargs):
            monkeypatch.setattr(membership,'stamp',lambda *_args:{'project_id':7,'revision':2})
            return candidate
        monkeypatch.setattr(rm,'published_payload',change_membership_during_candidate)
        with pytest.raises(pages.CheckpointChanged,match='fence changed'):
            pages.compare_private_project_waves(connection,current,7,requested_version=1,
                project_receipt=project,wave_receipts=receipts)
        monkeypatch.setattr(membership,'stamp',lambda *_args:project)
        with pytest.raises(pages.CheckpointChanged):
            pages.read_private_wave_checkpoints(connection,current,7,requested_version=2,
                project_receipt=project,wave_receipts=receipts)
        with pytest.raises(pages.CheckpointChanged,match='generation changed'):
            pages.read_private_wave_checkpoints(connection,current,7,requested_version=6,
                project_receipt=project,wave_receipts=receipts)
        monkeypatch.setattr(pages,'wave_fence_unchanged',lambda *_args:False)
        monkeypatch.setattr(pages,'wave_fences_unchanged',lambda *_args:False)
        with pytest.raises(pages.CheckpointChanged,match='fence changed'):
            pages.read_private_wave_checkpoints(connection,current,7,requested_version=1,
                project_receipt=project,wave_receipts=receipts)
    if backend=='sqlite':engine.dispose()


def test_private_project_wave_capture_rejects_unbounded_or_invalid_scopes_before_queries():
    with pytest.raises(ValueError):
        pages.read_private_wave_checkpoints(None,{},7,requested_version=1,
            project_receipt={'project_id':7},wave_receipts=[{'source_id':i} for i in range(1,34)])
    with pytest.raises(ValueError):
        pages.read_private_wave_checkpoints(None,{},7,requested_version=-1,
            project_receipt={'project_id':7},wave_receipts=[])
    with pytest.raises(pages.FenceUnavailable):
        pages.read_private_wave_checkpoints(None,{},7,requested_version=1,
            project_receipt={'project_id':7},wave_receipts=[{'source_id':True}])


def test_private_project_wave_capture_does_not_accept_first_page_as_complete(monkeypatch):
    from app import console_project_source_membership_epoch as membership, console_source_raw_epochs as raw
    engine=create_engine('sqlite+pysqlite:///:memory:');main.Base.metadata.create_all(engine)
    current={'tenant_id':'local','generation':'a'*32,'version':1,'capture_enabled':True,'state':'SHADOW'}
    receipt={'project_id':7,'revision':1}
    monkeypatch.setattr(raw,'_admitted',lambda *_args:None)
    monkeypatch.setattr(rm,'_lock',lambda *_args:True)
    monkeypatch.setattr(rm,'state',lambda *_args:current)
    monkeypatch.setattr(membership,'stamp',lambda *_args:receipt)
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_source_project_id ON sources (migration_project_id,id)'))
        connection.execute(insert(main.MigrationProject).values(id=7,name='project-seven'))
        connection.execute(insert(main.Source),[dict(id=i,name=f's{i}',s3_bucket=f'b{i}',aws_region='us-east-1',
            destination_bucket='dest',migration_project_id=7) for i in range(1,34)])
        with pytest.raises(pages.FenceUnavailable,match='scope incomplete'):
            pages.read_private_wave_checkpoints(connection,current,7,requested_version=1,
                project_receipt=receipt,wave_receipts=[{'source_id':i} for i in range(1,33)])
    engine.dispose()


def test_private_wave_checkpoint_busy_fails_without_waiting(pricing_postgres,monkeypatch):
    from app import console_project_source_membership_epoch as membership, console_source_raw_epochs as raw
    engine=pricing_postgres;main.Base.metadata.create_all(engine)
    current={'tenant_id':'local','generation':'a'*32,'version':5,'capture_enabled':True,'state':'SHADOW'}
    project={'project_id':7,'revision':1};receipt={'source_id':1,'marker':'wave'}
    monkeypatch.setattr(raw,'_admitted',lambda *_args:None)
    monkeypatch.setattr(rm,'_lock',lambda *_args:True)
    monkeypatch.setattr(rm,'state',lambda *_args:current)
    monkeypatch.setattr(membership,'stamp',lambda *_args:project)
    monkeypatch.setattr(pages,'wave_fence_unchanged',lambda *_args:True)
    monkeypatch.setattr(pages,'wave_fences_unchanged',lambda *_args:True)
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX test_wave_source_id ON waves (source_id,id)'))
        connection.execute(text('CREATE INDEX test_source_project_id ON sources (migration_project_id,id)'))
        connection.execute(insert(main.MigrationProject).values(id=7,name='project-seven'))
        connection.execute(insert(main.Source).values(id=1,name='s1',s3_bucket='b1',aws_region='us-east-1',
            destination_bucket='dest',migration_project_id=7))
        pages.advance_project_fenced_checkpoint(connection,current,7,1,requested_version=1,
            wave_receipt=receipt,project_receipt=project)
    with engine.connect() as writer,engine.connect() as reader:
        tx=writer.begin()
        try:
            writer.execute(select(rm.snapshots.c.scope_id).where(
                *pages._key(rm.snapshots,current,7,1)).with_for_update()).one()
            reader.execute(text("SET LOCAL statement_timeout='2s'"))
            with pytest.raises(pages.CheckpointChanged,match='checkpoint busy'):
                pages.read_private_wave_checkpoints(reader,current,7,requested_version=1,
                    project_receipt=project,wave_receipts=[receipt])
        finally:tx.rollback()


def test_managed_summary_counts_only_with_verified_index_and_within_limit():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        project = main.MigrationProject(id=7, name='project')
        source = main.Source(id=1, name='a', s3_bucket='a', aws_region='us-east-1',
            destination_bucket='a', migration_project_id=7, status='DISCOVERED')
        session.add_all([project, source]);session.flush()
        session.execute(insert(main.Wave), [dict(id=i, source_id=1, name=f'w{i}', max_bytes=10,
            restore_days=3, restore_tier='BULK', status='DRAFT') for i in range(1,257)])
        session.commit()
        session.execute(text('DROP INDEX ix_waves_source_id'))
        unavailable = main.migration_project_operational_summary(session, project, managed_read=True)
        assert unavailable['waves']['total'] is None and unavailable['status'] == 'UNKNOWN'
        session.execute(text("CREATE INDEX test_wave_partial_source ON waves (source_id) WHERE status='DRAFT'"))
        assert main.migration_project_operational_summary(session, project, managed_read=True)['waves']['total'] is None
        session.execute(text('CREATE INDEX test_wave_source_id ON waves (source_id)'))
        complete = main.migration_project_operational_summary(session, project, managed_read=True)
        assert complete['waves'] == {'total':256, 'by_status':{'DRAFT':256}}
        source.status = 'CONFIGURED';session.flush()
        assert main.migration_project_operational_summary(session, project, managed_read=True)['status'] == 'CONFIGURED'
        source.status = 'DISCOVERED';session.flush()
        session.execute(insert(main.Wave).values(id=257, source_id=1, name='extra', max_bytes=10,
            restore_days=3, restore_tier='BULK', status='TRANSFERRING'))
        too_large = main.migration_project_operational_summary(session, project, managed_read=True)
        assert too_large['waves'] == {'total':None, 'by_status':None}
        assert too_large['status'] == 'UNKNOWN'  # A partial sample cannot assert no active transfer.
    engine.dispose()


def test_inline_source_cap_rejects_before_query():
    assert pages.inline_wave_counts(None, []) == {}
    assert pages.inline_wave_counts(None, list(range(1, pages.MAX_INLINE_SOURCES + 2))) is None


@pytest.mark.parametrize('field,value',[('objects',1),('objects',None),('bytes',1),('bytes',None),('elapsed',0.5)])
def test_empty_source_checkpoint_rejects_nonempty_counters(field,value):
    state={'after_id':0,'done':True,'source_count':0,'statuses':{},'objects':0,'bytes':0,'elapsed':0,'fence_sha256':None}
    assert pages._decode_source_checkpoint(json.dumps(state))==state
    state[field]=value
    with pytest.raises(pages.CheckpointChanged,match='checkpoint invalid'):
        pages._decode_source_checkpoint(json.dumps(state))


