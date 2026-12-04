"""The complete private artifact uses only its sealed source/configuration."""
from copy import deepcopy
from datetime import timedelta
import hashlib
import json

import pytest
from sqlalchemy import delete, event, select, text, update

from app import console_source_completion_document as document
from app import console_source_completion_builds as builds, console_read_models as rm
from app import console_completion_windows as windows, console_completion_batch_stats as batch_stats
from test_console_source_completion_curve import (model as base_model, context_model, frame_model, receipt_model,
    pricing_postgres, root, mutate, payload, AT, seed, drive)
from test_console_completion_inputs import row


@pytest.fixture
def model(base_model):
    with root(base_model) as (connection,current):
        value = builds.contexts._read_live(connection,current,'objects',[1])[1]['completion_input']
        mutate(connection,current,'objects',1,payload('objects',**dict(value,delivery_integrity_status='OCI_ACCEPTED')))
    return base_model


def summary(**values):
    result = dict.fromkeys(builds.COUNTERS, 0)
    result.update(current_objects=2, transferred_objects=2, accepted_objects=2, current_bytes=2**60+3, waves=1,
        restore_expected=windows.seal(windows.empty()), restore_actual=windows.seal(windows.empty()),
        transfer_actual=windows.seal(windows.empty()), idle=dict.fromkeys(builds.IDLE, 0), batch_stats=batch_stats.empty())
    return dict(result, **values)


@pytest.mark.parametrize('status,count,transferred,accepted,verified,validation,available', [
    ('DISCOVERED',2,2,2,0,None,True), ('DISCOVERED',2,0,0,2,None,True),
    ('DISCOVERED',2,1,2,0,None,False), ('DISCOVERED',2,2,1,0,None,False),
    ('DISCOVERED',2,0,0,0,'VALID',False), ('DISCOVERING',2,2,2,2,'VALID',False),
    ('DISCOVERED',0,0,0,0,'VALID',False)])
def test_exact_completion_endpoint_gate_not_the_broader_summary_gate(status,count,transferred,accepted,verified,validation,available):
    source = dict(row('sources'), status=status, destination_validation_status=validation)
    fold = summary(current_objects=count, current_bytes=123 if count else 0, transferred_objects=transferred,
        accepted_objects=accepted, verified_objects=verified)
    result = document.compose(source, row('runtime_settings'), fold, [])
    assert result['available'] is available
    if not available: assert result == dict(available=False, reason=document.NOT_COMPLETED)


@pytest.mark.parametrize('basis,frozen_estimate,runtime,expected_limit,expected_seconds', [
    (None,None,2000,2000,4), ({'schema':3,'link_mbps':0},None,9000,0,8),
    ({'schema':1,'link_mbps':None,'planning_mbps':None},None,1000,1000,8),
    ({'schema':2,'link_mbps':1500,'planning_mbps':800},None,9999,1500,11),
    ({'schema':3,'link_mbps':1500},0.,0,1500,0),
    ({'schema':3,'link_mbps':1500},123.987,0,1500,123)])
def test_frozen_estimates_keep_null_zero_and_recorded_limits_distinct(basis,frozen_estimate,runtime,expected_limit,expected_seconds):
    source = dict(row('sources'), completion_estimate_json=basis, completion_estimated_transfer_seconds=frozen_estimate)
    settings = dict(row('runtime_settings'), max_throughput_mbps=runtime)
    fold = summary(current_bytes=1_100_000_000)
    before = deepcopy((source,settings,fold))
    result = document.compose(source,settings,fold,[])
    assert result['configured_link_mbps'] == expected_limit
    assert result['transfer']['estimated_seconds'] == expected_seconds
    assert result['transfer']['utilization_percent'] == (None if expected_limit == 0 else 0.)
    assert result['estimate_basis'] == (basis or {})
    assert (source,settings,fold) == before


def test_no_waves_and_empty_history_are_distinct_from_missing_inputs():
    source, settings = row('sources'), row('runtime_settings')
    assert document.compose(source,settings,summary(waves=0),[]) == dict(available=False,reason=document.NO_WAVES)
    result = document.compose(source,settings,summary(),[])
    assert result['available'] and result['transfer']['actual_seconds'] == 0
    assert result['autoscaling']['curve'] == [] and result['telemetry']['lease_recovery_events'] == 0
    assert result['transfer']['observed_link_mbps'] == dict(minimum=None,average=None,maximum=None,samples=0)
    with pytest.raises(ValueError): document.compose({},settings,summary(),[])
    with pytest.raises(ValueError): document.compose(source,settings,summary(restore_actual=windows.empty()),[])


def finish(engine,generation):
    drive(engine,generation,limit=11)
    with root(engine) as (connection,current):
        assert builds.advance(connection,current,generation,limit=1) == 1
        assert builds._get(connection,current,generation)['state'] == 'DONE'


def read(engine,generation):
    with engine.connect() as connection: return document.result(connection,rm.state(connection),generation)


def test_document_freezes_all_sections_and_later_mutations_cannot_repair_or_change_it(model):
    generation,_ = seed(model,3)
    with root(model) as (connection,current):
        with pytest.raises(rm.ProjectionUnavailable): document.result(connection,current,generation)
        mutate(connection,current,'sources',1,payload('sources',status='FAILED',completion_estimated_transfer_seconds=9999))
        mutate(connection,current,'runtime_settings',1,payload('runtime_settings',max_throughput_mbps=9999))
        mutate(connection,current,'objects',1,payload('objects',state='FAILED',size_bytes=7))
    finish(model,generation)
    result = read(model,generation)
    body = result['statistics']
    assert body['available'] is True and body['configured_link_mbps'] == 0
    assert set(body) == {'available','estimate_created_at','configured_link_mbps','estimate_basis','transfer',
        'restore','idle','closure','autoscaling','telemetry','evidence'}
    assert body['closure']['deep_audited_objects'] == 1 and body['closure']['delivery_accepted_objects'] == 2
    assert body['telemetry']['lane_segments'] == 2 and body['evidence']['waves'] == 2
    assert len(body['autoscaling']['curve']) == 3
    if model.dialect.name == 'postgresql': model.dispose()
    assert read(model,generation) == result
    with root(model) as (connection,current):
        assert builds.advance(connection,current,generation,limit=1) == 0
        # The old document cannot hold the source before-image slot hostage.
        other = builds.begin(connection,current,2)
        builds.abort(connection,current,other['generation'])
    assert read(model,generation) == result


@pytest.mark.parametrize('failure',['crash','deadline'])
def test_final_document_and_parent_done_rollback_together(model,monkeypatch,failure):
    generation,_ = seed(model,1)
    drive(model,generation)
    original = builds.frames._check
    def fail(connection,current,limit=1):
        original(connection,current,limit)
        if connection.execute(select(document.documents.c.protocol)).first():
            if failure == 'crash': raise RuntimeError('crash after document and DONE')
            connection.info['console_projection_budget'] = (connection.get_transaction(),0)
            original(connection,current,limit)
    monkeypatch.setattr(builds.frames,'_check',fail)
    with root(model) as (connection,current):
        with pytest.raises(RuntimeError if failure == 'crash' else rm.ProjectionUnavailable):
            builds.advance(connection,current,generation,limit=1)
        assert builds._get(connection,current,generation)['state'] == 'BUILDING'
        assert connection.execute(select(document.documents)).first() is None
    monkeypatch.setattr(builds.frames,'_check',original)
    finish(model,generation)
    assert read(model,generation)['statistics']['available']


@pytest.mark.parametrize('corruption',['protocol','root_generation','source_id','source_version','time','computed_at','body','rehashed_body','proof','missing'])
def test_incompatible_artifact_is_preserved_and_no_read_repairs_it(model,corruption):
    generation,_ = seed(model,1)
    finish(model,generation)
    with model.begin() as connection:
        row = connection.execute(select(document.documents)).mappings().one()
        values = (dict(protocol=99) if corruption == 'protocol' else dict(root_generation='f'*32)
            if corruption == 'root_generation' else dict(source_id=2) if corruption == 'source_id'
            else dict(source_version=row['source_version']+1) if corruption == 'source_version'
            else dict(sampled_at=AT+timedelta(days=100)) if corruption == 'time'
            else dict(computed_at=AT+timedelta(days=100)) if corruption == 'computed_at'
            else dict(body_json='{}',checksum=hashlib.sha256(b'{}').hexdigest()) if corruption == 'rehashed_body'
            else dict(body_json='{}') if corruption == 'body' else dict(input_checksum='0'*64))
        if corruption == 'missing': connection.execute(delete(document.documents))
        else: connection.execute(update(document.documents).values(**values))
        before = list(connection.execute(select(document.documents)))
    with pytest.raises(rm.ProjectionUnavailable): read(model,generation)
    with model.connect() as connection: assert list(connection.execute(select(document.documents))) == before


def test_existing_future_document_at_final_boundary_is_not_overwritten(model):
    generation,_ = seed(model,1)
    drive(model,generation)
    with root(model) as (connection,current):
        frame = builds._get(connection,current,generation)['context']['frame']
        connection.execute(document.documents.insert().values(tenant_id=current['tenant_id'],generation=generation,
            protocol=99,root_generation=current['generation'],source_id=1,source_version=frame['source_version'],
            sampled_at=frame['sampled_at'],computed_at=AT,input_checksum='f'*64,checksum='f'*64,body_json='{}'))
        before = list(connection.execute(select(document.documents)))
        with pytest.raises(rm.ProjectionUnavailable): builds.advance(connection,current,generation,limit=1)
        assert list(connection.execute(select(document.documents))) == before
        assert builds._get(connection,current,generation)['state'] == 'BUILDING'


def test_one_and_ten_readers_only_seek_bounded_frozen_evidence_and_canonical_references(model):
    generation,_ = seed(model,5)
    finish(model,generation)
    sql=[]
    def capture(_c,_cu,statement,*_a): sql.append(' '.join(statement.lower().split()))
    event.listen(model,'before_cursor_execute',capture)
    try:
        one = read(model,generation); unit = len(sql); sql.clear()
        for _ in range(10): assert read(model,generation) == one
    finally: event.remove(model,'before_cursor_execute',capture)
    assert len(sql) == 10*unit
    assert not any(statement.startswith(('insert ','update ','delete ')) or 'count(' in statement or 'sum(' in statement
        or any(' '+token+' ' in statement for token in ('objects','waves','transfer_queue_items','events','transfer_dispatch_batches'))
        for statement in sql)
    with model.begin() as connection:
        rm._upsert(connection,rm.scopes.activation,dict(tenant_id=rm.state(connection)['tenant_id'],kind='SOURCE',identity=2),
            ('tenant_id',),('kind','identity'))
    with pytest.raises(rm.ProjectionUnavailable): read(model,generation)


def test_entire_valid_estimate_basis_survives_worst_case_json_escaping(model):
    label='😀'*65000
    basis=dict(schema=3,link_mbps=1500,planner=label)
    with root(model) as (connection,current):
        mutate(connection,current,'sources',1,payload('sources',completion_estimate_json=basis))
    generation,_=seed(model,0)
    finish(model,generation)
    actual=read(model,generation)['statistics']
    assert actual['estimate_basis'] == basis
    with model.connect() as connection:
        raw=connection.scalar(select(document.documents.c.body_json))
        assert 262144 < len(raw) < document.MAX_DOCUMENT
    assert document.MAX_DOCUMENT >= builds.inputs.MAX_PACKET + builds.curve.MAX_POINTS*builds.curve.MAX_POINT


def test_collected_namespace_document_pages_do_not_remove_neighbors_or_canonical_reasons(model):
    from app import console_generation_cleanup as cleanup
    generation,_=seed(model,1)
    finish(model,generation)
    with model.begin() as connection:
        original=dict(connection.execute(select(document.documents)).mappings().one())
        canonical=list(connection.execute(select(builds.curve.texts.documents)))
        for tenant in ('document-retired','document-neighbor'):
            for identity in ('a'*32,'b'*32):
                connection.execute(document.documents.insert().values(**dict(original,tenant_id=tenant,generation=identity)))
    cursor=[]; removed=0
    for _ in range(4):
        with model.begin() as connection:
            page,after=cleanup._page(connection,cleanup._table(document.documents.name),'document-retired',cursor,1)
            cursor=json.loads(rm.dumps(after)); removed+=len(page)
            if not page:break
    assert removed == 2
    with model.connect() as connection:
        assert connection.execute(select(document.documents).where(document.documents.c.tenant_id == 'document-retired')).first() is None
        assert len(list(connection.execute(select(document.documents).where(document.documents.c.tenant_id == 'document-neighbor')))) == 2
        assert list(connection.execute(select(builds.curve.texts.documents))) == canonical
    assert read(model,generation)['statistics']['available']


def test_actual_document_point_query_uses_natural_postgres_primary_key_seek(model):
    if model.dialect.name != 'postgresql':pytest.skip('PostgreSQL EXPLAIN only')
    generation,_=seed(model,0)
    finish(model,generation)
    with model.begin() as connection:
        original=dict(connection.execute(select(document.documents)).mappings().one())
        tenant=original['tenant_id']
        for target in (tenant,'document-plan-neighbor'):
            connection.execute(document.documents.insert(),[dict(original,tenant_id=target,generation=f'{i:032x}',
                protocol=99,body_json='{}') for i in range(1,5001)])
        connection.execute(text('ANALYZE console_source_completion_documents'))
        query=document._query(rm.state(connection),generation)
        plan='\n'.join(connection.exec_driver_sql('EXPLAIN '+str(query.compile(connection,
            compile_kwargs={'literal_binds':True}))).scalars())
        assert 'console_source_completion_documents_pkey' in plan and 'Seq Scan' not in plan
    assert read(model,generation)['statistics']['available']


def test_final_unit_requires_root_admission_and_does_not_change_reader_flags_or_enqueue_work(model):
    generation,_=seed(model,0)
    drive(model,generation)
    with model.begin() as connection:
        current=rm.state(connection)
        before_routes=list(connection.execute(select(rm.routes)))
        before_changes=list(connection.execute(select(rm.changes)))
        with pytest.raises(RuntimeError,match='admitted Root'):document.produce(connection,current,generation)
        assert connection.execute(select(document.documents)).first() is None
    finish(model,generation)
    with model.connect() as connection:
        assert list(connection.execute(select(rm.routes))) == before_routes
        assert list(connection.execute(select(rm.changes))) == before_changes


def test_generation_and_ahead_of_root_points_do_not_publish_or_repair(model):
    generation,_=seed(model,0)
    drive(model,generation)
    with root(model) as (connection,current):
        frame=builds.frames._get(connection,current,generation)
        connection.execute(update(builds.frames.frames).where(*builds.frames._key(builds.frames.frames,current,generation))
            .values(source_version=current['version']+1))
        with pytest.raises(rm.ProjectionUnavailable):builds.advance(connection,current,generation,limit=1)
        assert connection.execute(select(document.documents)).first() is None
        connection.execute(update(builds.frames.frames).where(*builds.frames._key(builds.frames.frames,current,generation))
            .values(source_version=frame['source_version']))
    finish(model,generation)
    with model.connect() as connection:
        current=rm.state(connection)
        for changed in (dict(generation='f'*32),dict(tenant_id='document-other-root')):
            with pytest.raises(rm.ProjectionUnavailable):document.result(connection,dict(current,**changed),generation)
    assert read(model,generation)['statistics']['available']
