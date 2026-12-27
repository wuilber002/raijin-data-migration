"""Configuration lifecycle and FIFO pipelines; isolated DBs, no cloud calls."""
import json

import pytest
from fastapi import HTTPException
from pydantic import ValidationError
from sqlalchemy import func, select

from app import main as m, wave_configurations as config
from test_restored_transfer_priority import session


def test_managed_configuration_list_waits_when_global_read_slots_are_busy(session, monkeypatch):
    source=m.Source(name='managed-list',s3_bucket='managed-list',aws_region='us-east-1',destination_bucket='target')
    session.add(source);session.commit()
    calls=[]
    monkeypatch.setattr(m.console_read_admission,'try_admit',lambda _session,family,scope: calls.append((family,scope)) or False)
    monkeypatch.setattr(config.data_totals,'for_page',lambda *_: pytest.fail('busy read must not query totals'))
    result=m.list_wave_configurations(source.id,session=session,managed_read=True)
    assert result.status_code==202
    assert calls==[('wave-configurations',source.id)]


@pytest.fixture
def inventory(session, monkeypatch):
    monkeypatch.setattr(m, 'release_dynamic_restore_horizon', lambda *_: 0)
    connection=m.AwsConnection(label='config-test',secret_ocid='config-secret',
        aws_account_id='123456789012',default_region='us-east-1',control_bucket='control')
    profile=m.AwsConnectionRegion(aws_connection=connection,aws_region='us-east-1',
        control_bucket='control',active=True,s3_addressing_style='auto')
    source=m.Source(name='config-source',s3_bucket='config-bucket',aws_region='us-east-1',
                    aws_bucket_region='us-east-1',aws_connection=connection,aws_connection_region=profile,
                    destination_bucket='target',discovery_generation=7)
    m.freeze_source_endpoint_configuration(source,connection)
    session.add_all([source,m.RuntimeSettings(id=1,max_throughput_mbps=1500)])
    session.flush()
    objects=[m.ObjectRecord(source_id=source.id,object_key=f'object-{i}',size_bytes=6,
             storage_class='DEEP_ARCHIVE',state=m.ObjectState.DISCOVERED) for i in range(12)]
    session.add_all(objects);session.commit()
    return session,source,objects


def imported(session, source, objects, **options):
    response=m.create_import_continuous_pipeline(source.id,m.PrioritizedWaveImport(
        content='\n'.join(f's3://{source.s3_bucket}/{obj.object_key}' for obj in objects),
        max_bytes=10,restore_days=4,restore_tier='BULK',transfer_release_policy='AS_OBJECTS_AVAILABLE',**options),session)
    run=session.get(m.DynamicPipelineRun,response['pipeline_run_id'])
    return run,config.configuration_for_run(session,run)


def test_continuous_p0_preview_cannot_fall_back_to_regular_import(inventory):
    session, source, objects = inventory
    options = dict(content=f's3://{source.s3_bucket}/{objects[0].object_key}',
                   max_bytes=100, restore_days=3, restore_tier='STANDARD')
    for value in (False, '0', 1, -1):
        with pytest.raises(ValidationError):
            m.PrioritizedWaveImport(**options, pipeline_priority=value)
    for partial in (dict(pipeline_priority=0), dict(approved_import_scope='a'*64)):
        payload = m.PrioritizedWaveImport(**options, **partial)
        for handler in (m.create_import_continuous_pipeline, m.create_prioritized_import_waves):
            with pytest.raises(HTTPException) as error:
                handler(source.id, payload, session)
            assert error.value.status_code in {409, 422}
    assert session.scalar(select(func.count()).select_from(m.DynamicPipelineRun)) == 0
    assert objects[0].wave_id is None


def dynamic(session, source, **options):
    response=m.create_dynamic_waves(source.id,m.DynamicWaveCreate(
        max_bytes=10,restore_days=4,restore_tier='BULK',**options),session)
    run=session.get(m.DynamicPipelineRun,response['pipeline_run_id'])
    return run,config.configuration_for_run(session,run)


def edit_payload(item, **changes):
    return config.ConfigurationEdit(**dict(revision=item.revision,max_bytes=20,size_unit='GB',
        restore_days=6,restore_tier='STANDARD',transfer_strategy='AFTER_ALL_RESTORED',**changes))


def finish_waves(session, run):
    for wave in session.scalars(select(m.Wave).where(m.Wave.pipeline_run_id==run.id)):
        wave.status='TRANSFERRED'
        for obj in session.scalars(select(m.ObjectRecord).where(m.ObjectRecord.wave_id==wave.id)):
            obj.state=m.ObjectState.TRANSFERRED;obj.transferred_at=m.utcnow()
    session.flush()


def exhaust(session, run):
    for _ in range(20):
        finish_waves(session,run)
        m.refresh_dynamic_pipeline_run(session,run)
        if run.status=='COMPLETED':break
        m.materialize_dynamic_pipeline_horizon(session,m.runtime_settings(session),run)
    assert run.status=='COMPLETED'
    session.commit()


@pytest.mark.parametrize('mode', ['dynamic', 'import', 'automatic', 'priority'])
def test_named_waves_keep_a_durable_counter_and_skip_existing_names(inventory, mode):
    session, source, objects = inventory
    session.add(m.Wave(source_id=source.id, name='config-source-genesys-001',
        max_bytes=10, restore_days=4, restore_tier='BULK', status='COMPLETED'))
    session.commit()
    name = '  Gênesys  '
    if mode in {'dynamic', 'import'}:
        run, item = (dynamic(session, source, wave_name=name) if mode == 'dynamic'
                     else imported(session, source, objects[:4], wave_name=name))
        assert json.loads(item.parameters_json)['wave_name'] == 'genesys'
        run_id = run.id
        session.expire_all()
        exhaust(session, session.get(m.DynamicPipelineRun, run_id))
        assert session.get(m.DynamicPipelineRun, run_id).next_sequence >= 6
    else:
        if mode == 'automatic':
            m.create_automatic_waves(source.id, m.AutomaticWaveCreate(
                wave_name=name, max_bytes=10, restore_days=4, restore_tier='BULK'), session)
        else:
            m.create_prioritized_import_waves(source.id, m.PrioritizedWaveImport(
                wave_name=name, content='\n'.join(f's3://{source.s3_bucket}/{obj.object_key}' for obj in objects[:4]),
                max_bytes=10, restore_days=4, restore_tier='BULK'), session)
    names = list(session.scalars(select(m.Wave.name).where(m.Wave.source_id == source.id).order_by(m.Wave.id)))
    assert len(names) >= 5
    assert names == [f'config-source-genesys-{i:03d}' for i in range(1, len(names) + 1)]


def test_empty_name_preserves_default_and_invalid_name_is_rejected(inventory):
    session, source, _ = inventory
    request = m.DynamicWaveCreate(wave_name='   ', restore_days=4, restore_tier='BULK')
    assert request.wave_name == ''
    assert m.automatic_wave_name(session, source, '', 1, wave_name=request.wave_name) == 'config-source-wave-001'
    assert m.automatic_wave_name(session, source, 'import-pipeline', 1) == 'config-source-import-pipeline-wave-001'
    with pytest.raises(ValidationError, match='at least one letter or digit'):
        m.DynamicWaveCreate(wave_name='---', restore_days=4, restore_tier='BULK')
    source.name = 'a' * 128
    name = m.automatic_wave_name(session, source, '', 1000, wave_name='genesys')
    assert len(name) <= 128 and name.endswith('-genesys-1000')


def test_two_imports_then_normal_share_discovery_and_execute_fifo(inventory):
    session,source,objects=inventory
    first,a=imported(session,source,objects[:5])
    second,b=imported(session,source,objects[5:8])
    third,c=dynamic(session,source)
    assert len({a.id,b.id,c.id})==3
    assert first.discovery_generation==second.discovery_generation==third.discovery_generation==7
    assert second.status==third.status=='QUEUED'
    assert config.describe(session,b,source)['can_delete']
    for run in (second,third):
        assert m.materialize_dynamic_pipeline_horizon(session,m.runtime_settings(session),run)==[]
        assert not session.scalar(select(m.Wave.id).where(m.Wave.pipeline_run_id==run.id))
    exhaust(session,first)
    assert m.materialize_dynamic_pipeline_horizon(session,m.runtime_settings(session),third)==[]
    assert m.materialize_dynamic_pipeline_horizon(session,m.runtime_settings(session),second)
    exhaust(session,second)
    assert m.materialize_dynamic_pipeline_horizon(session,m.runtime_settings(session),third)
    exhaust(session,third)
    memberships={run.id:set(session.scalars(select(m.ObjectRecord.id).join(m.Wave).where(m.Wave.pipeline_run_id==run.id)))
                 for run in (first,second,third)}
    assert memberships[first.id]=={obj.id for obj in objects[:5]}
    assert memberships[second.id]=={obj.id for obj in objects[5:8]}
    assert memberships[third.id]=={obj.id for obj in objects[8:]}
    assert session.scalar(select(func.count(m.Task.id)))==0


@pytest.mark.parametrize('mode',['import','normal'])
def test_edit_changes_only_five_fields_on_future_waves_and_preserves_snapshot(inventory,mode):
    session,source,objects=inventory
    run,item=imported(session,source,objects[:6]) if mode=='import' else dynamic(session,source)
    if mode=='normal':m.materialize_dynamic_pipeline_horizon(session,m.runtime_settings(session),run)
    waves=list(session.scalars(select(m.Wave).where(m.Wave.pipeline_run_id==run.id)))
    for wave in waves:wave.batch_job_id=f'accepted-{wave.id}'
    session.commit()
    snapshot=[(wave.id,wave.max_bytes,wave.restore_days,wave.restore_tier,wave.transfer_release_policy,wave.batch_job_id) for wave in waves]
    original=item.parameters_json
    result=config.edit(session,source.id,item.id,edit_payload(item));session.commit()
    assert result['revision']==2 and item.parameters_json==original
    assert (run.target_max_bytes,run.restore_days,run.restore_tier,run.transfer_strategy)==(20,6,'STANDARD','AFTER_ALL_RESTORED')
    assert (run.selection_prefix,run.selection_storage_class,run.discovery_generation)==('', '' if mode=='normal' else '',7)
    assert m.repackage_unsubmitted_dynamic_waves(session,m.runtime_settings(session),run,m.utcnow())==0
    finish_waves(session,run)
    created=m.materialize_dynamic_pipeline_horizon(session,m.runtime_settings(session),run)
    assert created
    assert all((w.max_bytes,w.restore_days,w.restore_tier,w.transfer_release_policy)==(20,6,'STANDARD','AFTER_ALL_RESTORED') for w in created)
    assert all(w.creation_configuration_id==item.id for w in created)
    assert [(w.id,w.max_bytes,w.restore_days,w.restore_tier,w.transfer_release_policy,w.batch_job_id) for w in waves]==snapshot
    event=session.scalar(select(m.Event).where(m.Event.kind=='WAVE_CONFIGURATION_UPDATED'))
    assert json.loads(event.message)['scope']=='future_waves_only'


@pytest.mark.parametrize('mode', ['normal', 'import'])
def test_edit_wave_name_preserves_existing_names_and_continues_sequence(inventory, mode):
    session, source, objects = inventory
    run, item = (imported(session, source, objects, wave_name='Original') if mode == 'import'
                 else dynamic(session, source, wave_name='Original'))
    if mode == 'normal':
        m.materialize_dynamic_pipeline_horizon(session, m.runtime_settings(session), run)
    existing = list(session.scalars(select(m.Wave).where(m.Wave.pipeline_run_id == run.id)))
    assert existing and all('-original-' in wave.name for wave in existing)
    original_names = {wave.id: wave.name for wave in existing}
    next_sequence = run.next_sequence

    result = config.edit(session, source.id, item.id, edit_payload(item, wave_name=' Gênesys '))
    session.commit()
    assert result['parameters']['wave_name'] == 'genesys'
    assert result['initial_parameters']['wave_name'] == 'original'
    assert config.edit(session, source.id, item.id, edit_payload(item))['parameters']['wave_name'] == 'genesys'
    session.commit()
    finish_waves(session, run)
    session.expire_all()
    created = m.materialize_dynamic_pipeline_horizon(session, m.runtime_settings(session), run)
    assert created and created[0].name == f'config-source-genesys-{next_sequence:03d}'
    assert {wave.id: wave.name for wave in existing} == original_names
    next_sequence = run.next_sequence

    result = config.edit(session, source.id, item.id, edit_payload(item, wave_name='  '))
    session.commit()
    assert result['parameters']['wave_name'] == ''
    assert result['initial_parameters']['wave_name'] == 'original'
    finish_waves(session, run)
    created = m.materialize_dynamic_pipeline_horizon(session, m.runtime_settings(session), run)
    stem = 'config-source-import-pipeline-wave' if mode == 'import' else 'config-source-wave'
    assert created and created[0].name == f'{stem}-{next_sequence:03d}'
    assert {wave.id: wave.name for wave in existing} == original_names


def test_edit_denied_when_last_wave_created_even_while_not_transferred(inventory):
    session,source,objects=inventory
    run,item=imported(session,source,objects[:2])
    assert run.generation_completed_at and run.status!='COMPLETED'
    assert not config.describe(session,item,source)['can_edit']
    with pytest.raises(HTTPException) as error:config.edit(session,source.id,item.id,edit_payload(item))
    assert error.value.status_code==409
    # Discovery growth cannot silently reopen a sealed configuration.
    assert m.materialize_dynamic_pipeline_horizon(session,m.runtime_settings(session),run)==[]


def test_only_queued_never_started_can_be_deleted_and_membership_is_released(inventory):
    session,source,objects=inventory
    first,a=imported(session,source,objects[:5])
    second,b=imported(session,source,objects[5:8])
    third,c=dynamic(session,source)
    with pytest.raises(HTTPException):config.remove(session,source.id,a.id,a.revision)
    assert not config.describe(session,a,source)['can_delete']
    ids={obj.id for obj in objects[5:8]}
    assert not ids.intersection(session.scalars(select(m.ObjectRecord.id).where(*m.discovered_object_filters(source.id))))
    config.remove(session,source.id,b.id,b.revision);session.commit()
    assert session.get(m.DynamicPipelineRun,second.id) is None
    assert not session.scalar(select(m.ImportPipelineItem.id).where(m.ImportPipelineItem.pipeline_run_id==second.id))
    assert ids <= set(session.scalars(select(m.ObjectRecord.id).where(*m.discovered_object_filters(source.id))))
    assert config.predecessor(session,third)==first.id
    assert session.scalar(select(m.Event.id).where(m.Event.kind=='WAVE_CONFIGURATION_REMOVED'))


def test_started_configuration_cannot_be_deleted_even_if_its_waves_were_removed(inventory):
    session,source,objects=inventory
    run,item=dynamic(session,source)
    assert config.admit_run(session,run)
    session.commit()
    assert item.activated_at
    with pytest.raises(HTTPException):config.remove(session,source.id,item.id,item.revision)


def test_head_awaiting_first_controller_admission_is_still_in_queue(inventory):
    session,source,_=inventory
    run,item=dynamic(session,source)
    assert item.activated_at is None
    assert config.describe(session,item,source)['can_delete']
    assert config.describe(session,item,source)['status']=='QUEUED'
    config.remove(session,source.id,item.id,item.revision);session.commit()
    assert session.get(m.DynamicPipelineRun,run.id) is None


def test_second_import_cannot_reserve_the_same_pending_object(inventory):
    session,source,objects=inventory
    run,item=imported(session,source,objects[:6])
    with pytest.raises(HTTPException) as error:imported(session,source,objects[4:8])
    assert error.value.status_code==409


def test_failure_keeps_following_configurations_queued(inventory):
    session,source,objects=inventory
    first,a=imported(session,source,objects[:5]);second,b=dynamic(session,source)
    wave=session.scalar(select(m.Wave).where(m.Wave.pipeline_run_id==first.id).limit(1))
    wave.status='FAILED';session.commit()
    assert m.refresh_dynamic_pipeline_run(session,first)=='NEEDS_ATTENTION'
    assert m.materialize_dynamic_pipeline_horizon(session,m.runtime_settings(session),second)==[]
    assert config.describe(session,b,source)['status']=='QUEUED'


def test_normal_pipeline_leaves_later_import_reservations_untouched(inventory):
    session,source,objects=inventory
    first,a=dynamic(session,source)
    second,b=imported(session,source,objects[:4])
    assert second.status=='QUEUED'
    exhaust(session,first)
    assert all(obj.state==m.ObjectState.DISCOVERED and obj.wave_id is None for obj in objects[:4])
    assert m.materialize_dynamic_pipeline_horizon(session,m.runtime_settings(session),second)


def test_ownership_revision_and_nonpipeline_edit_are_enforced(inventory):
    session,source,objects=inventory
    run,item=dynamic(session,source)
    foreign=m.Source(name='other',s3_bucket='other',aws_region='us-east-1',destination_bucket='other')
    session.add(foreign);session.commit()
    with pytest.raises(HTTPException) as error:config.edit(session,foreign.id,item.id,edit_payload(item))
    assert error.value.status_code==404
    config.edit(session,source.id,item.id,edit_payload(item));session.commit()
    stale=config.ConfigurationEdit(revision=1,max_bytes=10,size_unit='MB',restore_days=2,restore_tier='BULK',transfer_strategy='AS_OBJECTS_AVAILABLE')
    with pytest.raises(HTTPException) as error:config.edit(session,source.id,item.id,stale)
    assert error.value.status_code==409
    readonly=config.record(session,source,'manual',{'max_bytes':10})
    session.commit()
    with pytest.raises(HTTPException):config.edit(session,source.id,readonly.id,edit_payload(readonly))


def test_legacy_unscheduled_plans_are_read_only(inventory):
    session,source,_=inventory
    run=m.DynamicPipelineRun(source_id=source.id,scheduled_restores=False,status='PLANNED',target_max_bytes=10,
        restore_days=4,restore_tier='BULK')
    session.add(run);session.flush()
    item=config.record(session,source,'legacy',{},run=run);session.commit()
    assert not config.describe(session,item,source)['can_edit']
    assert not config.describe(session,item,source)['can_delete']
    with pytest.raises(HTTPException):config.edit(session,source.id,item.id,edit_payload(item))


@pytest.mark.parametrize('field,value',[('prefix','other'),('content','list'),('storage_class','STANDARD'),
    ('source_id',7),('status','COMPLETED'),('max_bytes',True),('restore_days',0),('max_bytes',10*1024**4+1),
    ('size_unit','PB'),('restore_tier','EXPEDITED'),('transfer_strategy','OTHER'),
    ('wave_name','---'),('wave_name','a'*65),('wave_name',None)])
def test_edit_schema_rejects_extra_selection_fields_and_invalid_values(field,value):
    values=dict(revision=1,max_bytes=10,size_unit='TB',restore_days=4,restore_tier='BULK',transfer_strategy='AS_OBJECTS_AVAILABLE')
    values[field]=value
    with pytest.raises(ValidationError):config.ConfigurationEdit(**values)


def test_read_pagination_and_immutable_import_identity(inventory):
    session,source,objects=inventory
    first,a=imported(session,source,objects[:5]);second,b=imported(session,source,objects[5:8])
    page=m.list_wave_configurations(source.id,None,1,session)
    assert len(page['items'])==1 and page['next_before_id']==b.id
    assert m.list_wave_configurations(source.id,b.id,1,session)['items'][0]['id']==a.id
    parameters=json.loads(a.parameters_json)
    assert parameters['import_objects']==5 and len(parameters['import_sha256'])==64
    assert 'content' not in parameters


def test_wave_parameters_are_traceable_to_their_configuration(inventory):
    session,source,objects=inventory
    run,item=imported(session,source,objects[:5])
    first=m.configuration_waves(source.id,item.id,0,1,session)
    assert len(first['items'])==1 and first['next_after_id']
    row=first['items'][0]
    assert (row['max_bytes'],row['restore_days'],row['restore_tier'],row['transfer_strategy'])==(10,4,'BULK','AS_OBJECTS_AVAILABLE')
    second=m.configuration_waves(source.id,item.id,first['next_after_id'],1,session)
    assert second['items'][0]['id']!=row['id'] and second['next_after_id'] is None
    assert all(wave['creation_configuration_id']==item.id for wave in m.list_wave_heads(source.id,session))


@pytest.mark.parametrize('mode', ['dynamic', 'import-pipeline'])
def test_description_history_and_legacy_edits(inventory, mode):
    session, source, objects = inventory
    note = 'São Paulo <A> & B'
    options = dict(description=f'  {note}  ')
    _, item = (dynamic(session, source, **options) if mode == 'dynamic'
               else imported(session, source, objects, **options))
    assert config.describe(session, item, source)['parameters']['description'] == note
    for change, expected in [({'description': 'Next'}, 'Next'), ({}, 'Next'), ({'description': ''}, '')]:
        result = config.edit(session, source.id, item.id, edit_payload(item, **change))
        assert result['parameters']['description'] == expected
        assert result['initial_parameters']['description'] == note
        assert config.CURRENT_DESCRIPTION not in result['parameters']
    with pytest.raises(ValidationError):
        edit_payload(item, description='a' * 501)


@pytest.mark.parametrize('mode',['manual','automatic','prefix','priority-import'])
def test_other_creation_methods_record_read_only_configuration(inventory,mode):
    session,source,objects=inventory
    options=dict(max_bytes=20,restore_days=4,restore_tier='BULK',description='Batch 1')
    if mode=='manual':
        m.create_wave(source.id,m.WaveCreate(name='manual-wave',**options),session)
    elif mode in ('automatic','prefix'):
        m.create_automatic_waves(source.id,m.AutomaticWaveCreate(**options,
            prefix='object-1' if mode=='prefix' else ''),session)
    else:
        m.create_prioritized_import_waves(source.id,m.PrioritizedWaveImport(content=f's3://{source.s3_bucket}/{objects[0].object_key}',
            **options),session)
    item=session.scalar(select(m.WaveCreationConfiguration))
    assert config.describe(session,item,source)['parameters']['description']=='Batch 1'
    assert item.mode==mode and not item.pipeline_run_id
    assert item.activated_at and not config.describe(session,item,source)['can_edit']
    assert not config.describe(session,item,source)['can_delete']
    assert set(session.scalars(select(m.Wave.creation_configuration_id)))=={item.id}


def test_completed_filtered_run_does_not_wait_for_another_storage_class(inventory):
    session,source,objects=inventory
    objects[0].storage_class='STANDARD';session.commit()
    result=m.create_dynamic_waves(source.id,m.DynamicWaveCreate(max_bytes=10,restore_days=4,restore_tier='BULK',storage_class='STANDARD'),session)
    run=session.get(m.DynamicPipelineRun,result['pipeline_run_id'])
    m.materialize_dynamic_pipeline_horizon(session,m.runtime_settings(session),run)
    assert run.generation_completed_at
    exhaust(session,run)
    assert all(obj.state==m.ObjectState.DISCOVERED for obj in objects[1:])


def test_recovery_keeps_original_queue_position_ahead_of_later_configurations(inventory):
    session,source,objects=inventory
    first,a=imported(session,source,objects[:5],wave_name='Genesys');second,b=dynamic(session,source)
    next_sequence = first.next_sequence
    for wave in session.scalars(select(m.Wave).where(m.Wave.pipeline_run_id==first.id)):
        wave.status='PAUSED'
    first.status='NEEDS_ATTENTION';session.commit()
    assert m.import_pipeline_recovery_assessment(session,first)['recoverable']
    recovery=m.recover_import_pipeline(first.id,m.PipelineRecoveryRequest(confirmed=True),session)
    successor=session.get(m.DynamicPipelineRun,recovery['successor_run_id'])
    successor_config=config.configuration_for_run(session,successor)
    assert successor_config and successor_config.activated_at
    assert config.predecessor(session,second)==successor.id
    assert config.predecessor(session,successor) is None
    assert not config.describe(session,successor_config,source)['can_delete']
    created = m.materialize_dynamic_pipeline_horizon(session,m.runtime_settings(session),successor)
    assert created and created[0].name == f'config-source-genesys-{next_sequence:03d}'
    assert m.materialize_dynamic_pipeline_horizon(session,m.runtime_settings(session),second)==[]
