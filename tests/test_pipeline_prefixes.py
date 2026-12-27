import pytest
from fastapi import HTTPException
from sqlalchemy import select

from test_wave_configurations import inventory, session, exhaust, config, m
from app import pipeline_prefixes as pp


def test_literal_prefixes_survive_multiple_waves(inventory):
    db, source, items = inventory
    for obj, key in zip(items, ['a_/1','a_/2','aX/3','A_/4','b%/1','b%/2','bx/3']):
        obj.object_key = key
    db.commit()
    assert pp.suggestions(db, source, 'a_') == ['a_/']
    uris = ['s3://config-bucket/a_/', 's3://config-bucket/b%25/']
    payload = m.DynamicWaveCreate(max_bytes=10,restore_days=3,restore_tier='BULK',prefixes=uris)
    response = m.create_dynamic_waves(source.id, payload, db)
    db.expire_all()
    run = db.get(m.DynamicPipelineRun, response['pipeline_run_id'])
    assert m.pipeline_remaining_object_count(db, run) == 4
    assert config.configuration_for_run(db, run).mode == 'dynamic'
    exhaust(db, run)
    assert {i.object_key for i in items if i.wave_id} == {'a_/1','a_/2','b%/1','b%/2'}
    assert len({i.wave_id for i in items if i.wave_id}) == 4
    config.configuration_for_run(db, run).parameters_json='{}'
    db.flush()
    with pytest.raises(ValueError):
        pp.selection(db,run)


def test_large_literal_selection(inventory):
    db, source, items = inventory
    keys = ['missing-'+str(i)+'/' for i in range(1999)] + ['object-9']
    assert db.scalars(select(m.ObjectRecord.object_key).where(
        *m.discovered_object_filters(source.id, keys))).all() == ['object-9']


def test_scoped_preview_and_rejections(inventory):
    db, source, items = inventory
    source.discovery_inventory_objects = len(items)
    source.s3_prefix = 'study/'
    items[0].object_key = 'study/sample/a'
    db.commit()
    uri = 's3://config-bucket/study/sample/'
    result = pp.validate(db, source, pp.PrefixRequest(
        content=uri+'\ns3://config-bucket/object-1\n'+uri))
    assert not result['accepted']
    assert [r['line'] for r in result['rejected']] == [1, 2, 3]
    assert [r['code'] for r in result['rejected']] == ['DUPLICATE', 'OUT_OF_SCOPE', 'DUPLICATE']
    assert result['rejected'][0]['conflicting_uri'] == uri
    assert result['rejected'][0]['conflicting_line'] == 3
    assert 'escopo' in result['rejected'][1]['reason']
    preview = m.pipeline_preview(source.id, m.DynamicWaveCreate(
        restore_days=3, restore_tier='BULK', prefixes=[uri]), db)
    assert preview['objects'] == 1
    assert db.scalar(select(m.DynamicPipelineRun.id)) is None


def test_atomic_import_and_revalidation(inventory):
    db, source, items = inventory
    base='s3://config-bucket/'
    report=pp.validate(db,source,pp.PrefixRequest(existing=[base+'object-2'],
        content='\n'.join(['# ignored','',base+'object-10',base+'object-1',base+'object-2',
            base+'missing','s3://other/ok','bad',base+'object-4'])))
    assert [r['line'] for r in report['rejected']] == [3,4,5,6,7,8]
    assert [r['code'] for r in report['rejected']] == [
        'OVERLAP', 'OVERLAP', 'DUPLICATE', 'NOT_FOUND', 'WRONG_BUCKET', 'INVALID_URI']
    assert report['rejected'][2]['conflicting_line'] == 0
    assert report['accepted']==[]
    assert pp.validate(db,source,pp.PrefixRequest(content=base+'object-0'))['accepted']==[base+'object-0']
    items[0].is_current_revision=False
    db.commit()
    with pytest.raises(HTTPException):
        m.create_dynamic_waves(source.id,m.DynamicWaveCreate(restore_days=3,restore_tier='BULK',
            prefixes=[base+'object-0',base+'object-4']),db)
    assert db.scalar(select(m.DynamicPipelineRun.id)) is None
