from datetime import timedelta
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from app import express_discovery as d, express_import_sequence as sequence, express_revisions as rev
from test_wave_configurations import inventory, session, m
from test_express_admission import AT, observation


@pytest.fixture
def setup(inventory, monkeypatch):
    db, source, objects = inventory
    for obj in objects:
        obj.etag = 'tag'
    objects[0].object_key, objects[1].object_key = 'a/one.bam', 'b/two.vcf'
    db.commit()
    monkeypatch.setattr(m, 'utcnow', lambda: AT)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: dict(payload=observation()))
    admin = SimpleNamespace(state=SimpleNamespace(console_principal=dict(id=1, username='admin', role='ADMIN')))
    payload = m.DynamicWaveCreate(restore_days=3, restore_tier='BULK', pipeline_priority=0,
        express_scope='SOURCE', approved_destination='target', extensions=['*.bam'])
    run_id = m.create_dynamic_waves(source.id, payload, db, admin)['pipeline_run_id']
    run = db.get(m.DynamicPipelineRun, run_id)
    def call(action, data):
        return m.control_express_import(source.id, run_id, action, data, admin, db)
    draft = dict(scope=m.express_import.dynamic_scope(source,run), revision=1,
        prefixes=['s3://config-bucket/b/'], extensions=['*.vcf','*.bam'], case_sensitive=True,
        extension_priority=True, schedule=dict(cron='0 */6 * * *', authorize_future_restores=True))
    return db, source, run, call, draft


def test_review_and_history(setup):
    db, source, run, call, draft = setup
    review = call('preview-edit', draft)
    assert review['before']['extensions'] == ['*.bam']
    assert review['after']['prefixes'] == draft['prefixes']
    assert not rev.pending(db, run.id)
    with pytest.raises(HTTPException):
        call('edit', dict(draft, confirm=True, token=review['token'], prefixes=None))
    assert not call('edit', dict(draft, confirm=True, token=review['token']))['deferred']
    assert call('history', {})['items'][0]['actor'] == 'admin'
    assert m.pipeline_prefixes.selection(db,run).ordered
    assert d.summaries(db)[run.id]['enabled']
    with pytest.raises(HTTPException):
        call('preview-edit', draft)
    assert sequence.advance(db,run,m.runtime_settings(db))
    db.commit()
    assert db.query(m.ObjectRecord).filter(m.ObjectRecord.wave_id.is_not(None)).one().object_key == 'b/two.vcf'


def test_frozen_wave_and_revocation(setup):
    db, source, run, call, draft = setup
    wave = sequence.advance(db, run, m.runtime_settings(db))
    db.commit()
    review = call('preview-edit', draft)
    assert review['deferred']
    assert call('edit', dict(draft, confirm=True, token=review['token']))['deferred']
    assert db.get(m.WaveCreationConfiguration, wave.creation_configuration_id).revision == 1
    assert m.pipeline_prefixes.selection(db,run).patterns == ('.bam',)
    call('revoke', dict(scope=draft['scope']))
    assert call('history', {})['items'][0]['state'] == 'CANCELLED'


def test_reservations_finish_before_new_scope(setup, monkeypatch):
    db, source, run, call, draft = setup
    settings = m.runtime_settings(db)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: None)
    assert sequence.advance(db, run, settings) is None
    db.commit()
    assert db.query(m.ImportPipelineItem).count() == 1
    token = call('preview-edit', draft)['token']
    assert call('edit', dict(draft, token=token, confirm=True))['deferred']
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: dict(payload=observation()))
    wave = sequence.advance(db, run, settings)
    db.commit()
    assert db.query(m.ObjectRecord).filter_by(wave_id=wave.id).one().object_key == 'a/one.bam'
    assert rev.pending(db, run.id)


def test_discovery_finishes_before_revision(setup):
    db, source, run, call, draft = setup
    d.register(db, source, run, d.Schedule(authorize_future_restores=True))
    d.tick(db, AT + timedelta(days=1))
    db.commit()
    job = db.query(m.DiscoveryJob).one()
    draft['schedule'] = None
    review = call('preview-edit', draft)
    assert call('edit', dict(draft, confirm=True, token=review['token']))['deferred']
    assert d.summaries(db)[run.id]['enabled']
    job.state = 'SUCCEEDED'
    db.commit()
    sequence.advance(db, run, m.runtime_settings(db))
    db.commit()
    assert not d.summaries(db)[run.id]['enabled']
    assert call('history', {})['items'][0]['state'] == 'APPLIED'
    assert run.source.discovery_generation == 7


@pytest.mark.parametrize('invalid', [dict(extensions=['*.bam','*.bam']),
    dict(schedule=dict(cron='0 * * * *',authorize_future_restores=True)),
    dict(prefixes=['s3://another/b/']), dict(schedule=dict(cron='0 3 * * *', authorize_future_restores=False))])
def test_reject_unsafe_revision(setup, invalid):
    _, _, _, call, draft = setup
    with pytest.raises(HTTPException):
        call('preview-edit', {**draft, **invalid})
