from types import SimpleNamespace
import pytest
from test_wave_configurations import inventory, session, m, exhaust
from app import pipeline_prefixes as pp


@pytest.mark.parametrize("patterns", [[], ["*"], ["*.bam", "*.BAM"], ["*/a"], ["*.bam?"]])
def test_invalid_filter_never_selects_whole_source(patterns):
    with pytest.raises(ValueError):
        m.DynamicWaveCreate(restore_days=3, restore_tier="BULK", extensions=patterns)


@pytest.mark.parametrize("p0", [False, True])
def test_extension_hierarchy(inventory, monkeypatch, p0):
    from app import express_import_sequence as sequence
    from test_express_admission import observation, AT
    db, source, records = inventory
    for obj, key in zip(records, ['a/0.vcf.gz','a/1.BAM','b/2.bam','a/3.bam.bai','a/4.bam']):
        obj.object_key, obj.etag = key, 'etag'
    db.commit()
    monkeypatch.setattr(m, 'utcnow', lambda: AT)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: dict(payload=observation()))
    kwargs = dict(pipeline_priority=0, express_scope='PREFIXES', approved_destination='target') if p0 else {}
    payload = m.DynamicWaveCreate(restore_days=3, restore_tier='BULK', extensions=['*.bam', '*.vcf.gz'],
        prefixes=['s3://config-bucket/a/'], extension_priority=True, **kwargs)
    admin = SimpleNamespace(state=SimpleNamespace(console_principal=dict(id=1,role='ADMIN')))
    result = m.create_dynamic_waves(source.id, payload, db, admin)
    run = db.get(m.DynamicPipelineRun, result['pipeline_run_id'])
    selection = pp.selection(db, run)
    assert db.query(m.ObjectRecord).filter(pp.predicate(m.ObjectRecord.object_key, selection)).count() == 3
    settings = m.runtime_settings(db)
    if p0:
        assert db.query(m.ObjectRecord).filter(*m.express_import.ordinary_exclusions(db, source.id)).count() == 9
        wave = sequence.advance(db, run, settings)
        assert wave and not sequence.advance(db, run, settings)
    else:
        wave, = m.materialize_dynamic_pipeline_horizon(db, settings, run)
        assert not m.materialize_dynamic_pipeline_horizon(db, settings, run)
    db.commit()
    db.expire_all()
    assert [obj.object_key for obj in records if obj.wave_id] == ['a/1.BAM','a/4.bam']
    if not p0:
        exhaust(db,run)
        db.expire_all()
        assert records[0].wave_id and records[0].wave_id != wave.id


def test_exact_case_without_prefix(inventory):
    db, source, records = inventory
    records[0].object_key, records[1].object_key = 'a.BAM','a.bam'
    db.commit()
    payload = m.DynamicWaveCreate(restore_days=3, restore_tier='BULK', extensions=['*.bam'], case_sensitive=True)
    scope = pp.validated(db, source, payload)
    assert db.query(m.ObjectRecord).filter(*m.discovered_object_filters(source.id,scope)).one() == records[1]
