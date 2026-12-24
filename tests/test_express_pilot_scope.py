"""The operational scope check never changes leases or authorizes a pilot."""
from sqlalchemy import select, text

from app import express_priority, incremental_pipeline as inc, main
from app.express_pilot_scope import inspect_batch as inspect_scope
from test_incremental_pipeline import inventory, listed_batch, listing, page, scope, session


def test_materialized_batch_scope_checks_exact_membership_and_both_caps(listing, monkeypatch):
    db, source, _, _ = listing
    listed_batch(listing, 'scope-inspection', page('approved/private-one', 'approved/private-two'))
    job_id = db.scalar(select(inc.batches.c.job_id))
    options = dict(job_id=job_id, project_id=source.migration_project_id, source_id=source.id,
                   prefix='approved/', destination='target', route='', max_objects=2,
                   max_bytes=100 * 1024**3)
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', False)

    def check(reason, **changes):
        result = inspect_scope(db, **(options | changes))
        assert result['reason'] == reason
        assert result['pilot_authorized'] is False
        assert result['scope_matches'] == (reason == 'MATCH')
        assert 'approved/' not in repr(result) and 'target' not in repr(result)
        return result

    db.rollback()
    if db.bind.dialect.name == 'postgresql':
        db.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
    result = check('MATCH')
    assert result['objects'] == 2 and result['bytes'] == options['max_bytes']
    fingerprint = result['scope_fingerprint']
    assert result['scope_format'] == 1 and len(fingerprint) == 64
    assert check('MATCH', expected_fingerprint=fingerprint) == result
    assert check('MATCH', max_objects=3)['scope_fingerprint'] != fingerprint
    check('SCOPE_FINGERPRINT_MISMATCH', expected_fingerprint='0' * 64)
    check('BYTE_LIMIT_EXCEEDED', max_bytes=options['max_bytes'] - 1)
    check('OBJECT_LIMIT_EXCEEDED', max_objects=1)
    check('CONFIGURATION_SCOPE_MISMATCH', project_id=options['project_id'] + 1)
    check('CONFIGURATION_SCOPE_MISMATCH', prefix='approved/narrower/')
    check('CONFIGURATION_SCOPE_MISMATCH', route='changed')
    check('CONFIGURATION_SCOPE_MISMATCH', destination='changed')
    check('BATCH_NOT_FOUND', job_id=job_id + 1)
    db.rollback()
    wave = db.scalar(select(main.Wave))
    wave.batch_job_id = 'unexpected'
    db.flush()
    check('WAVE_RESTORE_OR_MEMBERSHIP_UNVERIFIED')
    wave.batch_job_id = None
    obj = db.scalar(select(main.ObjectRecord).where(main.ObjectRecord.wave_id == wave.id).limit(1))
    obj.wave_id = None
    db.flush()
    check('WAVE_RESTORE_OR_MEMBERSHIP_UNVERIFIED')
    obj.wave_id = wave.id
    obj.version_id = 'new-version'
    db.flush()
    check('SCOPE_FINGERPRINT_MISMATCH', expected_fingerprint=fingerprint)
    obj.version_id = None
    db.execute(inc.items.update().where(inc.items.c.object_key == 'approved/private-one').values(etag='different'))
    db.flush()
    check('LISTING_IDENTITY_MISMATCH')


def test_unfinished_batch_is_not_a_candidate(listing):
    db, source, submit, _ = listing
    job_id = submit('scope-unfinished')['job_id']
    result = inspect_scope(db, job_id=job_id, project_id=source.migration_project_id,
                           source_id=source.id, prefix='approved/', destination='target',
                           route='', max_objects=1, max_bytes=50 * 1024**3)
    assert result['reason'] == 'BATCH_NOT_FINALIZED'
    assert db.scalar(select(main.Wave.id)) is None
