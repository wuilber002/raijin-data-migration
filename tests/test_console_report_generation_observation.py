"""Real Root parents: own publication point first, common clock second."""

from datetime import timedelta
import hashlib
import json
import time

import pytest
from sqlalchemy import event, select, text, update

from app import main, console_read_models as rm, console_wave_report_frames as frames
from app import console_report_generation_observation as observation
from app import console_current_report_reference as reference
from test_console_wave_report_frames import (model, group_model, evidence_model, session, isolated_root_lock, finish)
from test_console_wave_report_publication import captured, indexed, enable_saved
from test_console_failure_groups import add_failures
from test_console_batch_diagnostics import model as batch_model, finish as finish_diagnostics
from test_console_batch_capture import packet
from test_console_batch_driver import isolated_database_advisory_key
from test_console_report_vectors import finish as finish_vectors


def observe(engine, *, stamp=None):
    with engine.begin() as connection:
        assert rm._lock(connection)
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+30)
        return observation.observe(connection, rm.state(connection), 1, stamp or rm.now())


def corrupt_parent(engine, change):
    # A valid receipt is deliberately insufficient to approve a broken
    # producer. Re-attest only in this explicit fault-injection fixture.
    from app import console_wave_report_publication as publication
    with engine.begin() as connection:
        assert rm._lock(connection)
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+30)
        current = rm.state(connection)
        body = publication.payload(connection, current, 1)
        point = body.pop('report_publication'); body.pop('read_model')
        change(body)
        # attest() normally assigns current+1; keep the exact existing
        # publication revision so the test reaches the semantic comparison.
        producer = dict(current, version=point['published_version']-1) if point['kind'] == 'CURRENT' else current
        body = publication.attest(connection, producer, body, source=1, kind=point['kind'],
            generation=point['data_generation'], version=point['source_version'], at=point['sampled_at'])
        raw = rm.dumps(body)
        if point['kind'] == 'CURRENT':
            connection.execute(update(frames.entries).where(frames.entries.c.generation == point['data_generation'])
                .values(body_json=raw, checksum=hashlib.sha256(raw.encode('ascii')).hexdigest()))
        else:
            connection.execute(update(rm.snapshots).where(rm.snapshots.c.tenant_id == current['tenant_id'],
                rm.snapshots.c.scope_type == 'ui/wave-report', rm.snapshots.c.scope_id == 1).values(payload_json=raw))


def test_current_parent_is_checked_at_own_clock_without_republication(model):
    finish(model)
    before = frames_snapshot(model)
    value = observe(model, stamp=rm.now()+timedelta(minutes=30))
    assert value['kind'] == 'CURRENT' and value['report']['objects'] == 2
    assert len(value['failure_groups']) == 1 and value['failure_groups'][0]['objects'] == 2
    assert frames_snapshot(model) == before


def frames_snapshot(engine):
    with engine.connect() as connection:
        return [dict(row) for row in connection.execute(select(rm.snapshots).where(
            rm.snapshots.c.scope_type == 'ui/wave-report')).mappings()]


def test_valid_receipt_does_not_hide_wrong_header(model):
    finish(model)
    corrupt_parent(model, lambda body: body.update(bytes=777))
    with pytest.raises(reference.Mismatch, match='REPORT_CURRENT_PUBLICATION'):
        observe(model)


def test_valid_receipt_does_not_hide_wrong_failure_preview(model):
    finish(model)
    corrupt_parent(model, lambda body: body['transfer_failure_evidence'][0].update(objects=999))
    with pytest.raises(reference.Mismatch, match='REPORT_FAILURE_PREVIEW'):
        observe(model)


def test_failure_reference_is_verified_before_any_normalization(model):
    finish(model)
    def change(body):
        item = body['transfer_failure_evidence'][0]['evidence_file']
        item['cursor'] = item['cursor'][:-1]+('0' if item['cursor'][-1] != '0' else '1')
    corrupt_parent(model, change)
    with pytest.raises(ValueError, match='signature'):
        observe(model)


def test_observation_requires_real_root_transaction_admission(model):
    finish(model)
    with model.begin() as connection:
        with pytest.raises(RuntimeError):
            observation.observe(connection, rm.state(connection), 1, rm.now())


def test_saved_parent_verifies_preview_files_and_keeps_saved_business_dates(indexed):
    enable_saved(indexed)
    before = frames_snapshot(indexed.engine)
    result = observe(indexed.engine, stamp=rm.now()+timedelta(days=1))
    assert result['kind'] == 'SAVED' and result['report']['status'] == 'SUPERSEDED'
    info = result['report']['archive_pages']
    assert not {'generation', 'computed_at', 'source_version'} & info.keys()
    assert len(info['files']) == 3 and all(isinstance(item['cursor'], dict) for item in info['files'])
    assert set(result['canonical_bundle']['fields']) == {'report_json', 'objects_json', 'manifest_csv'}
    assert all(item['artifact_id'] and item['checksum'] for item in result['canonical_bundle']['fields'].values())
    assert result['report']['recovery']['reassimilated_at']
    assert frames_snapshot(indexed.engine) == before


def test_saved_business_content_is_literal_even_with_timestamp_named_keys(captured):
    from app import console_recovery_fragments as source
    from test_console_archive_index import AT, finish as finish_archive
    original = json.loads(captured.bodies['report_json'])
    original['summary']['provider'] = {'at': '2026-12-04T03:00:00Z'}
    bodies = dict(captured.bodies, report_json=json.dumps(original, ensure_ascii=False))
    with captured.engine.begin() as connection:
        connection.execute(update(main.WaveRecoverySnapshot).where(main.WaveRecoverySnapshot.wave_id == 1).values(**bodies))
        source.record(connection, 1, bodies, AT)
    rm.start_bootstrap(captured.engine, source_id=1)
    finish_archive(captured)
    enable_saved(captured)
    corrupt_parent(captured.engine, lambda body: body['summary']['provider'].update(at='2026-12-04T03:00:00+00:00'))
    with pytest.raises(reference.Mismatch, match='REPORT_SAVED_PUBLICATION'):
        observe(captured.engine)


def test_entire_group_catalog_includes_tail_but_never_loads_all_previews(model):
    add_failures(model, [(identity, {'message': f'unique-{identity}'}) for identity in range(3, 15)])
    finish(model)
    sql = []
    def record(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(model, 'before_cursor_execute', record)
    try:
        value = observe(model)
    finally:
        event.remove(model, 'before_cursor_execute', record)
    assert len(value['failure_groups']) == 13
    assert value['failure_groups'][-1]['first_id'] == 2
    joins = [statement for statement in sql if 'console_failure_groups left outer join' in statement]
    assert len(joins) == 1 and 'preview_json' not in joins[0] and 'substr(' in joins[0]
    assert not any(' from console_failure_fragments ' in statement for statement in sql)
    assert sum('preview_json' in statement for statement in sql) == 5
    assert len(sql) < 450  # Fixed header work plus one catalog join, not N*metadata SQL.
    assert not any(statement.startswith(('insert ', 'update ', 'delete ')) for statement in sql)
    assert not any(word in statement for statement in sql for word in
        ('count(', 'sum(', ' from transfer_queue_items ', 'priority_details_json'))


def test_tail_cannot_hide_an_extra_or_unbound_file(model):
    add_failures(model, [(identity, {'message': f'unique-{identity}'}) for identity in range(3, 11)])
    finish(model)
    groups = rm.failure_groups
    with model.begin() as connection:
        current = rm.state(connection)
        generation = connection.scalar(select(frames.heads.c.generation).where(
            frames.heads.c.tenant_id == current['tenant_id'], frames.heads.c.wave_id == 1))
        row = connection.execute(select(groups.groups).where(groups.groups.c.tenant_id == current['tenant_id'],
            groups.groups.c.generation == generation).order_by(groups.groups.c.first_id)).mappings().first()
        assert row['first_id'] == 2  # Last page, outside the five published previews.
        changed = connection.execute(update(groups.groups).where(groups.groups.c.tenant_id == row['tenant_id'],
            groups.groups.c.generation == row['generation'], groups.groups.c.signature == row['signature'])
            .values(artifact_id='f'*32))
        assert changed.rowcount == 1
    with pytest.raises(rm.ProjectionUnavailable, match='congelada incompatível'):
        observe(model)


def test_unknown_failure_page_field_is_not_normalized_away(model):
    finish(model)
    corrupt_parent(model, lambda body: body['failure_pages'].update(unexpected=True))
    with pytest.raises(reference.Mismatch, match='REPORT_FAILURE_PAGE'):
        observe(model)


def test_timestamp_shaped_provider_text_is_not_normalized_as_a_report_clock(model):
    add_failures(model, [(3, {'message': 'provider literal', 'at': '2026-12-04T03:00:00Z'})])
    finish(model)
    # A newly signed but semantically altered preview must not inherit the
    # clock normalization allowed for actual report timestamps. "at" here
    # is arbitrary provider evidence, not a declared contract clock.
    corrupt_parent(model, lambda body: body['transfer_failure_evidence'][0]['evidence'].update(
        at='2026-12-04T03:00:00+00:00'))
    with pytest.raises(reference.Mismatch, match='REPORT_FAILURE_PREVIEW'):
        observe(model)


def test_common_clock_recomputes_elapsed_time_without_hiding_published_time(model):
    with model.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1)
            .values(transfer_started_at=rm.now()-timedelta(minutes=2)))
    finish(model)
    with model.connect() as connection:
        from app import console_wave_report_publication as publication
        original = publication.payload(connection, rm.state(connection), 1)
    at = rm.facts.timestamp(original['report_publication']['sampled_at'])
    first, later = observe(model, stamp=at), observe(model, stamp=at+timedelta(minutes=30))
    assert later['report']['summary']['transfer_elapsed_seconds'] == first['report']['summary']['transfer_elapsed_seconds']+1800
    assert original['summary']['transfer_elapsed_seconds'] == first['report']['summary']['transfer_elapsed_seconds']


def test_real_rebuild_observes_different_publications_at_same_clock_without_rewriting_snapshots(model):
    from app import console_generation_context as context, console_generation_validation as validation
    # Unlike the narrow failure-group fixture, a real installation always
    # has its singleton operational settings. The full rebuild also prepares
    # the audit dashboard and must not manufacture those defaults in a read.
    with model.begin() as connection:
        if connection.scalar(select(main.RuntimeSettings.id).where(main.RuntimeSettings.id == 1)) is None:
            connection.execute(main.RuntimeSettings.__table__.insert().values(id=1))
    finish(model)
    job = rm.generation_rebuild.request(model)
    for _ in range(180):
        rm.consume(model, batch_size=40, budget_seconds=30)
        with model.connect() as connection:
            reason = validation.blocked(connection, rm.now(), batch_comparison=False)
            if reason is None and rm.generation_rebuild.current(connection)['state'] == 'READY':
                break
    else:
        with model.connect() as connection:
            details = list(connection.execute(select(rm.failure_groups.jobs.c.wave_id,
                rm.failure_groups.jobs.c.failures, rm.failure_groups.jobs.c.error_code,
                rm.failure_groups.jobs.c.tenant_id)).mappings())
            panels = list(connection.execute(select(rm.facts.panel_jobs).limit(20)).mappings())
        pytest.fail('Real report rebuild did not settle before observation: '+str((reason, details, panels)))
    before = frames_snapshot(model)
    at = rm.now()
    with model.begin() as connection:
        assert rm._lock(connection)
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+30)
        left = observation.observe(connection, rm.state(connection), 1, at)
        with context.candidate():
            right = observation.observe(connection, rm.state(connection), 1, at)
    assert reference.same(left, right, normalize_timestamps=False)
    rows = {row['tenant_id']: row for row in before if row['scope_id'] == 1}
    assert rows[job['active_tenant']]['computed_at'] != rows[job['candidate_tenant']]['computed_at']
    assert frames_snapshot(model) == before
    # Proofs that were MATCH must still be fenced at the actual cutover.
    from uuid import uuid4
    from app import console_report_validation_tracking as tracking, console_generation_cutover as cutover
    with model.begin() as connection:
        report = connection.execute(select(validation.checks).where(validation.checks.c.scope_type == 'ui/wave-report',
            validation.checks.c.scope_id == 1)).mappings().one()
        assert report['status'] == 'MATCH' and report['active_hash'] == report['candidate_hash']
        connection.execute(update(tracking.control).where(tracking.control.c.id == 1).values(generation=uuid4().hex))
    with pytest.raises(rm.ProjectionUnavailable, match='REPORT_POLICY_PENDING'):
        cutover.promote(model, job['execution_id'])


def test_history_controls_become_proven_positions_not_dropped_fields(model):
    with model.begin() as connection:
        connection.execute(main.Task.__table__.insert(), [dict(id=identity, wave_id=1, kind='POLL_RESTORE',
            state='FAILED', error='2026-12-04T03:00:00Z') for identity in range(1, 16)])
    finish(model)
    body = observe(model)['report']
    assert body['history_pages']['tasks']['next'] == {'id': 6}
    assert body['tasks'][0]['error'] == '2026-12-04T03:00:00Z'  # Literal content, not a timestamp path.


def test_batch_reason_control_is_verified_and_keeps_all_summary_fields(batch_model):
    engine = batch_model.engine
    with engine.begin() as connection:
        connection.execute(main.RestoreObjectResult.__table__.insert(), [dict(packet(identity), task_status='FAILED',
            error_code='Denied', error_message=f'reason-{identity}') for identity in range(100, 105)])
    finish_diagnostics(batch_model)
    rm.report_vectors.configure_producer(engine, enabled=True)
    finish_vectors(engine)
    frames.configure(engine, enable=True)
    finish(engine)
    body = observe(engine)['report']
    page = body['restore_diagnosis']['reason_pagination']
    # Batch reason order uses its validated four-part tuple; history pages
    # use {id,at?}. Neither may be replaced by a generic "has more" boolean.
    assert isinstance(page['next'], tuple) and len(page['next']) == 4
    assert page['next'][1] == 'Denied' and not page['complete'] and page['limit'] == 2
    assert body['restore_diagnosis']['unexpected_failed'] == 5


def test_pg_catalog_plan_never_hashes_or_scans_unrelated_global_documents(model):
    if model.dialect.name != 'postgresql':
        pytest.skip('Natural PostgreSQL execution plan')
    finish(model)
    with model.begin() as connection:
        # Deliberately unrelated metadata only, never inputs/evidence used by
        # the report. The planner must not visit this catalog for one group.
        connection.execute(text("""INSERT INTO console_failure_documents
            (artifact_id,item_id,protocol,stamp_json,chars,parts,signature,checksum,preview_checksum,preview_json,created_at)
            SELECT md5('plan-doc-'||i::text),100000+i,1,'{}',2,1,
                repeat('a',64),repeat('b',64),repeat('c',64),'{}',CURRENT_TIMESTAMP
            FROM generate_series(1,20000) i"""))
        connection.execute(text("""INSERT INTO console_failure_groups
            (tenant_id,generation,signature,first_id,artifact_id,objects,sample_json)
            SELECT 'plan-other',md5('plan-generation'),md5('plan-signature-'||i::text)||repeat('d',32),
                100000+i,md5('plan-doc-'||i::text),1,'['||(100000+i)::text||']'
            FROM generate_series(1,20000) i"""))
        connection.execute(text('ANALYZE console_failure_documents'))
        connection.execute(text('ANALYZE console_failure_groups'))
        current = rm.state(connection)
        generation = connection.scalar(select(frames.heads.c.generation).where(
            frames.heads.c.tenant_id == current['tenant_id'], frames.heads.c.wave_id == 1))
        query = observation._catalog_query('postgresql', current['tenant_id'], generation)
        sql = str(query.compile(dialect=connection.dialect, compile_kwargs={'literal_binds': True}))
        value = connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()
        root = (json.loads(value) if isinstance(value, str) else value)[0]['Plan']
        def walk(node):
            yield node
            for child in node.get('Plans', []): yield from walk(child)
        scans = [node for node in walk(root) if node.get('Relation Name') in
            {'console_failure_documents', 'console_failure_groups'}]
        assert len(scans) == 2 and all('Index' in node['Node Type'] for node in scans), root
        assert all(node['Actual Rows']*node['Actual Loops'] <= 1 for node in scans), root
        assert all(node.get('Rows Removed by Filter', 0) == 0 for node in scans), root
        assert root.get('Shared Hit Blocks', 0)+root.get('Shared Read Blocks', 0) < 180, root


@pytest.mark.parametrize('mutation', ['signing', 'snapshot'])
def test_empty_group_parent_still_rechecks_policy_and_publication_at_end(model, monkeypatch, mutation):
    from app import console_report_page_tokens as tokens
    with model.begin() as connection:
        connection.execute(update(main.TransferQueueItem).values(state='READY'))
    finish(model)
    original, changed = observation._skeleton, []
    def mutate(connection, current, wave, at):
        result = original(connection, current, wave, at)
        if not changed:
            changed.append(True)
            if mutation == 'signing':
                connection.execute(update(tokens.control).where(tokens.control.c.id == 1).values(signing_key='f'*64))
            else:
                connection.execute(update(rm.snapshots).where(rm.snapshots.c.tenant_id == current['tenant_id'],
                    rm.snapshots.c.scope_type == 'ui/wave-report', rm.snapshots.c.scope_id == wave)
                    .values(version=rm.snapshots.c.version+1))
        return result
    monkeypatch.setattr(observation, '_skeleton', mutate)
    with pytest.raises((reference.Mismatch, rm.ProjectionUnavailable)):
        observe(model)
    assert changed
