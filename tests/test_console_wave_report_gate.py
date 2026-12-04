"""Explicit report rollout gate, shared by public registration and CLI.

Real Root publications and the original-data comparators exercise approval.
Policy-only tests explicitly seed approvals to isolate inheritance semantics.
"""

import json
import os
from uuid import uuid4

import pytest
from fastapi import HTTPException
from sqlalchemy import event, select, text, update
from sqlalchemy.orm import Session

from app import main, maintenance, console_read_models as rm, console_read_panels as panels
from app import console_wave_report_gate as gate, console_wave_report_frames as frames
from app import console_wave_report_reference as reference, console_wave_report_publication as publication
from test_console_wave_report_frames import (model, group_model, evidence_model, session,
    isolated_root_lock, finish, finish_vectors, finish_groups)
from test_console_wave_report_publication import enable_saved
from test_console_archive_index import indexed, captured
from test_console_batch_driver import isolated_database_advisory_key
from test_console_read_models import settle


@pytest.fixture(autouse=True)
def isolated_reference_lock(monkeypatch):
    monkeypatch.setattr(reference, 'LOCK_ID', uuid4().int % 2**63)


def flags(engine):
    with engine.connect() as connection:
        return [dict(row) for row in connection.execute(select(rm.routes).where(
            rm.routes.c.route.in_([gate.FAMILY, gate.SOURCE_FAMILY]))).mappings()]


def approve_policy_fixture(engine, family, identity, *, enabled=True):
    # Metadata-only policy fixture, NOT evidence that a comparison passed.
    with engine.begin() as connection:
        gate._write_flag(connection, rm.state(connection), family, identity, enabled, verified=True)


def test_actual_current_comparison_then_short_fenced_promotion_and_reversible_rollback(model, monkeypatch):
    finish(model)
    monkeypatch.setattr(rm, 'consume', lambda *_a, **_k: pytest.fail('Rollout consolidated data'))
    validated = gate.configure_reader(model, 1)
    assert validated['state'] == 'MATCH' and validated['mode'] == 'PUBLISHED_PARENT'
    assert not validated['enabled'] and not validated['promoted'] and flags(model) == []
    promoted = gate.configure_reader(model, 1, promote=True)
    assert promoted['matches'] and promoted['enabled'] and promoted['promoted']
    row, = flags(model)
    assert row['scope_id'] == 1 and row['verified_version'] >= 0 and row['verified_at']
    with model.connect() as connection:
        assert rm.route_enabled(connection, 'wave-report', 1, fallback_global=True)
        assert not rm.route_enabled(connection, 'wave-report', 2, fallback_global=True)
    # Validation is not an implicit disable, nor is it a new approval/write.
    assert gate.configure_reader(model, 1)['enabled']
    assert flags(model) == [row]
    assert not gate.configure_reader(model, 1, demote=True)['enabled']
    after, = flags(model)
    assert not after['enabled'] and after['verified_at'] == row['verified_at']
    assert after['verified_version'] == row['verified_version']
    # Public registration delegates here, never to the generic serializer.
    assert 'wave-report' in panels.READERS and 'wave-report' not in panels.FAMILIES


def test_saved_gate_compares_the_actual_published_parent_not_a_new_private_candidate(indexed, monkeypatch):
    from app import console_archive_reference as saved
    enable_saved(indexed)
    actual = saved.compare_saved
    candidates = []
    def original_comparison(engine, wave, **options):
        with engine.connect() as connection:
            body = publication.payload(connection, rm.state(connection), wave)
        expected = {key: value for key, value in body.items() if key not in {'read_model', publication.FIELD}}
        assert options['candidate'] == expected
        candidates.append(wave)
        return actual(engine, wave, **options)
    monkeypatch.setattr(saved, 'compare_saved', original_comparison)
    result = gate.configure_reader(indexed.engine, 1, promote=True)
    assert candidates == [1] and result['state'] == 'MATCH' and result['promoted']
    assert result['reference']['kind'] == 'SAVED' and result['mode'] == 'PUBLISHED_PARENT'
    assert result['checked_nodes'] > 70 and result['checked_pages'] > 0
    assert flags(indexed.engine)[0]['enabled']


def test_genuinely_wrong_published_parent_with_valid_mac_cannot_be_promoted(model, monkeypatch):
    original = main._calculate_wave_report
    def wrong(wave, session, **options):
        value = original(wave, session, **options)
        if panels.current(session) is not None: value['summary']['transferred_bytes'] += 1
        return value
    monkeypatch.setattr(main, '_calculate_wave_report', wrong)
    finish(model)
    monkeypatch.setattr(main, '_calculate_wave_report', original)
    with pytest.raises(rm.ProjectionUnavailable, match='não concluída/coerente'):
        gate.configure_reader(model, 1, promote=True)
    assert flags(model) == []


@pytest.mark.parametrize('boundary', ['after-reference', 'before-writer'])
def test_fresh_pending_change_invalidates_proof_at_both_promotion_boundaries(model, monkeypatch, boundary):
    finish(model)
    owner, name = (reference, 'compare_current') if boundary == 'after-reference' else (gate, 'compare')
    original = getattr(owner, name)
    def change(*args, **options):
        result = original(*args, **options)
        assert result['state'] == 'MATCH'
        with model.begin() as connection:
            connection.execute(update(main.Wave).where(main.Wave.id == 1).values(status='TRANSFERRING'))
        return result
    monkeypatch.setattr(owner, name, change)
    with pytest.raises(rm.ProjectionUnavailable): gate.configure_reader(model, 1, promote=True)
    assert flags(model) == []


def test_input_admission_refusal_never_promotes_or_loads_legacy_report(model, monkeypatch):
    finish(model)
    monkeypatch.setattr(main, '_calculate_wave_report', lambda *_a, **_k: pytest.fail('Unadmitted originals'))
    result = gate.configure_reader(model, 1, max_bytes=1)
    assert result['state'] == 'ADMISSION_REQUIRED' and not result['promoted']
    with pytest.raises(rm.ProjectionUnavailable): gate.configure_reader(model, 1, promote=True, max_bytes=1)
    assert flags(model) == []


def test_inherited_route_is_pk_metadata_only_and_explicit_wave_false_wins(model, monkeypatch):
    approve_policy_fixture(model, gate.FAMILY, 0)
    approve_policy_fixture(model, gate.SOURCE_FAMILY, 1)
    result = gate.configure_reader(model, 1, demote=True)
    assert not result['enabled']
    row, = [row for row in flags(model) if row['route'] == gate.FAMILY and row['scope_id'] == 1]
    assert row['verified_version'] == -1 and row['verified_at'] is not None
    sql = []
    def record(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(model, 'before_cursor_execute', record)
    try:
        with model.connect() as connection:
            assert not rm.route_enabled(connection, gate.FAMILY, 1, fallback_global=True)
            assert rm.route_enabled(connection, gate.FAMILY, 2, fallback_global=True)
    finally: event.remove(model, 'before_cursor_execute', record)
    assert all(statement.startswith('select ') for statement in sql)
    assert all(' where ' in statement and ' =' in statement for statement in sql)
    assert not any(word in statement for statement in sql for word in ('count(', 'sum(', 'objects ', 'join '))
    # A newly enabled source/global route with no parent must fail closed.
    monkeypatch.setattr(main, '_calculate_wave_report', lambda *_a, **_k: pytest.fail('Heavy fallback'))
    with Session(model) as session:
        with pytest.raises(HTTPException) as failure: main.wave_report(2, session)
        assert failure.value.status_code == 503


def test_source_first_activation_requires_all_existing_wave_approvals_then_inherits_new_waves(model, monkeypatch):
    # Source policy gating never calls an original serializer itself.
    original = main._calculate_wave_report
    def only_root(wave, session, **options):
        assert panels.current(session) is not None, 'Source approval loaded an original report'
        return original(wave, session, **options)
    monkeypatch.setattr(main, '_calculate_wave_report', only_root)
    with pytest.raises(rm.ProjectionUnavailable, match='wave #1'): gate.configure_source(model, 1)
    approve_policy_fixture(model, gate.FAMILY, 1)
    with pytest.raises(rm.ProjectionUnavailable, match='wave #2'): gate.configure_source(model, 1)
    approve_policy_fixture(model, gate.FAMILY, 2)
    assert gate.configure_source(model, 1)['future_waves']
    with model.begin() as connection:
        connection.execute(main.Wave.__table__.insert().values(id=3, source_id=1, name='future-wave',
            max_bytes=1, restore_days=4, restore_tier='BULK'))
    with model.connect() as connection:
        assert rm.route_enabled(connection, gate.FAMILY, 3, fallback_global=True)
    with Session(model) as session:
        with pytest.raises(HTTPException) as failure: main.wave_report(3, session)
        assert failure.value.status_code == 503
    assert not gate.configure_source(model, 1, demote=True)['enabled']
    with model.connect() as connection:
        assert not rm.route_enabled(connection, gate.FAMILY, 3, fallback_global=True)
        assert rm.route_enabled(connection, gate.FAMILY, 1, fallback_global=True)
    # Existing wave-specific rollback survives source reactivation. This
    # restores policy, not domain/wave states, leases or AWS jobs.
    gate.configure_reader(model, 1, demote=True)
    settle(model)
    assert gate.configure_source(model, 1)['enabled']
    with model.connect() as connection:
        assert not rm.route_enabled(connection, gate.FAMILY, 1, fallback_global=True)
        assert rm.route_enabled(connection, gate.FAMILY, 3, fallback_global=True)


def test_source_rollback_without_previous_approval_is_not_a_validation_receipt(model):
    assert not gate.configure_source(model, 1, demote=True)['enabled']
    row, = flags(model)
    assert row['verified_version'] == -1 and row['verified_at'] is not None
    with pytest.raises(rm.ProjectionUnavailable): gate.configure_source(model, 1)
    assert not flags(model)[0]['enabled']


def test_scoped_pilot_cannot_be_silently_promoted_globally(model):
    with pytest.raises(rm.ProjectionUnavailable, match='cohort ALL'): gate.configure_global(model, promote=True)
    assert flags(model) == []
    # Global rollback is valid even when it has never been enabled.
    assert not gate.configure_global(model, demote=True)['enabled']
    assert flags(model)[0]['verified_version'] == -1


@pytest.fixture
def global_model(evidence_model):
    with evidence_model.begin() as connection:
        rm.install(connection)
        connection.execute(update(main.TransferQueueItem).values(
            priority_details_json='{"last_transfer_error":{"message":"failed"}}'))
    rm.start_bootstrap(evidence_model)
    settle(evidence_model)
    rm.report_vectors.configure_producer(evidence_model, enabled=True)
    finish_vectors(evidence_model); finish_groups(evidence_model)
    frames.configure(evidence_model, enable=True)
    finish(evidence_model)
    return evidence_model


def test_global_policy_requires_source_approvals_and_retains_narrower_rollbacks(global_model):
    engine = global_model
    with pytest.raises(rm.ProjectionUnavailable, match='source #1'): gate.configure_global(engine, promote=True)
    approve_policy_fixture(engine, gate.FAMILY, 1)
    approve_policy_fixture(engine, gate.FAMILY, 2)
    assert gate.configure_source(engine, 1)['enabled']
    assert gate.configure_global(engine, promote=True)['enabled']
    assert gate.configure_global(engine)['enabled']  # Validation is read-only for flags.
    with engine.begin() as connection:
        connection.execute(main.Source.__table__.insert().values(id=2, name='future-source', s3_bucket='new',
            destination_bucket='dest', aws_region='us-east-1'))
        connection.execute(main.Wave.__table__.insert().values(id=3, source_id=2, name='future-wave',
            max_bytes=1, restore_days=4, restore_tier='BULK'))
    with engine.connect() as connection:
        assert rm.route_enabled(connection, gate.FAMILY, 3, fallback_global=True)
    gate.configure_source(engine, 2, demote=True)
    with engine.connect() as connection:
        assert not rm.route_enabled(connection, gate.FAMILY, 3, fallback_global=True)
    gate.configure_global(engine, demote=True)
    with engine.connect() as connection:
        assert rm.route_enabled(connection, gate.FAMILY, 1, fallback_global=True)
        assert not rm.route_enabled(connection, gate.FAMILY, 3, fallback_global=True)


def test_maintenance_rejects_policy_and_wave_rollout_without_flags(model):
    maintenance.enter(model, actor='test', reason='Rollout gate must respect maintenance')
    for action in (lambda: gate.configure_reader(model, 1, demote=True),
            lambda: gate.configure_source(model, 1, demote=True),
            lambda: gate.configure_global(model, demote=True)):
        with pytest.raises(rm.ProjectionUnavailable, match='manutenção'): action()
    assert flags(model) == []


def test_root_owned_by_another_consolidation_refuses_every_flag_writer(model, monkeypatch):
    monkeypatch.setattr(rm, '_lock', lambda _connection: False)
    for action in (lambda: gate.configure_reader(model, 1, demote=True),
            lambda: gate.configure_source(model, 1, demote=True),
            lambda: gate.configure_global(model, demote=True)):
        with pytest.raises(rm.ProjectionUnavailable, match='checkpoint'): action()
    assert flags(model) == []


def test_generation_build_rejects_flags_before_any_original_comparison(model, monkeypatch):
    rm.generation_rebuild.request(model)
    monkeypatch.setattr(reference, 'compare_current', lambda *_a, **_k: pytest.fail('Reference during rebuild'))
    for action in (lambda: gate.configure_reader(model, 1, promote=True),
            lambda: gate.configure_reader(model, 1, demote=True),
            lambda: gate.configure_source(model, 1, demote=True),
            lambda: gate.configure_global(model, demote=True)):
        with pytest.raises(rm.ProjectionUnavailable, match='Reconstrução'): action()
    assert flags(model) == []


def test_unknown_source_or_wave_demotion_creates_no_unbounded_scope_rows(model):
    with pytest.raises(ValueError, match='Wave not found'): gate.configure_reader(model, 999, demote=True)
    with pytest.raises(ValueError, match='Source not found'): gate.configure_source(model, 999, demote=True)
    assert flags(model) == []


def test_invalid_actions_and_scopes_fail_before_database_access():
    for options in (dict(wave=True), dict(wave=-1), dict(wave=2**63), dict(wave=1, promote=1),
            dict(wave=1, promote=True, demote=True), dict(wave=0, budget_seconds=float('nan'))):
        with pytest.raises(ValueError): gate.configure_reader(None, **options)
    for source in (True, 0, -1, 2**63):
        with pytest.raises(ValueError): gate.configure_source(None, source)
    for options in (dict(promote=1), dict(promote=True, demote=True)):
        with pytest.raises(ValueError): gate.configure_global(None, **options)


def test_shared_deadline_is_not_renewed_below_comparator_minimum(monkeypatch):
    monkeypatch.setattr(gate.time, 'monotonic', lambda: 1.0)
    with pytest.raises(rm.ProjectionUnavailable, match='Orçamento'): gate._remaining(1.009)
    assert gate._remaining(1.5) == .5


def test_short_writer_budget_exhaustion_rolls_back_even_after_a_flag_write(model, monkeypatch):
    clock = [gate.time.monotonic()]
    monkeypatch.setattr(gate.time, 'monotonic', lambda: clock[0])
    with pytest.raises(rm.ProjectionUnavailable, match='Orçamento de ativação'):
        with gate._writer(model) as connection:
            if connection.dialect.name == 'postgresql':
                timeout = connection.scalar(text('SHOW statement_timeout'))
                assert timeout in {'2s', '2000ms'}
                assert connection.scalar(text('SHOW lock_timeout')) == '250ms'
            gate._write_flag(connection, rm.state(connection), gate.FAMILY, 1, True, verified=True)
            clock[0] += gate.WRITER_SECONDS+1
    assert flags(model) == []


@pytest.mark.parametrize('session', ['postgres'], indirect=True)
def test_inherited_report_publication_notifies_exact_wave_only_after_commit(model):
    import psycopg
    from sqlalchemy.engine import make_url
    from app import console_generation_context as context
    approve_policy_fixture(model, gate.SOURCE_FAMILY, 1)
    gate.configure_reader(model, 2, demote=True)
    url = make_url(os.environ['RAIJIN_TEST_POSTGRES_URL']).set(drivername='postgresql')
    with psycopg.connect(url.render_as_string(hide_password=False), autocommit=True) as listener:
        listener.execute('LISTEN raijin_console_change')
        def receive():
            return [json.loads(item.payload) for item in listener.notifies(timeout=.1, stop_after=1)]
        with model.connect() as connection:
            transaction = connection.begin()
            rm._notify_publication(connection, 'ui/wave-report', 1, 901)
            assert receive() == []
            transaction.rollback()
        assert receive() == []
        with model.begin() as connection, context.candidate():
            rm._notify_publication(connection, 'ui/wave-report', 1, 902)
        assert receive() == []
        with model.begin() as connection:
            rm._notify_publication(connection, 'ui/wave-report', 2, 903)
        assert receive() == []
        with model.begin() as connection:
            generation = rm.state(connection)['generation']
            rm._notify_publication(connection, 'ui/wave-report', 1, 904)
            assert receive() == []
        assert receive() == [dict(kind='CONSOLE_PROJECTION_PUBLISHED', family='wave-report', version=904,
            wave_id=1, source_id=1, migration_project_id=None, topics=['waves'], generation=generation)]
