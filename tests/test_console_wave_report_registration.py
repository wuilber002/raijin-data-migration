"""Registered reports retain their dedicated reader and independent rollout gate."""

import json
import runpy
import sys
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.orm import Session

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_wave_report_gate as gate
from test_console_wave_report_frames import (model, group_model, evidence_model, session,
    isolated_root_lock, finish)
from test_console_batch_driver import isolated_database_advisory_key
from test_console_wave_report_gate import isolated_reference_lock


@pytest.mark.parametrize('identity,valid', [(0, True), (64, True), (-1, False),
    (True, False), (1.0, False), (2**63, False)])
def test_registration_keeps_report_out_of_generic_builder(identity, valid):
    assert 'wave-report' in panels.READERS and 'wave-report' not in panels.FAMILIES
    assert panels.valid_scope('wave-report', identity) is valid
    assert 'wave-report-source' not in panels.READERS  # inherited policy, not a DTO


@pytest.mark.parametrize('identity', [0, -1, 2**63, True])
def test_policy_zero_and_invalid_ids_are_never_read_as_wave_dtos(identity):
    reader = SimpleNamespace(info={}, connection=lambda: pytest.fail('Invalid wave reached database'))
    with pytest.raises(HTTPException) as failure:
        panels.read(reader, 'wave-report', identity)
    assert failure.value.status_code == 404


def test_public_registered_lifecycle_does_not_activate_on_install_or_prepare(model, monkeypatch):
    finish(model)
    with model.connect() as connection:
        assert not rm.route_enabled(connection, 'wave-report', 1, fallback_global=True)
        assert rm.wave_report_frames.diagnostics(connection, rm.state(connection))['public_family_registered']
    assert panels.configure_reader(model, 'wave-report', 1)['matches']
    with model.connect() as connection:
        assert connection.execute(select(rm.routes).where(rm.routes.c.route == 'wave-report')).first() is None
    approved = panels.configure_reader(model, 'wave-report', 1, promote=True)
    assert approved['promoted'] and approved['enabled']
    monkeypatch.setattr(main, '_calculate_wave_report', lambda *_a, **_k: pytest.fail('GET calculated report'))
    monkeypatch.setattr(rm, 'consume', lambda *_a, **_k: pytest.fail('GET consolidated report'))
    with Session(model) as reader:
        body = panels.read(reader, 'wave-report', 1)
        assert body['wave_id'] == 1 and body['report_publication']['kind'] == 'CURRENT'
        assert main.wave_report(1, reader) == body
    assert not panels.configure_reader(model, 'wave-report', 1, demote=True)['enabled']
    with Session(model) as reader:
        assert panels.read(reader, 'wave-report', 1) is None


def test_registered_global_policy_is_not_a_fake_wave_zero_or_pilot_expansion(model):
    with pytest.raises(rm.ProjectionUnavailable, match='cohort ALL'):
        panels.configure_reader(model, 'wave-report', 0, promote=True)
    assert not panels.configure_reader(model, 'wave-report', 0, demote=True)['enabled']
    with model.connect() as connection:
        assert connection.execute(select(rm.snapshots).where(rm.snapshots.c.scope_type == 'ui/wave-report',
            rm.snapshots.c.scope_id == 0)).first() is None


def test_registered_missing_parent_fails_closed_with_inherited_policy(model, monkeypatch):
    with model.begin() as connection:
        gate._write_flag(connection, rm.state(connection), gate.SOURCE_FAMILY, 1, True, verified=True)
    monkeypatch.setattr(main, '_calculate_wave_report', lambda *_a, **_k: pytest.fail('Missing parent fallback'))
    with Session(model) as reader:
        with pytest.raises(HTTPException) as failure:
            panels.read(reader, 'wave-report', 1)
        assert failure.value.status_code == 503


def test_registered_report_survives_real_generation_switch_without_reapproval(model, monkeypatch):
    from app import console_generation_cutover as cutover
    with model.begin() as connection:
        if connection.scalar(select(main.RuntimeSettings.id).where(main.RuntimeSettings.id == 1)) is None:
            connection.execute(main.RuntimeSettings.__table__.insert().values(id=1))
    finish(model)
    assert panels.configure_reader(model, 'wave-report', 1, promote=True)['promoted']
    with model.connect() as connection:
        before_flags = list(connection.execute(select(rm.routes)))
        before = rm.state(connection)
    job = rm.generation_rebuild.request(model)
    # Validation advances bounded work units, including dependent report
    # scopes. Allow them to drain; still require READY and a real cutover.
    for _ in range(800):
        rm.consume(model, batch_size=40, budget_seconds=30)
        with model.connect() as connection:
            if rm.generation_rebuild.current(connection)['state'] == 'READY':
                break
    else:
        with model.connect() as connection:
            from app import console_generation_validation as validation
            pending = validation.checks
            pytest.fail(str(list(connection.execute(select(
                pending.c.scope_type, pending.c.scope_id, pending.c.status,
                pending.c.attempts, pending.c.error_code).where(
                    pending.c.execution_id == job['execution_id'], pending.c.status != 'MATCH'
                ).limit(20)))))
    assert cutover.promote(model, job['execution_id'])['state'] == 'COLLECTING'
    with model.connect() as connection:
        assert rm.state(connection)['tenant_id'] == job['candidate_tenant'] != before['tenant_id']
        assert list(connection.execute(select(rm.routes))) == before_flags
    monkeypatch.setattr(main, '_calculate_wave_report', lambda *_a, **_k: pytest.fail('Post-cutover fallback'))
    with Session(model) as reader:
        body = main.wave_report(1, reader)
        assert body['objects'] == 2 and body['report_publication']['tenant'] == job['candidate_tenant']
        assert body['read_model']['generation'] != before['generation']


@pytest.mark.parametrize('action', ['validate-panel', 'promote-panel', 'demote-panel'])
@pytest.mark.parametrize('identity', [0, 64])
def test_cli_dispatches_registered_report_to_dedicated_gate(action, identity, monkeypatch, capsys):
    sentinel = object()
    monkeypatch.setattr(main, 'engine', sentinel)
    def invoke(engine, wave, **options):
        assert engine is sentinel and wave == identity
        assert options == dict(promote=action == 'promote-panel', demote=action == 'demote-panel')
        return dict(state='MATCH', matches=True, promoted=action == 'promote-panel')
    monkeypatch.setattr(gate, 'configure_reader', invoke)
    monkeypatch.setattr(panels, '_comparison_transaction', lambda *_a: pytest.fail('Generic report comparator'))
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', action, '--panel', 'wave-report',
        '--scope-id', str(identity), '--confirm'])
    assert runpy.run_path('scripts/console-read-models.py')['main']() == 0
    assert json.loads(capsys.readouterr().out)['state'] == 'MATCH'


@pytest.mark.parametrize('state,code', [('MATCH', 0), ('MISMATCH', 3), ('BUSY', 3), ('ADMISSION_REQUIRED', 2)])
def test_cli_report_validation_limits_and_exit_codes(state, code, monkeypatch):
    def invoke(_engine, wave, **options):
        assert wave == 64 and options == dict(promote=False, demote=False,
            max_bytes=1234567, budget_seconds=120)
        return dict(state=state, promoted=False)
    monkeypatch.setattr(gate, 'configure_reader', invoke)
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', 'validate-panel', '--panel', 'wave-report',
        '--scope-id', '64', '--confirm', '--max-report-bytes', '1234567', '--report-budget-seconds', '120'])
    assert runpy.run_path('scripts/console-read-models.py')['main']() == code


@pytest.mark.parametrize('action', ['promote-report-source', 'demote-report-source'])
def test_cli_source_policy_delegates_to_existing_wave_approval_gate(action, monkeypatch):
    sentinel = object()
    monkeypatch.setattr(main, 'engine', sentinel)
    def invoke(engine, source, **options):
        assert engine is sentinel and source == 34 and options == dict(demote=action == 'demote-report-source')
        return dict(enabled=action == 'promote-report-source')
    monkeypatch.setattr(gate, 'configure_source', invoke)
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', action, '--source-id', '34', '--confirm'])
    assert runpy.run_path('scripts/console-read-models.py')['main']() == 0


@pytest.mark.parametrize('action', ['promote-report-source', 'demote-report-source'])
@pytest.mark.parametrize('extra', [[], ['--source-id', '0'], ['--source-id', '-1'],
    ['--source-id', str(2**63)], ['--source-id', '34', '--all'], ['--source-id', '34', '--project-id', '1'],
    ['--source-id', '34', '--panel', 'wave-report'], ['--source-id', '34', '--scope-id', '0'],
    ['--source-id', '34', '--wave-id', '64'], ['--source-id', '34', '--item-id', '1'],
    ['--source-id', '34', '--max-report-bytes', '100'], ['--source-id', '34', '--report-budget-seconds', '30']])
def test_cli_source_policy_rejects_widened_or_unused_scope_before_writer(action, extra, monkeypatch):
    monkeypatch.setattr(gate, 'configure_source', lambda *_a, **_k: pytest.fail('Invalid policy writer'))
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', action, '--confirm', *extra])
    with pytest.raises(SystemExit) as failure:
        runpy.run_path('scripts/console-read-models.py')['main']()
    assert failure.value.code == 2


@pytest.mark.parametrize('arguments', [
    ['promote-report-source', '--source-id', '34'], ['demote-report-source', '--source-id', '34'],
    ['promote-panel', '--panel', 'wave-report', '--scope-id', '64'],
    ['validate-panel', '--panel', 'wave-report', '--scope-id', '64']])
def test_report_cli_always_requires_confirmation(arguments, monkeypatch):
    monkeypatch.setattr(gate, 'configure_reader', lambda *_a, **_k: pytest.fail('Unconfirmed report'))
    monkeypatch.setattr(gate, 'configure_source', lambda *_a, **_k: pytest.fail('Unconfirmed source'))
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', *arguments])
    with pytest.raises(SystemExit) as failure:
        runpy.run_path('scripts/console-read-models.py')['main']()
    assert failure.value.code == 2


@pytest.mark.parametrize('arguments', [
    ['validate-panel', '--panel', 'waves', '--scope-id', '1', '--max-report-bytes', '100'],
    ['validate-panel', '--panel', 'wave-report', '--scope-id', '0', '--max-report-bytes', '100'],
    ['demote-panel', '--panel', 'wave-report', '--scope-id', '64', '--report-budget-seconds', '30'],
    ['cancel-panel-validation', '--panel', 'wave-report', '--scope-id', '64'],
    ['promote-panel', '--panel', 'wave-report', '--scope-id', str(2**63)],
    ['validate-panel', '--panel', 'wave-report', '--scope-id', '64', '--report-budget-seconds', 'nan']])
def test_report_cli_rejects_ignored_limits_unknown_parent_cancel_and_bad_ids(arguments, monkeypatch):
    monkeypatch.setattr(gate, 'configure_reader', lambda *_a, **_k: pytest.fail('Invalid report options'))
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', *arguments, '--confirm'])
    with pytest.raises(SystemExit) as failure:
        runpy.run_path('scripts/console-read-models.py')['main']()
    assert failure.value.code == 2
