"""Explicit financial producer actions cannot silently widen the cohort."""

import runpy
import sys

import pytest

from app import console_cost_parent_state as state
from app import console_cost_parent_reference as reference, main


@pytest.mark.parametrize('action', ['enable-cost-documents', 'disable-cost-documents'])
@pytest.mark.parametrize('options', [
    ['--source-id', '1'], ['--project-id', '1'], ['--scope-id', '1'], ['--panel', 'waves'],
    ['--all'], ['--execution-id', 'a'*32], ['--grace-seconds', '60'],
])
def test_producer_cli_rejects_scope_options_before_any_writer(action, options, monkeypatch):
    def forbid(*_args, **_kwargs):
        raise AssertionError('Invalid CLI called a writer')
    monkeypatch.setattr(state, 'configure_producer', forbid)
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', action, '--confirm', *options])
    script = runpy.run_path('scripts/console-read-models.py')
    with pytest.raises(SystemExit) as error:
        script['main']()
    assert error.value.code == 2


def test_producer_cli_requires_explicit_confirmation(monkeypatch):
    def forbid(*_args, **_kwargs):
        raise AssertionError('Unconfirmed CLI called a writer')
    monkeypatch.setattr(state, 'configure_producer', forbid)
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', 'enable-cost-documents'])
    with pytest.raises(SystemExit) as error:
        runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code == 2


@pytest.mark.parametrize('action', ['validate-panel', 'promote-panel', 'demote-panel', 'cancel-panel-validation'])
@pytest.mark.parametrize('family', ['source-cost', 'project-cost'])
def test_parent_cli_dispatches_paged_reference_without_generic_whole_scope_builder(monkeypatch, action, family, capsys):
    calls = []
    sentinel = object()
    monkeypatch.setattr(main, 'engine', sentinel)
    def invoke(engine, panel, identity, **options):
        assert engine is sentinel
        calls.append((panel, identity, options))
        return dict(state='SCANNING', matches=False, promoted=False)
    monkeypatch.setattr(reference, 'configure_reader', invoke)
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', action, '--panel', family, '--scope-id', '17', '--confirm'])
    assert runpy.run_path('scripts/console-read-models.py')['main']() == 0
    assert len(calls) == 1 and calls[0][0:2] == (family, 17)
    assert calls[0][2].get('promote', False) == (action == 'promote-panel')
    assert calls[0][2].get('demote', False) == (action == 'demote-panel')
    assert calls[0][2].get('cancel', False) == (action == 'cancel-panel-validation')
    assert 'SCANNING' in capsys.readouterr().out


@pytest.mark.parametrize('extra', [['--source-id', '1'], ['--project-id', '1']])
def test_parent_cli_rejects_misleading_owner_arguments(monkeypatch, extra):
    monkeypatch.setattr(reference, 'configure_reader', lambda *_a, **_k: pytest.fail('Invalid CLI called writer'))
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', 'validate-panel', '--panel', 'source-cost', '--scope-id', '17', '--confirm', *extra])
    with pytest.raises(SystemExit) as error:
        runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code == 2
