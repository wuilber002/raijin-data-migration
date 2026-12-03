"""Explicit Batch capture commands cannot retarget Root's frozen cohort."""

import runpy
import sys

import pytest

from app import main, console_batch_activation as activation

ACTIONS = ('enable-batch-results', 'disable-batch-results')


@pytest.mark.parametrize('action', ACTIONS)
@pytest.mark.parametrize('options', [['--source-id','1'], ['--project-id','1'], ['--scope-id','1'],
    ['--panel','waves'], ['--all'], ['--execution-id','a'*32], ['--grace-seconds','60']])
def test_capture_commands_reject_scope_options_before_writer(action, options, monkeypatch):
    monkeypatch.setattr(activation, 'configure', lambda *_a, **_k: pytest.fail('Invalid CLI called writer'))
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py',action,'--confirm',*options])
    with pytest.raises(SystemExit) as error:
        runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code == 2


@pytest.mark.parametrize('action', ACTIONS)
def test_capture_commands_require_confirmation(action, monkeypatch):
    monkeypatch.setattr(activation, 'configure', lambda *_a, **_k: pytest.fail('Unconfirmed CLI called writer'))
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py',action])
    with pytest.raises(SystemExit) as error:
        runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code == 2


@pytest.mark.parametrize('action', ACTIONS)
def test_capture_cli_dispatches_only_explicit_boolean_intent(action, monkeypatch, capsys):
    calls, sentinel = [], object()
    monkeypatch.setattr(main, 'engine', sentinel)
    def invoke(engine, **options):
        assert engine is sentinel
        calls.append(options)
        return dict(state='CONFIGURED')
    monkeypatch.setattr(activation, 'configure', invoke)
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py',action,'--confirm'])
    assert runpy.run_path('scripts/console-read-models.py')['main']() == 0
    assert calls == [dict(enabled=action == 'enable-batch-results', confirmed=True)]
    assert 'CONFIGURED' in capsys.readouterr().out
