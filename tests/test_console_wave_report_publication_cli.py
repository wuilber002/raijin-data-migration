"""Preparing parents is not implicit family promotion or scope expansion."""

import runpy
import sys

import pytest

from app import main, console_wave_report_frames as frames

ACTIONS = ('enable-wave-reports', 'disable-wave-reports', 'rebuild-wave-reports')


@pytest.mark.parametrize('action', ACTIONS)
@pytest.mark.parametrize('options', [['--source-id', '1'], ['--project-id', '1'], ['--scope-id', '1'],
    ['--panel', 'waves'], ['--wave-id', '1'], ['--item-id', '1'], ['--all'],
    ['--execution-id', 'a'*32], ['--grace-seconds', '60']])
def test_producer_cli_rejects_scope_changes_before_touching_database(action, options, monkeypatch):
    monkeypatch.setattr(frames, 'configure', lambda *_a, **_k: pytest.fail('Invalid CLI reached producer'))
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', action, '--confirm', *options])
    with pytest.raises(SystemExit) as error:
        runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code == 2


@pytest.mark.parametrize('action', ACTIONS)
def test_producer_cli_requires_confirmation(action, monkeypatch):
    monkeypatch.setattr(frames, 'configure', lambda *_a, **_k: pytest.fail('Unconfirmed CLI reached producer'))
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', action])
    with pytest.raises(SystemExit) as error:
        runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code == 2


@pytest.mark.parametrize('action', ACTIONS)
def test_producer_cli_dispatches_only_existing_cohort_intent(action, monkeypatch, capsys):
    calls, engine = [], object()
    monkeypatch.setattr(main, 'engine', engine)
    def invoke(db, **options):
        assert db is engine
        calls.append(options)
        return dict(enabled=options['enable'], public_family_registered=False, state='CONFIGURED')
    monkeypatch.setattr(frames, 'configure', invoke)
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', action, '--confirm'])
    assert runpy.run_path('scripts/console-read-models.py')['main']() == 0
    assert calls == [dict(enable=action != 'disable-wave-reports', rebuild=action == 'rebuild-wave-reports')]
    assert 'CONFIGURED' in capsys.readouterr().out
