"""Explicit report administration preserves the selected capture cohort."""

import runpy
import sys

import pytest

from app import main, console_report_vectors as vectors


ACTIONS = ('enable-report-vectors', 'disable-report-vectors', 'rebuild-report-vectors')


@pytest.mark.parametrize('action', ACTIONS)
@pytest.mark.parametrize('options', [['--source-id', '1'], ['--project-id', '1'], ['--scope-id', '1'],
    ['--panel', 'waves'], ['--all'], ['--execution-id', 'a'*32], ['--grace-seconds', '60']])
def test_scope_options_cannot_widen_or_retarget_report_capture(action, options, monkeypatch):
    monkeypatch.setattr(vectors, 'configure_producer', lambda *_a, **_k: pytest.fail('Invalid CLI called writer'))
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', action, '--confirm', *options])
    with pytest.raises(SystemExit) as error:
        runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code == 2


@pytest.mark.parametrize('action', ACTIONS)
def test_report_cli_requires_confirmation_before_writer(action, monkeypatch):
    monkeypatch.setattr(vectors, 'configure_producer', lambda *_a, **_k: pytest.fail('Unconfirmed CLI called writer'))
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', action])
    with pytest.raises(SystemExit) as error:
        runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code == 2


@pytest.mark.parametrize('action', ACTIONS)
def test_report_cli_dispatches_only_explicit_producer_intent(action, monkeypatch, capsys):
    calls, sentinel = [], object()
    monkeypatch.setattr(main, 'engine', sentinel)
    def invoke(engine, **options):
        assert engine is sentinel
        calls.append(options)
        return dict(enabled=options['enabled'], state='CONFIGURED')
    monkeypatch.setattr(vectors, 'configure_producer', invoke)
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', action, '--confirm'])
    assert runpy.run_path('scripts/console-read-models.py')['main']() == 0
    assert calls == [dict(enabled=action != 'disable-report-vectors', rebuild=action == 'rebuild-report-vectors')]
    assert 'CONFIGURED' in capsys.readouterr().out
