"""Preparing numeric completion inputs never widens the admitted cohort."""

import runpy
import sys

import pytest

from app import main, console_completion_geometry as geometry


@pytest.mark.parametrize('options', [[], ['--source-id', '1'], ['--project-id', '1'],
    ['--scope-id', '1'], ['--panel', 'waves'], ['--all'], ['--execution-id', 'a'*32],
    ['--grace-seconds', '60'], ['--wave-id', '1'], ['--item-id', '1'], ['--max-report-bytes', '10']])
def test_prepare_requires_confirmation_and_accepts_no_scope_expansion(options, monkeypatch):
    monkeypatch.setattr(geometry, 'prepare', lambda *_a: pytest.fail('Invalid CLI called writer'))
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', 'prepare-completion-geometry',
        *(['--confirm'] if options else []), *options])
    with pytest.raises(SystemExit) as error:
        runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code == 2


def test_prepare_cli_only_requests_input_replay_not_reader_promotion(monkeypatch, capsys):
    calls, sentinel = [], object()
    monkeypatch.setattr(main, 'engine', sentinel)
    def prepare(engine):
        assert engine is sentinel
        calls.append(engine)
        return dict(readers_enabled=False, kinds={})
    monkeypatch.setattr(geometry, 'prepare', prepare)
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', 'prepare-completion-geometry', '--confirm'])
    assert runpy.run_path('scripts/console-read-models.py')['main']() == 0
    assert calls == [sentinel]
    assert '"readers_enabled": false' in capsys.readouterr().out
