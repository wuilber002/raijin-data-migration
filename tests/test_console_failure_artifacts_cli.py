"""Explicit exact-item normalization, no accidental scope/budget expansion."""

import json
import runpy
import sys

import pytest

from app import main, console_failure_artifacts as artifacts


@pytest.mark.parametrize('action', ['normalize-failure-evidence', 'rebuild-failure-evidence'])
@pytest.mark.parametrize('extra', [[], ['--item-id', '0'], ['--item-id', str(2**63)],
    ['--item-id', '1', '--all'], ['--item-id', '1', '--wave-id', '1'], ['--item-id', '1', '--source-id', '1'],
    ['--item-id', '1', '--project-id', '1'], ['--item-id', '1', '--panel', 'waves'],
    ['--item-id', '1', '--scope-id', '1'], ['--item-id', '1', '--max-failure-bytes', '0'],
    ['--item-id', '1', '--max-archive-bytes', '100'], ['--item-id', '1', '--archive-budget-seconds', '120'],
    ['--item-id', '1', '--failure-budget-seconds', 'nan'], ['--item-id', '1', '--failure-budget-seconds', '901']])
def test_invalid_or_widened_scope_never_runs_normalization(action, extra, monkeypatch):
    monkeypatch.setattr(artifacts, 'normalize', lambda *_a, **_k: pytest.fail('Invalid request reached original evidence'))
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', action, '--confirm', *extra])
    with pytest.raises(SystemExit) as error: runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code == 2


@pytest.mark.parametrize('options', [['normalize-failure-evidence', '--item-id', '1'], ['status', '--item-id', '1'],
    ['tick', '--confirm', '--max-failure-bytes', '100'], ['status', '--failure-budget-seconds', '120']])
def test_other_commands_cannot_silently_accept_failure_flags(options, monkeypatch):
    monkeypatch.setattr(artifacts, 'normalize', lambda *_a, **_k: pytest.fail('Unconfirmed original read'))
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', *options])
    with pytest.raises(SystemExit) as error: runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code == 2


@pytest.mark.parametrize('action', ['normalize-failure-evidence', 'rebuild-failure-evidence'])
@pytest.mark.parametrize('state,code', [('NORMALIZED', 0), ('ADMISSION_REQUIRED', 2), ('BUSY', 3)])
def test_dispatch_passes_only_explicit_item_limits_and_rebuild_intent(action, state, code, monkeypatch, capsys):
    sentinel = object(); monkeypatch.setattr(main, 'engine', sentinel)
    def invoke(engine, identity, **options):
        assert engine is sentinel and identity == 64
        assert options == dict(max_bytes=123456, budget_seconds=120, rebuild=action == 'rebuild-failure-evidence')
        return dict(state=state, item_id=identity)
    monkeypatch.setattr(artifacts, 'normalize', invoke)
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', action, '--item-id', '64', '--confirm',
        '--max-failure-bytes', '123456', '--failure-budget-seconds', '120'])
    assert runpy.run_path('scripts/console-read-models.py')['main']() == code
    assert json.loads(capsys.readouterr().out)['state'] == state
