"""Explicit financial producer actions cannot silently widen the cohort."""

import runpy
import sys

import pytest

from app import console_cost_parent_state as state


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
