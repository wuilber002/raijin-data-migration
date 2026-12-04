"""Current-report references require an admitted exact-wave admin action."""

import json
import runpy
import sys

import pytest

from app import main, console_wave_report_reference as reference


@pytest.mark.parametrize('options', [[], ['--wave-id', '0'], ['--wave-id', '1', '--all'],
    ['--wave-id', '1', '--source-id', '1'], ['--wave-id', '1', '--project-id', '1'],
    ['--wave-id', '1', '--panel', 'waves'], ['--wave-id', '1', '--scope-id', '1'],
    ['--wave-id', '1', '--item-id', '1'], ['--wave-id', '1', '--execution-id', 'a'*32],
    ['--wave-id', '1', '--max-report-bytes', '0'], ['--wave-id', '1', '--max-report-bytes', str(2**31)],
    ['--wave-id', '1', '--report-budget-seconds', 'nan'], ['--wave-id', '1', '--report-budget-seconds', '901'],
    ['--wave-id', '1', '--max-archive-bytes', '1000'], ['--wave-id', '1', '--max-failure-bytes', '1000']])
def test_invalid_or_widened_current_comparison_never_loads_originals(options, monkeypatch):
    monkeypatch.setattr(reference, 'compare_current', lambda *_a, **_k: pytest.fail('Invalid original read'))
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', 'compare-current-wave-report', '--confirm', *options])
    with pytest.raises(SystemExit) as error: runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code == 2


def test_current_comparison_requires_confirmation(monkeypatch):
    monkeypatch.setattr(reference, 'compare_current', lambda *_a, **_k: pytest.fail('Unconfirmed original read'))
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', 'compare-current-wave-report', '--wave-id', '1'])
    with pytest.raises(SystemExit) as error: runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code == 2


@pytest.mark.parametrize('state, code', [('MATCH', 0), ('MISMATCH', 3), ('BUSY', 3), ('ADMISSION_REQUIRED', 2)])
def test_current_comparison_dispatches_resource_limits_and_never_promotes(state, code, monkeypatch, capsys):
    sentinel = object(); monkeypatch.setattr(main, 'engine', sentinel)
    def invoke(engine, wave, **options):
        assert engine is sentinel and wave == 64 and options == dict(max_bytes=1234567, budget_seconds=120)
        return dict(state=state, promoted=False)
    monkeypatch.setattr(reference, 'compare_current', invoke)
    monkeypatch.setattr(sys, 'argv', ['console-read-models.py', 'compare-current-wave-report', '--wave-id', '64',
        '--confirm', '--max-report-bytes', '1234567', '--report-budget-seconds', '120'])
    assert runpy.run_path('scripts/console-read-models.py')['main']() == code
    assert json.loads(capsys.readouterr().out)['promoted'] is False
