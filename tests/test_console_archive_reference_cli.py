"""Whole saved-report comparison is explicit administration, never rollout."""

import json
import runpy
import sys

import pytest

from app import main,console_archive_reference as reference


@pytest.mark.parametrize('options',[[],['--wave-id','0'],['--wave-id','1','--all'],['--wave-id','1','--source-id','1'],
    ['--wave-id','1','--project-id','1'],['--wave-id','1','--panel','waves'],['--wave-id','1','--scope-id','1'],
    ['--wave-id','1','--execution-id','a'*32],['--wave-id','1','--max-archive-bytes','0'],
    ['--wave-id','1','--archive-budget-seconds','901']])
def test_invalid_or_widened_comparison_never_reads_original(options,monkeypatch):
    monkeypatch.setattr(reference,'compare_saved',lambda *_a,**_k:pytest.fail('Invalid comparison ran'))
    monkeypatch.setattr(sys,'argv',['console-read-models.py','compare-recovery-report','--confirm',*options])
    with pytest.raises(SystemExit)as error:runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code==2


def test_comparison_requires_confirmation_even_though_it_does_not_promote(monkeypatch):
    monkeypatch.setattr(reference,'compare_saved',lambda *_a,**_k:pytest.fail('Unconfirmed original read'))
    monkeypatch.setattr(sys,'argv',['console-read-models.py','compare-recovery-report','--wave-id','1'])
    with pytest.raises(SystemExit)as error:runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code==2


@pytest.mark.parametrize('state,code',[('MATCH',0),('MISMATCH',3),('BUSY',3),('ADMISSION_REQUIRED',2)])
def test_only_explicit_comparison_is_dispatched_and_non_match_is_non_success(state,code,monkeypatch,capsys):
    sentinel=object();monkeypatch.setattr(main,'engine',sentinel)
    def invoke(engine,wave,**options):
        assert engine is sentinel and wave==10 and options==dict(max_bytes=123456,budget_seconds=120)
        return dict(state=state,mode='PRIVATE_SERIALIZER',promoted=False)
    monkeypatch.setattr(reference,'compare_saved',invoke)
    monkeypatch.setattr(sys,'argv',['console-read-models.py','compare-recovery-report','--wave-id','10','--confirm',
        '--max-archive-bytes','123456','--archive-budget-seconds','120'])
    assert runpy.run_path('scripts/console-read-models.py')['main']()==code
    assert json.loads(capsys.readouterr().out)['promoted']is False
