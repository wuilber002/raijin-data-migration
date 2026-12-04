"""One-wave explicit input migration; no accidental rollout/scope widening."""

import json
import runpy
import sys

import pytest

from app import main,console_archive_normalize as normalize


@pytest.mark.parametrize('action',['inspect-recovery-archive','normalize-recovery-archive','rebuild-recovery-archive'])
@pytest.mark.parametrize('extra',[[],['--wave-id','0'],['--wave-id',str(2**63)],['--wave-id','1','--all'],
    ['--wave-id','1','--project-id','1'],['--wave-id','1','--source-id','1'],['--wave-id','1','--scope-id','1'],
    ['--wave-id','1','--panel','waves'],['--wave-id','1','--execution-id','a'*32],['--wave-id','1','--grace-seconds','60']])
def test_invalid_or_widened_scope_never_calls_inspection_or_writer(action,extra,monkeypatch):
    def forbidden(*_a,**_k):pytest.fail('Invalid scope reached database operation')
    monkeypatch.setattr(normalize,'inspect_archive',forbidden);monkeypatch.setattr(normalize,'normalize',forbidden)
    monkeypatch.setattr(sys,'argv',['console-read-models.py',action,'--confirm',*extra])
    with pytest.raises(SystemExit)as error:runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code==2


@pytest.mark.parametrize('arguments',[
    ['normalize-recovery-archive','--wave-id','1'],
    ['rebuild-recovery-archive','--wave-id','1'],
    ['normalize-recovery-archive','--wave-id','1','--confirm','--max-archive-bytes','0'],
    ['normalize-recovery-archive','--wave-id','1','--confirm','--max-archive-bytes',str(normalize.MAX_BYTES+1)],
    ['normalize-recovery-archive','--wave-id','1','--confirm','--budget-seconds','nan'],
    ['normalize-recovery-archive','--wave-id','1','--confirm','--archive-budget-seconds','nan'],
    ['normalize-recovery-archive','--wave-id','1','--confirm','--archive-budget-seconds','901'],
    ['inspect-recovery-archive','--wave-id','1','--max-archive-bytes','1'],
    ['inspect-recovery-archive','--wave-id','1','--archive-budget-seconds','120'],
    ['status','--wave-id','1'],['status','--max-archive-bytes','1'],['tick','--confirm','--archive-budget-seconds','120']])
def test_options_do_not_bypass_confirmation_or_admission(arguments,monkeypatch):
    monkeypatch.setattr(normalize,'normalize',lambda *_a,**_k:pytest.fail('Unconfirmed/admission bypass'))
    monkeypatch.setattr(normalize,'inspect_archive',lambda *_a,**_k:pytest.fail('Ignored admission flag'))
    monkeypatch.setattr(sys,'argv',['console-read-models.py',*arguments])
    with pytest.raises(SystemExit)as error:runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code==2


@pytest.mark.parametrize('state,code',[('NORMALIZED',0),('ADMISSION_REQUIRED',2),('BUSY',3)])
@pytest.mark.parametrize('override',[None,120])
@pytest.mark.parametrize('action',['normalize-recovery-archive','rebuild-recovery-archive'])
def test_converter_passes_only_explicit_wave_limits_and_returns_non_success_on_deferred_work(state,code,override,action,monkeypatch,capsys):
    sentinel=object();monkeypatch.setattr(main,'engine',sentinel)
    def invoke(engine,wave,**options):
        assert engine is sentinel and wave==64 and options==dict(max_bytes=123456,budget_seconds=override or 4.5,
            rebuild=action=='rebuild-recovery-archive')
        return dict(state=state,wave_id=wave)
    monkeypatch.setattr(normalize,'normalize',invoke)
    arguments=['console-read-models.py',action,'--wave-id','64','--confirm',
        '--max-archive-bytes','123456','--budget-seconds','4.5']
    if override is not None:arguments+=['--archive-budget-seconds',str(override)]
    monkeypatch.setattr(sys,'argv',arguments)
    assert runpy.run_path('scripts/console-read-models.py')['main']()==code
    assert json.loads(capsys.readouterr().out)['state']==state


def test_metadata_inspection_requires_no_confirmation_and_never_dispatches_writer(monkeypatch,capsys):
    sentinel=object();monkeypatch.setattr(main,'engine',sentinel)
    monkeypatch.setattr(normalize,'normalize',lambda *_a,**_k:pytest.fail('Inspection started conversion'))
    def invoke(engine,wave):
        assert engine is sentinel and wave==64
        return dict(state='LEGACY',wave_id=wave,total_bytes=123)
    monkeypatch.setattr(normalize,'inspect_archive',invoke)
    monkeypatch.setattr(sys,'argv',['console-read-models.py','inspect-recovery-archive','--wave-id','64'])
    assert runpy.run_path('scripts/console-read-models.py')['main']()==0
    assert json.loads(capsys.readouterr().out)['total_bytes']==123
