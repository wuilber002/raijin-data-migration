"""Source report comparison has explicit source-bound, finite admission."""
import runpy
import sys

import pytest

from app import main,console_read_models as rm


@pytest.mark.parametrize('action',['validate-panel','promote-panel'])
def test_source_report_dispatch_keeps_resource_admission(action,monkeypatch,capsys):
    calls=[]
    def configure(engine,family,identity,**options):
        calls.append((engine,family,identity,options))
        return dict(matches=True,promoted=options['promote'])
    monkeypatch.setattr(rm.panels,'configure_reader',configure)
    monkeypatch.setattr(sys,'argv',['console-read-models.py',action,'--panel','source-report','--scope-id','17',
        '--confirm','--max-report-bytes',str(128*1024**2),'--report-budget-seconds','120'])
    assert runpy.run_path('scripts/console-read-models.py')['main']()==0
    assert calls==[(main.engine,'source-report',17,dict(promote=action=='promote-panel',demote=False,
        max_report_bytes=128*1024**2,report_budget_seconds=120.))]
    assert 'true' in capsys.readouterr().out.lower()


@pytest.mark.parametrize('extra',[
    ['--max-report-bytes','1'],['--max-report-bytes',str(2**31+1)],
    ['--report-budget-seconds','nan'],['--report-budget-seconds','inf'],
    ['--report-budget-seconds','121'],['--report-budget-seconds','0'],
])
def test_source_report_invalid_admission_never_calls_producer(extra,monkeypatch):
    def forbidden(*_a,**_k):pytest.fail('Invalid CLI admission reached a producer')
    monkeypatch.setattr(rm.panels,'configure_reader',forbidden)
    monkeypatch.setattr(sys,'argv',['console-read-models.py','promote-panel','--panel','source-report',
        '--scope-id','17','--confirm',*extra])
    with pytest.raises(SystemExit) as error:runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code==2


def test_source_report_no_confirmation_cannot_compare_or_promote(monkeypatch):
    def forbidden(*_a,**_k):pytest.fail('Unconfirmed CLI request reached comparison')
    monkeypatch.setattr(rm.panels,'configure_reader',forbidden)
    monkeypatch.setattr(sys,'argv',['console-read-models.py','promote-panel','--panel','source-report','--scope-id','17'])
    with pytest.raises(SystemExit) as error:runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code==2
