"""An exact, confirmed comparison request is not native capture or rollout."""
from contextlib import contextmanager
import runpy
import sys

import pytest
from app import main,console_read_models as rm,console_source_series_reference as comparison


@pytest.mark.parametrize('action',['compare-source-throughput','cancel-source-throughput-comparison','source-throughput-comparison-status'])
@pytest.mark.parametrize('options',[[],['--source-id','0'],['--source-id','1','--all'],
    ['--source-id','1','--project-id','2'],['--source-id','1','--max-report-bytes','10'],
    ['--source-id','1','--max-text-bytes','10'],['--source-id','1','--point-generation','a'*32]])
def test_scope_and_unrelated_budgets_are_rejected_before_writer(action,options,monkeypatch):
    monkeypatch.setattr(comparison,'configure',lambda *_a,**_k:pytest.fail('Invalid CLI started comparison'))
    monkeypatch.setattr(sys,'argv',['console-read-models.py',action,*options])
    with pytest.raises(SystemExit) as error:runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code==2


@pytest.mark.parametrize('cancel',[False,True])
def test_confirmed_request_only_calls_the_original_matrix_configuration(cancel,monkeypatch,capsys):
    sentinel=object();calls=[]
    monkeypatch.setattr(main,'engine',sentinel)
    def configure(engine,source,**options):
        assert engine is sentinel and source==34 and options==dict(cancel=cancel)
        calls.append(source);return dict(state='CANCELLED' if cancel else 'WORKING',promoted=False)
    monkeypatch.setattr(comparison,'configure',configure)
    action='cancel-source-throughput-comparison' if cancel else 'compare-source-throughput'
    monkeypatch.setattr(sys,'argv',['console-read-models.py',action,'--source-id','34','--confirm'])
    assert runpy.run_path('scripts/console-read-models.py')['main']()==0
    assert calls==[34] and '"promoted": false' in capsys.readouterr().out


def test_status_is_unconfirmed_readonly_metadata(monkeypatch,capsys):
    connection=object();current=object()
    class Engine:
        @contextmanager
        def connect(self):yield connection
    monkeypatch.setattr(main,'engine',Engine())
    monkeypatch.setattr(rm,'state',lambda conn:current if conn is connection else pytest.fail('Unexpected connection'))
    def status(conn,state,source):
        assert conn is connection and state is current and source==34
        return dict(state='NOT_REQUESTED',promoted=False)
    monkeypatch.setattr(comparison,'status',status)
    monkeypatch.setattr(comparison,'configure',lambda *_a,**_k:pytest.fail('Status called writer'))
    monkeypatch.setattr(sys,'argv',['console-read-models.py','source-throughput-comparison-status','--source-id','34'])
    assert runpy.run_path('scripts/console-read-models.py')['main']()==0
    assert 'NOT_REQUESTED' in capsys.readouterr().out


@pytest.mark.parametrize('action',['validate-panel','promote-panel','demote-panel'])
def test_throughput_rollout_cli_uses_exact_source_family_and_existing_confirmation_gate(action,monkeypatch,capsys):
    sentinel=object();calls=[]
    monkeypatch.setattr(main,'engine',sentinel)
    def configure(engine,family,scope,**options):
        assert engine is sentinel and family=='source-throughput' and scope==34
        assert options==dict(promote=action=='promote-panel',demote=action=='demote-panel')
        calls.append(scope);return dict(family=family,promoted=options['promote'])
    monkeypatch.setattr(rm.panels,'configure_reader',configure)
    monkeypatch.setattr(sys,'argv',['console-read-models.py',action,'--panel','source-throughput','--scope-id','34','--confirm'])
    assert runpy.run_path('scripts/console-read-models.py')['main']()==0
    assert calls==[34] and 'source-throughput' in capsys.readouterr().out
