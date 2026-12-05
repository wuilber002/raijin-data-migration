"""Private series administration is explicit, exact-source and never rollout."""
import runpy
import sys
from contextlib import contextmanager

import pytest
from app import main,console_source_series_driver as driver
from app import console_read_models as rm


@pytest.mark.parametrize('action',['watch-source-throughput','unwatch-source-throughput','source-throughput-status'])
@pytest.mark.parametrize('options',[[],['--source-id','0'],['--source-id','1','--all'],
    ['--source-id','1','--project-id','2'],['--source-id','1','--max-text-bytes','10'],
    ['--source-id','1','--point-generation','a'*32]])
def test_invalid_scope_is_rejected_before_any_series_writer(action,options,monkeypatch):
    monkeypatch.setattr(driver,'configure',lambda *_a,**_kw:pytest.fail('Invalid CLI called writer'))
    monkeypatch.setattr(sys,'argv',['console-read-models.py',action,*options])
    with pytest.raises(SystemExit) as error:runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code==2


@pytest.mark.parametrize('action,enabled',[('watch-source-throughput',True),('unwatch-source-throughput',False)])
def test_confirmed_cli_only_configures_private_source_producer(action,enabled,monkeypatch,capsys):
    sentinel=object();calls=[]
    monkeypatch.setattr(main,'engine',sentinel)
    def configure(engine,source,*,enable):
        assert engine is sentinel and source==34 and enable is enabled
        calls.append(source);return dict(readers_enabled=False,state='DIRTY' if enable else 'DISABLED')
    monkeypatch.setattr(driver,'configure',configure)
    monkeypatch.setattr(sys,'argv',['console-read-models.py',action,'--source-id','34','--confirm'])
    assert runpy.run_path('scripts/console-read-models.py')['main']()==0
    assert calls==[34] and '"readers_enabled": false' in capsys.readouterr().out


def test_status_cli_needs_no_confirmation_and_calls_only_metadata_reader(monkeypatch,capsys):
    connection=object();current=object();calls=[]
    class Engine:
        @contextmanager
        def connect(self):yield connection
    monkeypatch.setattr(main,'engine',Engine())
    monkeypatch.setattr(rm,'state',lambda value:current if value is connection else pytest.fail('Unexpected connection'))
    def status(conn,state,source):
        assert conn is connection and state is current and source==34
        calls.append(source);return dict(state='NOT_CONFIGURED',readers_enabled=False)
    monkeypatch.setattr(driver,'status',status)
    monkeypatch.setattr(driver,'configure',lambda *_a,**_kw:pytest.fail('Status started work'))
    monkeypatch.setattr(sys,'argv',['console-read-models.py','source-throughput-status','--source-id','34'])
    assert runpy.run_path('scripts/console-read-models.py')['main']()==0
    assert calls==[34] and 'NOT_CONFIGURED' in capsys.readouterr().out
