"""Host policy administration is explicit, bounded and never a domain action."""
from dataclasses import asdict
import json
from pathlib import Path
import runpy
from types import SimpleNamespace

import pytest
from sqlalchemy import event,select,text,update

from app import console_export_admin as admin,console_export_resources as resources
from app import console_export_runtime as runtime,console_export_store as files,console_export_jobs as jobs
from app import console_export_inputs as inputs,console_export_report_integrity as integrity
from app import console_export_lifecycle as lifecycle,console_read_models as rm,maintenance
from app.production_migrations import PRODUCTION_SCHEMA_VERSION
from test_console_export_report_snapshot import captured,native,pricing_postgres

SCRIPT=Path(__file__).resolve().parents[1]/'scripts'/'console-export-admin.py'


@pytest.fixture
def installation(captured,tmp_path,monkeypatch):
    for module in (jobs,resources,lifecycle,maintenance):module.metadata.create_all(captured.engine)
    store=files.Store(tmp_path/'admin-exports');store.initialize();store.bind_identity('e'*32)
    config=runtime.Config(store,'a'*64,'d'*32,'e'*32)
    monkeypatch.setattr(runtime,'configured',lambda:config)
    with captured.engine.begin() as connection:
        inputs.install(connection);assert integrity.install(connection)
        maintenance.locked_control(connection)
        connection.execute(text('CREATE TABLE raijin_schema_revisions(version INTEGER PRIMARY KEY)'))
        connection.execute(text('INSERT INTO raijin_schema_revisions(version) VALUES(:version)'),dict(version=PRODUCTION_SCHEMA_VERSION))
    return SimpleNamespace(engine=captured.engine,backend=captured.backend,store=store,config=config)


def test_status_is_read_only_without_initialization_jobs_domain_or_mutation(installation,monkeypatch):
    def forbidden(*_a,**_k):pytest.fail('Status tried to initialize or mutate export state')
    for name in ('initialize','create_job','write_part'):monkeypatch.setattr(files.Store,name,forbidden)
    monkeypatch.setattr(resources,'configure',forbidden)
    statements=[]
    def observe(_c,_cur,sql,*_a):statements.append(' '.join(sql.upper().split()))
    event.listen(installation.engine,'before_cursor_execute',observe)
    try:result=admin.status(installation.engine)
    finally:event.remove(installation.engine,'before_cursor_execute',observe)
    assert result['state']=='UNCONFIGURED' and not result['enabled']
    assert result['readiness']['storage']=='VERIFIED' and result['readiness']['guards']
    assert not any(sql.startswith(('INSERT ','UPDATE ','DELETE ','CREATE ','ALTER ')) for sql in statements)
    assert not any(token in sql for sql in statements for token in ('FROM OBJECTS','FROM WAVES','FROM SOURCES','FROM TASKS'))


def test_configure_defaults_disabled_then_explicit_enable_and_policy_update(installation):
    first=admin.change(installation.engine,'configure',overrides={'global_jobs':8,'owner_jobs':2},expected_revision=0)
    assert not first['enabled'] and first['reserved']['jobs']==0
    enabled=admin.change(installation.engine,'enable',expected_revision=first['revision'])
    assert enabled['enabled'] and admin.status(installation.engine)['readiness']['accepting']
    configured=admin.change(installation.engine,'configure',overrides={'retry_seconds':7})
    assert configured['enabled'] and configured['policy']['global_jobs']==8 and configured['policy']['retry_seconds']==7
    with installation.engine.connect() as connection:
        assert list(connection.execute(select(jobs.jobs)))==[]
        assert list(connection.execute(select(maintenance.operations)))==[]


def test_invalid_or_stale_policy_changes_roll_back_without_resetting_counters(installation):
    first=admin.change(installation.engine,'configure')
    with pytest.raises(jobs.Unavailable,match='REVISION_CHANGED'):
        admin.change(installation.engine,'enable',expected_revision=first['revision']+1)
    with pytest.raises(jobs.Unavailable,match='POLICY_INVALID'):
        admin.change(installation.engine,'configure',overrides={'owner_jobs':100})
    with installation.engine.connect() as connection:
        row=resources.state(connection)
        assert row['revision']==first['revision'] and not row['enabled'] and row['reserved_jobs']==0


def test_disable_does_not_need_mount_key_or_release_retained_quota(installation,monkeypatch):
    admin.change(installation.engine,'configure');admin.change(installation.engine,'enable')
    with installation.engine.begin() as connection:
        # A consistent reserved resource sample; not an administrative release.
        connection.execute(resources.control.update().values(reserved_jobs=1,output_bytes=1000,input_bytes=2000))
    monkeypatch.setattr(runtime,'configured',lambda:None)
    result=admin.change(installation.engine,'disable')
    assert not result['enabled'] and result['reserved']==dict(jobs=1,output_bytes=1000,input_bytes=2000)
    assert admin.status(installation.engine)['readiness']['storage']=='UNAVAILABLE'


def test_enable_rejects_unready_root_or_too_small_input_share(installation):
    admin.change(installation.engine,'configure')
    with installation.engine.begin() as connection:connection.execute(rm.control.update().values(state='BUILDING',baseline_complete=False))
    with pytest.raises(jobs.Unavailable,match='ROOT_NOT_READY'):admin.change(installation.engine,'enable')
    with installation.engine.begin() as connection:connection.execute(rm.control.update().values(state='SHADOW',baseline_complete=True))
    admin.change(installation.engine,'configure',overrides={'owner_input_bytes':1})
    with pytest.raises(jobs.Unavailable,match='INPUT_SHARE_TOO_SMALL'):admin.change(installation.engine,'enable')


def test_maintenance_blocks_changes_but_status_remains_read_only(installation):
    admin.change(installation.engine,'configure');admin.change(installation.engine,'enable')
    with installation.engine.begin() as connection:connection.execute(maintenance.control.update().values(active=True,state='QUIESCENT'))
    assert not admin.status(installation.engine)['readiness']['accepting']
    with pytest.raises(jobs.Unavailable,match='MAINTENANCE_ACTIVE'):admin.change(installation.engine,'configure')
    with installation.engine.connect() as connection:
        assert resources.state(connection)['enabled']
        assert list(connection.execute(select(maintenance.operations)))==[]


def test_cli_confirmation_units_validation_and_json_have_no_credentials(installation,capsys):
    cli=runpy.run_path(str(SCRIPT))['main']
    with pytest.raises(SystemExit):cli(['enable'],engine=installation.engine)
    assert cli(['configure','--confirm','--owner-input-bytes','64MiB'],engine=installation.engine)==0
    output=capsys.readouterr()
    result=json.loads(output.out)
    assert result['policy']['owner_input_bytes']==64*1024**2 and not result['enabled']
    assert installation.config.signing_key not in output.out
    with pytest.raises(SystemExit):cli(['status','--global-jobs','4'],engine=installation.engine)
    with pytest.raises(SystemExit):cli(['configure','--confirm','--global-output-bytes','1.5GiB'],engine=installation.engine)
    assert cli(['enable','--confirm'],engine=installation.engine)==0


def test_missing_schema_status_is_safe_and_does_not_create_barrier(installation):
    with installation.engine.begin() as connection:connection.execute(text('DELETE FROM raijin_schema_revisions'))
    assert admin.status(installation.engine)['state']=='SCHEMA_REQUIRED'
    with pytest.raises(jobs.Unavailable,match='SCHEMA_REQUIRED'):admin.change(installation.engine,'configure')
    with installation.engine.connect() as connection:assert resources.state(connection) is None


def test_future_resource_control_is_preserved_not_reconfigured(installation):
    admin.change(installation.engine,'configure')
    with installation.engine.begin() as connection:
        connection.execute(resources.control.update().values(protocol=999))
        before=list(connection.execute(select(resources.control)))
    with pytest.raises(jobs.Unavailable,match='CONTROL_INCOMPATIBLE'):
        admin.change(installation.engine,'disable')
    with installation.engine.connect() as connection:
        assert list(connection.execute(select(resources.control)))==before
        assert list(connection.execute(select(maintenance.operations)))==[]


def test_root_lock_contention_is_bounded_and_cleans_admission_registry(installation):
    if installation.backend!='postgresql':pytest.skip('PostgreSQL exercises actual advisory-lock contention')
    with installation.engine.begin() as first:
        assert rm._lock(first)
        with pytest.raises(jobs.Unavailable,match='ROOT_BUSY'):
            admin.change(installation.engine,'configure')
    with installation.engine.connect() as connection:
        assert resources.state(connection) is None
        assert list(connection.execute(select(maintenance.operations)))==[]


def test_help_never_imports_application_engine_or_touches_database(monkeypatch,capsys):
    import builtins
    original=builtins.__import__
    def check(name,*args,**kwargs):
        if name=='app.main':pytest.fail('Help tried to load the application engine')
        return original(name,*args,**kwargs)
    monkeypatch.setattr(builtins,'__import__',check)
    cli=runpy.run_path(str(SCRIPT))['main']
    with pytest.raises(SystemExit) as result:cli(['--help'])
    assert result.value.code==0 and '--expected-revision' in capsys.readouterr().out
