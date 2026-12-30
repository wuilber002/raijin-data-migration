"""Source comparison upgrade preserves history, readers and persisted GC cursors."""
import pytest
from sqlalchemy import create_engine,event,select,text

from app import main,console_read_models as rm,console_source_generation as comparison
from app import console_generation_cleanup as gc,console_generation_validation as validation
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_source_completion_retention import row


@pytest.mark.parametrize('backend',['sqlite','postgres'])
@pytest.mark.parametrize('current_policy',[1,999])
def test_v84_only_installs_derived_tracking_and_reseeds_current_known_validation(backend,current_policy,request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    execution='a'*32
    with engine.begin() as connection:
        comparison.metadata.drop_all(connection)
        comparison.tracking_metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=86'))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        before={table.name:list(connection.execute(select(table))) for table in (rm.control,rm.routes,rm.changes)}
        connection.execute(rm.generation_rebuild.jobs.insert().values(**row(rm.generation_rebuild.jobs,id=1,
            execution_id=execution,active_tenant='active',candidate_tenant='candidate',active_generation='b'*32,state='READY')))
        for identity,policy in [(execution,current_policy),('c'*32,1),('d'*32,999)]:
            connection.execute(validation.control.insert().values(**row(validation.control,execution_id=identity,
                state='READY',seed_phase='DONE',cursor_scope='old',cursor_id=99,policy_version=policy)))
        for identity,state in [('known','WORKING'),('done','DONE')]:
            connection.execute(gc.checkpoints.insert().values(execution_id=identity,namespace='old',purpose='RETIRED',state=state,
                table_index=len(gc.NAMESPACE_TABLES_V35)+3,cursor_json='[1,"a",2,"objects",19]',
                table_contract=gc.V35_TABLE_CONTRACT,not_before=rm.now(),created_at=rm.now(),updated_at=rm.now()))
    statements=[]
    def record(_c,_cu,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',record)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<86 ORDER BY version')))==history
        for table in (rm.control,rm.routes,rm.changes):assert list(connection.execute(select(table)))==before[table.name]
        assert connection.execute(select(comparison.pairs)).first() is None
        assert connection.execute(select(comparison.heads)).first() is None
        checks={item['execution_id']:item for item in connection.execute(select(validation.control)).mappings()}
        if current_policy==1:
            # v105 follows the v86 source-watch reseed with a full policy reset.
            assert checks[execution]['policy_version']==validation.POLICY_VERSION
            assert checks[execution]['seed_phase']=='SNAPSHOTS' and checks[execution]['cursor_id']==0
            assert checks[execution]['state']=='SEEDING'
        else:
            assert checks[execution]['seed_phase']=='DONE' and checks[execution]['cursor_id']==99
            assert checks[execution]['state']=='READY'
        assert checks['c'*32]['seed_phase']=='DONE' and checks['d'*32]['seed_phase']=='DONE'
        assert connection.scalar(select(rm.generation_rebuild.jobs.c.state))==('VALIDATING' if current_policy==1 else 'READY')
        points={item['execution_id']:item for item in connection.execute(select(gc.checkpoints)).mappings()}
        assert points['known']['table_contract']==gc.TABLE_CONTRACT
        assert points['known']['table_index']==len(gc.TABLES)+3
        assert points['known']['cursor_json']=='[1,"a",2,"objects",19]'
        assert points['done']['table_contract']==gc.V35_TABLE_CONTRACT
    assert not any(' from '+name+' ' in sql for sql in statements for name in ('objects','sources','transfer_queue_items','transfer_lane_segments'))
    assert not any(sql.startswith('create trigger ') and any(' on '+name+' ' in sql for name in ('objects','sources','transfer_queue_items')) for sql in statements)
    if backend=='sqlite':engine.dispose()
