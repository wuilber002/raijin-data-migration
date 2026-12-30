"""Revision100 expands small controls only; canonical main history is frozen."""
from sqlalchemy import event,select,text

from app import main,console_read_models as rm,console_read_facts as facts
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
from test_production_main21_reference import main21,pricing_postgres


def test_upgrade99_adds_only_empty_pagination_cursors_and_wave_metadata_replay(main21):
    engine=main21
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        current=rm.state(connection);tenant=current['tenant_id']
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=100'))
        connection.execute(text('ALTER TABLE console_read_panel_bootstrap DROP COLUMN wave_cursor'))
        connection.execute(text('ALTER TABLE console_read_panel_bootstrap DROP COLUMN waves_done'))
        connection.execute(text('INSERT INTO console_read_panel_bootstrap '
            '(tenant_id,source_cursor,project_cursor,sources_done,projects_done) VALUES(:tenant,3,5,true,true)'),dict(tenant=tenant))
        rm._upsert(connection,facts.checkpoint,[dict(tenant_id=tenant,entity_type=kind,cursor_id=7,done=True)
            for kind in ('waves','sources')],('tenant_id','entity_type'),('cursor_id','done'))
        history=list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
        control=list(connection.execute(select(rm.control)))
    statements=[]
    def observe(_c,_cur,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',observe)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<100 ORDER BY version')))==history
        assert list(connection.execute(select(rm.control)))==control
        bootstrap=connection.execute(select(facts.panel_bootstrap)).mappings().one()
        assert bootstrap['source_cursor']==3 and bootstrap['project_cursor']==5
        assert bootstrap['sources_done'] and bootstrap['projects_done']
        assert bootstrap['wave_cursor']==0 and not bootstrap['waves_done']
        records={row.entity_type:(row.cursor_id,row.done) for row in connection.execute(select(facts.checkpoint))}
        assert records['waves']==(0,False) and records['sources']==(7,True)
        assert list(connection.execute(select(facts.panel_jobs)))==[]
        assert list(connection.execute(select(rm.routes)))==[]
    assert not any(sql.startswith(('select ','update ','delete ','insert ')) and any(marker in sql for marker in (
        ' from objects',' into objects','update objects',' from transfer_queue_items',' from waves','update waves',
        ' from sources','update sources')) for sql in statements)
