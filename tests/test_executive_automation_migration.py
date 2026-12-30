"""Schema121 only seeds finite, disabled metadata; no inventory or cloud."""
import pytest
from sqlalchemy import event, select, text
from app import main, executive_automation_store as store, console_read_models as producer
from app.production_migrations import migrate, PRODUCTION_SCHEMA_VERSION, ProductionMigrationError
from test_executive_exports import service
from test_restored_transfer_priority import session


def test_revision121_is_additive_disabled_and_idempotent(service):
    migrate(service,main.Base.metadata)
    with service.begin() as c:
        store.metadata.drop_all(c)
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=121'))
        receipts=c.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')).all()
        current=producer.state(c)
    statements=[]
    def guard(_c,_cursor,sql,*_a):
        value=' '.join(sql.lower().split());statements.append(value)
        assert not any('from '+name+' ' in value for name in ('objects','sources','transfer_queue_items','console_read_contributions'))
    event.listen(service,'before_cursor_execute',guard)
    try:
        assert migrate(service,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(service,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(service,'before_cursor_execute',guard)
    with service.connect() as c:
        assert c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<121 ORDER BY version')).all()==receipts
        assert producer.state(c)==current
        cfg=store.current(c)
        assert not cfg['enabled'] and cfg['par_encrypted'] is None and cfg['registered_projects']==0
        assert c.execute(select(store.work)).first() is None
        assert c.execute(select(store.cycles)).first() is None
    from queue_migration_checks import later_console_maintenance
    assert not any(sql.startswith(('update console_','delete from console_'))
                   for sql in statements if not later_console_maintenance(sql))


def test_receipted121_partial_schema_is_rejected_without_repair(service):
    migrate(service,main.Base.metadata)
    with service.begin() as c:store.work.drop(c)
    statements=[]
    def capture(_c,_cursor,sql,*_a):statements.append(sql.strip().lower())
    event.listen(service,'before_cursor_execute',capture)
    try:
        with pytest.raises(ProductionMigrationError):migrate(service,main.Base.metadata)
    finally:event.remove(service,'before_cursor_execute',capture)
    assert not any(sql.startswith(('create ','alter ','insert ','update ','delete ')) for sql in statements)
