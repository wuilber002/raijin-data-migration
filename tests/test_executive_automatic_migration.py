"""Revision120 is policy only; enrollment is a separate runtime action."""
import pytest
from sqlalchemy import event, select, text
from app import main, executive_export_policy as policy, console_read_models as producer
from app import executive_automation_store
from app.production_migrations import migrate, PRODUCTION_SCHEMA_VERSION, ProductionMigrationError
from test_executive_exports import service
from test_restored_transfer_priority import session


def test_revision120_is_additive_without_activation(service):
    migrate(service, main.Base.metadata)
    with service.begin() as c:
        policy.metadata.drop_all(c)
        executive_automation_store.metadata.drop_all(c)
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=120'))
        receipts = c.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')).all()
        current = producer.state(c)
        routes = c.execute(select(producer.routes)).all()
        checkpoints = c.execute(select(producer.bootstrap)).all()
    statements=[]
    def guard(_c, _cursor, sql, *_args):
        sql=' '.join(sql.lower().split()); statements.append(sql)
        assert not any('from '+name+' ' in sql for name in ('objects','sources','transfer_queue_items','console_read_contributions'))
    event.listen(service, 'before_cursor_execute', guard)
    try:
        assert migrate(service, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(service, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(service, 'before_cursor_execute', guard)
    with service.connect() as c:
        assert producer.state(c) == current and c.execute(select(producer.routes)).all() == routes
        assert c.execute(select(producer.bootstrap)).all() == checkpoints
        assert c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<120 ORDER BY version')).all() == receipts
        assert policy.get(c)['minimum_age_minutes'] == 120 and policy.get(c)['automatic_summaries'] is True
    assert not any(sql.startswith(('update console_read_', 'delete from console_read_')) for sql in statements)


def test_receipted120_missing_policy_is_rejected_without_repair(service):
    migrate(service, main.Base.metadata)
    with service.begin() as c:
        policy.metadata.drop_all(c)
    statements=[]
    def trace(_c,_cursor,sql,*_args): statements.append(sql.strip().lower())
    event.listen(service,'before_cursor_execute',trace)
    try:
        with pytest.raises(ProductionMigrationError):
            migrate(service, main.Base.metadata)
    finally:
        event.remove(service,'before_cursor_execute',trace)
    assert not any(sql.startswith(('create ','alter ','insert ','update ','delete ')) for sql in statements)
