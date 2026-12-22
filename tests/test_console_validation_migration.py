"""Revision144 is explicit, additive and never invokes a credential probe."""
import pytest
from sqlalchemy import event,inspect,select,text

from app import main,console_validation_evidence as evidence
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION,ProductionMigrationError
from test_restored_transfer_priority import session


def test_revision144_preserves_receipts_and_refuses_lost_receipted_family(session,monkeypatch):
    engine=session.bind
    monkeypatch.setattr(main,'collect_oci_readiness',lambda **_kw:pytest.fail('Migration attempted cloud validation'))
    monkeypatch.setattr(main,'collect_oci_iam_preflight',lambda:pytest.fail('Migration attempted cloud validation'))
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as c:
        receipts=c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<=143 ORDER BY version')).all()
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=144'))
        evidence.results.drop(c);evidence.control.drop(c)
    statements=[]
    def guard(_c,_cursor,sql,*_args):
        sql=' '.join(sql.lower().split());statements.append(sql)
        assert not any('from '+name+' ' in sql or 'join '+name+' ' in sql for name in (
            'objects','sources','tasks','transfer_queue_items','console_read_contributions'))
    event.listen(engine,'before_cursor_execute',guard)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',guard)
    with engine.begin() as c:
        assert c.execute(select(evidence.results)).first() is None
        assert c.execute(select(evidence.control.c.records,evidence.control.c.total_bytes)).one()==(0,0)
        assert c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<=143 ORDER BY version')).all()==receipts
        evidence.results.drop(c)
    with pytest.raises(ProductionMigrationError,match='Validation evidence schema'):
        migrate(engine,main.Base.metadata)
    assert not inspect(engine).has_table(evidence.results.name)
