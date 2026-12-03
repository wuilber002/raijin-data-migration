"""Batch namespace installation and bounded GC, with capture still disabled."""

import json

import pytest
from sqlalchemy import func, insert, select, update

from app import console_batch_recovery as recovery, console_batch_reasons as reasons
from app import console_generation_cleanup as cleanup, console_generation_rebuild as rebuild
from app import console_read_models as rm, restore_diagnostics as kernel
from app import console_batch_activation as activation
from test_console_generation_rebuild import db
from test_console_generation_cleanup import finish
from test_console_read_models import engine
from test_console_read_models_postgres import postgres


def seed(connection, tenant, count=7):
    stamp = rm.now()
    reason = kernel.reason_identity(['AccessDenied', 403, 'denied'])
    connection.execute(insert(recovery.references), [dict(tenant_id=tenant, result_id=i,
        attempt_id=i, wave_id=1, source_id=1, object_id=i, reason_id=reason) for i in range(1, count+1)])
    connection.execute(insert(recovery.jobs), [dict(tenant_id=tenant, owner_type='attempt', owner_id=i,
        requested_version=1, processing_version=1, phase='domain', cursor_id=0,
        queued_at=stamp, last_served_at=stamp) for i in range(1, count+1)])
    connection.execute(insert(recovery.bootstrap), dict(tenant_id=tenant, source_cursor=0,
        cursor_id=0, enumerated=False))
    connection.execute(insert(reasons.groups), [dict(tenant_id=tenant, attempt_id=i, reason_id=reason,
        policy_version=kernel.VERSION, code='AccessDenied', http_status=403, message='denied',
        count=1, sort_count=-1, first_result_id=i, samples_json=json.dumps(['sample'])) for i in range(1, count+1)])
    connection.execute(insert(rm.cells), [dict(tenant_id=tenant, scope_type='batch-attempt',scope_id=i,
        dimension='counts', metrics_json='{"objects":1,"unexpected_failed":1}') for i in range(1,count+1)])


def test_cancelled_candidate_cleans_all_batch_tables_in_pages_and_preserves_active(db):
    requested = rebuild.request(db)
    with db.begin() as connection:
        active, target = requested['active_tenant'], requested['candidate_tenant']
        seed(connection, active)
        seed(connection, target)
        activation._record(connection, rm.state(connection), False)
        physical = dict(activation.state(connection))
    cleanup.cancel(db, requested['execution_id'])
    finish(db, through_worker=False, limit=2)
    with db.connect() as connection:
        for table in (*recovery.metadata.tables.values(), reasons.groups):
            assert connection.execute(select(table).where(table.c.tenant_id == target).limit(1)).first() is None
            assert connection.execute(select(table).where(table.c.tenant_id == active).limit(1)).first() is not None
        assert rm.state(connection)['tenant_id'] == active
        assert rebuild.current(connection)['state'] == 'CANCELLED'
        assert dict(activation.state(connection)) == physical
        assert connection.execute(select(rm.cells).where(rm.cells.c.tenant_id == target,
            rm.cells.c.scope_type == 'batch-attempt')).first() is None
        assert connection.execute(select(rm.cells).where(rm.cells.c.tenant_id == active,
            rm.cells.c.scope_type == 'batch-attempt')).first() is not None


def test_batch_gc_page_and_checkpoint_rollback_together(db):
    requested = rebuild.request(db)
    target = requested['candidate_tenant']
    with db.begin() as connection:
        seed(connection, target)
    cleanup.cancel(db, requested['execution_id'])
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(
            table_index=cleanup.TABLES.index(recovery.references.name), cursor_json='[]'))
        previous = dict(connection.execute(select(cleanup.checkpoints)).mappings().one())
    with pytest.raises(RuntimeError, match='crash'):
        with db.begin() as connection:
            assert rm._lock(connection)
            assert cleanup.advance(connection, rm.state(connection), rebuild.current(connection), 2) == 2
            assert connection.scalar(select(func.count()).select_from(recovery.references).where(
                recovery.references.c.tenant_id == target)) == 5
            raise RuntimeError('crash')
    with db.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(recovery.references).where(
            recovery.references.c.tenant_id == target)) == 7
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one()) == previous


@pytest.mark.parametrize('phase,cursor,state,upgrade', [
    ('table', '["wave",7]', 'WORKING', True), ('pins', '[7]', 'WORKING', True),
    ('proof', '["source",7]', 'WORKING', True), ('summary', '[]', 'WORKING', True),
    ('private', '[]', 'WORKING', True), ('summary', '[7]', 'WORKING', False),
    ('private', '[7]', 'WORKING', False), ('after', '[]', 'WORKING', False),
    ('negative', '[]', 'WORKING', False), ('table', '[]', 'DONE', False),
    ('table', '[]', 'FUTURE', False), ('table', '[]', 'PENDING', True),
])
def test_v49_translates_only_known_unfinished_v9_cursors(db, monkeypatch, phase, cursor, state, upgrade):
    assert cleanup.V9_TABLE_CONTRACT == '199596a0d2548429d30a264965e081f6ba214483553f961c3519cedb184104b7'
    assert cleanup.NAMESPACE_TABLES_V10[:len(cleanup.NAMESPACE_TABLES_V9)] == cleanup.NAMESPACE_TABLES_V9
    requested = rebuild.request(db)
    cleanup.cancel(db, requested['execution_id'])
    count = len(cleanup.NAMESPACE_TABLES_V9)
    index = dict(table=0, pins=count, proof=count+1, summary=count+2,
                 private=count+3, after=count+4, negative=-1)[phase]
    with db.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(table_index=index, cursor_json=cursor,
            state=state, table_contract=cleanup.V9_TABLE_CONTRACT))
        # A historical upgrade targets precisely V10 even after a future
        # policy replaces the default allowlist; never redefine V9 in place.
        monkeypatch.setattr(cleanup, 'TABLE_CONTRACT', 'future-policy')
        cleanup.migrate_v9_checkpoints(connection)
        row = dict(connection.execute(select(cleanup.checkpoints)).mappings().one())
        assert row['table_contract'] == (cleanup.V10_TABLE_CONTRACT if upgrade else cleanup.V9_TABLE_CONTRACT)
        assert row['table_index'] == index+(4 if upgrade and index >= count else 0)
        assert row['cursor_json'] == cursor
        cleanup.migrate_v9_checkpoints(connection)
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one()) == row
