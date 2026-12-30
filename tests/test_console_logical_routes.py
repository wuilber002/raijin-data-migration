"""Administrative rollout flags survive physical generation replacement."""

import pytest
from sqlalchemy import MetaData, delete, event, select, text, update

from app import console_read_models as rm, console_read_panels as panels
from app import console_generation_context as context
from test_console_generation_rebuild import db
from test_console_read_models import engine, settle
from test_console_read_models_postgres import postgres
from test_console_read_models_integration import fixture
from test_console_generation_context import prepare_candidate


def switch_fixture(db):
    """Synthetic swap for flag contracts, not a production cutover command."""
    with db.connect() as connection:
        canonical = rm.state(connection)['capture_tenant_id']
    tenant = prepare_candidate(db)
    with context.candidate():
        settle(db)
    with db.begin() as connection:
        private = dict(connection.execute(select(rm.control).where(rm.control.c.id == 2)).mappings().one())
        connection.execute(update(rm.control).where(rm.control.c.id == 1)
            .values(**{key: value for key, value in private.items() if key != 'id'}))
        connection.execute(delete(rm.control).where(rm.control.c.id == 2))
        rm.transfer_evidence.prepare(connection, rm.state(connection))
    settle(db)
    return canonical, tenant


def flag(connection, owner, family, identity, enabled):
    connection.execute(rm.routes.insert().values(tenant_id=owner, route=family, scope_id=identity,
        enabled=enabled, verified_version=0, verified_at=rm.now()))


def test_existing_flags_and_explicit_rollback_survive_switch_and_reinstall(db):
    with db.begin() as connection:
        owner = rm.route_owner(rm.state(connection))
        flag(connection, owner, 'waves', 0, True)
        flag(connection, owner, 'waves', 1, False)
        flag(connection, owner, 'waves', 2, True)
        flag(connection, owner, 'executive', 1, True)
    canonical, physical = switch_fixture(db)
    with db.connect() as connection:
        assert canonical != physical
        assert rm.route_enabled(connection, 'waves', 2, fallback_global=True)
        assert not rm.route_enabled(connection, 'waves', 1, fallback_global=True)
        assert rm.route_enabled(connection, 'executive', 1)
        assert len(rm.status_report(connection)['readers']) == 4
    rm.demote_executive(db, 1)
    panels.configure_reader(db, 'waves', 2, demote=True)
    with db.begin() as connection:
        rm.install(connection)
    with db.connect() as connection:
        assert not rm.route_enabled(connection, 'executive', 1)
        assert not rm.route_enabled(connection, 'waves', 2, fallback_global=True)
        assert connection.execute(select(rm.routes).where(rm.routes.c.tenant_id == physical)).first() is None
        assert len(list(connection.execute(select(rm.routes).where(rm.routes.c.tenant_id == canonical)))) == 4


def test_new_promotions_after_switch_write_the_logical_owner(fixture):
    db, _factory, project, source = fixture
    canonical, physical = switch_fixture(db)
    assert rm.promote_executive(db, project)['matches']
    assert panels.configure_reader(db, 'waves', source, promote=True)['matches']
    with db.connect() as connection:
        assert rm.route_enabled(connection, 'executive', project)
        assert rm.route_enabled(connection, 'waves', source)
        assert len(list(connection.execute(select(rm.routes).where(rm.routes.c.tenant_id == canonical)))) == 2
        assert connection.execute(select(rm.routes).where(rm.routes.c.tenant_id == physical)).first() is None


def test_v37_normalizes_old_effective_flags_once_without_domain_reads(db):
    from app.production_migrations import MIGRATION_DESCRIPTIONS, PRODUCTION_SCHEMA_VERSION, migration_checksum, migrate
    canonical, physical = switch_fixture(db)
    with db.begin() as connection:
        # The synthetic switch used today's producer; v38 predates v148.
        rm.flight_live_inputs.metadata.drop_all(connection)
        flag(connection, canonical, 'waves', 0, False)
        flag(connection, canonical, 'waves', 3, False)  # Stale, ignored by the old physical reader.
        flag(connection, physical, 'waves', 0, True)
        flag(connection, physical, 'waves', 1, False)
        flag(connection, physical, 'executive', 2, True)
        connection.execute(text('CREATE TABLE raijin_schema_revisions(version INTEGER PRIMARY KEY, '
            'description TEXT NOT NULL, checksum VARCHAR(64), applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)'))
        for revision in range(1, 39):
            connection.execute(text('INSERT INTO raijin_schema_revisions(version,description,checksum) VALUES(:v,:d,:c)'),
                dict(v=revision, d=MIGRATION_DESCRIPTIONS[revision], c=migration_checksum(revision, MIGRATION_DESCRIPTIONS[revision])))
    statements = []
    def record(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(db, 'before_cursor_execute', record)
    try:
        assert migrate(db, MetaData()) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(db, 'before_cursor_execute', record)
    assert not any(' from objects' in sql or ' from transfer_queue_items' in sql for sql in statements)
    with db.begin() as connection:
        assert rm.route_enabled(connection, 'waves', 3, fallback_global=True)
        assert not rm.route_enabled(connection, 'waves', 1, fallback_global=True)
        assert rm.route_enabled(connection, 'executive', 2)
        assert len(list(connection.execute(select(rm.routes).where(rm.routes.c.tenant_id == canonical)))) == 3
        # Simulate leftover obsolete rows changing. The one-time migration may
        # never overwrite the now-authoritative logical namespace on reinstall.
        connection.execute(update(rm.routes).where(rm.routes.c.tenant_id == physical).values(enabled=False))
    assert migrate(db, MetaData()) == PRODUCTION_SCHEMA_VERSION
    with db.connect() as connection:
        assert rm.route_enabled(connection, 'waves', 3, fallback_global=True)


def test_route_getters_are_read_only_and_private_context_cannot_normalize(db):
    switch_fixture(db)
    statements = []
    def record(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(db, 'before_cursor_execute', record)
    try:
        with db.connect() as connection:
            rm.route_enabled(connection, 'waves', 1, fallback_global=True)
    finally:
        event.remove(db, 'before_cursor_execute', record)
    assert not any(sql.lstrip().startswith(('insert ', 'update ', 'delete ')) for sql in statements)
    with db.begin() as connection, context.candidate(), pytest.raises(ValueError, match='active projection context'):
        rm._migrate_route_owner_v37(connection)
