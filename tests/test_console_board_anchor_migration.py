"""Board anchors are additive metadata, never a capture or route approval."""
import pytest
from sqlalchemy import create_engine, event, inspect, select, text
from sqlalchemy.orm import Session

from app import main, console_flight_board_epoch as board, console_read_models as rm
from app.production_migrations import (PRODUCTION_SCHEMA_VERSION, ProductionMigrationError,
                                       MIGRATION_DESCRIPTIONS, migration_checksum, migrate)
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_upgrade_from_144_preserves_timing_control_and_revision_receipt(request, backend):
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with Session(engine) as session:
        settings = main.runtime_settings(session)
        settings.raiju_transfer_timing_enabled = True
        session.commit()
    with engine.begin() as connection:
        board.anchor_metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=145'))
        before = connection.execute(text('SELECT description, checksum FROM raijin_schema_revisions WHERE version=129')).one()
        assert before == (MIGRATION_DESCRIPTIONS[129], migration_checksum(129, MIGRATION_DESCRIPTIONS[129]))
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        assert connection.scalar(text('SELECT raiju_transfer_timing_enabled FROM runtime_settings WHERE id=1'))
        assert connection.execute(text('SELECT description, checksum FROM raijin_schema_revisions WHERE version=129')).one() == before
        assert board.preflight_anchor_storage(connection, mandatory=True)
    if backend == 'sqlite': engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_anchor_migration_is_empty_additive_and_never_scans_inventory(request, backend):
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        board.anchor_metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=145'))
        before = list(connection.execute(select(rm.routes)))
    statements = []
    def record(_c, _cursor, sql, *_args): statements.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    assert not any('from objects' in sql or 'join objects' in sql for sql in statements)
    with engine.connect() as connection:
        assert board.preflight_anchor_storage(connection, mandatory=True)
        assert not connection.execute(select(board.anchors)).first()
        assert list(connection.execute(select(rm.routes))) == before
        if backend == 'postgres':
            assert not connection.scalar(text("SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='objects'::regclass AND tgname='console_board_object_epoch_v1' AND NOT tgisinternal)"))
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    if backend == 'sqlite': engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
@pytest.mark.parametrize('damage', ['missing', 'extra'])
def test_recorded_anchor_schema_rejects_missing_or_unknown_columns(request, backend, damage):
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, main.Base.metadata)
    with engine.begin() as connection:
        if damage == 'missing': board.anchor_metadata.drop_all(connection)
        else: connection.execute(text('ALTER TABLE console_board_closure_anchors ADD COLUMN future_field INTEGER'))
    with pytest.raises(ProductionMigrationError, match='Board anchor schema'):
        migrate(engine, main.Base.metadata)
    with engine.connect() as connection:
        if damage == 'missing': assert not inspect(connection).has_table(board.anchors.name)
        else: assert 'future_field' in {column['name'] for column in inspect(connection).get_columns(board.anchors.name)}
    if backend == 'sqlite': engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_upgrade_preserves_preexisting_unknown_anchor_schema(request, backend):
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, main.Base.metadata)
    with engine.begin() as connection:
        board.anchor_metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=145'))
        connection.execute(text('CREATE TABLE console_board_closure_anchors (future_field INTEGER)'))
    with pytest.raises(ProductionMigrationError, match='Board anchor schema'):
        migrate(engine, main.Base.metadata)
    with engine.connect() as connection:
        assert [column['name'] for column in inspect(connection).get_columns(board.anchors.name)] == ['future_field']
        assert connection.scalar(text('SELECT max(version) FROM raijin_schema_revisions')) == 144
    if backend == 'sqlite': engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_upgrade_preserves_existing_compatible_anchor_rows(request, backend):
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, main.Base.metadata)
    row = dict(source_id=1, execution_id='a' * 32, protocol=99, candidate_json='{}')
    with engine.begin() as connection:
        connection.execute(board.anchors.insert().values(**row))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=145'))
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        assert dict(connection.execute(select(board.anchors)).one()._mapping) == row
    if backend == 'sqlite': engine.dispose()
