"""Supplemental board hooks must not make old source coverage a proof."""
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app import console_flight_board_epoch as board, console_source_raw_epochs as raw
from test_console_source_raw_epochs import model, admitted, stamp
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('field', board.FIELDS)
def test_explicit_hook_notifies_original_mutations_but_never_claims_coverage(model, field):
    engine, _tables = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
        assert not board.ready(connection)
    before, other = stamp(engine), stamp(engine, 2)
    with engine.begin() as connection:
        connection.execute(text(f'UPDATE objects SET "{field}"=CURRENT_TIMESTAMP WHERE id=1'))
    with engine.connect() as connection:
        assert raw.unchanged(connection, before)  # Old hook omitted this field.
    with admitted(engine) as connection:
        assert board.install(connection) == {'installed': True, 'protocol': 1, 'coverage': False}
        assert board.install(connection)['coverage'] is False
    before = stamp(engine)
    with engine.begin() as connection:
        connection.execute(text(f'UPDATE objects SET "{field}"=CURRENT_TIMESTAMP WHERE id=1'))
    with engine.connect() as connection:
        assert board.ready(connection) and not raw.unchanged(connection, before)
        assert raw.unchanged(connection, other)


def test_incompatible_hook_is_preserved_not_replaced(model):
    engine, _tables = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
        connection.execute(text('CREATE TRIGGER console_board_object_epoch_v1 AFTER UPDATE OF transferred_at '
            'ON objects FOR EACH ROW EXECUTE FUNCTION console_original_epoch_objects()'))
    with admitted(engine) as connection:
        with pytest.raises(raw.Unavailable, match='UNKNOWN_HOOK_PRESERVED'):
            board.install(connection)
        assert not board.ready(connection)


def test_disabled_hook_never_passes_readiness_or_silent_reinstall(model):
    engine, _tables = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
    with admitted(engine) as connection:
        board.install(connection)
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE objects DISABLE TRIGGER console_board_object_epoch_v1'))
        assert not board.ready(connection)
    with admitted(engine) as connection:
        with pytest.raises(raw.Unavailable, match='UNKNOWN_HOOK_PRESERVED'):
            board.install(connection)


def test_rolled_back_install_does_not_leave_hook_or_coverage(model):
    engine, _tables = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
    with admitted(engine) as connection:
        savepoint = connection.begin_nested()
        assert board.install(connection)['coverage'] is False
        assert board.ready(connection)
        savepoint.rollback()
        assert not board.ready(connection) and raw.ready(connection)


def test_install_requires_explicit_admission_and_never_installs_at_readiness_check(model):
    engine, _tables = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
        assert not board.ready(connection)
        with pytest.raises(raw.Unavailable):
            board.install(connection)
        assert not board.ready(connection)


def test_install_requires_existing_raw_epoch_guards(pricing_postgres):
    with admitted(pricing_postgres) as connection:
        with pytest.raises(raw.Unavailable, match='RAW_EPOCH_GUARDS_NOT_READY'):
            board.install(connection)
        assert not board.ready(connection)


def test_rolled_back_object_update_does_not_invalidate_epoch(model):
    engine, _tables = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
    with admitted(engine) as connection:
        board.install(connection)
    before = stamp(engine)
    with engine.begin() as connection:
        savepoint = connection.begin_nested()
        connection.execute(text('UPDATE objects SET transferred_at=CURRENT_TIMESTAMP WHERE id=1'))
        savepoint.rollback()
    with engine.connect() as connection:
        assert raw.unchanged(connection, before)


def test_install_yields_to_active_object_writer(model):
    engine, _tables = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
    with engine.connect() as writer:
        transaction = writer.begin()
        try:
            writer.execute(text('LOCK TABLE objects IN ROW EXCLUSIVE MODE'))
            with admitted(engine) as connection:
                with pytest.raises(DBAPIError):
                    board.install(connection)
                assert not board.ready(connection)
        finally:
            transaction.rollback()
    with admitted(engine) as connection:
        assert board.install(connection)['coverage'] is False
