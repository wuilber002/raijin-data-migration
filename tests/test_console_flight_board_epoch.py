"""Supplemental board hooks must not make old source coverage a proof."""
import hashlib
import json

import pytest
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError

from app import console_flight_board_epoch as board, console_source_raw_epochs as raw
from app import console_source_raw_closure as closure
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


def test_anchor_catalog_round_trips_and_revalidation(model):
    engine, _ = model
    with admitted(engine) as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
        board.install(connection)
        # Previously persisted candidates used two independent catalog reads.
        kinds = sorted(raw.TRACKED)
        names = [raw.NOTIFY, *(raw.PREFIX + kind for kind in kinds)]
        functions = connection.execute(text('''
            SELECT proname, oid::text, xmin::text FROM pg_proc
            WHERE pronamespace=current_schema()::regnamespace AND proname=ANY(:names)
        '''), {'names': names})
        triggers = connection.execute(text('''
            SELECT c.relname, t.oid::text, t.xmin::text, t.tgfoid::text
            FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
            WHERE c.relnamespace=current_schema()::regnamespace AND c.relname=ANY(:kinds)
              AND t.tgname=:prefix || c.relname AND NOT t.tgisinternal
        '''), {'kinds': kinds, 'prefix': raw.PREFIX})
        legacy = json.dumps([sorted(map(list, functions)), sorted(map(list, triggers))],
                            separators=(',', ':')).encode('ascii')
        calls = []

        @event.listens_for(connection, 'before_cursor_execute')
        def record(_conn, _cursor, statement, *_):
            calls.append(statement)

        identity = board._hook_identity(connection)
        kernel = board._kernel_fingerprint(connection)
        print('anchor statements:', len(calls))
        assert len(identity) == 4 and kernel == hashlib.sha256(legacy).hexdigest()
        assert len(calls) <= 10
        connection.execute(text(f'ALTER TABLE objects DISABLE TRIGGER "{board.TRIGGER}"'))
        with pytest.raises(raw.Unavailable, match='HOOK_NOT_READY'):
            board._hook_identity(connection)


def test_candidate_requires_pre_enrollment_and_rejects_replaced_hook(model, monkeypatch):
    """Synthetic closure checks exercise anchor mechanics, not coverage proof."""
    engine, _tables = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
    with admitted(engine) as connection:
        board.install(connection)
    current = {'generation': 'a'*32}
    job = {'state': 'WORKING', 'phase': 'SEED', 'pass_id': 1, 'used_first': 0, 'used_second': 0,
           'coverage': {'1': {}, '2': {}}, 'root_generation': 'a'*32,
           'execution_id': 'b'*32, 'tracking': 'c'*32}
    monkeypatch.setattr(closure, '_row', lambda *_: job)
    monkeypatch.setattr(closure, '_decode', lambda row, _current: row)
    monkeypatch.setattr(closure, '_live', lambda *_: None)
    monkeypatch.setattr(closure, 'validate_receipt', lambda *_: None)
    monkeypatch.setattr(closure, 'unchanged', lambda *_: True)
    receipt = {'source_id': 1, 'root_generation': 'a'*32, 'execution_id': 'b'*32, 'tracking': 'c'*32}
    with admitted(engine) as connection:
        candidate = board.capture_candidate(connection, current, 1)
        assert board.candidate_matches_receipt(connection, current, candidate, receipt)
        assert not board.candidate_matches_receipt(connection, current, candidate, {**receipt, 'execution_id': 'd'*32})
        with pytest.raises(ValueError):
            board.candidate_matches_receipt(connection, current, {**candidate, 'hook': []}, receipt)
        job['phase'] = 'PAGES'
        with pytest.raises(raw.Unavailable, match='CLOSURE_ALREADY_STARTED'):
            board.capture_candidate(connection, current, 1)
    with engine.begin() as connection:
        connection.execute(text('DROP TRIGGER console_board_object_epoch_v1 ON objects'))
    with admitted(engine) as connection:
        board.install(connection)
    with admitted(engine) as connection:
        assert not board.candidate_matches_receipt(connection, current, candidate, receipt)
        job['phase'] = 'SEED'
        replacement_candidate = board.capture_candidate(connection, current, 1)
    with engine.begin() as connection:
        definition = connection.scalar(text("SELECT pg_get_functiondef(to_regprocedure('console_original_epoch_objects()'))"))
        connection.exec_driver_sql(definition)
    with admitted(engine) as connection:
        assert board.ready(connection)
        assert not board.candidate_matches_receipt(connection, current, replacement_candidate, receipt)


def test_candidate_check_does_not_fence_concurrent_function_replacement(model, monkeypatch):
    """Document why this private check alone must not certify a reader."""
    engine, _tables = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
    with admitted(engine) as connection:
        board.install(connection)
    current = {'generation': 'a' * 32}
    job = {'state': 'WORKING', 'phase': 'SEED', 'pass_id': 1, 'used_first': 0, 'used_second': 0,
           'coverage': {'1': {}, '2': {}}, 'root_generation': 'a' * 32,
           'execution_id': 'b' * 32, 'tracking': 'c' * 32}
    monkeypatch.setattr(closure, '_row', lambda *_: job)
    monkeypatch.setattr(closure, '_decode', lambda row, _current: row)
    monkeypatch.setattr(closure, '_live', lambda *_: None)
    monkeypatch.setattr(closure, 'validate_receipt', lambda *_: None)
    monkeypatch.setattr(closure, 'unchanged', lambda *_: True)
    receipt = {'source_id': 1, 'root_generation': 'a' * 32, 'execution_id': 'b' * 32, 'tracking': 'c' * 32}
    with admitted(engine) as connection:
        candidate = board.capture_candidate(connection, current, 1)
        assert board.candidate_matches_receipt(connection, current, candidate, receipt)
        with engine.begin() as concurrent:
            concurrent.execute(text("SET LOCAL lock_timeout = '1s'"))
            definition = concurrent.scalar(text("SELECT pg_get_functiondef(to_regprocedure('console_original_epoch_objects()'))"))
            concurrent.exec_driver_sql(definition)
        # The previous success is not a durable certificate: this same
        # transaction can observe the replacement before it commits.
        assert not board.candidate_matches_receipt(connection, current, candidate, receipt)


def test_catalog_row_lock_blocks_replacement_without_blocking_object_write(model):
    """Assess PostgreSQL behavior before introducing any catalog lock."""
    engine, _tables = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
    with admitted(engine) as connection:
        board.install(connection)
    with engine.connect() as holder:
        transaction = holder.begin()
        holder.execute(text("SELECT oid FROM pg_catalog.pg_proc WHERE oid = to_regprocedure('console_original_epoch_objects()') FOR SHARE")).one()
        with engine.begin() as concurrent:
            concurrent.execute(text("SET LOCAL lock_timeout = '1s'"))
            concurrent.execute(text('UPDATE objects SET transferred_at=now() WHERE id=1'))
            definition = concurrent.scalar(text("SELECT pg_get_functiondef(to_regprocedure('console_original_epoch_objects()'))"))
            with pytest.raises(DBAPIError) as caught:
                with concurrent.begin_nested():
                    concurrent.exec_driver_sql(definition)
            assert getattr(caught.value.orig, 'sqlstate', None) == '55P03'
        transaction.rollback()


def test_catalog_row_lock_fails_closed_without_catalog_write_privilege(model):
    engine, _tables = model
    with engine.begin() as connection:
        function_oid = connection.scalar(text("SELECT to_regprocedure('console_original_epoch_objects()')::oid"))
        assert function_oid
        connection.execute(text('SET LOCAL ROLE pg_read_all_data'))
        with pytest.raises(DBAPIError) as caught:
            with connection.begin_nested():
                connection.execute(text('SELECT oid FROM pg_catalog.pg_proc WHERE oid=:oid FOR SHARE'), {'oid': function_oid}).one()
        assert getattr(caught.value.orig, 'sqlstate', None) == '42501'


def test_restored_notify_function_invalidates_candidate_after_missed_change(model, monkeypatch):
    """A restored helper body is not evidence that no mutation was missed."""
    import re
    engine, _tables = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
    with admitted(engine) as connection:
        board.install(connection)
    current = {'generation': 'a' * 32}
    job = {'state': 'WORKING', 'phase': 'SEED', 'pass_id': 1, 'used_first': 0, 'used_second': 0,
           'coverage': {'1': {}, '2': {}}, 'root_generation': 'a' * 32,
           'execution_id': 'b' * 32, 'tracking': 'c' * 32}
    monkeypatch.setattr(closure, '_row', lambda *_: job)
    monkeypatch.setattr(closure, '_decode', lambda row, _current: row)
    monkeypatch.setattr(closure, '_live', lambda *_: None)
    monkeypatch.setattr(closure, 'validate_receipt', lambda *_: None)
    before = stamp(engine)
    monkeypatch.setattr(closure, 'unchanged', lambda connection, *_: raw.unchanged(connection, before))
    receipt = {'source_id': 1, 'root_generation': 'a' * 32, 'execution_id': 'b' * 32, 'tracking': 'c' * 32}
    with admitted(engine) as connection:
        candidate = board.capture_candidate(connection, current, 1)
    with engine.begin() as connection:
        definition = connection.scalar(text("SELECT pg_get_functiondef(to_regprocedure('console_original_epoch_notify_v2(text,bigint,bigint,bigint,bigint,bigint,bigint)'))"))
        no_op, replacements = re.subn(r'(?s)(AS \$function\$).*?(\$function\$)', r'\1 BEGIN RETURN; END; \2', definition)
        assert replacements == 1
        connection.exec_driver_sql(no_op)
        connection.execute(text('UPDATE objects SET transferred_at=now() WHERE id=1'))
        connection.exec_driver_sql(definition)
    with admitted(engine) as connection:
        assert board.ready(connection)
        assert raw.unchanged(connection, before)
        assert not board.candidate_matches_receipt(connection, current, candidate, receipt)


def test_reenabled_non_object_trigger_invalidates_candidate(model, monkeypatch):
    engine, _tables = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
    with admitted(engine) as connection:
        board.install(connection)
    current = {'generation': 'a' * 32}
    job = {'state': 'WORKING', 'phase': 'SEED', 'pass_id': 1, 'used_first': 0, 'used_second': 0,
           'coverage': {'1': {}, '2': {}}, 'root_generation': 'a' * 32,
           'execution_id': 'b' * 32, 'tracking': 'c' * 32}
    monkeypatch.setattr(closure, '_row', lambda *_: job)
    monkeypatch.setattr(closure, '_decode', lambda row, _current: row)
    monkeypatch.setattr(closure, '_live', lambda *_: None)
    monkeypatch.setattr(closure, 'validate_receipt', lambda *_: None)
    before = stamp(engine)
    monkeypatch.setattr(closure, 'unchanged', lambda connection, *_: raw.unchanged(connection, before))
    receipt = {'source_id': 1, 'root_generation': 'a' * 32, 'execution_id': 'b' * 32, 'tracking': 'c' * 32}
    with admitted(engine) as connection:
        candidate = board.capture_candidate(connection, current, 1)
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE waves DISABLE TRIGGER console_original_epoch_waves'))
        connection.execute(text("UPDATE waves SET restore_tier='STANDARD' WHERE id=11"))
        connection.execute(text('ALTER TABLE waves ENABLE TRIGGER console_original_epoch_waves'))
    with admitted(engine) as connection:
        assert board.ready(connection)
        assert raw.unchanged(connection, before)
        assert not board.candidate_matches_receipt(connection, current, candidate, receipt)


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
