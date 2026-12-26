"""Sparse access path for temporary copies awaiting both expiry and queue evidence."""
from sqlalchemy import Integer, case, func, select, text
from sqlalchemy.exc import SQLAlchemyError

NAME = 'ix_objects_express_undated'
# Literal conditions let even a generic prepared plan use the partial index.
PREDICATE = (
    "restore_expires_at IS NULL AND wave_id IS NOT NULL AND is_current_revision IS TRUE "
    "AND state = 'RESTORED' AND storage_class IN ('GLACIER', 'DEEP_ARCHIVE')"
)

# Validate the actual relation, not just the presence of a familiar name.
# Do not attempt an inventory scan after an interrupted online index build.
READY = text("""
    SELECT 1 AS present FROM pg_catalog.pg_index i
    JOIN pg_catalog.pg_class idx ON idx.oid = i.indexrelid
    JOIN pg_catalog.pg_am am ON am.oid = idx.relam
    WHERE i.indexrelid = to_regclass('ix_objects_express_undated')
      AND i.indrelid = to_regclass('objects')
      AND i.indisvalid AND i.indisready AND i.indislive
      AND i.indexprs IS NULL AND i.indnkeyatts = 3 AND am.amname = 'btree'
      AND pg_get_indexdef(i.indexrelid, 1, true) = 'wave_id'
      AND pg_get_indexdef(i.indexrelid, 2, true) = 'id'
      AND pg_get_indexdef(i.indexrelid, 3, true) = 'source_id'
      AND pg_get_expr(i.indpred, i.indrelid) = $predicate$((restore_expires_at IS NULL) AND (wave_id IS NOT NULL) AND (is_current_revision IS TRUE) AND ((state)::text = 'RESTORED'::text) AND ((storage_class)::text = ANY ((ARRAY['GLACIER'::character varying, 'DEEP_ARCHIVE'::character varying])::text[])))$predicate$
""").columns(present=Integer).exists()


def status_expression():
    """Embed the catalog check in the same read as the authorization status."""
    return case((READY, 'READY'), (func.to_regclass(NAME).is_not(None), 'INCOMPATIBLE'), else_='MISSING')


def status(connection):
    if connection.dialect.name != 'postgresql':
        raise ValueError('This inspection requires PostgreSQL')
    return connection.scalar(select(status_expression()))


def bundle_status(session):
    """Read the catalog only, under the diagnostic collector's timeouts."""
    if session is not None:
        try:
            connection = session.connection()
            if connection.dialect.name == 'postgresql':
                with connection.begin_nested():
                    return status(connection)
        except SQLAlchemyError:
            # A busy catalog must not cost the operator the rest of runtime.json.
            pass
    return 'UNCONFIRMED'


def prepare(engine, *, confirmed=False):
    """Explicit online operation only. Never replace an invalid or conflicting index."""
    if confirmed is not True or engine.dialect.name != 'postgresql':
        raise ValueError('PostgreSQL and operator confirmation are required')
    from app.console_generation_admin import admitted

    with admitted(engine, component='express-restore-index'), engine.connect().execution_options(
            isolation_level='AUTOCOMMIT') as connection:
        result = status(connection)
        if result != 'MISSING':
            return result
        try:
            connection.exec_driver_sql("SET lock_timeout = '1s'")
            connection.exec_driver_sql("SET statement_timeout = '30min'")
            connection.exec_driver_sql(
                f'CREATE INDEX CONCURRENTLY IF NOT EXISTS {NAME} ON objects (wave_id, id, source_id) '
                f'WHERE {PREDICATE}')
            return status(connection)
        finally:
            # Never return a session carrying build-specific timeouts to the pool.
            connection.invalidate()


def run():
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('check', 'prepare'))
    parser.add_argument('--confirm', action='store_true')
    args = parser.parse_args()
    if args.action == 'prepare' and not args.confirm:
        parser.error('Concurrent index creation requires an approved operational window and --confirm')
    from app.main import engine
    try:
        if args.action == 'prepare':
            result = prepare(engine, confirmed=args.confirm)
        else:
            with engine.connect() as connection:
                result = status(connection)
    except Exception as error:
        parser.exit(3, f'Index inspection or build failed ({type(error).__name__}). Check before retrying.\n')
    print(f'{NAME}: {result}')
    return 0 if result == 'READY' else 2


if __name__ == '__main__':
    raise SystemExit(run())
