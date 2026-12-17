"""Opt-in supplementary object change hook for future board comparisons.

Installation is an explicitly admitted operation, not startup/migration work.
It reuses the existing raw-epoch notification path. Installing this hook is
NOT a coverage receipt: every comparison still requires fresh enrollment,
replay and a two-pass closure after installation. No board reader is enabled.
The extra trigger runs on operational writes; its cost must be measured before
any production installation. This module has no automatic installation path.
"""
from sqlalchemy import inspect, text

from app import console_source_raw_epochs as raw

VERSION = 1
TRIGGER = 'console_board_object_epoch_v1'
FIELDS = ('restore_expires_at', 'transfer_started_at', 'transferred_at')


def ready(connection):
    """Check the exact installed hook and its underlying versioned kernel."""
    if connection.dialect.name != 'postgresql' or not raw.ready(connection):
        return False
    row = connection.execute(text('''SELECT t.tgenabled,t.tgtype,t.tgqual IS NULL,t.tgnargs,
        p.proname,p.oid=to_regprocedure(format('%I.%I()',current_schema(),CAST(:function AS text))),
        ARRAY(SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid=t.tgrelid
          AND a.attnum=ANY(t.tgattr::smallint[]) ORDER BY a.attname)
        FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
        JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_proc p ON p.oid=t.tgfoid
        WHERE n.nspname=current_schema() AND c.relname='objects'
          AND t.tgname=:trigger AND NOT t.tgisinternal'''),
        dict(function=raw.PREFIX+'objects', trigger=TRIGGER)).first()
    return bool(row and tuple(row[:6]) == ('O', 17, True, 0, raw.PREFIX+'objects', True)
                and row[6] == list(FIELDS))


def install(connection):
    """Install only the missing UPDATE hook; never replace unknown objects."""
    raw._admitted(connection)
    if not raw.ready(connection):
        raise raw.Unavailable('RAW_EPOCH_GUARDS_NOT_READY')
    columns = {item['name'] for item in inspect(connection).get_columns('objects')}
    if not set(FIELDS) <= columns:
        raise raw.Unavailable('BOARD_EPOCH_ORIGINAL_CONTRACT_MISSING')
    existing = connection.execute(text('''SELECT 1 FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
        JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema()
        AND c.relname='objects' AND t.tgname=:trigger AND NOT t.tgisinternal'''),
        dict(trigger=TRIGGER)).first()
    if existing:
        if not ready(connection): raise raw.Unavailable('BOARD_EPOCH_UNKNOWN_HOOK_PRESERVED')
        return {'installed': True, 'protocol': VERSION, 'coverage': False}
    schema = raw._schema(connection)
    with connection.begin_nested():
        connection.execute(text(f'CREATE TRIGGER "{TRIGGER}" AFTER UPDATE OF '
            + ','.join('"'+field+'"' for field in FIELDS)
            + f' ON {raw._qualified(schema, "objects")} FOR EACH ROW '
            + f'EXECUTE FUNCTION {raw._qualified(schema, raw.PREFIX+"objects")}()'))
        if not ready(connection): raise raw.Unavailable('BOARD_EPOCH_HOOK_INCOMPATIBLE')
    return {'installed': True, 'protocol': VERSION, 'coverage': False}
