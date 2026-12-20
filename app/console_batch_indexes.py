"""Explicit online preparation; no startup, HTTP or consolidator creates these.

Only fixed identifiers are accepted. Inspection includes PostgreSQL validity:
an interrupted concurrent build is not a usable index merely because it exists.
"""

from sqlalchemy import inspect, text

BUILD_LOCK_ID = 818001606
SPECS = (
    ('ix_console_batch_result_owner', 'restore_object_results', ('attempt_id','id')),
    ('ix_console_batch_attempt_owner', 'restore_attempts', ('wave_id','id')),
    ('ix_console_batch_wave_owner', 'waves', ('source_id','id')),
    ('ix_console_batch_ref_object', 'console_batch_result_references', ('tenant_id','object_id','result_id')),
)
# The discovery reader only inspects this pre-existing operational index; the
# explicit Batch preparation command still creates only the fixed SPECS.
TABLES = frozenset(table for _, table, _ in SPECS) | {'discovery_changes', 'sources'}


def complete_index(index, prefix):
    prefix = list(prefix)
    return (index['column_names'][:len(prefix)] == prefix
        and not set(prefix) & set(index.get('include_columns') or ())
        and index.get('valid', True) and index.get('ready', True) and index.get('live', True)
        and index.get('full', True)
        and index.get('dialect_options', {}).get('postgresql_using', 'btree') == 'btree'
        and not any(key.endswith('_where') and value is not None
                    for key, value in index.get('dialect_options', {}).items()))


def indexes(connection, table):
    if table not in TABLES:
        raise ValueError('Unknown Batch index table')
    values = inspect(connection).get_indexes(table)
    if connection.dialect.name == 'postgresql':
        flags = {row['name']: row for row in connection.execute(text('''
          SELECT c.relname AS name, i.indisvalid AS valid, i.indisready AS ready,
                 i.indislive AS live, i.indpred IS NULL AS full, a.amname AS method
          FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am a ON a.oid=c.relam
          WHERE i.indrelid=to_regclass(:table)'''), {'table':table}).mappings()}
        for value in values:
            actual = flags.get(value['name'])
            value.update({key: bool(actual and actual[key]) for key in ('valid','ready','live','full')})
            value['dialect_options'] = dict(value.get('dialect_options') or {},
                postgresql_using=actual['method'] if actual else 'unknown')
    return values


def matching(connection, table, prefix):
    if table == 'waves' and prefix == ('pipeline_run_id',) and connection.dialect.name == 'postgresql':
        # Launch and history readers need only one leading key. Recheck on
        # each request so a dropped or unfinished index never becomes a
        # cached authorization to scan the wave history.
        return connection.scalar(text("""
            SELECT c.relname
            FROM pg_catalog.pg_index i
            JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
            JOIN pg_catalog.pg_am am ON am.oid = c.relam
            JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
            WHERE i.indrelid = pg_catalog.to_regclass('waves')
              AND a.attname = 'pipeline_run_id' AND NOT a.attisdropped
              AND i.indnkeyatts >= 1 AND am.amname = 'btree'
              AND i.indisvalid AND i.indisready AND i.indislive AND i.indpred IS NULL
            ORDER BY c.relname LIMIT 1
        """))
    return next((value['name'] for value in indexes(connection, table) if complete_index(value, prefix)), None)


def report(connection):
    """Catalog only, no implicit install, index build or table-row count."""
    entries = []
    for name, table, columns in SPECS:
        exists = inspect(connection).has_table(table)
        usable = matching(connection, table, columns) if exists else None
        entries.append(dict(name=name, table=table, columns=list(columns), table_exists=exists,
                            ready=usable is not None, matching_index=usable))
    return dict(ready=all(value['ready'] for value in entries), indexes=entries)


def prepare(engine, *, confirmed=False, timeout_seconds=1800):
    """Not atomic DDL: preserve completed indexes and refuse, never drop, conflicts.

    One admitted administration token spans the build. Root's transaction lock
    is not held during the scan, and a separate session lock serializes prepares.
    A failed concurrent build may leave an invalid index: inspect/repair it in
    an approved window, rather than silently deleting a possibly user-owned one.
    """
    if confirmed is not True or type(timeout_seconds) is not int or not 60 <= timeout_seconds <= 7200:
        raise ValueError('Index preparation requires confirmation and timeout 60..7200 seconds')
    if engine.dialect.name != 'postgresql':
        raise ValueError('Online Batch index preparation requires PostgreSQL')
    from app.console_generation_admin import admitted
    with admitted(engine), engine.connect().execution_options(isolation_level='AUTOCOMMIT') as connection:
        acquired, settings = False, {}
        try:
            acquired = bool(connection.scalar(text('SELECT pg_try_advisory_lock(:key)'), {'key':BUILD_LOCK_ID}))
            if not acquired:
                raise RuntimeError('Another Batch index preparation is running')
            before = report(connection)
            if any(not entry['table_exists'] for entry in before['indexes']):
                raise ValueError('Install the derived Batch schema before preparing indexes')
            settings = {name:connection.scalar(text('SELECT current_setting(:name)'), {'name':name})
                        for name in ('statement_timeout','lock_timeout')}
            for name, value in (('statement_timeout', str(timeout_seconds*1000)), ('lock_timeout','1000')):
                connection.execute(text('SELECT set_config(:name,:value,false)'), {'name':name, 'value':value})
            # Refuse all known-name conflicts before starting any build.
            missing = []
            for entry in before['indexes']:
                if entry['ready']:
                    continue
                schema = connection.scalar(text('SELECT n.nspname FROM pg_class c JOIN pg_namespace n '
                    'ON n.oid=c.relnamespace WHERE c.oid=to_regclass(:table)'), {'table':entry['table']})
                conflict = connection.scalar(text('SELECT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n '
                    'ON n.oid=c.relnamespace WHERE n.nspname=:schema AND c.relname=:name)'),
                    {'schema':schema, 'name':entry['name']})
                if conflict:
                    raise ValueError('Batch index name exists but does not satisfy the required usable index: '+entry['name'])
                missing.append((entry,schema))
            quote = connection.dialect.identifier_preparer.quote
            for entry, schema in missing:
                connection.exec_driver_sql('CREATE INDEX CONCURRENTLY '+quote(entry['name'])+' ON '+
                    quote(schema)+'.'+quote(entry['table'])+' ('+','.join(quote(c) for c in entry['columns'])+')')
                if not matching(connection, entry['table'], entry['columns']):
                    raise RuntimeError('Concurrent Batch index is not usable after creation')
            return report(connection)
        finally:
            if not connection.invalidated:
                try:
                    for name, value in settings.items():
                        connection.execute(text('SELECT set_config(:name,:value,false)'), {'name':name,'value':value})
                finally:
                    if acquired:
                        connection.execute(text('SELECT pg_advisory_unlock(:key)'), {'key':BUILD_LOCK_ID})
