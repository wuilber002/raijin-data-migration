"""Explicit schema/guards for COW inputs. Never install or repair on read.

Unknown, custom or disabled guards are preserved and fail closed. Inputs are
global job-owned data, not part of replaceable Root namespaces/GC v42.
"""
from sqlalchemy import inspect, text

from app import console_export_report_snapshot as frozen

OPERATIONS = ('insert', 'update', 'delete')
MAX_GUARD = 16384


def _fenced(alias):
    return ("EXISTS(SELECT 1 FROM console_export_jobs j JOIN console_export_reservations r ON r.job_id=j.job_id "
        f"WHERE j.job_id={alias}.input_id AND j.protocol=1 AND j.state IN ('CANCELLED','FAILED','EXPIRED') "
        f"AND j.tenant_id={alias}.tenant_id AND j.kind='source-report' AND j.scope_id={alias}.source_id "
        "AND r.protocol=1 AND r.state='RETIRING' AND r.tenant_id=j.tenant_id AND r.owner_id=j.owner_id)")


def condition(table, operation):
    if table is frozen.control:
        if operation == 'delete':
            return 'TRUE'
        invalid = ("NEW.id<>1 OR (NEW.input_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM "
            "console_export_report_frames WHERE input_id=NEW.input_id AND protocol=1 AND state='CAPTURING'))")
        if operation == 'update':
            invalid += (" OR (OLD.input_id IS NOT NULL AND OLD.input_id IS DISTINCT FROM NEW.input_id AND NOT EXISTS("
                "SELECT 1 FROM console_export_report_frames WHERE input_id=OLD.input_id AND protocol=1 "
                "AND state IN ('SEALED','ABORTED','RETIRING')))")
        return invalid
    if table is frozen.frames:
        if operation == 'insert':
            return "NEW.protocol<>1 OR NEW.state<>'CAPTURING'"
        if operation == 'delete':
            children = ' OR '.join(f'EXISTS(SELECT 1 FROM {child.name} WHERE input_id=OLD.input_id)'
                for child in (frozen.waves, frozen.cells, frozen.rows))
            return (f"OLD.protocol<>1 OR OLD.state<>'RETIRING' OR NOT ({_fenced('OLD')}) OR ({children}) OR "
                "EXISTS(SELECT 1 FROM console_export_report_capture WHERE input_id=OLD.input_id)")
        immutable = ('input_id', 'protocol', 'tenant_id', 'source_id', 'root_namespace', 'root_generation',
            'root_version', 'root_contract', 'sampled_at', 'source_json', 'wave_frontier', 'initial_chain', 'input_limit')
        changed = ' OR '.join(f'NEW.{key} IS DISTINCT FROM OLD.{key}' for key in immutable)
        all_changed = ' OR '.join(f'NEW.{key} IS DISTINCT FROM OLD.{key}' for key in frozen.frames.c.keys() if key != 'state')
        return (f"OLD.protocol<>1 OR ({changed}) OR NEW.state NOT IN ('CAPTURING','SEALED','ABORTED','RETIRING') OR "
            f"(OLD.state IN ('SEALED','ABORTED','RETIRING') AND (({all_changed}) OR NEW.state NOT IN (OLD.state,'RETIRING'))) OR "
            "NEW.used_bytes<OLD.used_bytes OR NEW.row_count<OLD.row_count OR NEW.wave_after<OLD.wave_after OR "
            f"(NEW.state='RETIRING' AND NOT ({_fenced('OLD')}))")
    if operation == 'update':
        return 'TRUE'
    alias = 'NEW' if operation == 'insert' else 'OLD'
    expected = 'CAPTURING' if operation == 'insert' else 'RETIRING'
    fenced = '' if operation == 'insert' else ' AND '+_fenced('f')
    return (f"NOT EXISTS(SELECT 1 FROM console_export_report_frames f WHERE f.input_id={alias}.input_id "
        f"AND f.protocol=1 AND f.state='{expected}'{fenced})")


def definitions(connection):
    for table in frozen.metadata.sorted_tables:
        for operation in OPERATIONS:
            name = table.name+'_'+operation+'_guard'
            invalid = condition(table, operation)
            if connection.dialect.name == 'postgresql':
                body = (f"BEGIN IF {invalid} THEN RAISE EXCEPTION 'Invalid native report input mutation'; END IF; "
                    f"RETURN {'OLD' if operation == 'delete' else 'NEW'}; END")
                create = (f'CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn${body}$fn$; '
                    f'CREATE TRIGGER {name} BEFORE {operation.upper()} ON {table.name} FOR EACH ROW EXECUTE FUNCTION {name}()')
            elif connection.dialect.name == 'sqlite':
                invalid = invalid.replace(' IS DISTINCT FROM ', ' IS NOT ')
                body = (f'CREATE TRIGGER {name} BEFORE {operation.upper()} ON {table.name} '
                    f"WHEN {invalid} BEGIN SELECT RAISE(ABORT,'Invalid native report input mutation'); END")
                create = body
            else:
                raise ValueError('Unsupported native report database')
            yield table, operation, name, body, create


def _existing(connection):
    names = [table.name+'_'+operation+'_guard' for table in frozen.metadata.sorted_tables for operation in OPERATIONS]
    if connection.dialect.name == 'postgresql':
        # Fixed table names generated here, never a request parameter.
        from sqlalchemy import bindparam
        query = text("SELECT t.tgname,t.tgenabled,t.tgtype,substr(p.prosrc,1,:maximum),c.relname "
            "FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid JOIN pg_class c ON c.oid=t.tgrelid "
            "WHERE NOT t.tgisinternal AND t.tgname IN :names AND t.tgrelid=to_regclass(c.relname::text)").bindparams(bindparam('names', expanding=True))
        return {name: (enabled, kind, body, table) for name, enabled, kind, body, table in connection.execute(query,
            dict(names=names, maximum=MAX_GUARD+1))}
    from sqlalchemy import bindparam
    query = text("SELECT name,substr(sql,1,:maximum),tbl_name FROM sqlite_master "
        "WHERE type='trigger' AND name IN :names").bindparams(bindparam('names', expanding=True))
    return {name: ('O', None, body, table) for name, body, table in connection.execute(query,
        dict(names=names, maximum=MAX_GUARD+1))}


def ready(connection):
    inspector = inspect(connection)
    for table in frozen.metadata.sorted_tables:
        if (not inspector.has_table(table.name)
                or {column['name'] for column in inspector.get_columns(table.name)} != set(table.c.keys())):
            return False
    existing = _existing(connection)
    normalized = lambda value: ' '.join(value.split()).rstrip(';')
    for table, operation, name, expected, _create in definitions(connection):
        row = existing.get(name)
        if (row is None or row[0] != 'O' or row[3] != table.name or type(row[2]) is not str
                or len(row[2]) > MAX_GUARD or normalized(row[2]) != normalized(expected)
                or connection.dialect.name == 'postgresql' and row[1] != {'insert':7, 'delete':11, 'update':19}[operation]):
            return False
    return True


def install(connection):
    """Empty schema only; preserve any existing custom/disabled definition."""
    frozen.metadata.create_all(connection)
    existing = _existing(connection)
    # Once any guard exists, a missing SQLite trigger may be an intentional
    # disable, not an interrupted install. Preserve the partial/custom set;
    # explicit administrative repair is separate from migrations/readiness.
    if existing:
        return ready(connection)
    for _table, _operation, name, _body, create in definitions(connection):
        if name not in existing:
            if connection.dialect.name == 'postgresql':
                # A prior unknown function without its trigger is not ours.
                function = connection.scalar(text('SELECT to_regprocedure(:name)'), dict(name=name+'()'))
                if function is not None:
                    continue
                function_sql, trigger_sql = create.rsplit('; ', 1)
                connection.execute(text(function_sql))
                connection.execute(text(trigger_sql))
            else:
                connection.execute(text(create))
    return ready(connection)


def prepare_metadata(connection):
    """Reset fixed tiny checkpoints, never enumerate inventory at startup."""
    from app import console_read_models as rm
    from sqlalchemy import select
    owners = list(connection.scalars(select(rm.control.c.tenant_id).where(rm.control.c.id.in_([1, 2])).limit(2)))
    if owners:
        connection.execute(rm.facts.checkpoint.update().where(rm.facts.checkpoint.c.tenant_id.in_(owners),
            rm.facts.checkpoint.c.entity_type.in_(['sources', 'waves'])).values(cursor_id=0, done=False))
