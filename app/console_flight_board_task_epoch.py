"""Explicit opt-in task mutation signal for private board experiments.

No migration, startup, scheduler, reader or automatic installation uses this.
The hook signals task identities to the two wave subscription groups used by
the private board verifier.  It is not a closure receipt, cannot prove
historical coverage and must never authorize a public reader.  Installing it
adds database work to operational task mutations.
"""
from sqlalchemy import inspect, text

from app import console_source_raw_epochs as raw

FUNCTION = 'console_board_task_epoch_v1_fn'
NOTIFY = 'console_board_task_notify_v1'
TRIGGER = 'console_board_task_epoch_v1'
FIELDS = ('id', 'state', 'wave_id')


def _notify_body(schema, current):
    """Private fork: native task IDs with both wave subscription groups."""
    body = raw._notify_body(schema, current)
    grouping = "grouping:=CASE p_kind WHEN 'objects' THEN 'wave-objects'"
    values = '(grouping,p_old_group),(grouping,p_new_group)) x(k,i)'
    if body.count(grouping) != 1 or body.count(values) != 1:
        raise raw.Unavailable('BOARD_TASK_KERNEL_INCOMPATIBLE')
    body = body.replace(grouping,
        "grouping:=CASE p_kind WHEN 'tasks' THEN 'wave-objects' WHEN 'objects' THEN 'wave-objects'")
    return body.replace(values,
        "(grouping,p_old_group),(grouping,p_new_group),"
        "(CASE WHEN p_kind='tasks' THEN 'waves' END,p_old_group),"
        "(CASE WHEN p_kind='tasks' THEN 'waves' END,p_new_group)) x(k,i)")


def _body(schema):
    waves = raw._qualified(schema, 'waves')
    notify = raw._qualified(schema, NOTIFY)
    return f'''
DECLARE old_wave bigint; new_wave bigint; old_owner bigint; new_owner bigint;
        old_task bigint; new_task bigint;
BEGIN
  IF TG_OP<>'INSERT' THEN
    old_task:=OLD.id;
    old_wave:=OLD.wave_id;
    SELECT source_id INTO old_owner FROM {waves} WHERE id=old_wave;
    IF old_owner IS NULL THEN RAISE EXCEPTION 'BOARD_TASK_OWNER_UNAVAILABLE' USING ERRCODE='55000'; END IF;
  END IF;
  IF TG_OP<>'DELETE' THEN
    new_task:=NEW.id;
    new_wave:=NEW.wave_id;
    SELECT source_id INTO new_owner FROM {waves} WHERE id=new_wave;
    IF new_owner IS NULL THEN RAISE EXCEPTION 'BOARD_TASK_OWNER_UNAVAILABLE' USING ERRCODE='55000'; END IF;
  END IF;
  PERFORM {notify}('tasks',old_task,new_task,old_owner,new_owner,old_wave,new_wave);
  RETURN NULL;
END;
'''


def ready(connection):
    if connection.dialect.name != 'postgresql' or not raw.ready(connection):
        return False
    schema = raw._schema(connection)
    rows = raw._functions(connection, [FUNCTION, NOTIFY])
    functions = {item['proname']: item for item in rows}
    if (len(rows) != 2 or set(functions) != {FUNCTION, NOTIFY}
            or not raw._function_known(functions[FUNCTION], _body(schema), False)
            or not raw._function_known(functions[NOTIFY], _notify_body(schema, raw._read_control(connection, physical_checked=True)), True)):
        return False
    row = connection.execute(text('''SELECT t.tgenabled,t.tgtype,t.tgqual IS NULL,t.tgnargs,p.proname,
        p.oid=to_regprocedure(format('%I.%I()',current_schema(),CAST(:function AS text))),
        ARRAY(SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid=t.tgrelid
          AND a.attnum=ANY(t.tgattr::smallint[]) ORDER BY a.attname)
        FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
        JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_proc p ON p.oid=t.tgfoid
        WHERE n.nspname=current_schema() AND c.relname='tasks'
          AND t.tgname=:trigger AND NOT t.tgisinternal'''),
        dict(function=FUNCTION, trigger=TRIGGER)).first()
    return bool(row and tuple(row[:6]) == ('O', 29, True, 0, FUNCTION, True)
                and row[6] == list(FIELDS))


def install(connection):
    """Install only under explicit admitted Root work; preserve unknown DDL."""
    raw._admitted(connection)
    if not raw.ready(connection):
        raise raw.Unavailable('RAW_EPOCH_GUARDS_NOT_READY')
    catalog = inspect(connection)
    if not catalog.has_table('tasks') or not set(FIELDS) <= {x['name'] for x in catalog.get_columns('tasks')}:
        raise raw.Unavailable('BOARD_TASK_ORIGINAL_CONTRACT_MISSING')
    existing = connection.execute(text('''SELECT 1 FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
        JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema()
        AND c.relname='tasks' AND t.tgname=:trigger AND NOT t.tgisinternal'''),
        dict(trigger=TRIGGER)).first()
    if existing:
        if not ready(connection):
            raise raw.Unavailable('BOARD_TASK_UNKNOWN_HOOK_PRESERVED')
        return dict(installed=True, coverage=False)
    schema = raw._schema(connection)
    with connection.begin_nested():
        raw._create_function(connection, schema, NOTIFY,
                             _notify_body(schema, raw._read_control(connection)), notify=True)
        raw._create_function(connection, schema, FUNCTION, _body(schema))
        connection.execute(text(f'CREATE TRIGGER "{TRIGGER}" AFTER INSERT OR UPDATE OF '
            + ','.join('"'+field+'"' for field in FIELDS)
            + f' OR DELETE ON {raw._qualified(schema,"tasks")} FOR EACH ROW '
            + f'EXECUTE FUNCTION {raw._qualified(schema,FUNCTION)}()'))
        if not ready(connection):
            raise raw.Unavailable('BOARD_TASK_HOOK_INCOMPATIBLE')
    return dict(installed=True, coverage=False)
