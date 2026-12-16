"""Opt-in project/source membership marker for future bounded summaries.

This covers membership only, not source fields, object evidence, project
metadata or a complete project snapshot. It is never installed by a read.
"""
from uuid import uuid4

from sqlalchemy import BigInteger, Column, Integer, MetaData, String, Table, inspect, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import NoSuchTableError

from app import console_source_raw_epochs as raw

VERSION = 1
FUNCTION = 'console_project_source_membership_epoch_fn'
TRIGGER = 'console_project_source_membership_epoch'
metadata = MetaData()
control = Table('console_project_source_membership_control', metadata,
    Column('id', Integer, primary_key=True), Column('protocol', Integer, nullable=False),
    Column('tracking', String(32), nullable=False))
epochs = Table('console_project_source_membership_epochs', metadata,
    Column('project_id', BigInteger, primary_key=True), Column('tracking', String(32), nullable=False),
    Column('revision', BigInteger, nullable=False))


def _body(schema):
    return f'''
DECLARE p bigint; owner_token text; previous_project bigint; next_project bigint;
BEGIN
  IF TG_OP <> 'INSERT' THEN previous_project := OLD.migration_project_id; END IF;
  IF TG_OP <> 'DELETE' THEN next_project := NEW.migration_project_id; END IF;
  IF previous_project IS NOT DISTINCT FROM next_project THEN RETURN NULL; END IF;
  SELECT tracking INTO owner_token FROM {raw._qualified(schema, control.name)} WHERE id=1 AND protocol={VERSION};
  IF owner_token IS NULL THEN RAISE EXCEPTION 'project membership tracker unavailable'; END IF;
  FOR p IN SELECT DISTINCT value FROM unnest(ARRAY[previous_project,next_project]) AS value WHERE value IS NOT NULL ORDER BY value LOOP
    INSERT INTO {raw._qualified(schema, epochs.name)} (project_id,tracking,revision) VALUES(p,owner_token,1)
      ON CONFLICT(project_id) DO UPDATE SET revision={raw._qualified(schema, epochs.name)}.revision+1
      WHERE {raw._qualified(schema, epochs.name)}.tracking=owner_token;
    IF NOT FOUND THEN RAISE EXCEPTION 'project membership tracker incompatible'; END IF;
  END LOOP;
  RETURN NULL;
END;
'''


def install(connection):
    """Install only in an explicitly admitted transaction, never in a GET."""
    raw._admitted(connection)
    metadata.create_all(connection)
    schema = raw._schema(connection)
    with connection.begin_nested():
        connection.execute(insert(control).values(id=1, protocol=VERSION, tracking=uuid4().hex)
            .on_conflict_do_nothing(index_elements=[control.c.id]))
        raw._create_function(connection, schema, FUNCTION, _body(schema))
        exists = connection.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass('sources') "
            "AND tgname=:name AND NOT tgisinternal)"), {'name': TRIGGER})
        if not exists:
            connection.execute(text(f'CREATE TRIGGER "{TRIGGER}" AFTER INSERT OR DELETE OR UPDATE OF migration_project_id ON '
                f'{raw._qualified(schema, "sources")} FOR EACH ROW EXECUTE FUNCTION {raw._qualified(schema, FUNCTION)}()'))
        if not ready(connection):
            raise raw.Unavailable('PROJECT_MEMBERSHIP_TRACKER_INCOMPATIBLE')


def ready(connection):
    if connection.dialect.name != 'postgresql':
        return False
    try:
        inspector = inspect(connection)
        for table in (control, epochs):
            columns = {column['name']: column for column in inspector.get_columns(table.name)}
            if set(columns) != {column.name for column in table.c}:
                return False
            if inspector.get_pk_constraint(table.name).get('constrained_columns') != [column.name for column in table.primary_key]:
                return False
            for expected in table.c:
                actual = columns[expected.name]
                if actual['nullable'] or not isinstance(actual['type'], type(expected.type)):
                    return False
                if isinstance(expected.type, String) and actual['type'].length != expected.type.length:
                    return False
        info = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
        if not info or info['protocol'] != VERSION or not raw._hex(info['tracking']):
            return False
        schema = raw._schema(connection)
        body = raw._functions(connection, [FUNCTION])
        if len(body) != 1 or not raw._function_known(body[0], _body(schema), False):
            return False
        trigger = connection.execute(text('SELECT t.tgenabled,t.tgtype,t.tgfoid,t.tgqual IS NULL,t.tgnargs,'
            "ARRAY(SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid=t.tgrelid "
            'AND a.attnum=ANY(t.tgattr::smallint[]) ORDER BY a.attname) '
            "FROM pg_trigger t WHERE t.tgrelid=to_regclass('sources') AND t.tgname=:name AND NOT t.tgisinternal"),
            {'name': TRIGGER}).first()
        return bool(trigger and tuple(trigger[:5]) == ('O', 29, body[0]['oid'], True, 0)
            and trigger[5] == ['migration_project_id'])
    except (ValueError, KeyError, TypeError, NoSuchTableError):
        return False


def enroll(connection, project_id):
    raw._admitted(connection)
    if type(project_id) is not int or not 0 < project_id < 2**63:
        raise ValueError('Invalid project identity')
    if not ready(connection):
        raise raw.Unavailable('PROJECT_MEMBERSHIP_TRACKER_UNAVAILABLE')
    token = connection.scalar(select(control.c.tracking).where(control.c.id == 1))
    connection.execute(insert(epochs).values(project_id=project_id, tracking=token, revision=0)
        .on_conflict_do_nothing(index_elements=[epochs.c.project_id]))
    return stamp(connection, project_id)


def stamp(connection, project_id):
    """Read a fixed-size marker; absent coverage is never interpreted as zero."""
    if type(project_id) is not int or not 0 < project_id < 2**63:
        raise ValueError('Invalid project identity')
    if not ready(connection):
        raise raw.Unavailable('PROJECT_MEMBERSHIP_TRACKER_UNAVAILABLE')
    token = connection.scalar(select(control.c.tracking).where(control.c.id == 1))
    row = connection.execute(select(epochs.c.tracking, epochs.c.revision).where(epochs.c.project_id == project_id)).first()
    if not row or row.tracking != token or type(row.revision) is not int or not 0 <= row.revision < 2**63:
        raise raw.Unavailable('PROJECT_MEMBERSHIP_EPOCH_UNAVAILABLE')
    return {'protocol': VERSION, 'tracking': token, 'project_id': project_id, 'revision': row.revision}
