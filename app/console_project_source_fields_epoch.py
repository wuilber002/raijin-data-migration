"""Opt-in source-field marker; never installed by startup or a read.

This covers only the listed fields, not membership, project metadata or a
publishable project snapshot. Writers serialize only when their source IDs
share a project and stripe; cost must be evaluated before installation.
"""
from uuid import uuid4

from sqlalchemy import BigInteger, Column, Integer, MetaData, String, Table, inspect, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import NoSuchTableError

from app import console_source_raw_epochs as raw

VERSION=2
STRIPES=32
FUNCTION='console_project_source_fields_epoch_fn'
TRIGGER='console_project_source_fields_epoch'
FIELDS=('discovery_completed_at','discovery_elapsed_seconds','discovery_generation',
        'discovery_inventory_objects','discovery_objects_inserted','discovery_size_bytes','id','status')
metadata=MetaData()
control=Table('console_project_source_fields_control',metadata,
    Column('id',Integer,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('tracking',String(32),nullable=False))
epochs=Table('console_project_source_fields_epochs',metadata,
    Column('project_id',BigInteger,primary_key=True),Column('stripe',Integer,primary_key=True),Column('tracking',String(32),nullable=False),
    Column('revision',BigInteger,nullable=False))


def _body(schema):
    old=','.join(f'OLD."{name}"' for name in FIELDS)
    new=','.join(f'NEW."{name}"' for name in FIELDS)
    return f'''
DECLARE p bigint; s integer; owner_token text;
BEGIN
  IF ROW({old}) IS NOT DISTINCT FROM ROW({new}) THEN RETURN NULL; END IF;
  IF OLD.id<=0 OR NEW.id<=0 THEN RAISE EXCEPTION 'invalid source identity'; END IF;
  SELECT tracking INTO owner_token FROM {raw._qualified(schema,control.name)} WHERE id=1 AND protocol={VERSION};
  IF owner_token IS NULL THEN RAISE EXCEPTION 'project source fields tracker unavailable'; END IF;
  FOR p,s IN SELECT DISTINCT project_id,stripe FROM (VALUES
      (OLD.migration_project_id,mod(OLD.id,{STRIPES})::integer),
      (NEW.migration_project_id,mod(NEW.id,{STRIPES})::integer)) AS inputs(project_id,stripe)
      WHERE project_id IS NOT NULL ORDER BY project_id,stripe LOOP
    INSERT INTO {raw._qualified(schema,epochs.name)} (project_id,stripe,tracking,revision) VALUES(p,s,owner_token,1)
      ON CONFLICT(project_id,stripe) DO UPDATE SET revision={raw._qualified(schema,epochs.name)}.revision+1
      WHERE {raw._qualified(schema,epochs.name)}.tracking=owner_token;
    IF NOT FOUND THEN RAISE EXCEPTION 'project source fields tracker incompatible'; END IF;
  END LOOP;
  RETURN NULL;
END;
'''


def install(connection):
    raw._admitted(connection)
    metadata.create_all(connection)
    schema=raw._schema(connection)
    with connection.begin_nested():
        connection.execute(insert(control).values(id=1,protocol=VERSION,tracking=uuid4().hex)
            .on_conflict_do_nothing(index_elements=[control.c.id]))
        raw._create_function(connection,schema,FUNCTION,_body(schema))
        exists=connection.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass('sources') "
            "AND tgname=:name AND NOT tgisinternal)"),{'name':TRIGGER})
        if not exists:
            columns=','.join(f'"{name}"' for name in FIELDS)
            connection.execute(text(f'CREATE TRIGGER "{TRIGGER}" AFTER UPDATE OF {columns} ON '
                f'{raw._qualified(schema,"sources")} FOR EACH ROW EXECUTE FUNCTION {raw._qualified(schema,FUNCTION)}()'))
        if not ready(connection):raise raw.Unavailable('PROJECT_SOURCE_FIELDS_TRACKER_INCOMPATIBLE')


def ready(connection):
    if connection.dialect.name!='postgresql':return False
    try:
        inspector=inspect(connection)
        for table in (control,epochs):
            columns={column['name']:column for column in inspector.get_columns(table.name)}
            if set(columns)!={column.name for column in table.c}:return False
            if inspector.get_pk_constraint(table.name).get('constrained_columns')!=[column.name for column in table.primary_key]:return False
            for expected in table.c:
                actual=columns[expected.name]
                if actual['nullable'] or not isinstance(actual['type'],type(expected.type)):return False
                if isinstance(expected.type,String) and actual['type'].length!=expected.type.length:return False
        info=connection.execute(select(control).where(control.c.id==1)).mappings().first()
        if not info or info['protocol']!=VERSION or not raw._hex(info['tracking']):return False
        schema=raw._schema(connection);body=raw._functions(connection,[FUNCTION])
        if len(body)!=1 or not raw._function_known(body[0],_body(schema),False):return False
        trigger=connection.execute(text('SELECT t.tgenabled,t.tgtype,t.tgfoid,t.tgqual IS NULL,t.tgnargs,'
            "ARRAY(SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid=t.tgrelid "
            'AND a.attnum=ANY(t.tgattr::smallint[]) ORDER BY a.attname) '
            "FROM pg_trigger t WHERE t.tgrelid=to_regclass('sources') AND t.tgname=:name AND NOT t.tgisinternal"),
            {'name':TRIGGER}).first()
        return bool(trigger and tuple(trigger[:5])==('O',17,body[0]['oid'],True,0) and trigger[5]==list(FIELDS))
    except (ValueError,KeyError,TypeError,NoSuchTableError):return False


def enroll(connection,project_id):
    raw._admitted(connection)
    if type(project_id) is not int or not 0<project_id<2**63:raise ValueError('Invalid project identity')
    if not ready(connection):raise raw.Unavailable('PROJECT_SOURCE_FIELDS_TRACKER_UNAVAILABLE')
    token=connection.scalar(select(control.c.tracking).where(control.c.id==1))
    connection.execute(insert(epochs).values([dict(project_id=project_id,stripe=stripe,tracking=token,revision=0)
        for stripe in range(STRIPES)]).on_conflict_do_nothing(index_elements=[epochs.c.project_id,epochs.c.stripe]))
    return stamp(connection,project_id)


def stamp(connection,project_id):
    if type(project_id) is not int or not 0<project_id<2**63:raise ValueError('Invalid project identity')
    if not ready(connection):raise raw.Unavailable('PROJECT_SOURCE_FIELDS_TRACKER_UNAVAILABLE')
    token=connection.scalar(select(control.c.tracking).where(control.c.id==1))
    rows=connection.execute(select(epochs.c.stripe,epochs.c.tracking,epochs.c.revision)
        .where(epochs.c.project_id==project_id).order_by(epochs.c.stripe)).all()
    if (len(rows)!=STRIPES or any(row.stripe!=index or row.tracking!=token
            or type(row.revision) is not int or not 0<=row.revision<2**63 for index,row in enumerate(rows))):
        raise raw.Unavailable('PROJECT_SOURCE_FIELDS_EPOCH_UNAVAILABLE')
    return {'protocol':VERSION,'tracking':token,'project_id':project_id,'revisions':[row.revision for row in rows]}
