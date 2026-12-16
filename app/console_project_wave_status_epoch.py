"""Explicit, opt-in status-change epochs for future project summary fences.

Nothing here is installed on startup or by an HTTP read. This does not cover
wave membership, sources or projects; it cannot certify a project snapshot.
"""
from uuid import uuid4

from sqlalchemy import BigInteger, Column, Integer, MetaData, String, Table, inspect, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import NoSuchTableError

from app import console_source_raw_epochs as raw

VERSION=1
FUNCTION='console_project_wave_status_epoch_fn'
TRIGGER='console_project_wave_status_epoch'
metadata=MetaData()
control=Table('console_project_wave_status_control',metadata,
    Column('id',Integer,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('tracking',String(32),nullable=False))
epochs=Table('console_project_wave_status_epochs',metadata,
    Column('source_id',BigInteger,primary_key=True),Column('tracking',String(32),nullable=False),
    Column('revision',BigInteger,nullable=False))


def _body(schema):
    return f'''
DECLARE s bigint; owner_token text;
BEGIN
  IF OLD.status IS NOT DISTINCT FROM NEW.status THEN RETURN NULL; END IF;
  SELECT tracking INTO owner_token FROM {raw._qualified(schema,control.name)} WHERE id=1 AND protocol={VERSION};
  IF owner_token IS NULL THEN RAISE EXCEPTION 'project wave status tracker unavailable'; END IF;
  FOR s IN SELECT DISTINCT value FROM unnest(ARRAY[OLD.source_id,NEW.source_id]) AS value WHERE value IS NOT NULL ORDER BY value LOOP
    INSERT INTO {raw._qualified(schema,epochs.name)} (source_id,tracking,revision) VALUES(s,owner_token,1)
      ON CONFLICT(source_id) DO UPDATE SET revision={raw._qualified(schema,epochs.name)}.revision+1
      WHERE {raw._qualified(schema,epochs.name)}.tracking=owner_token;
    IF NOT FOUND THEN RAISE EXCEPTION 'project wave status tracker incompatible'; END IF;
  END LOOP;
  RETURN NULL;
END;
'''


def install(connection):
    """Explicit admitted setup only; preserve incompatible existing objects."""
    raw._admitted(connection)
    metadata.create_all(connection)
    schema=raw._schema(connection)
    with connection.begin_nested():
        connection.execute(insert(control).values(id=1,protocol=VERSION,tracking=uuid4().hex)
            .on_conflict_do_nothing(index_elements=[control.c.id]))
        raw._create_function(connection,schema,FUNCTION,_body(schema))
        exists=connection.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass('waves') "
            "AND tgname=:name AND NOT tgisinternal)"),{'name':TRIGGER})
        if not exists:
            connection.execute(text(f'CREATE TRIGGER "{TRIGGER}" AFTER UPDATE OF status ON '
                f'{raw._qualified(schema,"waves")} FOR EACH ROW EXECUTE FUNCTION {raw._qualified(schema,FUNCTION)}()'))
        if not ready(connection):raise raw.Unavailable('PROJECT_WAVE_STATUS_TRACKER_INCOMPATIBLE')


def ready(connection):
    """Fail closed on missing, disabled, partial or incompatible tracking."""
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
            "FROM pg_trigger t WHERE t.tgrelid=to_regclass('waves') AND t.tgname=:name AND NOT t.tgisinternal"),
            {'name':TRIGGER}).first()
        return bool(trigger and tuple(trigger[:5])==('O',17,body[0]['oid'],True,0) and trigger[5]==['status'])
    except (ValueError,KeyError,TypeError,NoSuchTableError):return False


def enroll(connection,source_id):
    """Explicit admission; initialization is serialized with status writers."""
    raw._admitted(connection)
    if type(source_id) is not int or not 0<source_id<2**63:raise ValueError('Invalid source identity')
    if not ready(connection):raise raw.Unavailable('PROJECT_WAVE_STATUS_TRACKER_UNAVAILABLE')
    token=connection.scalar(select(control.c.tracking).where(control.c.id==1))
    connection.execute(insert(epochs).values(source_id=source_id,tracking=token,revision=0)
        .on_conflict_do_nothing(index_elements=[epochs.c.source_id]))
    return stamp(connection,source_id)


def stamp(connection,source_id):
    """Read a fixed-size marker only; missing coverage is never zero."""
    if type(source_id) is not int or not 0<source_id<2**63:raise ValueError('Invalid source identity')
    if not ready(connection):raise raw.Unavailable('PROJECT_WAVE_STATUS_TRACKER_UNAVAILABLE')
    token=connection.scalar(select(control.c.tracking).where(control.c.id==1))
    row=connection.execute(select(epochs.c.tracking,epochs.c.revision).where(epochs.c.source_id==source_id)).first()
    if not row or row.tracking!=token or type(row.revision) is not int or not 0<=row.revision<2**63:
        raise raw.Unavailable('PROJECT_WAVE_STATUS_EPOCH_UNAVAILABLE')
    return {'protocol':VERSION,'tracking':token,'source_id':source_id,'revision':row.revision}


def stamps(connection,source_ids):
    """Read a bounded set under one tracker validation, never infer missing epochs."""
    if (type(source_ids) is not list or len(source_ids)>32
            or any(type(value) is not int or not 0<value<2**63 for value in source_ids)
            or len(set(source_ids))!=len(source_ids)):
        raise ValueError('Invalid source identities')
    if not ready(connection):raise raw.Unavailable('PROJECT_WAVE_STATUS_TRACKER_UNAVAILABLE')
    # Read the owner and all epochs in the same SQL snapshot. A concurrent
    # tracker replacement must not mix an old owner with new epoch rows.
    rows=connection.execute(select(epochs.c.source_id,epochs.c.tracking,epochs.c.revision,
        control.c.tracking.label('owner_tracking')).select_from(epochs.join(control,control.c.id==1))
        .where(epochs.c.source_id.in_(source_ids),control.c.protocol==VERSION)).all() if source_ids else []
    result={}
    for row in rows:
        if (not raw._hex(row.owner_tracking) or row.tracking!=row.owner_tracking
                or type(row.revision) is not int or not 0<=row.revision<2**63):
            raise raw.Unavailable('PROJECT_WAVE_STATUS_EPOCH_UNAVAILABLE')
        result[row.source_id]={'protocol':VERSION,'tracking':row.owner_tracking,'source_id':row.source_id,'revision':row.revision}
    if len(result)!=len(source_ids):raise raw.Unavailable('PROJECT_WAVE_STATUS_EPOCH_UNAVAILABLE')
    return result
