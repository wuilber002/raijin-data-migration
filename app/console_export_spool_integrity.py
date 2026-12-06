"""Known private staging guards; imports/reads never install or repair them."""
from sqlalchemy import inspect,select,text

from app import console_export_spool as spool,console_export_jobs as jobs
from app import console_export_object_inputs as known,console_export_original_versions as originals


def _terminal(alias):
    return (f"EXISTS(SELECT 1 FROM console_export_jobs j JOIN console_export_reservations r ON r.job_id=j.job_id "
        f"WHERE j.job_id={alias}.job_id AND j.protocol=1 AND j.state IN ('CANCELLED','FAILED','EXPIRED') "
        "AND r.protocol=1 AND r.state='RETIRING' AND r.tenant_id=j.tenant_id AND r.owner_id=j.owner_id)")


def _writing(alias):
    return (f"EXISTS(SELECT 1 FROM console_export_jobs j JOIN console_export_reservations r ON r.job_id=j.job_id "
        f"WHERE j.job_id={alias}.job_id AND j.protocol=1 AND j.state='BUILDING' "
        f"AND j.next_part={alias}.part_ordinal AND r.protocol=1 AND r.state='LIVE' "
        f"AND j.size_bytes={alias}.base_bytes AND {alias}.size_bytes<=j.byte_limit-j.size_bytes "
        "AND r.output_bytes=j.byte_limit AND r.tenant_id=j.tenant_id AND r.owner_id=j.owner_id)")


def condition(table,operation):
    if table is spool.control:return 'TRUE' if operation!='insert' else 'NEW.id<>1 OR NEW.protocol<>1'
    if table is spool.buffers:
        if operation=='delete':return (f"OLD.protocol<>1 OR NOT ({_terminal('OLD')}) OR "
            "EXISTS(SELECT 1 FROM console_export_spool_chunks c WHERE c.job_id=OLD.job_id)")
        invalid=("NEW.protocol<>1 OR NEW.part_limit<1 OR NEW.part_limit>1048576 OR NEW.part_ordinal<0 OR NEW.base_bytes<0 "
            "OR NEW.size_bytes<0 OR NEW.size_bytes>NEW.part_limit OR NEW.chunk_count<>(NEW.size_bytes+16383)/16384 "
            "OR NEW.state NOT IN ('OPEN','PACKED','SEALED','DONE') OR (NEW.state IN ('PACKED','SEALED') AND NEW.size_bytes=0) "
            "OR (NEW.state='SEALED' AND NEW.sha256 IS NULL) "
            "OR (NEW.state<>'SEALED' AND NEW.sha256 IS NOT NULL) OR (NEW.state='DONE' AND NEW.size_bytes<>0) ")
        if operation=='insert':return invalid+("OR NEW.state<>'OPEN' OR NEW.size_bytes<>0 OR NEW.chunk_count<>0 "
            f"OR NEW.cursor_json IS DISTINCT FROM NEW.start_json OR NOT ({_writing('NEW')})")
        immutable=' OR '.join(f'NEW.{key} IS DISTINCT FROM OLD.{key}' for key in ('job_id','protocol','producer','point_sha256','part_limit'))
        growing=("OLD.state='OPEN' AND NEW.part_ordinal=OLD.part_ordinal AND NEW.base_bytes=OLD.base_bytes "
            "AND NEW.start_json=OLD.start_json AND NEW.size_bytes>=OLD.size_bytes AND NEW.chunk_count>=OLD.chunk_count "
            "AND NOT EXISTS(SELECT 1 FROM console_export_parts p WHERE p.job_id=OLD.job_id AND p.ordinal=OLD.part_ordinal)")
        resetting=("OLD.state='SEALED' AND NEW.state='OPEN' AND NEW.part_ordinal=OLD.part_ordinal+1 AND NEW.size_bytes=0 "
            "AND NEW.chunk_count=0 AND NEW.base_bytes=OLD.base_bytes+OLD.size_bytes AND NEW.cursor_json=OLD.cursor_json "
            "AND NEW.start_json=OLD.cursor_json AND NOT EXISTS(SELECT 1 FROM console_export_spool_chunks c "
            "WHERE c.job_id=OLD.job_id AND c.part_ordinal=OLD.part_ordinal) AND EXISTS(SELECT 1 FROM console_export_parts p "
            "JOIN console_export_jobs j ON j.job_id=p.job_id WHERE p.job_id=OLD.job_id AND p.ordinal=OLD.part_ordinal "
            "AND p.protocol=1 AND p.state='CONFIRMED' AND j.next_part=NEW.part_ordinal AND j.size_bytes=NEW.base_bytes "
            "AND j.checkpoint_json=NEW.cursor_json)")
        sealing=("OLD.state='PACKED' AND NEW.state='SEALED' AND NEW.part_ordinal=OLD.part_ordinal "
            "AND NEW.size_bytes=OLD.size_bytes AND NEW.chunk_count=OLD.chunk_count AND NEW.base_bytes=OLD.base_bytes "
            "AND NEW.start_json=OLD.start_json AND NEW.cursor_json=OLD.cursor_json")
        return invalid+f'OR OLD.protocol<>1 OR ({immutable}) OR NOT ({_writing("NEW")}) OR NOT (({growing}) OR ({sealing}) OR ({resetting}))'
    if operation=='delete':
        confirmed=("EXISTS(SELECT 1 FROM console_export_parts p JOIN console_export_jobs j ON j.job_id=p.job_id "
            "WHERE p.job_id=OLD.job_id AND p.ordinal=OLD.part_ordinal AND p.protocol=1 AND p.state='CONFIRMED' "
            "AND j.protocol=1 AND j.next_part>OLD.part_ordinal)")
        return f"OLD.protocol<>1 OR NOT (({confirmed}) OR ({_terminal('OLD')}))"
    invalid=("NEW.protocol<>1 OR NEW.ordinal<0 OR NEW.ordinal>=64 OR NEW.size_bytes<1 OR NEW.size_bytes>16384 "
        "OR length(NEW.body)<>NEW.size_bytes OR NOT EXISTS(SELECT 1 FROM console_export_spool_buffers b "
        "WHERE b.job_id=NEW.job_id AND b.protocol=1 AND b.state='OPEN' AND b.part_ordinal=NEW.part_ordinal "
        f"AND ({_writing('b')}) ")
    if operation=='insert':return invalid+"AND NEW.ordinal=b.chunk_count)"
    immutable=' OR '.join(f'NEW.{key} IS DISTINCT FROM OLD.{key}' for key in ('job_id','part_ordinal','ordinal','protocol'))
    return invalid+("AND NEW.ordinal=b.chunk_count-1) OR OLD.protocol<>1 OR ("+immutable+") OR NEW.size_bytes<=OLD.size_bytes "
        "OR substr(NEW.body,1,OLD.size_bytes) IS DISTINCT FROM OLD.body")


def definitions(connection):
    for table in spool.metadata.sorted_tables:
        for operation in ('insert','update','delete'):
            name=table.name+'_'+operation+'_guard';invalid=condition(table,operation)
            if connection.dialect.name=='postgresql':
                # Integer division differs from SQLite's if a type changes;
                # these are fixed INTEGER columns in the private contract.
                body=(f"BEGIN IF {invalid} THEN RAISE EXCEPTION 'Invalid export spool mutation'; END IF; "
                    f"RETURN {'OLD' if operation=='delete' else 'NEW'}; END")
                create=(f'CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $spool${body}$spool$; '
                    f'CREATE TRIGGER {name} BEFORE {operation.upper()} ON {table.name} FOR EACH ROW EXECUTE FUNCTION {name}()')
            elif connection.dialect.name=='sqlite':
                body=(f'CREATE TRIGGER {name} BEFORE {operation.upper()} ON {table.name} WHEN '
                    +invalid.replace(' IS DISTINCT FROM ',' IS NOT ')+" BEGIN SELECT RAISE(ABORT,'Invalid export spool mutation'); END")
                create=body
            else:raise jobs.Unavailable('EXPORT_SPOOL_ENGINE_UNSUPPORTED')
            yield table,operation,name,body,create


def ready(connection):
    inspector=inspect(connection)
    for table in spool.metadata.sorted_tables:
        if (not inspector.has_table(table.name) or {column['name'] for column in inspector.get_columns(table.name)}!=set(table.c.keys())
                or inspector.get_pk_constraint(table.name).get('constrained_columns')!=[column.name for column in table.primary_key]):return False
    marker=connection.scalar(select(spool.control.c.protocol).where(spool.control.c.id==1))
    if type(marker) is not int or marker!=spool.VERSION:return False
    for table,operation,name,body,_create in definitions(connection):
        actual=known._existing(connection,table,name)
        if (not actual or actual[0]!='O' or actual[3] is not True or type(actual[2]) is not str
                or len(actual[2])>known.MAX_GUARD or originals._normal(actual[2])!=originals._normal(body)
                or connection.dialect.name=='postgresql' and actual[1]!={'insert':7,'update':19,'delete':11}[operation]):return False
    return True


@jobs._atomic
def install(connection):
    spool.metadata.create_all(connection)
    marker=connection.scalar(select(spool.control.c.protocol).where(spool.control.c.id==1))
    if marker is not None:return ready(connection)
    if any(connection.execute(select(1).select_from(table).limit(1)).first() for table in (spool.buffers,spool.chunks)):return False
    clauses=list(definitions(connection))
    if any(known._existing(connection,table,name) is not None for table,_op,name,_body,_create in clauses):return False
    if connection.dialect.name=='postgresql' and any(connection.scalar(text('SELECT to_regprocedure(:name)'),
        dict(name=name+'()')) is not None for _table,_op,name,_body,_create in clauses):return False
    for _table,_op,_name,_body,create in clauses:connection.execute(text(create))
    connection.execute(spool.control.insert().values(id=1,protocol=spool.VERSION))
    return ready(connection)
