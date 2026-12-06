"""Explicit private guards; no original hooks, startup enrollment or repairs."""
from sqlalchemy import inspect,select,text

from app import console_export_inventory_snapshot as frozen
from app import console_export_object_inputs as bodies,console_export_original_versions as originals
from app import console_export_jobs as jobs


PG_PENDING="((state)::text = ANY ((ARRAY['DIRTY'::character varying, 'CAPTURED'::character varying, 'REPLAY'::character varying])::text[]))"


def _indexes_ready(connection,inspector):
    for table in frozen.metadata.sorted_tables:
        if inspector.get_pk_constraint(table.name).get('constrained_columns')!=[column.name for column in table.primary_key]:return False
    for table,columns in ((frozen.frames,['frame_number']),(frozen.members,['job_id','ordinal'])):
        if not any(row['column_names']==columns for row in inspector.get_unique_constraints(table.name)):return False
    indexes={row['name']:row for row in inspector.get_indexes(frozen.members.name)}
    flags={}
    if connection.dialect.name=='postgresql':
        flags={row['name']:row for row in connection.execute(text('SELECT c.relname AS name, '
            'i.indisvalid AND i.indisready AND i.indislive AND i.indexprs IS NULL AND NOT i.indisunique '
            "AND a.amname='btree' AND i.indnatts=i.indnkeyatts AS usable, "
            'pg_get_expr(i.indpred,i.indrelid) AS predicate, i.indoption::smallint[] AS options, '
            'NOT EXISTS(SELECT 1 FROM unnest(i.indclass) k(opclass) JOIN pg_opclass o ON o.oid=k.opclass WHERE NOT o.opcdefault) AS defaults, '
            'i.indcollation::oid[] AS collations, ARRAY(SELECT p.attcollation FROM unnest(i.indkey) WITH ORDINALITY k(attnum,n) '
            'JOIN pg_attribute p ON p.attrelid=i.indrelid AND p.attnum=k.attnum ORDER BY k.n) AS column_collations '
            'FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am a ON a.oid=c.relam '
            'WHERE i.indrelid=to_regclass(:table)'),dict(table=frozen.members.name)).mappings()}
    for expected in frozen.members.indexes:
        row=indexes.get(expected.name);columns=[column.name for column in expected.columns]
        if not row or row['column_names']!=columns or row.get('unique') or row.get('include_columns'):return False
        if connection.dialect.name=='postgresql':
            flag=flags.get(expected.name)
            predicate=PG_PENDING if expected.name=='ix_export_inventory_pending' else None
            if (not flag or flag['usable'] is not True or flag['defaults'] is not True or flag['collations']!=flag['column_collations']
                    or flag['options']!=[0]*len(columns) or flag['predicate']!=predicate):return False
        elif connection.dialect.name=='sqlite':
            predicate=row.get('dialect_options',{}).get('sqlite_where')
            expected_sql="console_export_inventory_members.state IN ('DIRTY', 'CAPTURED', 'REPLAY')"
            if expected.name=='ix_export_inventory_pending':
                # SQLite's DDL omits the table qualifier inside CREATE INDEX.
                if predicate is None or str(predicate) not in {expected_sql,expected_sql.split('.',1)[1]}:return False
            elif predicate is not None:return False
        else:return False
    return True


def _fenced(alias):
    return (f"EXISTS(SELECT 1 FROM console_export_jobs j JOIN console_export_reservations r ON r.job_id=j.job_id "
        f"WHERE j.job_id={alias}.job_id AND j.protocol=1 AND j.kind='source-inventory' "
        f"AND j.tenant_id={alias}.tenant_id AND j.scope_id={alias}.source_id "
        "AND j.state IN ('CANCELLED','FAILED','EXPIRED') AND r.protocol=1 AND r.state='RETIRING' "
        "AND r.tenant_id=j.tenant_id AND r.owner_id=j.owner_id)")


def condition(table,operation):
    if table is frozen.control:
        if operation=='delete':return 'TRUE'
        invalid=("NEW.id<>1 OR NEW.protocol<>1 OR NEW.next_frame<0 OR (NEW.active_job IS NOT NULL AND NOT EXISTS("
            "SELECT 1 FROM console_export_inventory_frames f WHERE f.job_id=NEW.active_job AND f.protocol=1 "
            "AND f.state='CAPTURING' AND f.frame_number=NEW.next_frame))")
        if operation=='update':
            invalid+=(" OR OLD.protocol<>1 OR NEW.id<>OLD.id OR NEW.next_frame<OLD.next_frame "
                "OR NEW.next_frame>OLD.next_frame+1 OR (OLD.active_job IS NOT NULL AND "
                "OLD.active_job IS DISTINCT FROM NEW.active_job AND EXISTS(SELECT 1 FROM console_export_inventory_frames f "
                "WHERE f.job_id=OLD.active_job AND f.state='CAPTURING'))")
        return invalid
    if table is frozen.frames:
        quota=("NEW.meta_bytes+COALESCE((SELECT o.used_bytes FROM console_export_object_owners o "
            "WHERE o.job_id=NEW.job_id),0)>NEW.input_limit")
        invalid=("NEW.protocol<>1 OR NEW.frame_number<1 OR NEW.source_id<1 OR NEW.root_contract<1 OR NEW.meta_bytes<16384 "
            f"OR NEW.input_limit<16384 OR ({quota}) OR NEW.dirty_count<0 OR NEW.live_count<NEW.dirty_count "
            "OR NEW.seal_count<0 OR NEW.seal_count>NEW.live_count OR NEW.seed_after<0 OR NEW.seed_after>NEW.frontier ")
        if operation=='insert':
            return invalid+("OR NEW.state<>'CAPTURING' OR NEW.live_count<>0 OR NEW.dirty_count<>0 OR NEW.seed_after<>0 "
                "OR NEW.seed_done OR NEW.meta_bytes<>16384 OR NEW.root_version IS NOT NULL OR NEW.sampled_at IS NOT NULL "
                "OR NOT EXISTS(SELECT 1 FROM console_export_jobs j JOIN console_export_reservations r ON r.job_id=j.job_id "
                "WHERE j.job_id=NEW.job_id AND j.protocol=1 AND j.kind='source-inventory' AND j.state='PREPARING' "
                "AND j.tenant_id=NEW.tenant_id AND j.scope_id=NEW.source_id AND r.protocol=1 AND r.state='LIVE' "
                "AND r.tenant_id=j.tenant_id AND r.owner_id=j.owner_id AND r.input_bytes=NEW.input_limit)")
        if operation=='delete':
            return (f"OLD.protocol<>1 OR OLD.state<>'RETIRING' OR NOT ({_fenced('OLD')}) OR "
                "EXISTS(SELECT 1 FROM console_export_inventory_control c WHERE c.active_job=OLD.job_id) OR "
                "EXISTS(SELECT 1 FROM console_export_inventory_members m WHERE m.job_id=OLD.job_id) OR "
                "EXISTS(SELECT 1 FROM console_export_object_owners o WHERE o.job_id=OLD.job_id) OR "
                "EXISTS(SELECT 1 FROM console_export_object_blocks b WHERE b.job_id=OLD.job_id)")
        immutable=('job_id','protocol','frame_number','tenant_id','source_id','root_namespace','root_generation','root_contract','frontier','input_limit')
        changed=' OR '.join(f'NEW.{key} IS DISTINCT FROM OLD.{key}' for key in immutable)
        frozen_keys=('seed_after','seed_done','live_count','dirty_count','meta_bytes','root_version','sampled_at','initial_chain')
        frozen_changed=' OR '.join(f'NEW.{key} IS DISTINCT FROM OLD.{key}' for key in frozen_keys)
        all_changed=' OR '.join(f'NEW.{key} IS DISTINCT FROM OLD.{key}' for key in frozen.frames.c.keys() if key not in {'state','error_code'})
        return invalid+(f"OR OLD.protocol<>1 OR ({changed}) OR NEW.meta_bytes<OLD.meta_bytes OR NEW.seed_after<OLD.seed_after "
            "OR NEW.state NOT IN ('CAPTURING','FROZEN','SEALED','ABORTED','RETIRING') "
            "OR (OLD.state='CAPTURING' AND NEW.state='SEALED') "
            f"OR (OLD.state='FROZEN' AND (({frozen_changed}) OR NEW.seal_count<OLD.seal_count "
            "OR NEW.state NOT IN ('FROZEN','SEALED','RETIRING'))) "
            f"OR (OLD.state IN ('SEALED','ABORTED','RETIRING') AND (({all_changed}) OR NEW.state NOT IN (OLD.state,'RETIRING'))) "
            "OR (NEW.state IN ('FROZEN','SEALED') AND (NEW.dirty_count<>0 OR NOT NEW.seed_done "
            "OR NEW.root_version IS NULL OR NEW.sampled_at IS NULL)) "
            "OR (NEW.state='SEALED' AND (NEW.seal_count<>NEW.live_count OR NEW.final_sha256 IS NULL)) "
            f"OR (NEW.state='RETIRING' AND NOT ({_fenced('OLD')}))")
    if table is frozen.members:
        if operation=='delete':
            return ("NOT EXISTS(SELECT 1 FROM console_export_inventory_frames f WHERE f.job_id=OLD.job_id "
                f"AND f.protocol=1 AND f.state='RETIRING' AND {_fenced('f')})")
        invalid=("NEW.protocol<>1 OR NEW.object_id<1 OR NEW.state NOT IN ('DIRTY','CAPTURED','REPLAY','READY','ABSENT') "
            "OR NEW.ready IS DISTINCT FROM (NEW.state='READY') OR NEW.key_charge<0 OR NEW.key_charge>16384 ")
        capturing=("EXISTS(SELECT 1 FROM console_export_inventory_frames f WHERE f.job_id=NEW.job_id AND f.protocol=1 "
            "AND f.frame_number=NEW.frame_number AND f.state='CAPTURING')")
        if operation=='insert':return invalid+'OR NOT ('+capturing+') OR NEW.ordinal IS NOT NULL OR NEW.chain IS NOT NULL'
        identity_changed=' OR '.join(f'NEW.{key} IS DISTINCT FROM OLD.{key}' for key in ('job_id','object_id','protocol','frame_number'))
        extra_changed=' OR '.join(f'NEW.{key} IS DISTINCT FROM OLD.{key}' for key in frozen.members.c.keys() if key not in {'ordinal','chain'})
        sealing=("EXISTS(SELECT 1 FROM console_export_inventory_frames f WHERE f.job_id=OLD.job_id AND f.protocol=1 "
            "AND f.frame_number=OLD.frame_number AND f.state='FROZEN' AND OLD.state='READY' "
            "AND OLD.ordinal IS NULL AND NEW.ordinal=f.seal_count AND NEW.chain IS NOT NULL)")
        return invalid+(f'OR OLD.protocol<>1 OR ({identity_changed}) OR NEW.key_charge<OLD.key_charge OR NOT '
            f'(({capturing} AND NEW.ordinal IS NULL AND NEW.chain IS NULL) OR ({sealing} AND NOT ({extra_changed})))')
    raise ValueError('Unknown inventory guard target')


def _extra_conditions():
    for operation in ('insert','update'):
        yield bodies.owners,operation,'console_export_inventory_owner_'+operation+'_guard',(
            "EXISTS(SELECT 1 FROM console_export_inventory_frames f WHERE f.job_id=NEW.job_id AND "
            "(f.protocol<>1 OR f.state<>'CAPTURING' OR NEW.input_limit<>f.input_limit "
            "OR NEW.used_bytes+f.meta_bytes>f.input_limit))")
    yield bodies.blocks,'delete','console_export_inventory_block_delete_guard',(
        "EXISTS(SELECT 1 FROM console_export_inventory_frames f WHERE f.job_id=OLD.job_id AND "
        "(f.protocol<>1 OR f.state<>'RETIRING' OR EXISTS(SELECT 1 FROM console_export_inventory_members m "
        "WHERE m.job_id=OLD.job_id AND m.block_ordinal=OLD.ordinal)))")


def definitions(connection):
    targets=[(table,operation,table.name+'_'+operation+'_guard',condition(table,operation))
        for table in frozen.metadata.sorted_tables for operation in ('insert','update','delete')]
    targets.extend(_extra_conditions())
    for table,operation,name,invalid in targets:
        if connection.dialect.name=='postgresql':
            body=(f"BEGIN IF {invalid} THEN RAISE EXCEPTION 'Invalid inventory materialization mutation'; END IF; "
                f"RETURN {'OLD' if operation=='delete' else 'NEW'}; END")
            create=(f'CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $inventory${body}$inventory$; '
                f'CREATE TRIGGER {name} BEFORE {operation.upper()} ON {table.name} FOR EACH ROW EXECUTE FUNCTION {name}()')
        elif connection.dialect.name=='sqlite':
            body=(f'CREATE TRIGGER {name} BEFORE {operation.upper()} ON {table.name} WHEN '
                +invalid.replace(' IS DISTINCT FROM ',' IS NOT ')+" BEGIN SELECT RAISE(ABORT,'Invalid inventory materialization mutation'); END")
            create=body
        else:raise jobs.Unavailable('EXPORT_INVENTORY_ENGINE_UNSUPPORTED')
        yield table,operation,name,body,create


def ready(connection):
    inspector=inspect(connection)
    if any(not inspector.has_table(table.name) or {column['name'] for column in inspector.get_columns(table.name)}!=set(table.c.keys())
            for table in frozen.metadata.sorted_tables):return False
    if not _indexes_ready(connection,inspector):return False
    marker=connection.scalar(select(frozen.control.c.protocol).where(frozen.control.c.id==1))
    if type(marker) is not int or marker!=frozen.VERSION:return False
    for table,operation,name,body,_create in definitions(connection):
        actual=bodies._existing(connection,table,name)
        if (not actual or actual[0]!='O' or actual[3] is not True or type(actual[2]) is not str
                or len(actual[2])>bodies.MAX_GUARD or originals._normal(actual[2])!=originals._normal(body)
                or connection.dialect.name=='postgresql' and actual[1]!={'insert':7,'update':19,'delete':11}[operation]):return False
    return True


@jobs._atomic
def install(connection):
    if not bodies.ready(connection):raise jobs.Unavailable('EXPORT_OBJECT_INPUT_GUARD_UNAVAILABLE')
    frozen.metadata.create_all(connection)
    marker=connection.scalar(select(frozen.control.c.protocol).where(frozen.control.c.id==1))
    if marker is not None:return ready(connection)
    if any(connection.execute(select(1).select_from(table).limit(1)).first() for table in (frozen.frames,frozen.members)):return False
    clauses=list(definitions(connection))
    if any(bodies._existing(connection,table,name) is not None for table,_op,name,_body,_create in clauses):return False
    if connection.dialect.name=='postgresql' and any(connection.scalar(text('SELECT to_regprocedure(:name)'),
            dict(name=name+'()')) is not None for _table,_op,name,_body,_create in clauses):return False
    for _table,_op,_name,_body,create in clauses:connection.execute(text(create))
    connection.execute(frozen.control.insert().values(id=1,protocol=frozen.VERSION,next_frame=0,active_job=None))
    return ready(connection)
