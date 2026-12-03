"""Physical Batch capture; only an explicit durable opt-in installs producers.

Only identity metadata enters the stable producer inbox. A scoped result
normally queues its own identity. An outside/unknown owner queues one
coalesced attempt hint instead: an old RR producer may see the pre-move owner,
so filtering that write away would lose a commit below the replay frontier.
The admitted Root owner reconciler consumes these hints in bounded domain/derived
passes. The admitted activation protocol owns physical lifecycle; generation
comparison and complete report composition still block public promotion.
No HTTP read, automatic opt-in, second writer, or cloud call is added.
"""

from sqlalchemy import text

RESULTS = 'restore_object_results'
ATTEMPT_HINT = 'restore_result_attempts'
WAVE_HINT = 'restore_result_waves'
OBJECT_HINT = 'restore_result_objects'


def _owner(row):
    return ('(SELECT w.source_id FROM restore_attempts a JOIN waves w ON w.id=a.wave_id '
            f'WHERE a.id={row}.attempt_id)')


def _inside(expression, cohort):
    if cohort is None:
        return 'true'
    if any(type(identity) is not int or identity <= 0 for identity in cohort):
        raise ValueError('Invalid Batch capture cohort')
    values = ','.join(str(identity) for identity in sorted(cohort))
    return f'COALESCE(({expression}) IN ({values}),false)' if values else 'false'


def _pg_enqueue(kind, identity, source='NULL', previous='NULL'):
    # Identifiers and expressions are internal constants, never API input.
    return f"""INSERT INTO console_read_changes
      (tenant_id,entity_type,entity_id,bootstrap,queued_at,changed_at,source_id,previous_source_id)
      VALUES(owner_tenant,'{kind}',{identity},false,clock_timestamp(),clock_timestamp(),{source},{previous})
      ON CONFLICT(tenant_id,entity_type,entity_id) DO UPDATE SET changed_at=excluded.changed_at,
        source_id=excluded.source_id,previous_source_id=COALESCE(console_read_changes.previous_source_id,
          console_read_changes.source_id,excluded.previous_source_id);"""


def postgres_function(cohort):
    """Constant cohort predicates, including late writes from old snapshots."""
    new_owner = f'new_source:={_owner("NEW")};' if cohort is not None else ''
    old_owner = f'old_source:={_owner("OLD")};' if cohort is not None else ''
    new_inside, old_inside = _inside('new_source', cohort), _inside('old_source', cohort)
    hints = '' if cohort is None else f"""
      IF new_attempt IS NOT NULL AND NOT ({new_inside}) THEN
        {_pg_enqueue(ATTEMPT_HINT, 'new_attempt')}
      END IF;
      IF old_attempt IS NOT NULL AND old_attempt IS DISTINCT FROM new_attempt AND NOT ({old_inside}) THEN
        {_pg_enqueue(ATTEMPT_HINT, 'old_attempt')}
      END IF;"""
    return f"""CREATE OR REPLACE FUNCTION console_batch_capture_result_fn() RETURNS trigger
      LANGUAGE plpgsql AS $batch$
      DECLARE owner_tenant text; new_source bigint; old_source bigint;
        new_attempt bigint; old_attempt bigint;
      BEGIN
        SELECT COALESCE(capture_tenant_id,tenant_id) INTO owner_tenant FROM console_read_control WHERE id=1;
        IF owner_tenant IS NULL THEN RETURN NULL; END IF;
        IF TG_OP<>'DELETE' THEN new_attempt:=NEW.attempt_id; {new_owner} END IF;
        IF TG_OP<>'INSERT' THEN
          old_attempt:=OLD.attempt_id;
          IF old_attempt IS NOT DISTINCT FROM new_attempt THEN old_source:=new_source;
          ELSE {old_owner or 'old_source:=NULL;'} END IF;
        END IF;
        IF ({new_inside}) OR ({old_inside}) THEN
          IF TG_OP='DELETE' THEN
            {_pg_enqueue(RESULTS, 'OLD.id', 'old_source')}
          ELSE
            {_pg_enqueue(RESULTS, 'NEW.id', 'new_source', 'old_source')}
          END IF;
          IF TG_OP='UPDATE' AND OLD.id IS DISTINCT FROM NEW.id THEN
            {_pg_enqueue(RESULTS, 'OLD.id', 'old_source')}
          END IF;
        END IF;
        {hints}
        RETURN NULL;
      END; $batch$"""


def _sqlite_enqueue(kind, identity, *, predicate='true', source='NULL', previous='NULL'):
    return f"""INSERT INTO console_read_changes
      (tenant_id,entity_type,entity_id,bootstrap,queued_at,changed_at,source_id,previous_source_id)
      SELECT COALESCE(capture_tenant_id,tenant_id),'{kind}',{identity},0,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,
        {source},{previous} FROM console_read_control WHERE id=1 AND ({predicate})
      ON CONFLICT(tenant_id,entity_type,entity_id) DO UPDATE SET changed_at=excluded.changed_at,
        source_id=excluded.source_id,previous_source_id=COALESCE(console_read_changes.previous_source_id,
          console_read_changes.source_id,excluded.previous_source_id);"""


def postgres_parent_body(table):
    """Append inside an admitted Root capture trigger, not a separate writer.

    Only ownership/identity mutations and deletion invalidate descendants.
    DescribeJob counters/status do not restart a result reconciliation. One
    parent hint replaces an unbounded INSERT SELECT over all child results.
    """
    if table not in {'waves', 'restore_attempts'}:
        return ''
    kind, owner = (WAVE_HINT, 'source_id') if table == 'waves' else (ATTEMPT_HINT, 'wave_id')
    return f"""IF TG_OP='DELETE' THEN
      {_pg_enqueue(kind, 'OLD.id')}
    ELSIF TG_OP='UPDATE' AND (OLD.id IS DISTINCT FROM NEW.id OR OLD.{owner} IS DISTINCT FROM NEW.{owner}) THEN
      {_pg_enqueue(kind, 'NEW.id')}
      IF OLD.id IS DISTINCT FROM NEW.id THEN {_pg_enqueue(kind, 'OLD.id')} END IF;
    END IF;"""


def sqlite_parent_body(table, operation):
    """Statements for Root's existing physically/cohort guarded parent body."""
    if table not in {'waves', 'restore_attempts'} or operation not in {'UPDATE', 'DELETE'}:
        return ''
    kind, owner = (WAVE_HINT, 'source_id') if table == 'waves' else (ATTEMPT_HINT, 'wave_id')
    if operation == 'DELETE':
        return _sqlite_enqueue(kind, 'OLD.id')
    changed = f'OLD.id IS NOT NEW.id OR OLD.{owner} IS NOT NEW.{owner}'
    return (_sqlite_enqueue(kind, 'NEW.id', predicate=changed)+' '+
            _sqlite_enqueue(kind, 'OLD.id', predicate='OLD.id IS NOT NEW.id'))


def _sqlite_active(managed):
    return ('(SELECT capture_enabled FROM console_read_control WHERE id=1)=1'+
        (' AND (SELECT enabled FROM console_batch_capture_control WHERE id=1)=1' if managed else ''))


def sqlite_triggers(cohort, *, managed=False):
    # SQLite is a deterministic test/provider path; PG physical activation is
    # what preserves capture for an RR transaction predating enable/cutover.
    for operation in ('INSERT', 'UPDATE', 'DELETE'):
        row = 'OLD' if operation == 'DELETE' else 'NEW'
        new_source = _owner('NEW') if cohort is not None else 'NULL'
        old_source = _owner('OLD') if cohort is not None else 'NULL'
        new_inside = _inside(new_source, cohort)
        old_inside = _inside(old_source, cohort)
        inside = f'({new_inside}) OR ({old_inside})' if operation == 'UPDATE' else (
            old_inside if row == 'OLD' else new_inside)
        statements = [_sqlite_enqueue(RESULTS, f'{row}.id', predicate=inside,
            source=old_source if row == 'OLD' else new_source,
            previous=old_source if operation == 'UPDATE' else 'NULL')]
        if operation == 'UPDATE':
            statements.append(_sqlite_enqueue(RESULTS, 'OLD.id', predicate=f'({inside}) AND OLD.id<>NEW.id', source=old_source))
        if cohort is not None:
            statements.append(_sqlite_enqueue(ATTEMPT_HINT, f'{row}.attempt_id', predicate=f'NOT ({_inside(_owner(row), cohort)})'))
            if operation == 'UPDATE':
                statements.append(_sqlite_enqueue(ATTEMPT_HINT, 'OLD.attempt_id',
                    predicate=f'OLD.attempt_id<>NEW.attempt_id AND NOT ({old_inside})'))
        name = 'console_batch_capture_result_'+operation.lower()
        yield name, f"""CREATE TRIGGER {name} AFTER {operation} ON {RESULTS}
          WHEN {_sqlite_active(managed)}
          BEGIN {' '.join(statements)} END"""


def install_results(connection, *, managed=False):
    """Private DDL primitive. Caller must install the owner consumer first.

    Root only reinstalls a previously approved physical producer. The default
    and migrations never opt in. Reuses Root's standard trigger name on this
    separate result table; never enables an OFF PostgreSQL trigger.
    """
    from app import console_read_models as rm, console_read_scope as scopes
    from app.console_generation_context import require_active
    require_active()
    current = rm.state(connection)
    cohort = scopes.configuration(connection)['source_ids']
    if connection.dialect.name == 'postgresql':
        connection.execute(text("SET LOCAL lock_timeout='1s'"))
        connection.execute(text(postgres_function(cohort)))
        connection.execute(text(f'DROP TRIGGER IF EXISTS console_capture ON {RESULTS}'))
        connection.execute(text(f'CREATE TRIGGER console_capture AFTER INSERT OR UPDATE OR DELETE ON {RESULTS} '
                                'FOR EACH ROW EXECUTE FUNCTION console_batch_capture_result_fn()'))
        if not current['capture_enabled']:
            connection.execute(text(f'ALTER TABLE {RESULTS} DISABLE TRIGGER console_capture'))
    elif connection.dialect.name == 'sqlite':
        for name, sql in sqlite_triggers(cohort, managed=managed):
            connection.execute(text(f'DROP TRIGGER IF EXISTS {name}'))
            connection.execute(text(sql))
    else:
        raise ValueError('Unsupported Batch capture database')


def install_objects(connection, *, managed=False):
    """Private dependency trigger: key/identity/delete only, never byte progress.

    Result ownership is transitive and can differ from the object's source in
    legacy data. Do not filter this rare identity-only hint by object source.
    The consumer enumerates only already applied, indexed references.
    """
    from app import console_read_models as rm
    from app.console_generation_context import require_active
    require_active()
    current = rm.state(connection)
    if connection.dialect.name == 'postgresql':
        connection.execute(text("SET LOCAL lock_timeout='1s'"))
        connection.execute(text(f'''CREATE OR REPLACE FUNCTION console_batch_object_fn() RETURNS trigger
          LANGUAGE plpgsql AS $object$
          DECLARE owner_tenant text;
          BEGIN
            IF TG_OP='UPDATE' THEN
              IF OLD.id IS NOT DISTINCT FROM NEW.id AND OLD.object_key IS NOT DISTINCT FROM NEW.object_key THEN
                RETURN NULL;
              END IF;
            END IF;
            SELECT COALESCE(capture_tenant_id,tenant_id) INTO owner_tenant FROM console_read_control WHERE id=1;
            IF owner_tenant IS NULL THEN RETURN NULL; END IF;
            IF TG_OP='DELETE' THEN {_pg_enqueue(OBJECT_HINT, 'OLD.id')}
            ELSE
              {_pg_enqueue(OBJECT_HINT, 'NEW.id')}
              IF OLD.id IS DISTINCT FROM NEW.id THEN {_pg_enqueue(OBJECT_HINT, 'OLD.id')} END IF;
            END IF;
            RETURN NULL;
          END $object$'''))
        connection.execute(text('DROP TRIGGER IF EXISTS console_batch_object_capture ON objects'))
        connection.execute(text('CREATE TRIGGER console_batch_object_capture AFTER UPDATE OF id,object_key OR DELETE '
                                'ON objects FOR EACH ROW EXECUTE FUNCTION console_batch_object_fn()'))
        if not current['capture_enabled']:
            connection.execute(text('ALTER TABLE objects DISABLE TRIGGER console_batch_object_capture'))
    elif connection.dialect.name == 'sqlite':
        for operation in ('UPDATE','DELETE'):
            changed = 'OLD.id IS NOT NEW.id OR OLD.object_key IS NOT NEW.object_key' if operation == 'UPDATE' else 'true'
            body = (_sqlite_enqueue(OBJECT_HINT, 'NEW.id')+' '+
                    _sqlite_enqueue(OBJECT_HINT, 'OLD.id', predicate='OLD.id IS NOT NEW.id')) if operation == 'UPDATE' else _sqlite_enqueue(OBJECT_HINT, 'OLD.id')
            name = 'console_batch_object_capture_'+operation.lower()
            connection.execute(text('DROP TRIGGER IF EXISTS '+name))
            connection.execute(text(f'''CREATE TRIGGER {name} AFTER {operation}{' OF id,object_key' if operation == 'UPDATE' else ''} ON objects
              WHEN ({changed}) AND {_sqlite_active(managed)}
              BEGIN {body} END'''))
    else:
        raise ValueError('Unsupported Batch object capture database')


def install_parents(connection, *, managed=False):
    """One identity hint per parent mutation, including outside-cohort owners.

    Keep this separate from the ordinary cohort-filtered parent notification:
    applied references and old RR producers may still refer to a moved owner.
    Status/counters do not invalidate children; no descendant INSERT SELECT.
    """
    from app import console_read_models as rm
    from app.console_generation_context import require_active
    require_active()
    current = rm.state(connection)
    for table, owner in (('waves','source_id'), ('restore_attempts','wave_id')):
        if connection.dialect.name == 'postgresql':
            connection.execute(text("SET LOCAL lock_timeout='1s'"))
            function = 'console_batch_parent_'+table+'_fn'
            connection.execute(text(f'''CREATE OR REPLACE FUNCTION {function}() RETURNS trigger
              LANGUAGE plpgsql AS $parent$ DECLARE owner_tenant text; BEGIN
                IF TG_OP='UPDATE' THEN
                  IF OLD.id IS NOT DISTINCT FROM NEW.id AND OLD.{owner} IS NOT DISTINCT FROM NEW.{owner} THEN
                    RETURN NULL;
                  END IF;
                END IF;
                SELECT COALESCE(capture_tenant_id,tenant_id) INTO owner_tenant FROM console_read_control WHERE id=1;
                IF owner_tenant IS NULL THEN RETURN NULL; END IF;
                {postgres_parent_body(table)} RETURN NULL;
              END $parent$'''))
            connection.execute(text(f'DROP TRIGGER IF EXISTS console_batch_parent_capture ON {table}'))
            connection.execute(text(f'CREATE TRIGGER console_batch_parent_capture AFTER UPDATE OF id,{owner} OR DELETE '
                f'ON {table} FOR EACH ROW EXECUTE FUNCTION {function}()'))
            if not current['capture_enabled']:
                connection.execute(text(f'ALTER TABLE {table} DISABLE TRIGGER console_batch_parent_capture'))
        elif connection.dialect.name == 'sqlite':
            for operation in ('UPDATE','DELETE'):
                name = 'console_batch_parent_'+table+'_'+operation.lower()
                changed = f'OLD.id IS NOT NEW.id OR OLD.{owner} IS NOT NEW.{owner}' if operation == 'UPDATE' else 'true'
                connection.execute(text('DROP TRIGGER IF EXISTS '+name))
                connection.execute(text(f'''CREATE TRIGGER {name} AFTER {operation}{' OF id,'+owner if operation == 'UPDATE' else ''}
                  ON {table} WHEN ({changed}) AND {_sqlite_active(managed)}
                  BEGIN {sqlite_parent_body(table, operation)} END'''))
        else:
            raise ValueError('Unsupported Batch parent capture database')
