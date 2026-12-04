"""Exact, incrementally invalidated Batch/history/archive namespace equality.

The finite baseline visits both derived PKs, never operational result history.
Transactional triggers retain every changed key, including below the frontier
and after baseline EOF. Equal keys need no permanent per-key proof: their
equality remains true until the next mutation queues them again. Only Root's
admitted, locked transaction may advance this proof; no HTTP helper does so.
"""

from datetime import timedelta

from sqlalchemy import (BigInteger, Column, DateTime, Index, Integer, MetaData,
                        String, Table, delete, func, inspect, select, text, tuple_, update)

from app import console_batch_results as results, console_batch_reasons as reasons

VERSION = 3
MAX_PAGE = 512
HISTORY_PAGE = 8
FAMILIES = ('counts', 'reasons', 'history', 'archive')
metadata = MetaData()
control = Table('console_batch_validation_control', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('execution_id', String(32), primary_key=True),
    Column('active_tenant', String(64), nullable=False),
    Column('active_generation', String(32), nullable=False),
    Column('candidate_generation', String(32), nullable=False),
    Column('policy_version', Integer, nullable=False),
    Column('phase', String(16), nullable=False),
    Column('cursor_attempt', BigInteger, nullable=False),
    Column('cursor_key', String(128), nullable=False),
    Column('counts_ceiling_attempt', BigInteger, nullable=False),
    Column('counts_ceiling_key', String(128), nullable=False),
    Column('reasons_ceiling_attempt', BigInteger, nullable=False),
    Column('reasons_ceiling_key', String(128), nullable=False),
    Column('history_ceiling_attempt', BigInteger, nullable=False, server_default=text('0')),
    Column('history_ceiling_key', String(128), nullable=False, server_default=text("''")),
    Column('archive_ceiling_attempt', BigInteger, nullable=False, server_default=text('0')),
    Column('archive_ceiling_key', String(128), nullable=False, server_default=text("''")),
    Column('turn', BigInteger, nullable=False),
    Column('service_turn', BigInteger, nullable=False),
    Column('comparisons', BigInteger, nullable=False))
dirty = Table('console_batch_validation_dirty', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('execution_id', String(32), primary_key=True),
    Column('family', String(16), primary_key=True),
    Column('attempt_id', BigInteger, primary_key=True),
    Column('row_key', String(128), primary_key=True),
    Column('retry_at', DateTime(timezone=True), nullable=False),
    Column('error_code', String(80)),
    Index('ix_console_batch_validation_work', 'tenant_id', 'execution_id', 'retry_at',
          'family', 'attempt_id', 'row_key'))


def _source(family):
    from app import console_read_models as rm
    if family == 'counts':
        return rm.cells, rm.cells.c.scope_id, rm.cells.c.dimension
    if family == 'reasons':
        return reasons.groups, reasons.groups.c.attempt_id, reasons.groups.c.reason_id
    if family == 'history':
        from app import console_report_records as records
        # Existing proof storage names are retained: attempt_id holds the
        # history entity ID, row_key its kind. No duplicate per-key MATCH rows.
        return records.records, records.records.c.entity_id, records.records.c.entity_type
    if family == 'archive':
        from app import console_archive_index as archive
        return archive.nodes, archive.nodes.c.node_id, archive.nodes.c.artifact_id
    raise ValueError('Unknown Batch comparison family')


def _keys(tenant, family):
    table, attempt, key = _source(family)
    query = select(attempt.label('attempt_id'), key.label('row_key')).where(table.c.tenant_id == tenant)
    if family == 'counts':
        query = query.where(table.c.scope_type == results.SCOPE)
    return query, attempt, key


def _order(family, identity, key):
    # Histories use their real (tenant,kind,id) PK, not an unindexed id-first
    # sweep over mixed history kinds. Stored key tuples remain (id,kind).
    return (key, identity) if family in {'history', 'archive'} else (identity, key)


def _identity(connection, job):
    from app import console_read_models as rm
    rows = list(connection.execute(select(rm.control.c.id, rm.control.c.tenant_id, rm.control.c.generation)
        .where(rm.control.c.id.in_((1, 2)))).mappings())
    owners = {row['id']: row for row in rows}
    if (set(owners) != {1, 2} or owners[1]['tenant_id'] != job['active_tenant']
            or owners[2]['tenant_id'] != job['candidate_tenant']
            or owners[1]['generation'] != job['active_generation']
            or job['active_tenant'] == job['candidate_tenant']):
        raise ValueError('Batch comparison generation changed')
    return dict(tenant_id=job['candidate_tenant'], execution_id=job['execution_id'],
        active_tenant=job['active_tenant'], active_generation=owners[1]['generation'],
        candidate_generation=owners[2]['generation'], policy_version=VERSION)


def _where(table, job):
    return (table.c.tenant_id == job['candidate_tenant']) & (table.c.execution_id == job['execution_id'])


def get(connection, job):
    return connection.execute(select(control).where(_where(control, job))).mappings().first()


def _check(connection, job, row, *, legacy=False):
    expected = _identity(connection, job)
    if legacy and row is not None and row['policy_version'] in (1, 2):
        expected['policy_version'] = row['policy_version']
    if row is None or any(row[name] != value for name, value in expected.items()):
        raise ValueError('Batch comparison identity or policy changed')


def prepare(connection, job):
    from app import console_read_models as rm, console_generation_context as context
    context.require_active()
    row = get(connection, job)
    if row is not None:
        _check(connection, job, row, legacy=True)
        if row['phase'] != 'RESEED' and row['policy_version'] == VERSION:
            return row
    values = _identity(connection, job)
    for family in FAMILIES:
        # At most two indexed descending PK seeks and a two-row merge. Use
        # database collation, not Python ordering, for the string suffix.
        pages = []
        for tenant in (job['active_tenant'], job['candidate_tenant']):
            query, attempt, key = _keys(tenant, family)
            pages.append(query.order_by(*(column.desc() for column in _order(family, attempt, key))).limit(1).subquery())
        merged = select(pages[0]).union_all(select(pages[1])).subquery()
        last = connection.execute(select(merged).order_by(*(column.desc() for column in
            _order(family, merged.c.attempt_id, merged.c.row_key))).limit(1)).first()
        values[family+'_ceiling_attempt'], values[family+'_ceiling_key'] = tuple(last) if last else (0, '')
    values.update(phase='counts', cursor_attempt=0, cursor_key='')
    if row is None:
        connection.execute(control.insert().values(**values, turn=0, service_turn=0, comparisons=0))
    else:
        connection.execute(update(control).where(_where(control, job)).values(**values))
    return get(connection, job)


def _enroll(connection, job, family, keys):
    from app import console_read_models as rm
    if not keys:
        return
    if connection.dialect.name == 'postgresql':
        from sqlalchemy.dialects.postgresql import insert
    else:
        from sqlalchemy.dialects.sqlite import insert
    connection.execute(insert(dirty).on_conflict_do_nothing(
        index_elements=['tenant_id', 'execution_id', 'family', 'attempt_id', 'row_key']),
        [dict(tenant_id=job['candidate_tenant'], execution_id=job['execution_id'],
            family=family, attempt_id=attempt, row_key=key, retry_at=rm.now()) for attempt, key in keys])


def _seed(connection, job, row, limit):
    family = row['phase']
    cursor = row['cursor_attempt'], row['cursor_key']
    ceiling = row[family+'_ceiling_attempt'], row[family+'_ceiling_key']
    pages = []
    for tenant in (job['active_tenant'], job['candidate_tenant']):
        query, attempt, key = _keys(tenant, family)
        order = _order(family, attempt, key)
        pages.append(query.where(tuple_(*order) > _order(family, *cursor), tuple_(*order) <= _order(family, *ceiling))
            .order_by(*order).limit(limit).subquery())
    merged = select(pages[0]).union(select(pages[1])).subquery()
    keys = list(connection.execute(select(merged).order_by(*_order(family, merged.c.attempt_id, merged.c.row_key)).limit(limit)))
    _enroll(connection, job, family, keys)
    values = dict(cursor_attempt=keys[-1][0] if keys else cursor[0], cursor_key=keys[-1][1] if keys else cursor[1])
    if len(keys) < limit:
        index = FAMILIES.index(family)+1
        values.update(phase=FAMILIES[index] if index < len(FAMILIES) else 'DONE', cursor_attempt=0, cursor_key='')
    connection.execute(update(control).where(_where(control, job)).values(**values))
    return max(1, len(keys))


def _value(connection, tenant, family, identity, key):
    from app import console_read_models as rm
    results._identity(identity)
    if family == 'counts':
        # Do not ignore an extra same-attempt dimension in either namespace.
        if key != results.DIMENSION:
            raise ValueError('Unexpected Batch comparison counter dimension')
        return results.counts(connection, tenant, identity)
    if family == 'history':
        from app import console_report_records as records, console_report_history_comparison as histories
        if key not in records.KINDS:
            raise ValueError('Unknown report history kind')
        table = records.records
        row = connection.execute(select(table.c.entity_id, table.c.wave_id, table.c.record_kind, table.c.order_at,
            func.substr(table.c.payload_json, 1, records.MAX_PACKET+1).label('body')).where(
                table.c.tenant_id == tenant, table.c.entity_type == key, table.c.entity_id == identity)).mappings().first()
        return histories.decode_record(key, row) if row is not None else None
    if family == 'archive':
        from app import console_archive_key_comparison as archive_comparison
        return archive_comparison.value(connection, tenant, key, identity)
    if family != 'reasons':
        raise ValueError('Unknown Batch comparison family')
    table = reasons.groups
    row = connection.execute(select(*reasons.read_columns()).where(table.c.tenant_id == tenant,
        table.c.attempt_id == identity, table.c.reason_id == key)).mappings().first()
    if row is None:
        return None
    decoded = reasons.decode(row)
    return {name: value for name, value in row.items() if name not in {'tenant_id','samples_json'}} | dict(samples=decoded['sample_keys'])


def advance(connection, job, limit):
    """One fair seed OR exact-key page, charged to the caller's shared budget."""
    from app import console_read_models as rm, console_generation_context as context
    context.require_active()
    if type(limit) is not int or not 1 <= limit <= MAX_PAGE:
        raise ValueError('Invalid Batch comparison budget')
    row = prepare(connection, job)
    if row['phase'] not in (*FAMILIES, 'DONE'):
        raise ValueError('Unknown Batch comparison phase')
    stamp = rm.now()
    # Baseline and hot invalidations must not starve each other. The finite
    # frontier is never reset, even if a key below it is edited repeatedly.
    connection.execute(update(control).where(_where(control, job)).values(turn=control.c.turn+1))
    if row['phase'] != 'DONE' and row['turn'] % 2 == 0:
        return _seed(connection, job, row, limit)
    # Keep the existing due-time prefix seek: filtering out a family before
    # LIMIT could scan unbounded ready history keys. Fetch bounded IDs, then
    # cap the large-body portion without reducing numeric-only throughput.
    work = list(connection.execute(select(dirty).where(_where(dirty, job), dirty.c.retry_at <= stamp)
        .order_by(dirty.c.retry_at, dirty.c.family, dirty.c.attempt_id, dirty.c.row_key)
        .limit(limit).with_for_update()).mappings())
    page, history_count = [], 0
    for item in work:
        if item['family'] == 'history':
            if history_count == HISTORY_PAGE: break
            history_count += 1
        page.append(item)
    for item in page:
        where = _where(dirty, job) & (dirty.c.family == item['family']) & (
            dirty.c.attempt_id == item['attempt_id']) & (dirty.c.row_key == item['row_key'])
        error = None
        try:
            left = _value(connection, job['active_tenant'], item['family'], item['attempt_id'], item['row_key'])
            right = _value(connection, job['candidate_tenant'], item['family'], item['attempt_id'], item['row_key'])
            if rm.dumps(left) != rm.dumps(right):
                error = 'CONTENT_MISMATCH'
        except (ValueError, TypeError, rm.ProjectionUnavailable) as problem:
            error = type(problem).__name__
        if error:
            connection.execute(update(dirty).where(where).values(error_code=error, retry_at=stamp+timedelta(seconds=30)))
        else:
            connection.execute(delete(dirty).where(where))
    if page:
        connection.execute(update(control).where(_where(control, job)).values(comparisons=control.c.comparisons+len(page)))
        return len(page)
    if row['phase'] != 'DONE':
        return _seed(connection, job, row, limit)
    return 0


def pending(connection, job):
    row = get(connection, job)
    if row is None:
        return True
    _check(connection, job, row, legacy=True)
    if row['policy_version'] != VERSION:
        return True  # Known older proof requires an admitted reseed, not reuse.
    return row['phase'] != 'DONE' or connection.execute(select(dirty.c.attempt_id).where(_where(dirty, job)).limit(1)).first() is not None


def diagnostics(connection, job):
    """Read-only proof metadata and <=20 dirty IDs; no provider/sample text."""
    row = get(connection, job)
    work = list(connection.execute(select(dirty).where(_where(dirty, job))
        .order_by(dirty.c.retry_at, dirty.c.family, dirty.c.attempt_id, dirty.c.row_key).limit(21)).mappings())
    return dict(prepared=row is not None, control=dict(row) if row is not None else None,
        pending_work=dict(count_lower_bound=len(work), more=len(work)>20,
            items=[dict(item) for item in work[:20]]))


def _batch_configured(connection, job):
    from app import console_batch_recovery as recovery
    return connection.execute(select(recovery.bootstrap.c.tenant_id).where(
        recovery.bootstrap.c.tenant_id.in_((job['active_tenant'], job['candidate_tenant']))).limit(1)).first() is not None


def configured(connection, job):
    """Batch, current frames or saved index intent requires the shared proof."""
    from app import console_wave_report_frames as frames, console_archive_index as archive
    return _batch_configured(connection, job) or connection.execute(select(frames.control.c.tenant_id).where(
        frames.control.c.tenant_id.in_((job['active_tenant'], job['candidate_tenant']))).limit(1)).first() is not None or connection.execute(
            select(archive.bootstrap.c.tenant_id).where(archive.bootstrap.c.tenant_id.in_(
                (job['active_tenant'], job['candidate_tenant']))).limit(1)).first() is not None


def fence(connection, job, *, comparison=True):
    from app import console_read_models as rm, console_batch_driver as driver, console_batch_activation as activation
    if not configured(connection, job):
        return None
    rows = list(connection.execute(select(rm.control).where(rm.control.c.id.in_((1, 2)))).mappings())
    if len(rows) != 2:
        return 'BATCH_GENERATION_PENDING'
    batch_configured = _batch_configured(connection, job)
    from app import console_archive_index as archive, console_recovery_fragments as archive_source
    archive_configured = connection.execute(select(archive.bootstrap.c.tenant_id).where(
        archive.bootstrap.c.tenant_id.in_((job['active_tenant'], job['candidate_tenant']))).limit(1)).first() is not None
    from contextlib import nullcontext
    from app import console_generation_context as context, console_report_records as records, console_report_history_pages as pages
    for current in rows:
        prefix = 'ACTIVE_' if current['id'] == 1 else 'CANDIDATE_'
        if batch_configured and driver.checkpoint(connection, current) is None:
            return prefix+'BATCH_INTENT_PENDING'
        if batch_configured and not activation.ready(connection, current):
            return prefix+'BATCH_CAPTURE_PENDING'
        if batch_configured and driver.pending(connection, current):
            return prefix+'BATCH_INPUT_PENDING'
        with context.candidate() if current['id'] == 2 else nullcontext():
            if not records.ready(connection, current):
                return prefix+'REPORT_HISTORY_PENDING'
            if archive_configured:
                checkpoint = archive._seed(connection, current)
                if checkpoint and checkpoint['protocol'] != archive.VERSION:
                    return prefix+'ARCHIVE_PROTOCOL_PENDING'
                if not archive_source.ready(connection):
                    return 'ARCHIVE_CAPTURE_PENDING'
                # No checkpoint and no saved inputs is a legitimate empty
                # candidate; a retained empty old checkpoint is not intent.
                if archive.pending(connection, current):
                    return prefix+'ARCHIVE_INPUT_PENDING'
    if not pages.ready(connection):
        return 'REPORT_HISTORY_TRACKING_PENDING'
    if not triggers_ready(connection):
        return 'BATCH_INVALIDATION_PENDING'
    if comparison and pending(connection, job):
        return 'BATCH_COMPARISON_PENDING'
    return None


def triggers_ready(connection):
    for family, table in (('counts', 'console_read_cells'), ('reasons', 'console_batch_reason_groups'),
                          ('history', 'console_report_records'), ('archive', 'console_archive_nodes')):
        name = 'console_batch_validation_'+family
        if connection.dialect.name == 'postgresql':
            if not connection.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE "
                    "tgrelid=to_regclass(:table) AND tgname=:name AND tgenabled='O' AND NOT tgisinternal)"),
                    dict(table=table, name=name)):
                return False
        elif connection.dialect.name == 'sqlite':
            for operation in ('insert', 'update', 'delete'):
                if not connection.scalar(text("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE "
                        "type='trigger' AND tbl_name=:table AND name=:name)"),
                        dict(table=table, name=name+'_'+operation)):
                    return False
        else:
            return False
    return True


def _history_guard():
    # Ordinary rebuilds without either optional producer must not accumulate
    # an unserviced history inbox in the candidate that later becomes active.
    # An explicitly prepared proof also captures changes (CLI/tests), even
    # when the ordinary producer policy is still off.
    return """AND (EXISTS(SELECT 1 FROM console_batch_validation_control c
      WHERE c.tenant_id=j.candidate_tenant AND c.execution_id=j.execution_id)
      OR EXISTS(SELECT 1 FROM console_batch_owner_bootstrap b WHERE b.tenant_id IN (j.active_tenant,j.candidate_tenant))
      OR EXISTS(SELECT 1 FROM console_wave_report_frame_control f WHERE f.tenant_id IN (j.active_tenant,j.candidate_tenant))
      OR EXISTS(SELECT 1 FROM console_archive_bootstrap a WHERE a.tenant_id IN (j.active_tenant,j.candidate_tenant)))"""


def _notification(alias, family, attempt, key):
    return f"""INSERT INTO console_batch_validation_dirty
      (tenant_id,execution_id,family,attempt_id,row_key,retry_at,error_code)
      SELECT j.candidate_tenant,j.execution_id,'{family}',{alias}.{attempt},{alias}.{key},CURRENT_TIMESTAMP,NULL
      FROM console_generation_rebuild j JOIN console_generation_validation_control v ON v.execution_id=j.execution_id
      WHERE j.id=1 AND j.state IN ('COHORT','PINNING','COPYING','BUILDING','VALIDATING','READY')
        AND {alias}.tenant_id IN (j.active_tenant,j.candidate_tenant)
        {f"AND {alias}.scope_type='batch-attempt'" if family == 'counts' else ''}
        {_history_guard() if family in {'history', 'archive'} else ''}
      ON CONFLICT(tenant_id,execution_id,family,attempt_id,row_key) DO UPDATE
        SET retry_at=CURRENT_TIMESTAMP,error_code=NULL;"""


def install(connection):
    """Metadata only. Triggers observe derived rows, not provider history."""
    metadata.create_all(connection)
    from app import console_report_records as records
    records.metadata.create_all(connection)
    from app import console_archive_index as archive
    archive.metadata.create_all(connection)
    # Additive constant-default metadata only; old proofs are reseeded by
    # prepare under Root admission, never scanned or upgraded at startup.
    columns = {column['name'] for column in inspect(connection).get_columns(control.name)}
    for name, declaration in (('history_ceiling_attempt', 'BIGINT NOT NULL DEFAULT 0'),
                              ('history_ceiling_key', "VARCHAR(128) NOT NULL DEFAULT ''"),
                              ('archive_ceiling_attempt', 'BIGINT NOT NULL DEFAULT 0'),
                              ('archive_ceiling_key', "VARCHAR(128) NOT NULL DEFAULT ''")):
        if name not in columns:
            connection.execute(text(f'ALTER TABLE {control.name} ADD COLUMN {name} {declaration}'))
    invalidation = """UPDATE console_generation_validation_control SET
        state=CASE WHEN state='READY' THEN 'VALIDATING' ELSE state END,
        ready_at=NULL,mutation_version=mutation_version+1 WHERE execution_id IN
        (SELECT execution_id FROM console_generation_rebuild WHERE id=1 AND state IN
          ('COHORT','PINNING','COPYING','BUILDING','VALIDATING','READY'));
        UPDATE console_generation_rebuild SET state='VALIDATING' WHERE id=1 AND state='READY';"""
    def invalidate_gap():
        # Reinstalling a missing derived trigger must not silently preserve a
        # pre-gap proof. Record small intent only; Root refreshes finite ceilings
        # in its admitted unit. Existing dirty keys/backoff and counters survive.
        if connection.execute(text("""SELECT c.execution_id FROM console_generation_rebuild j
          JOIN console_batch_validation_control c ON c.tenant_id=j.candidate_tenant AND c.execution_id=j.execution_id
          WHERE j.id=1 AND j.state IN ('COHORT','PINNING','COPYING','BUILDING','VALIDATING','READY')
            AND c.policy_version IN (1,2,:policy) LIMIT 1"""), dict(policy=VERSION)).first() is None:
            return
        connection.execute(text("""UPDATE console_batch_validation_control SET phase='RESEED'
          WHERE policy_version IN (1,2,:policy) AND (tenant_id,execution_id) IN (SELECT candidate_tenant,execution_id
            FROM console_generation_rebuild WHERE id=1 AND state IN
            ('COHORT','PINNING','COPYING','BUILDING','VALIDATING','READY'))"""), dict(policy=VERSION))
        connection.execute(text(invalidation.split(';')[0]))
        connection.execute(text("UPDATE console_generation_rebuild SET state='VALIDATING' WHERE id=1 AND state='READY'"))
    for family, table, attempt, key in (('counts','console_read_cells','scope_id','dimension'),
                                       ('reasons','console_batch_reason_groups','attempt_id','reason_id'),
                                       ('history','console_report_records','entity_id','entity_type'),
                                       ('archive','console_archive_nodes','node_id','artifact_id')):
        old, new = _notification('OLD', family, attempt, key), _notification('NEW', family, attempt, key)
        name = 'console_batch_validation_'+family
        if connection.dialect.name == 'postgresql':
            if connection.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass(:table) AND tgname=:name)"),
                    dict(table=table, name=name)):
                continue
            invalidate_gap()
            # Unchanged upserts do not invalidate a proven key or postpone a
            # mismatch's backoff. Values include samples, even with same counts.
            connection.execute(text(f"""CREATE OR REPLACE FUNCTION {name}() RETURNS trigger
              LANGUAGE plpgsql AS $fn$ DECLARE touched boolean:=false; affected integer; BEGIN
              IF TG_OP='UPDATE' AND OLD IS NOT DISTINCT FROM NEW THEN RETURN NULL; END IF;
              IF TG_OP<>'INSERT' THEN {old} GET DIAGNOSTICS affected=ROW_COUNT; touched:=affected>0; END IF;
              IF TG_OP<>'DELETE' THEN {new} GET DIAGNOSTICS affected=ROW_COUNT; touched:=touched OR affected>0; END IF;
              IF touched THEN {invalidation} END IF;
              RETURN NULL; END $fn$"""))
            connection.execute(text(f'CREATE TRIGGER {name} AFTER INSERT OR UPDATE OR DELETE ON {table} '
                f'FOR EACH ROW EXECUTE FUNCTION {name}()'))
        elif connection.dialect.name == 'sqlite':
            for operation, alias in (('INSERT','NEW'), ('UPDATE','NEW'), ('DELETE','OLD')):
                if not connection.scalar(text("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' AND name=:name)"),
                        dict(name=name+'_'+operation.lower())):
                    invalidate_gap()
                owners = f'{alias}.tenant_id IN (j.active_tenant,j.candidate_tenant)'
                scope = f" AND {alias}.scope_type='batch-attempt'" if family == 'counts' else ''
                if operation == 'UPDATE':
                    owners = '(NEW.tenant_id IN (j.active_tenant,j.candidate_tenant) OR OLD.tenant_id IN (j.active_tenant,j.candidate_tenant))'
                    scope = " AND (NEW.scope_type='batch-attempt' OR OLD.scope_type='batch-attempt')" if family == 'counts' else ''
                    source = _source(family)[0]
                    # SQLite lacks row IS DISTINCT FROM, retain NULL semantics.
                    scope += ' AND NOT ('+' AND '.join(f'OLD.{c.name} IS NEW.{c.name}' for c in source.c)+')'
                if family in {'history', 'archive'}: scope += ' '+_history_guard()
                connection.execute(text(f"""CREATE TRIGGER IF NOT EXISTS {name}_{operation.lower()}
                  AFTER {operation} ON {table} WHEN EXISTS
                  (SELECT 1 FROM console_generation_rebuild j JOIN console_generation_validation_control v ON v.execution_id=j.execution_id
                    WHERE j.id=1 AND j.state IN ('COHORT','PINNING','COPYING','BUILDING','VALIDATING','READY') AND {owners}{scope}) BEGIN
                  {old if operation == 'UPDATE' else ''}{new if operation != 'DELETE' else old}{invalidation}
                  END"""))
        else:
            raise ValueError('Unsupported Batch comparison database')
