"""Project-local bootstrap coverage in Root's existing, bounded apply lane.

The existing scope cursor catalog stores coverage, NOT totals. Indexed source
pages go through Root's normal payload/apply/compensation and inventory member
publication. No second worker, aggregate, reader promotion or HTTP writes.
"""
import json

from sqlalchemy import and_, inspect, or_, select, text, update

from app import console_generation_context as context
from app import console_inventory_generations as inventory
from app import console_read_scope as scopes

KIND = 'executive-objects-v1'
ROTATION = 'executive-inputs-v1'
SCAN_ROTATION = 'executive-scans-v1'
MAX_SOURCES = 5000


def _key(current, source_id, kind=KIND):
    c = scopes.cursors.c
    return (c.tenant_id == current['tenant_id'], c.entity_type == kind, c.owner_id == source_id)


def _decode(row):
    try:
        data = json.loads(row['cursor_key'])
        if (set(data) != {'generation', 'token', 'key'} or not isinstance(data['key'], (str, type(None)))
                or len(row['cursor_key'].encode()) > 16384):
            return None
        return data
    except (ValueError, TypeError, KeyError):
        return None


def _matches(current, row, source):
    data = _decode(row) if row else None
    return bool(data and data['generation'] == current['generation']
                and data['token'] == inventory.completion(source) and data['token'])


def _project_rows(payload):
    rows = payload.get('sources')
    if (not isinstance(rows, list) or len(rows) > MAX_SOURCES or any(
            not isinstance(row, dict) or type(row.get('source_id')) is not int or row['source_id'] <= 0
            or not isinstance(row.get('partial_inventory'), dict) for row in rows)
            or len({row['source_id'] for row in rows}) != len(rows)):
        from app import console_read_models as rm
        raise rm.ProjectionUnavailable('EXECUTIVE_SNAPSHOT_INVALID')
    return rows


def enabled(connection, current):
    if (context.slot() != 1 or current['baseline_complete'] or not current['capture_enabled']
            or current['state'] == 'SUSPENDED' or scopes.configuration(connection)['kind'] != 'ALL'):
        return False
    from app import executive_export_policy as policy
    if not inspect(connection).has_table(policy.settings.name):
        return False
    if connection.scalar(select(policy.settings.c.automatic_summaries).where(policy.settings.c.id == 1)) is not True:
        return False
    # Never silently substitute a full source scan on an old/broken schema.
    # This checks only index metadata; no DDL or inventory validation here.
    return any(index['column_names'][:3] == ['source_id', 'object_key', 'id']
               for index in inspect(connection).get_indexes('objects'))


def _source(connection, source_id, *, lock=False):
    # Only work admission may skip a busy row; it is never completeness proof.
    suffix = ' FOR SHARE SKIP LOCKED' if lock and connection.dialect.name == 'postgresql' else ''
    return connection.execute(text('SELECT * FROM sources WHERE id=:id'+suffix), {'id': source_id}).mappings().first()


def _unfinished(connection, current, excluded=()):
    # Cached discovery counts are scheduling HINTS only, never denominators or
    # completeness evidence. The existing source/key/id index supplies objects.
    base = ('SELECT s.id FROM sources s LEFT JOIN console_read_scope_cursors c '
        'ON c.tenant_id=:tenant AND c.entity_type=:kind AND c.owner_id=s.id '
        "WHERE s.status='DISCOVERED' AND s.discovery_completed_at IS NOT NULL "
        'AND (c.owner_id IS NULL OR c.done=false) ')
    args = {'tenant': current['tenant_id'], 'kind': KIND}
    if excluded:
        base += 'AND s.id NOT IN ('+','.join(':skip'+str(i) for i in range(len(excluded)))+') '
        args.update({'skip'+str(i):identity for i,identity in enumerate(excluded)})
    if int(current['version']) % 16 == 5:
        # Inaccurate/missing hints cannot let one huge source monopolize the
        # priority lane. Give every unfinished source a finite rotating turn.
        after = connection.scalar(select(scopes.cursors.c.cursor_id).where(*_key(current, 0, SCAN_ROTATION))) or 0
        identity = connection.scalar(text(base+'AND s.id>:after ORDER BY s.id LIMIT 1'), dict(args, after=after))
        if identity is None:
            identity = connection.scalar(text(base+'ORDER BY s.id LIMIT 1'), args)
        if identity is not None:
            _rotation(connection, current, SCAN_ROTATION, identity)
        return identity
    return connection.scalar(text(base+'ORDER BY coalesce(s.discovery_objects_inserted,0),s.id LIMIT 1'), args)


def _rotation(connection, current, kind, identity):
    from app import console_read_models as rm
    rm._upsert(connection, scopes.cursors, dict(tenant_id=current['tenant_id'], entity_type=kind, owner_id=0,
        cursor_key='{}', cursor_id=identity, done=False), ('tenant_id', 'entity_type', 'owner_id'), ('cursor_id',))


def _completed_turn(connection, current, excluded=()):
    """One rotating source per turn; neither a hot source nor empty probes starve others."""
    c = scopes.cursors
    after = connection.scalar(select(c.c.cursor_id).where(*_key(current, 0, ROTATION))) or 0
    base = select(c.c.owner_id).where(c.c.tenant_id == current['tenant_id'], c.c.entity_type == KIND, c.c.done.is_(True))
    if excluded:
        base = base.where(c.c.owner_id.not_in(excluded))
    identity = connection.scalar(base.where(c.c.owner_id > after).order_by(c.c.owner_id).limit(1))
    if identity is None:
        identity = connection.scalar(base.order_by(c.c.owner_id).limit(1))
    if identity is not None:
        _rotation(connection, current, ROTATION, identity)
    return identity


def _inputs(connection, current, source, limit):
    """Fixed index-prefix pages, including metadata with no source_id in old bootstrap rows."""
    from app import console_read_models as rm
    table = rm.changes
    predicates = [table.c.source_id == source['id'], table.c.previous_source_id == source['id'],
        and_(table.c.entity_type == 'sources', table.c.entity_id == source['id'])]
    if source.get('migration_project_id') is not None:
        predicates.append(and_(table.c.entity_type == 'migration_projects', table.c.entity_id == source['migration_project_id']))
    if source.get('aws_connection_id') is not None:
        predicates.append(and_(table.c.entity_type == 'aws_connections', table.c.entity_id == source['aws_connection_id']))
    rows, seen, spent = [], set(), 0
    for owner in rm.capture_namespace.input_tenants(current):
        for predicate in predicates:
            if spent >= limit:
                return rows, spent-len(rows)
            # There is no source/type/id ordering index on this inbox. Sorting
            # a source's entire backlog would defeat LIMIT. Bound candidates
            # FIRST, then lock exact PKs, never walk an unbounded locked prefix.
            query = select(table).where(table.c.tenant_id == owner, predicate).limit(limit-spent)
            for row in connection.execute(query).mappings():
                key = row['tenant_id'], row['entity_type'], row['entity_id']
                if key not in seen:
                    seen.add(key); spent += 1
                    locked = select(table).where(table.c.tenant_id == key[0],
                        table.c.entity_type == key[1], table.c.entity_id == key[2])
                    if connection.dialect.name == 'postgresql':
                        locked = locked.with_for_update(skip_locked=True)
                    actual = connection.execute(locked).mappings().first()
                    if actual is not None:
                        rows.append(actual)
    return rows, spent-len(rows)


def page(connection, current, limit):
    """Offer a bounded page; advance its cursor only after Root actually applies it."""
    empty = dict(work=[], selected=[], source=None, rows=[], eof=False, overhead=0)
    if limit <= 0 or not enabled(connection, current):
        return empty
    skipped = []
    source = None
    for _ in range(inventory.MAX_SOURCE_PROBES):
        source_id = _completed_turn(connection, current, skipped) if int(current['version']) % 8 < 4 else None
        if source_id is None:
            source_id = _unfinished(connection, current, skipped)
        if source_id is None:
            break
        skipped.append(source_id)
        candidate = _source(connection, source_id, lock=True)
        if candidate and inventory.completion(candidate):
            source = candidate
            break
    if source is None:
        return empty
    cursor = connection.execute(select(scopes.cursors).where(*_key(current, source_id))).mappings().first()
    if not _matches(current, cursor, source):
        data = dict(generation=current['generation'], token=inventory.completion(source), key=None)
        from app import console_read_models as rm
        rm._upsert(connection, scopes.cursors, dict(tenant_id=current['tenant_id'], entity_type=KIND,
            owner_id=source_id, cursor_key=json.dumps(data), cursor_id=0, done=False),
            ('tenant_id', 'entity_type', 'owner_id'), ('cursor_key', 'cursor_id', 'done'))
        cursor = dict(cursor_key=json.dumps(data), cursor_id=0, done=False)
    if cursor['done']:
        selected, overhead = _inputs(connection, current, source, limit)
        return dict(empty, work=selected, selected=selected, overhead=overhead)
    data = _decode(cursor)
    after = '' if data['key'] is None else ' AND (object_key,id)>(:key,:id)'
    rows = list(connection.execute(text('SELECT id,object_key FROM objects WHERE source_id=:source'+after+
        ' ORDER BY object_key,id LIMIT :limit'), dict(source=source_id, key=data['key'], id=cursor['cursor_id'], limit=limit)).mappings())
    # EOF itself is a paid Root entity (also publishes a genuinely empty source).
    work = [dict(entity_type='objects', entity_id=row['id']) for row in rows] or [dict(entity_type='sources', entity_id=source_id)]
    return dict(empty, work=work, source=source, rows=rows, eof=len(rows) < limit)


def acknowledge(connection, current, page, consumed):
    if page['source'] is None:
        return
    applied = set(consumed)
    rows = page['rows']
    prefix = []
    for row in rows:
        if ('objects', row['id']) not in applied:
            break
        prefix.append(row)
    if not prefix and (rows or ('sources', page['source']['id']) not in applied):
        return
    if not rows:
        connection.execute(update(scopes.cursors).where(*_key(current, page['source']['id'])).values(done=page['eof']))
        return  # EOF preserves the last applied key, including across restarts.
    values = dict(generation=current['generation'], token=inventory.completion(page['source']),
        key=prefix[-1]['object_key'] if prefix else None)
    connection.execute(update(scopes.cursors).where(*_key(current, page['source']['id'])).values(
        cursor_key=json.dumps(values), cursor_id=prefix[-1]['id'] if prefix else 0,
        done=page['eof'] and len(prefix) == len(rows)))


def covered(connection, current, source):
    row = connection.execute(select(scopes.cursors).where(*_key(current, source['id']))).mappings().first()
    return bool(row and row['done'] and _matches(current, row, source))


def advance_inventory(connection, current, limit):
    """Reuse the same frozen inventory generations, only for proven sources."""
    from app import console_read_models as rm
    if not rm.transfer_evidence.ready(connection, current):
        # This imports only the old per-source maxima catalog, not objects.
        # Publish the initial source point after its retained timestamp exists.
        return dict(processed=0, touched=set())
    c, h = scopes.cursors.c, inventory.heads.c
    candidates = list(connection.scalars(select(c.owner_id).join(inventory.heads,
        and_(h.tenant_id == c.tenant_id, h.source_id == c.owner_id)).where(
        c.tenant_id == current['tenant_id'], c.entity_type == KIND, c.done.is_(True), h.paused.is_(False),
        or_(h.building_generation.is_not(None), and_(h.complete.is_(True), or_(
            h.active_token.is_(None), h.active_token != h.requested_token, h.rebuild_requested.is_(True)))))
        .order_by(h.checked_at.asc().nulls_first(), c.owner_id).limit(inventory.MAX_SOURCE_PROBES)))
    for candidate in candidates:
        source = _source(connection, candidate, lock=True)
        if source is None:
            # A locked row is not a deleted source or an invalid checkpoint.
            # Rotate this bounded prefix so >8 busy sources cannot starve a
            # ready source behind them. Only scheduling metadata changes.
            connection.execute(update(inventory.heads).where(h.tenant_id == current['tenant_id'],
                h.source_id == candidate).values(checked_at=rm.now()))
            continue
        if not covered(connection, current, source):
            connection.execute(update(scopes.cursors).where(*_key(current, candidate)).values(done=False))
            return dict(processed=1, touched={candidate})
        advanced = inventory.advance(connection, current['tenant_id'], limit, source_id=candidate,
            covered_bootstrap=True)
        if advanced['processed']:
            return advanced
    return dict(processed=0, touched=set())


def pending(connection, current, source_id, *, before=None):
    """Coverage makes only UNKNOWN-OWNER BOOTSTRAP objects irrelevant locally.

    Real/late/moved changes are never waived. Prefix seeks use existing indexes.
    """
    return _pending_sources(connection, current, [source_id], before=before)


def _pending_sources(connection, current, ids, *, before=None):
    from app import console_read_models as rm
    table = rm.changes
    for owner in rm.capture_namespace.input_tenants(current):
        base = select(table.c.entity_id).where(table.c.tenant_id == owner)
        if before is not None:
            base = base.where(table.c.queued_at <= before)
        for predicate in (table.c.source_id.in_(ids), table.c.previous_source_id.in_(ids),
                and_(table.c.entity_type == 'sources', table.c.entity_id.in_(ids)),
                and_(table.c.entity_type == 'objects', table.c.source_id.is_(None), table.c.bootstrap.is_(False))):
            if connection.execute(base.where(predicate).limit(1)).first() is not None:
                return True
    # Opt-in raw capture is an independent input protocol, not proof of native
    # inbox emptiness. Its own source/settings fence must also be clear.
    from app import console_source_raw_epochs as raw
    if connection.dialect.name == 'postgresql' and raw.requested(connection):
        if not raw.ready(connection) or connection.execute(select(raw.changes.c.source_id).where(
                raw.changes.c.source_id.in_([0, *ids])).limit(1)).first() is not None:
            return True
    return False


def project_complete(connection, current, project_id, payload):
    """Small read-only membership/token checks. Never read original objects."""
    sources = list(connection.execute(text('SELECT id,status,discovery_generation,discovery_completed_at,discovery_requested_at '
        'FROM sources WHERE migration_project_id=:id '
        'ORDER BY id LIMIT 5001'), dict(id=project_id)).mappings())
    if len(sources) > MAX_SOURCES:
        return False
    rows = _project_rows(payload)
    if {s['id'] for s in sources} != {r.get('source_id') for r in rows}:
        return False
    by_id = {r['source_id']: r for r in rows}
    ids = list(by_id)
    cursors = {row['owner_id']: row for row in connection.execute(select(scopes.cursors).where(
        scopes.cursors.c.tenant_id == current['tenant_id'], scopes.cursors.c.entity_type == KIND,
        scopes.cursors.c.owner_id.in_(ids))).mappings()} if ids else {}
    heads = {row['source_id']: row for row in connection.execute(select(inventory.heads).where(
        inventory.heads.c.tenant_id == current['tenant_id'], inventory.heads.c.source_id.in_(ids))).mappings()} if ids else {}
    for source in sources:
        row = by_id[source['id']]
        cursor = cursors.get(source['id'])
        if not cursor or not cursor['done'] or not _matches(current, cursor, source):
            return False
        head = heads.get(source['id'])
        if (not head or head['active_token'] != inventory.completion(source)
                or head['active_generation'] != row.get('inventory_generation')
                or head['paused'] or head['building_generation'] or head['rebuild_requested']
                or row.get('inventory_status') != 'COMPLETE'
                or (row.get('partial_inventory') or {}).get('awaiting_publication')):
            return False
    return True


def project_pending(connection, current, project_id, payload, *, before=None):
    from app import console_read_models as rm
    table = rm.changes
    rows = _project_rows(payload)
    if not rm.transfer_evidence.ready(connection, current):
        return True
    # The minimal legacy adapters have no account link. This small catalog
    # probe never hydrates source error/history/settings fields in HTTP.
    # Public v2 has the production schema contract already; no catalog
    # reflection/SQLite PRAGMA per refresh. Only legacy private adapters may
    # lack this optional account field.
    account = 'aws_connection_id'
    if not payload.get('coverage'):
        columns = {column['name'] for column in inspect(connection).get_columns('sources')}
        account = 'aws_connection_id' if 'aws_connection_id' in columns else 'NULL AS aws_connection_id'
    members = list(connection.execute(text('SELECT id,'+account+' FROM sources '
        'WHERE migration_project_id=:id ORDER BY id LIMIT 5001'), {'id': project_id}))
    if {r.id for r in members} != {r['source_id'] for r in rows} or len(members) > MAX_SOURCES:
        return True
    ids = {row['source_id'] for row in rows if not payload.get('coverage')
        or row['summary']['state'] == 'AVAILABLE'}
    accounts = {r.aws_connection_id for r in members if r.id in ids and r.aws_connection_id is not None}
    for owner in rm.capture_namespace.input_tenants(current):
        base = select(table.c.entity_id).where(table.c.tenant_id == owner)
        if before is not None:
            base = base.where(table.c.queued_at <= before)
        predicates = [and_(table.c.entity_type == 'migration_projects', table.c.entity_id == project_id)]
        if accounts:
            predicates.append(and_(table.c.entity_type == 'aws_connections', table.c.entity_id.in_(accounts)))
        # The retained maxima import above and this source's captured receipts
        # are authoritative. Unrelated global receipt enumeration is NOT a
        # project dependency (a busy foreign source may keep it nonempty).
        if any(connection.execute(base.where(p).limit(1)).first() is not None for p in predicates):
            return True
    return _pending_sources(connection, current, ids, before=before)


def preparation_status(connection, current, project_id, *, automatic=True):
    """Bounded catalog-only explanation, even before a project point exists.

    No raw error/history fields, original objects, inventory counts, writes or
    reader promotion. Unknown sources remain blockers, never invented zeros.
    """
    rows = list(connection.execute(text('SELECT id,name,status,discovery_completed_at '
        'FROM sources WHERE migration_project_id=:id ORDER BY id LIMIT 5001'), {'id': project_id}).mappings())
    blockers = []
    failed = 0
    for row in rows[:MAX_SOURCES]:
        if row['status'] != 'DISCOVERED' or row['discovery_completed_at'] is None:
            failed += int(row['status'] == 'DISCOVERY_FAILED')
            blockers.append(dict(source_id=row['id'], source_name=row['name'][:200],
                status=row['status'], reason_code='DISCOVERY_FAILED' if row['status']=='DISCOVERY_FAILED'
                else 'DISCOVERY_NOT_COMPLETE'))
    reasons = []
    failures = int(current.get('consecutive_failures') or 0)
    if failures:
        reasons.append('CONSOLIDATION_ERROR')
    if failed:
        reasons.append('DISCOVERY_FAILED')
    if len(blockers) > failed:
        reasons.append('DISCOVERY_NOT_COMPLETE')
    if len(rows) > MAX_SOURCES:
        reasons.append('EXECUTIVE_EXPORT_SOURCE_LIMIT')
    if not automatic or current['state'] == 'SUSPENDED':
        state = 'PAUSED'
        message = 'A preparação do resumo está pausada. Revise a configuração administrativa.'
    elif failures:
        state = 'ERROR'
        message = ('O consolidador registrou falhas; ainda não há um resumo atualizado disponível. '
            'A tela continuará verificando, mas isso não comprova avanço da preparação.')
    elif len(rows) > MAX_SOURCES:
        state = 'BLOCKED'
        message = 'O limite de sources por resumo foi excedido; necessária revisão administrativa.'
    else:
        state = 'PREPARING'
        message = ('O primeiro resumo está sendo preparado em segundo plano, em lotes com checkpoints. '
            'Sources com impedimentos serão identificadas individualmente, sem bloquear as demais. '
            'A tela acompanhará automaticamente; reabrir não reinicia a preparação.')
    if blockers:
        message += (f' {len(blockers)} source(s) sem inventário completo, sendo {failed} com falha de discovery. '
            'Revise as sources indicadas; inventário desconhecido não será tratado como zero.')
    safe_errors = {'OperationalError', 'DBAPIError', 'IntegrityError', 'DataError', 'ProgrammingError',
        'LOCK_NOT_AVAILABLE', 'STATEMENT_CANCELED', 'DEADLOCK_DETECTED', 'SERIALIZATION_FAILURE'}
    return dict(state=state, message=message, reason_codes=reasons,
        preparation=dict(blocked_sources=blockers[:20], blocked_count=len(blockers),
            more=len(blockers)>20, failed_discoveries=failed, source_limit_exceeded=len(rows)>MAX_SOURCES,
            consecutive_failures=failures,
            last_error_code=(current.get('last_error_code') if current.get('last_error_code') in safe_errors
                else 'CONSOLIDATION_ERROR') if failures else None,
            last_error_at=current.get('last_error_at') if failures else None))


def diagnostics(connection, current):
    c, h = scopes.cursors.c, inventory.heads.c
    rows = list(connection.execute(select(c.owner_id.label('source_id'), c.done.label('enumerated'),
        c.cursor_id.label('last_applied_object_id'), h.active_generation, h.building_generation)
        .outerjoin(inventory.heads, and_(h.tenant_id == c.tenant_id, h.source_id == c.owner_id))
        .where(c.tenant_id == current['tenant_id'], c.entity_type == KIND).order_by(c.owner_id).limit(21)).mappings())
    return dict(protocol=1, global_baseline_complete=bool(current['baseline_complete']),
        sources=[dict(row) for row in rows[:20]], more=len(rows) > 20)
