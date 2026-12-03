"""Durable bounded cost invalidations, provenance and sparse refresh timers.

The existing consolidator and panel queue are the only executors. A broadcast
walks wave metadata by PK, never the object inventory. Requests arriving during
a walk coalesce into a subsequent cycle rather than resetting its cursor.
"""

from datetime import timedelta
import json

from sqlalchemy import BigInteger, Boolean, Column, DateTime, Index, Integer, MetaData, String, Table, delete, inspect, select, text, update

metadata = MetaData()
broadcasts = Table('console_cost_broadcasts', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('requested_version', BigInteger, nullable=False),
    Column('started_version', BigInteger, nullable=False),
    Column('completed_version', BigInteger, nullable=False),
    Column('cursor_id', BigInteger, nullable=False),
    Column('failures', Integer, nullable=False), Column('error_code', String(80)),
    Column('retry_at', DateTime(timezone=True)))
publications = Table('console_cost_publications', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('family', String(32), primary_key=True), Column('scope_id', BigInteger, primary_key=True),
    Column('input_version', String(64), nullable=False), Column('quantity_generation', String(32), nullable=False),
    Column('quantity_version', BigInteger, nullable=False),
    Column('quantity_policy_version', Integer, nullable=False), Column('part_mib', Integer, nullable=False),
    Column('verified_at', DateTime(timezone=True), nullable=False), Column('next_refresh_at', DateTime(timezone=True)),
    Column('refresh_pending', Boolean, nullable=False, default=False),
    Index('ix_console_cost_publication_due', 'tenant_id', 'refresh_pending', 'next_refresh_at', 'family', 'scope_id'))
Index('ix_console_cost_publication_rewind', publications.c.tenant_id, publications.c.verified_at,
    publications.c.family, publications.c.scope_id,
    postgresql_where=(publications.c.next_refresh_at.is_not(None) & publications.c.refresh_pending.is_(False)),
    sqlite_where=(publications.c.next_refresh_at.is_not(None) & publications.c.refresh_pending.is_(False)))
FAMILY = 'wave-cost'
REFRESH_SECONDS = 15


def valid_payload(payload, identity):
    """Check the public DTO, not just whether its stored JSON is an object.

    A damaged/older financial cache is unavailable, never a plausible zero or
    a reason to calculate the missing result in the browser's request.
    """
    if not isinstance(payload, dict) or type(payload.get('wave_id')) is not int or payload['wave_id'] != identity:
        return False
    numbers = lambda value: type(value) in (int, float)
    positive_int = lambda value: type(value) is int and value >= 0
    totals = ('one_time', 'recurring_monthly', 'optional_deep_audit')
    typed = {
        'totals': {key: numbers for key in totals},
        'total_completeness': {key: lambda value: type(value) is bool for key in totals},
        'quantities': {key: positive_int for key in ('objects', 'archive_objects', 'bytes',
            'source_inventory_objects', 'multipart_part_mib', 'estimated_poll_cycles', 'oci_write_operations')},
        'observed_temporary_restore': dict(objects=positive_int, in_progress_objects=positive_int,
            gib_months=numbers, rate=lambda value: value is None or numbers(value),
            cost=lambda value: value is None or numbers(value), complete=lambda value: type(value) is bool,
            note=lambda value: isinstance(value, str)),
    }
    for key, fields in typed.items():
        if not isinstance(payload.get(key), dict) or any(name not in payload[key] or not check(payload[key][name])
                for name, check in fields.items()):
            return False
    if not all(isinstance(payload.get(key), str) for key in ('currency', 'connection_label', 'pricing_reference')):
        return False
    if type(payload.get('complete')) is not bool or not isinstance(payload.get('global_pricing'), dict):
        return False
    if not isinstance(payload.get('missing_rates'), list) or any(not isinstance(key, str) for key in payload['missing_rates']):
        return False
    components = payload.get('components')
    return isinstance(components, list) and all(isinstance(item, dict) and
        all(isinstance(item.get(key), str) for key in ('key', 'label', 'unit', 'category', 'rate_field')) and
        numbers(item.get('quantity')) and 'cost' in item and (item['cost'] is None or numbers(item['cost']))
        for item in components)


def _usable(connection):
    from app import console_read_models as rm
    try:
        wanted = rm.cost_units.configuration(connection, allow_demand=False)
    except (ValueError, TypeError):
        # An invalid financial parameter must not roll back the root input
        # acknowledgement or hold unrelated operational readers hostage.
        return False
    if wanted is None:
        return False
    transaction = connection.get_transaction()
    cached = connection.info.get('console_cost_full_adapter')
    if cached is None or cached[0] is not transaction:
        full = 's3_bucket' in {item['name'] for item in inspect(connection).get_columns('sources')}
        connection.info['console_cost_full_adapter'] = transaction, full
    return connection.info['console_cost_full_adapter'][1]


def head(connection, current):
    return connection.execute(select(broadcasts).where(broadcasts.c.tenant_id == current['tenant_id'])).mappings().first()


def request(connection, current):
    if not _usable(connection):
        return
    row, target = head(connection, current), int(current['version'])+1
    if row is None:
        connection.execute(broadcasts.insert().values(tenant_id=current['tenant_id'], requested_version=target,
            started_version=0, completed_version=0, cursor_id=0, failures=0))
    elif row['requested_version'] < target:
        connection.execute(update(broadcasts).where(broadcasts.c.tenant_id == current['tenant_id'])
            .values(requested_version=target))


def enqueue(connection, current, identities, *, wake=False):
    from app import console_read_models as rm
    ids = sorted(set(identities))
    if not ids or not _usable(connection):
        return
    if len(ids) > 1000 or any(type(identity) is not int or identity <= 0 for identity in ids):
        raise ValueError('Invalid bounded cost publication identities')
    cohort = rm.scopes.configuration(connection)['source_ids']
    if cohort is not None:
        from app import main
        covered = {identity for identity, source in connection.execute(select(main.Wave.id, main.Wave.source_id)
            .where(main.Wave.id.in_(ids))) if source in cohort}
        # Deleted/reparented waves may no longer resolve into the cohort.
        # Their existing proof authorizes cleanup, never publication outside it.
        known = set(connection.scalars(select(publications.c.scope_id).where(
            publications.c.tenant_id == current['tenant_id'], publications.c.family == FAMILY,
            publications.c.scope_id.in_(ids))))
        ids = sorted(covered | known)
    if not ids:
        return
    at = rm.now()
    rm._upsert(connection, rm.facts.panel_jobs, [dict(tenant_id=current['tenant_id'], family=FAMILY,
        scope_id=identity, queued_at=at, due_at=at, attempts=0, error_code=None,
        requested_version=int(current['version'])+1, first_requested_version=int(current['version'])+1) for identity in ids],
        ('tenant_id', 'family', 'scope_id'), ('requested_version',))
    if wake:
        connection.execute(update(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.tenant_id == current['tenant_id'],
            rm.facts.panel_jobs.c.family == FAMILY, rm.facts.panel_jobs.c.scope_id.in_(ids))
            .values(attempts=0, error_code=None, due_at=at))


def observe(connection, current, after, before):
    """Called before input ack, in the same transaction as its applied ledger."""
    from app import console_read_models as rm
    if not _usable(connection):
        return
    waves, wide = set(), False
    for (kind, identity), payload in after.items():
        if kind not in rm.cost_inputs.FIELDS:
            continue
        raw = before.get((kind, identity))
        previous = json.loads(raw) if isinstance(raw, str) else raw
        changed = not previous or not payload or previous.get('cost_input_signature') != payload.get('cost_input_signature')
        if kind == 'waves':
            if changed:
                waves.add(identity)
        elif changed:
            wide = True
    enqueue(connection, current, waves, wake=True)
    if wide:
        request(connection, current)


def _due(connection, current, at, limit):
    rewind = list(connection.execute(select(publications.c.family, publications.c.scope_id).where(
        publications.c.tenant_id == current['tenant_id'], publications.c.verified_at > at,
        publications.c.next_refresh_at.is_not(None), publications.c.refresh_pending.is_(False))
        .order_by(publications.c.verified_at, publications.c.family, publications.c.scope_id).limit(limit)))
    if rewind:
        return rewind
    return list(connection.execute(select(publications.c.family, publications.c.scope_id).where(
        publications.c.tenant_id == current['tenant_id'], publications.c.next_refresh_at <= at,
        publications.c.refresh_pending.is_(False))
        .order_by(publications.c.next_refresh_at, publications.c.family, publications.c.scope_id).limit(limit)))


def work_pending(connection, current, at):
    from app.console_read_facts import timestamp
    try:
        if not _usable(connection):
            return False
    except (ValueError, TypeError):
        return False
    row = head(connection, current)
    if row is None:
        return True
    if row['retry_at'] and timestamp(row['retry_at']) > at:
        return False
    return row['requested_version'] > row['completed_version'] or bool(_due(connection, current, at, 1))


def panel_due(connection, current, at):
    return select_job(connection, current, at) is not None


def select_job(connection, current, at):
    """Logical FIFO for immediate work; a stalled/backward wall clock is safe.

    Ready rows are immediate invalidations, not wall-clock appointments. Retry
    rows have their own due index/backoff and periodically receive first turn.
    """
    from app import console_read_models as rm
    jobs = rm.facts.panel_jobs
    base = select(jobs).where(jobs.c.tenant_id == current['tenant_id'], jobs.c.family == FAMILY)
    ready = base.where(jobs.c.attempts == 0).order_by(jobs.c.first_requested_version, jobs.c.scope_id).limit(1)
    retry = base.where(jobs.c.attempts > 0, jobs.c.due_at <= at).order_by(jobs.c.due_at,
        jobs.c.first_requested_version, jobs.c.scope_id).limit(1)
    order = (retry, ready) if int(current['version']) % 16 == 15 else (ready, retry)
    for query in order:
        row = connection.execute(query).mappings().first()
        if row is not None:
            return row
    return None


def pending(connection, current, at):
    """A future timer is not unfinished generation work."""
    try:
        if not _usable(connection):
            return False
    except (ValueError, TypeError):
        return True
    return work_pending(connection, current, at) or bool((row := head(connection, current)) and row['error_code'])


def _advance(connection, current, at, limit):
    from app import console_read_models as rm
    row = head(connection, current)
    if row is None:
        request(connection, current)
        return 1
    due = _due(connection, current, at, limit) if int(current['version']) % 4 == 3 or row['requested_version'] == row['completed_version'] else []
    if due:
        enqueue(connection, current, [identity for family, identity in due if family == FAMILY])
        from sqlalchemy import tuple_
        connection.execute(update(publications).where(publications.c.tenant_id == current['tenant_id'],
            tuple_(publications.c.family, publications.c.scope_id).in_(due))
            .values(next_refresh_at=at+timedelta(seconds=REFRESH_SECONDS), refresh_pending=True))
        return len(due)
    if row['requested_version'] == row['completed_version']:
        return 0
    started = row['started_version'] if row['cursor_id'] else row['requested_version']
    ids = list(connection.scalars(text('SELECT id FROM waves WHERE id>:cursor ORDER BY id LIMIT :limit'),
        {'cursor': row['cursor_id'], 'limit': limit}))
    enqueue(connection, current, ids, wake=True)
    done = len(ids) < limit
    connection.execute(update(broadcasts).where(broadcasts.c.tenant_id == current['tenant_id']).values(
        started_version=started, cursor_id=0 if done else ids[-1],
        completed_version=started if done else row['completed_version'], failures=0, error_code=None, retry_at=None))
    return max(1, len(ids))


def advance(connection, current, at, limit):
    if not 1 <= limit <= 1000:
        raise ValueError('Invalid cost publication budget')
    if not work_pending(connection, current, at):
        return 0
    try:
        with connection.begin_nested():
            used = _advance(connection, current, at, limit)
            if used:
                connection.execute(update(broadcasts).where(broadcasts.c.tenant_id == current['tenant_id'])
                    .values(failures=0, error_code=None, retry_at=None))
            return used
    except Exception as error:
        request(connection, current)  # No lost publication if the failed unit created its first cursor.
        row = head(connection, current)
        connection.execute(update(broadcasts).where(broadcasts.c.tenant_id == current['tenant_id']).values(
            failures=row['failures']+1, error_code=type(error).__name__[:80],
            retry_at=at+timedelta(seconds=min(300, 5*2**min(6, row['failures'])))))
        return limit


def record(connection, current, identity, view, at):
    """Publication and proof/timer commit or roll back together."""
    from app import main, console_read_models as rm
    wave = view.session.get(main.Wave, identity)
    condition = (publications.c.tenant_id == current['tenant_id']) & (publications.c.family == FAMILY) & (publications.c.scope_id == identity)
    if wave is None or not _usable(connection):
        connection.execute(delete(publications).where(condition))
        return
    versions = view.cost_input_versions(wave.source, wave)
    quantity = view.cost_quantities('wave', identity)
    rm._upsert(connection, publications, dict(tenant_id=current['tenant_id'], family=FAMILY, scope_id=identity,
        input_version=versions['input_version'], quantity_generation=quantity['generation'],
        quantity_version=quantity['version'],
        quantity_policy_version=quantity['policy_version'], part_mib=quantity['part_mib'], verified_at=at,
        refresh_pending=False,
        next_refresh_at=at+timedelta(seconds=REFRESH_SECONDS) if quantity['metrics'].get('observed_open_bytes', 0) else None),
        ('tenant_id', 'family', 'scope_id'), ('input_version', 'quantity_generation', 'quantity_version', 'quantity_policy_version', 'part_mib', 'verified_at', 'next_refresh_at', 'refresh_pending'))


def discard(connection, current, identity):
    connection.execute(delete(publications).where(publications.c.tenant_id == current['tenant_id'],
        publications.c.family == FAMILY, publications.c.scope_id == identity))


def read_metadata(connection, current, identity, at):
    """Indexed metadata only, no pricing calculation or scheduling on GET."""
    from app import console_read_models as rm
    from app.console_read_facts import timestamp
    row = connection.execute(select(publications).where(publications.c.tenant_id == current['tenant_id'],
        publications.c.family == FAMILY, publications.c.scope_id == identity)).mappings().first()
    reasons = []
    if row is None:
        return None, ['COST_PROVENANCE_MISSING']
    if rm.cost_units.pending(connection, current, at):
        reasons.append('COST_QUANTITY_PENDING')
    if rm.cost_inputs.metadata_pending(connection, current):
        reasons.append('COST_INPUT_REFRESH_PENDING')
    broadcast = head(connection, current)
    if broadcast is None or broadcast['requested_version'] > broadcast['completed_version'] or broadcast['error_code']:
        reasons.append('COST_INPUT_REFRESH_PENDING')
    if row['next_refresh_at'] and timestamp(row['next_refresh_at'])+timedelta(seconds=REFRESH_SECONDS) < at:
        reasons.append('COST_REFRESH_LAG')
    if row['refresh_pending']:
        reasons.append('COST_REFRESH_PENDING')
    if timestamp(row['verified_at']) > at:
        reasons.append('COST_CLOCK_AHEAD')
    return {key: row[key] for key in ('input_version', 'quantity_generation', 'quantity_version', 'quantity_policy_version', 'part_mib', 'verified_at')}, reasons


def diagnostics(connection, current):
    from app import console_read_models as rm
    rows = list(connection.execute(select(publications.c.scope_id, publications.c.next_refresh_at).where(
        publications.c.tenant_id == current['tenant_id'], publications.c.refresh_pending.is_(False),
        publications.c.next_refresh_at <= rm.now())
        .order_by(publications.c.next_refresh_at, publications.c.family, publications.c.scope_id).limit(21)))
    row = head(connection, current)
    return dict(broadcast=dict(row) if row else None, due_lower_bound=len(rows), more=len(rows) > 20,
        due=[dict(scope_id=identity, next_refresh_at=stamp) for identity, stamp in rows[:20]])
