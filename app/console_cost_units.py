"""Bounded cost quantities derived from the already-applied object ledger.

One writer owns both the ledger and these cursors. No original-inventory scan,
per-object quantity cache, price lookup or business operation belongs here.
Candidate quantities can therefore use a cursor while concurrent *producers*
still use the transactional inbox and its exact-identity acknowledgement.
"""

from collections import defaultdict
from datetime import timedelta
import json
from types import SimpleNamespace
import uuid

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, Integer,
    MetaData, String, Table, Text, delete, inspect, select, text, tuple_, update)

from app import cost_quantities as math

metadata = MetaData()
heads = Table('console_cost_heads', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('active_generation', String(32)), Column('building_generation', String(32)),
    Column('enabled', Boolean, nullable=False), Column('turn', BigInteger, nullable=False),
    Column('version', BigInteger, nullable=False), Column('failures', Integer, nullable=False),
    Column('error_code', String(80)), Column('retry_at', DateTime(timezone=True)),
    Column('gc_failures', Integer, nullable=False), Column('gc_error_code', String(80)),
    Column('gc_retry_at', DateTime(timezone=True)),
    Column('replay_object_id', BigInteger), Column('updated_at', DateTime(timezone=True), nullable=False))
generations = Table('console_cost_generations', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('part_mib', Integer, nullable=False), Column('policy_version', Integer, nullable=False),
    Column('state', String(16), nullable=False), Column('cursor_id', BigInteger, nullable=False),
    Column('gc_phase', Integer, nullable=False), Column('gc_cursor_json', Text, nullable=False),
    Column('created_at', DateTime(timezone=True), nullable=False),
    Index('ix_console_cost_generation_work', 'tenant_id', 'state', 'created_at', 'generation'))
cells = Table('console_cost_cells', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('scope_type', String(16), primary_key=True), Column('scope_id', BigInteger, primary_key=True),
    Column('metrics_json', Text, nullable=False))
clocks = Table('console_cost_open_clocks', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('object_id', BigInteger, primary_key=True), Column('source_id', BigInteger, nullable=False),
    Column('wave_id', BigInteger), Column('start_us', BigInteger, nullable=False), Column('active', Boolean, nullable=False),
    Index('ix_console_cost_clocks_due', 'tenant_id', 'generation', 'active', 'start_us', 'object_id'),
    Index('ix_console_cost_clocks_source', 'tenant_id', 'generation', 'source_id', 'active', 'start_us', 'object_id'),
    Index('ix_console_cost_clocks_wave', 'tenant_id', 'generation', 'wave_id', 'active', 'start_us', 'object_id'))


def configuration(connection, *, allow_demand=True):
    """Small explicit whitelist; never serialize settings/PAR/credentials."""
    from app import console_generation_context
    transaction = connection.get_transaction()
    key = ('console_cost_configuration', allow_demand, console_generation_context.slot())
    cached = connection.info.get(key)
    if cached and cached[0] is transaction:
        return cached[1]
    result, configured, present, wanted = None, None, False, False
    if connection.dialect.has_table(connection, 'runtime_settings'):
        columns = {item['name'] for item in inspect(connection).get_columns('runtime_settings')}
        if {'cost_estimation_enabled', 'multipart_part_size_mib'} <= columns:
            row = connection.execute(text('SELECT cost_estimation_enabled,multipart_part_size_mib '
                'FROM runtime_settings WHERE id=1')).first()
            if row:
                present, configured = True, row[1]
            if row and row[0]:
                wanted = True
                result = configured
    if result is None and allow_demand:
        from app import console_cost_parent_state as parents
        if parents.demand(connection):
            from app import main
            wanted = True
            result = configured if present else main.RuntimeSettings.__table__.c.multipart_part_size_mib.default.arg
    if wanted and (type(result) is not int or not 16 <= result <= 512):
        raise ValueError('Invalid multipart cost parameter')
    connection.info[key] = transaction, result
    return result


def head(connection, tenant):
    return connection.execute(select(heads).where(heads.c.tenant_id == tenant)).mappings().first()


def _generation(connection, tenant, identity):
    return connection.execute(select(generations).where(generations.c.tenant_id == tenant,
        generations.c.generation == identity)).mappings().one() if identity else None


def _retire(connection, tenant, identity):
    if identity:
        from app import console_cost_frames as frames
        frames.retire_quantities(connection, tenant, identity)
        connection.execute(update(generations).where(generations.c.tenant_id == tenant,
            generations.c.generation == identity).values(state='RETIRED'))


def configure(connection, current, at):
    """Writer only: cheap generation metadata, not enumeration."""
    tenant = current['tenant_id']
    wanted, row = configuration(connection), head(connection, tenant)
    if wanted is None:
        if row and row['enabled']:
            _retire(connection, tenant, row['active_generation'])
            _retire(connection, tenant, row['building_generation'])
            connection.execute(update(heads).where(heads.c.tenant_id == tenant).values(
                enabled=False, active_generation=None, building_generation=None, updated_at=at))
        return head(connection, tenant) if row else None
    if row is None:
        connection.execute(heads.insert().values(tenant_id=tenant, enabled=True, turn=0,
            version=0, failures=0, gc_failures=0, updated_at=at))
        row = head(connection, tenant)
    active = _generation(connection, tenant, row['active_generation'])
    candidate = _generation(connection, tenant, row['building_generation'])
    compatible = lambda gen: gen and gen['part_mib'] == wanted and gen['policy_version'] == math.QUANTITY_VERSION
    if active and active['state'] == 'READY' and compatible(active):
        _retire(connection, tenant, row['building_generation'])
        if candidate or not row['enabled']:
            connection.execute(update(heads).where(heads.c.tenant_id == tenant).values(
                building_generation=None, enabled=True, retry_at=None, replay_object_id=None, updated_at=at))
        return head(connection, tenant)
    if not candidate or not compatible(candidate):
        from app.console_read_facts import timestamp
        if row['retry_at'] and timestamp(row['retry_at']) > at:
            return row
        _retire(connection, tenant, row['building_generation'])
        identity = uuid.uuid4().hex
        connection.execute(generations.insert().values(tenant_id=tenant, generation=identity,
            part_mib=wanted, policy_version=math.QUANTITY_VERSION, state='BUILDING', cursor_id=0,
            gc_phase=0, gc_cursor_json='[]', created_at=at))
        connection.execute(update(heads).where(heads.c.tenant_id == tenant).values(
            enabled=True, building_generation=identity, retry_at=None, replay_object_id=None, updated_at=at))
    return head(connection, tenant)


def _quantities(payload, gen, at, active_open=None):
    if not payload:
        return None
    if not {'s', 'w', 'b', 'k', 'a', 'r', 'q', 'x'} <= payload.keys():
        raise math.CostTimingUpgradePending('Incomplete applied cost packet')
    from app import main
    archive = main.object_requires_restore(SimpleNamespace(storage_class=payload.get('k'), archive_status=payload.get('a')))
    timing = math.timing_from_payload(payload) if archive else {}
    return math.contribution(size_bytes=payload.get('b'), storage_class=payload.get('k'),
        requires_restore=archive, multipart_part_mib=gen['part_mib'], at=at, active_open=active_open, **timing)


def _delta(deltas, gen, payload, item, sign):
    if not payload or item is None:
        return
    for scope, key in (('source', 's'), ('wave', 'w')):
        if payload.get(key) is None:
            continue
        values = dict(item.metrics)
        if scope == 'source' and payload.get('w') is None:
            values.update(unassigned_objects=1, unassigned_bytes=item.metrics['bytes'])
        row = deltas.setdefault((gen['generation'], scope, int(payload[key])), defaultdict(int))
        for name, value in values.items():
            row[name] += sign*value


def _flush(connection, tenant, deltas):
    from app import console_read_models as rm
    deltas = {key: value for key, value in deltas.items() if any(value.values())}
    keys = list(deltas)
    old = {(gen, scope, identity): json.loads(raw) for gen, scope, identity, raw in connection.execute(
        select(cells.c.generation, cells.c.scope_type, cells.c.scope_id, cells.c.metrics_json).where(
            cells.c.tenant_id == tenant, tuple_(cells.c.generation, cells.c.scope_type, cells.c.scope_id).in_(keys)))} if keys else {}
    rows, empty = [], []
    for key, delta in deltas.items():
        result = old.get(key, {})
        for name, value in delta.items():
            result[name] = result.get(name, 0)+value
            if type(result[name]) is not int or (name != 'observed_open_byte_start_us' and result[name] < 0):
                raise RuntimeError('Invalid cost contribution invariant')
        if not result.get('objects'):
            if any(result.values()):
                raise RuntimeError('Orphan cost contribution')
            empty.append(key)
        else:
            rows.append(dict(tenant_id=tenant, generation=key[0], scope_type=key[1], scope_id=key[2],
                metrics_json=rm.dumps({name: value for name, value in result.items() if value})))
    if rows:
        rm._upsert(connection, cells, rows, ('tenant_id', 'generation', 'scope_type', 'scope_id'), ('metrics_json',), bulk_parameters=True)
    if empty:
        connection.execute(delete(cells).where(cells.c.tenant_id == tenant,
            tuple_(cells.c.generation, cells.c.scope_type, cells.c.scope_id).in_(empty)))
    if keys:
        connection.execute(update(heads).where(heads.c.tenant_id == tenant).values(version=heads.c.version+1))
    from app import console_cost_publications as publication
    if keys:
        current = rm.state(connection)
        if current['tenant_id'] != tenant:
            raise RuntimeError('Cost publication namespace mismatch')
        # One object can leave one wave and enter another. At the maximum
        # input budget, invalidations may therefore contain up to 2000 waves.
        identities = sorted({identity for _gen, scope, identity in keys if scope == 'wave'})
        for offset in range(0, len(identities), 1000):
            publication.enqueue(connection, current, identities[offset:offset+1000])
        if any(scope == 'source' and delta.get('objects', 0) for (_gen, scope, _identity), delta in deltas.items()):
            # The existing wave DTO also includes its source's inventory count,
            # including unassigned objects. Invalidate through the bounded
            # metadata walk, never enumerate every sibling in this transaction.
            publication.request(connection, current)
        from app import console_cost_parent_state as parents
        active = head(connection, tenant)
        parents.guarded_enqueue_sources(connection, current, {identity for gen, scope, identity in keys
            if scope == 'source' and active and gen == active['active_generation']}, rm.now())
    return {(scope, identity) for _gen, scope, identity in keys}


def _clock(connection, tenant, gen, identity, payload, item, previous):
    from app import console_read_models as rm
    values = None
    if item and item.open_start_us is not None and item.metrics['bytes']:
        values = dict(tenant_id=tenant, generation=gen['generation'], object_id=identity,
            source_id=int(payload['s']), wave_id=payload.get('w'), start_us=item.open_start_us, active=item.active_open)
    if values and (not previous or any(previous[name] != value for name, value in values.items())):
        rm._upsert(connection, clocks, values, ('tenant_id', 'generation', 'object_id'),
            ('source_id', 'wave_id', 'start_us', 'active'))
    elif not values and previous:
        connection.execute(delete(clocks).where(clocks.c.tenant_id == tenant,
            clocks.c.generation == gen['generation'], clocks.c.object_id == identity))


def _clock_batch(connection, changes):
    """Apply one bounded Root packet before its cost cells/publications.

    The caller has already loaded the before-images and frozen in-progress
    frames. One identity occurs at most once per generation in a Root packet.
    Bootstrap and clock advancement keep their existing single-row path.
    """
    from app import console_read_models as rm
    writes, removals, seen = [], [], set()
    for tenant, gen, identity, payload, item, previous in changes:
        key = (tenant, gen['generation'], identity)
        if key in seen:
            raise RuntimeError('Duplicate cost clock in bounded input packet')
        seen.add(key)
        values = None
        if item and item.open_start_us is not None and item.metrics['bytes']:
            values = dict(tenant_id=tenant, generation=gen['generation'], object_id=identity,
                source_id=int(payload['s']), wave_id=payload.get('w'), start_us=item.open_start_us, active=item.active_open)
        if values and (not previous or any(previous[name] != value for name, value in values.items())):
            writes.append(values)
        elif not values and previous:
            removals.append(key)
    if writes:
        rm._upsert(connection, clocks, writes, ('tenant_id', 'generation', 'object_id'),
            ('source_id', 'wave_id', 'start_us', 'active'), bulk_parameters=True)
    if removals:
        connection.execute(delete(clocks).where(tuple_(clocks.c.tenant_id, clocks.c.generation,
            clocks.c.object_id).in_(removals)))


def _freeze_scopes(connection, current, gen, payloads):
    from app import console_cost_frames as frames
    keys = {(scope, int(payload[key])) for payload in payloads if payload
        for scope, key in (('source', 's'), ('wave', 'w')) if payload.get(key) is not None}
    return frames.guarded_freeze(connection, current, gen['generation'], keys)


def sync(connection, current, after, before, at):
    """Compensate only accounted rows; never duplicate a candidate's bootstrap."""
    row = configure(connection, current, at)
    if not row or not row['enabled']:
        return set()
    tenant, deltas, clock_changes = current['tenant_id'], {}, []
    objects = {identity: payload for (kind, identity), payload in after.items() if kind == 'objects'}
    previous_payloads = {identity: json.loads(before[('objects', identity)]) if isinstance(before.get(('objects', identity)), str)
        else before.get(('objects', identity)) for identity in objects}
    for gen in (_generation(connection, tenant, row['active_generation']), _generation(connection, tenant, row['building_generation'])):
        if not gen or gen['state'] not in ('READY', 'BUILDING') or gen['policy_version'] != math.QUANTITY_VERSION:
            continue
        ids = [identity for identity in objects if gen['state'] == 'READY' or identity <= gen['cursor_id']]
        previous_clocks = {item['object_id']: item for item in connection.execute(select(clocks).where(
            clocks.c.tenant_id == tenant, clocks.c.generation == gen['generation'], clocks.c.object_id.in_(ids))).mappings()} if ids else {}
        if ids:
            # Capture old coefficients AND old clock classes before _clock can
            # activate a start later than an in-progress document's reference.
            _freeze_scopes(connection, current, gen,
                [payload for identity in ids for payload in (previous_payloads[identity], objects[identity])])
        for identity in ids:
            previous = previous_payloads[identity]
            clock = previous_clocks.get(identity)
            old = _quantities(previous, gen, at, active_open=bool(clock and clock['active']))
            if old and old.open_start_us is not None and old.metrics['bytes'] and not clock:
                raise RuntimeError('Missing accounted cost clock')
            new = _quantities(objects[identity], gen, at)
            _delta(deltas, gen, previous, old, -1)
            _delta(deltas, gen, objects[identity], new, 1)
            clock_changes.append((tenant, gen, identity, objects[identity], new, clock))
    if row['replay_object_id'] in objects and row['building_generation']:
        try:
            _quantities(objects[row['replay_object_id']], _generation(connection, tenant, row['building_generation']), at)
        except math.CostTimingUpgradePending:
            pass
        else:
            connection.execute(update(heads).where(heads.c.tenant_id == tenant).values(
                retry_at=None, replay_object_id=None, updated_at=at))
    _clock_batch(connection, clock_changes)
    return _flush(connection, tenant, deltas)


def invalidate(connection, current, error, at):
    """Root may commit only after quantity state is explicitly invalidated.

    An auxiliary failure cannot silently ack a ledger change and then keep
    subtracting against stale quantities. Rebuild from the new applied ledger.
    """
    tenant = current['tenant_id']
    row = head(connection, tenant)
    if not row:
        return
    _retire(connection, tenant, row['active_generation'])
    _retire(connection, tenant, row['building_generation'])
    connection.execute(update(heads).where(heads.c.tenant_id == tenant).values(active_generation=None, building_generation=None, replay_object_id=None,
        error_code=type(error).__name__[:80], failures=heads.c.failures+1,
        retry_at=at+timedelta(seconds=min(300, 5*2**min(6, row['failures']))), updated_at=at))


def guarded_sync(connection, current, after, before, at):
    try:
        with connection.begin_nested():
            return sync(connection, current, after, before, at)
    except Exception as error:
        invalidate(connection, current, error, at)
        return set()


def _clocks_due(connection, tenant, gen, at, limit):
    stamp = math.micros(at)
    # Separate index-prefix seeks: never OR across the two clock populations.
    for active, predicate in ((True, clocks.c.start_us > stamp), (False, clocks.c.start_us <= stamp)):
        rows = list(connection.execute(select(clocks).where(clocks.c.tenant_id == tenant,
            clocks.c.generation == gen['generation'], clocks.c.active.is_(active), predicate)
            .order_by(clocks.c.start_us, clocks.c.object_id).limit(limit)).mappings())
        if rows:
            return rows
    return []


def _advance_clocks(connection, current, gen, at, limit):
    from app import console_read_models as rm
    tenant, deltas = current['tenant_id'], {}
    rows = _clocks_due(connection, tenant, gen, at, limit)
    if not rows:
        return 0
    payloads = {identity: json.loads(raw) for identity, raw in connection.execute(select(
        rm.ledger.c.entity_id, rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == tenant,
            rm.ledger.c.entity_type == 'objects', rm.ledger.c.entity_id.in_([row['object_id'] for row in rows])))}
    _freeze_scopes(connection, current, gen, payloads.values())
    for clock in rows:
        identity = clock['object_id']
        payload = payloads.get(identity)
        if payload is None:
            raise RuntimeError('Orphan open restore clock')
        old = _quantities(payload, gen, at, active_open=clock['active'])
        new = _quantities(payload, gen, at)
        _delta(deltas, gen, payload, old, -1)
        _delta(deltas, gen, payload, new, 1)
        _clock(connection, tenant, gen, identity, payload, new, clock)
    _flush(connection, tenant, deltas)
    return len(rows)


def _bootstrap(connection, current, row, gen, at, limit):
    from app import console_read_models as rm
    tenant, deltas, used, cursor, stalled = current['tenant_id'], {}, 0, gen['cursor_id'], False
    rows = list(connection.execute(select(rm.ledger.c.entity_id, rm.ledger.c.payload_json).where(
        rm.ledger.c.tenant_id == tenant, rm.ledger.c.entity_type == 'objects', rm.ledger.c.entity_id > cursor)
        .order_by(rm.ledger.c.entity_id).limit(limit)))
    for identity, raw in rows:
        payload = json.loads(raw)
        try:
            item = _quantities(payload, gen, at)
        except math.CostTimingUpgradePending:
            # Do not cross an unaccounted hole. The ordinary replay resolves
            # current state by PK and replaces the ledger/other facts together.
            rm.enqueue(connection, current, 'objects', identity)
            connection.execute(update(heads).where(heads.c.tenant_id == tenant).values(
                replay_object_id=identity, error_code='CostTimingUpgradePending', failures=heads.c.failures+1,
                retry_at=at+timedelta(seconds=min(300, 5*2**min(6, row['failures']))), updated_at=at))
            stalled = True
            break
        _delta(deltas, gen, payload, item, 1)
        _clock(connection, tenant, gen, identity, payload, item, None)
        cursor, used = identity, used+1
    _flush(connection, tenant, deltas)
    connection.execute(update(generations).where(generations.c.tenant_id == tenant,
        generations.c.generation == gen['generation']).values(cursor_id=cursor))
    if used == len(rows) and len(rows) < limit:
        _retire(connection, tenant, row['active_generation'])
        connection.execute(update(generations).where(generations.c.tenant_id == tenant,
            generations.c.generation == gen['generation']).values(state='READY'))
        connection.execute(update(heads).where(heads.c.tenant_id == tenant).values(
            active_generation=gen['generation'], building_generation=None, replay_object_id=None,
            retry_at=None, failures=0, updated_at=at, version=heads.c.version+1))
        from app import console_cost_publications as publication
        publication.request(connection, current)
    return max(1, used+int(stalled))


def _collect(connection, tenant, limit):
    from app import console_read_models as rm
    gen = connection.execute(select(generations).where(generations.c.tenant_id == tenant,
        generations.c.state == 'RETIRED').order_by(generations.c.created_at, generations.c.generation).limit(1)).mappings().first()
    if not gen:
        return 0
    phase, cursor = gen['gc_phase'], json.loads(gen['gc_cursor_json'])
    if phase == 2:
        connection.execute(delete(generations).where(generations.c.tenant_id == tenant,
            generations.c.generation == gen['generation'], generations.c.state == 'RETIRED'))
        return 1
    table, keys = (clocks, [clocks.c.object_id]) if phase == 0 else (cells, [cells.c.scope_type, cells.c.scope_id])
    query = select(*keys).where(table.c.tenant_id == tenant, table.c.generation == gen['generation'])
    if cursor:
        if len(cursor) != len(keys):
            raise RuntimeError('Invalid cost cleanup cursor')
        query = query.where(tuple_(*keys) > tuple_(*cursor))
    page = list(connection.execute(query.order_by(*keys).limit(limit)))
    if page:
        connection.execute(delete(table).where(table.c.tenant_id == tenant, table.c.generation == gen['generation'],
            tuple_(*keys).in_(page)))
    done = len(page) < limit
    connection.execute(update(generations).where(generations.c.tenant_id == tenant,
        generations.c.generation == gen['generation']).values(gc_phase=phase+int(done),
            gc_cursor_json='[]' if done else rm.dumps(list(page[-1]))))
    return max(1, len(page))


def _guarded_collect(connection, tenant, at, limit):
    from app.console_read_facts import timestamp
    row = head(connection, tenant)
    if row['gc_retry_at'] and timestamp(row['gc_retry_at']) > at:
        return 0
    try:
        with connection.begin_nested():
            used = _collect(connection, tenant, limit)
        if used and row['gc_failures']:
            connection.execute(update(heads).where(heads.c.tenant_id == tenant).values(gc_failures=0, gc_retry_at=None))
        return used
    except Exception as error:
        # GC cannot invalidate healthy active quantities or restart a large
        # bootstrap. Its failed page rolled back independently.
        connection.execute(update(heads).where(heads.c.tenant_id == tenant).values(
            gc_error_code=type(error).__name__[:80], gc_failures=heads.c.gc_failures+1,
            gc_retry_at=at+timedelta(seconds=min(300, 5*2**min(6, row['gc_failures'])))))
        return limit


def advance(connection, current, at, limit):
    if not 1 <= limit <= 1000:
        raise ValueError('Invalid cost quantity budget')
    from app.console_read_facts import timestamp
    row = configure(connection, current, at)
    if not row:
        return 0
    tenant = current['tenant_id']
    turn = row['turn']
    connection.execute(update(heads).where(heads.c.tenant_id == tenant).values(turn=turn+1))
    if turn % 4 == 3:
        used = _guarded_collect(connection, tenant, at, limit)
        if used:
            return used
    if not row['enabled'] or (row['retry_at'] and timestamp(row['retry_at']) > at):
        return _guarded_collect(connection, tenant, at, limit)
    for identity in (row['active_generation'], row['building_generation']):
        gen = _generation(connection, tenant, identity)
        if gen and gen['state'] in ('READY', 'BUILDING'):
            used = _advance_clocks(connection, current, gen, at, limit)
            if used:
                return used
    if row['building_generation']:
        return _bootstrap(connection, current, row, _generation(connection, tenant, row['building_generation']), at, limit)
    return _guarded_collect(connection, tenant, at, limit)


def guarded_advance(connection, current, at, limit):
    try:
        with connection.begin_nested():
            return advance(connection, current, at, limit)
    except Exception as error:
        invalidate(connection, current, error, at)
        return limit  # Failed attempted work also spends the shared allowance.


def pending(connection, current, at):
    try:
        wanted = configuration(connection)
    except (ValueError, TypeError):
        return True  # Cost unavailable, not permission to return invented units.
    if wanted is None:
        return False
    row = head(connection, current['tenant_id'])
    if not row or not row['enabled'] or row['building_generation']:
        return True
    gen = _generation(connection, current['tenant_id'], row['active_generation'])
    return not gen or gen['state'] != 'READY' or gen['part_mib'] != wanted or gen['policy_version'] != math.QUANTITY_VERSION or bool(
        _clocks_due(connection, current['tenant_id'], gen, at, 1))


def work_pending(connection, current, at):
    """Scheduling readiness differs from data readiness during error backoff."""
    from app.console_read_facts import timestamp
    try:
        wanted = configuration(connection)
    except (ValueError, TypeError):
        return False  # Invalid operator configuration needs correction, not a hot retry loop.
    row = head(connection, current['tenant_id'])
    if row and (not row['gc_retry_at'] or timestamp(row['gc_retry_at']) <= at) and connection.execute(
            select(generations.c.generation).where(generations.c.tenant_id == current['tenant_id'],
                generations.c.state == 'RETIRED').limit(1)).first():
        return True
    if wanted is None:
        return bool(row and row['enabled'])
    if row and row['retry_at'] and timestamp(row['retry_at']) > at:
        return False
    return pending(connection, current, at)


def quantities(connection, current, scope, identity, at):
    """Pure indexed derived read for a background publisher, never a fallback."""
    from app import console_read_models as rm
    if scope not in ('source', 'wave') or type(identity) is not int or identity <= 0:
        raise ValueError('Invalid cost quantity scope')
    if not rm.scopes.covers_reader(connection, scope, identity):
        raise rm.ProjectionUnavailable('Escopo de custo fora da cobertura da captura.')
    if (not current['capture_enabled'] or not current['baseline_complete'] or current['state'] != 'SHADOW'
            or pending(connection, current, at) or configuration(connection) is None):
        raise rm.ProjectionUnavailable('Quantidades de custo ainda em preparação.')
    row = head(connection, current['tenant_id'])
    gen = _generation(connection, current['tenant_id'], row['active_generation'])
    raw = connection.scalar(select(cells.c.metrics_json).where(cells.c.tenant_id == current['tenant_id'],
        cells.c.generation == gen['generation'], cells.c.scope_type == scope, cells.c.scope_id == identity))
    values = json.loads(raw) if raw is not None else {}
    owner = clocks.c.source_id if scope == 'source' else clocks.c.wave_id
    latest = connection.scalar(select(clocks.c.start_us).where(clocks.c.tenant_id == current['tenant_id'],
        clocks.c.generation == gen['generation'], owner == identity, clocks.c.active.is_(True))
        .order_by(clocks.c.start_us.desc(), clocks.c.object_id.desc()).limit(1))
    observed = math.observed_gib_months(values, at, newest_active_start_us=latest)
    return dict(metrics=values, observed_gib_months=observed, part_mib=gen['part_mib'],
        policy_version=gen['policy_version'], generation=gen['generation'], version=row['version'])


def diagnostics(connection, current):
    """Small ADMIN metadata only; never creates a head or advances a cursor."""
    row = head(connection, current['tenant_id'])
    try:
        wanted = configuration(connection)
        error = None
    except (ValueError, TypeError) as failure:
        wanted, error = None, type(failure).__name__
    if not row:
        return dict(configured_part_mib=wanted, configuration_error=error, head=None)
    gc = list(connection.execute(select(generations).where(generations.c.tenant_id == current['tenant_id'],
        generations.c.state == 'RETIRED').order_by(generations.c.created_at, generations.c.generation).limit(21)).mappings())
    active = _generation(connection, current['tenant_id'], row['active_generation'])
    building = _generation(connection, current['tenant_id'], row['building_generation'])
    return dict(configured_part_mib=wanted, configuration_error=error, head=dict(row),
        active=dict(active) if active else None, building=dict(building) if building else None,
        cleanup=dict(count_lower_bound=len(gc), more=len(gc) > 20, items=[dict(item) for item in gc[:20]]))
