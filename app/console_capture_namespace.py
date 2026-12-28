"""Stable producer outbox, independent from the published projection namespace.

An old REPEATABLE READ producer must keep writing to the same durable inbox
after replacement. Internal replay/clocks belong to the physical generation;
only the active consumer also drains the stable producer inbox. Replacement
mirroring and cutover are deliberately separate from this routing primitive.
"""

from collections import defaultdict, deque

from sqlalchemy import delete, inspect, select, text

from app import console_generation_context as context


def ensure_column(connection):
    """Small control-table upgrade, no original inventory/history enumeration."""
    context.require_active()
    if not connection.dialect.has_table(connection, 'console_read_control'):
        return
    if connection.dialect.name == 'postgresql':
        connection.execute(text("SET LOCAL lock_timeout='1s'"))
        connection.execute(text("SET LOCAL statement_timeout='3s'"))
    if 'capture_tenant_id' not in {column['name'] for column in inspect(connection).get_columns('console_read_control')}:
        connection.execute(text('ALTER TABLE console_read_control ADD COLUMN capture_tenant_id VARCHAR(64)'))
    # Current installations already have the stable owner. Do not acquire a
    # write lock (even for an UPDATE of zero rows) on every later migration.
    if connection.execute(text('SELECT id FROM console_read_control '
            'WHERE id=1 AND capture_tenant_id IS NULL')).first():
        connection.execute(text('UPDATE console_read_control SET capture_tenant_id=tenant_id '
            'WHERE id=1 AND capture_tenant_id IS NULL'))


def install_guard(connection):
    """A replacement may change the physical target, never the producer inbox."""
    context.require_active()
    if connection.dialect.name == 'postgresql':
        # Reinstalling ordinary capture must not DROP a control-table trigger:
        # DROP would wait on an old reader's ACCESS SHARE lock and break online
        # capture upgrades. This guard has a stable v1 body and is created once.
        if connection.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE "
                "tgrelid='console_read_control'::regclass AND tgname='console_capture_identity_guard')")):
            return
        connection.execute(text("""CREATE OR REPLACE FUNCTION console_capture_identity_guard_fn() RETURNS trigger
          LANGUAGE plpgsql AS $guard$ BEGIN
          IF OLD.id=1 AND OLD.capture_tenant_id IS NOT NULL
             AND NEW.capture_tenant_id IS DISTINCT FROM OLD.capture_tenant_id THEN
            RAISE EXCEPTION 'Capture inbox identity is immutable' USING ERRCODE='23514';
          END IF;
          RETURN NEW;
          END; $guard$"""))
        connection.execute(text('CREATE TRIGGER console_capture_identity_guard BEFORE UPDATE OF capture_tenant_id '
            'ON console_read_control FOR EACH ROW EXECUTE FUNCTION console_capture_identity_guard_fn()'))
    elif connection.dialect.name == 'sqlite':
        connection.execute(text("""CREATE TRIGGER IF NOT EXISTS console_capture_identity_guard BEFORE UPDATE OF capture_tenant_id
          ON console_read_control WHEN OLD.id=1 AND OLD.capture_tenant_id IS NOT NULL
            AND NEW.capture_tenant_id IS NOT OLD.capture_tenant_id
          BEGIN SELECT RAISE(ABORT, 'Capture inbox identity is immutable'); END"""))
    else:
        raise ValueError('Unsupported capture namespace database')


def input_tenants(current):
    physical = current['tenant_id']
    if context.slot() != 1:
        return (physical,)
    canonical = current.get('capture_tenant_id') or physical
    return tuple(dict.fromkeys((canonical, physical)))


def for_tenant(connection, tenant):
    if context.slot() != 1:
        return (tenant,)
    from app import console_read_models as models
    cached = connection.info.get('console_generation_control')
    if cached is not None and cached[0] is connection.get_transaction() and cached[1] == 1:
        current = cached[2]
    else:
        current = models.state(connection)
    return input_tenants(current) if tenant == current['tenant_id'] else (tenant,)


def _page(connection, tenant, limit, excluded=()):
    from app import console_read_models as models
    if limit <= 0:
        return []
    table = models.changes
    query = select(table).where(table.c.tenant_id == tenant)
    if excluded:
        query = query.where(~models.entity_predicate(table, [(row['entity_type'], row['entity_id']) for row in excluded]))
    query = query.order_by(table.c.queued_at, table.c.entity_type, table.c.entity_id).limit(limit)
    candidate = None
    if connection.dialect.name == 'postgresql':
        from app import console_preparation_timing as timing
        query = query.with_for_update(skip_locked=True)
        candidate = timing.capture_lock_candidate()
    rows = list(connection.execute(query).mappings())
    if connection.dialect.name == 'postgresql':
        timing.capture_lock_acquired(candidate, len(rows))
    return rows


def fetch(connection, current, limit):
    """At most limit locked rows; internal clocks cannot starve behind inbox."""
    if not 1 <= limit <= 1000:
        raise ValueError('Invalid capture page limit')
    tenants = input_tenants(current)
    if len(tenants) == 1:
        return _page(connection, tenants[0], limit)
    canonical, physical = tenants
    if limit == 1:
        preferred = physical if int(current['version']) % 4 == 3 else canonical
        return _page(connection, preferred, 1) or _page(connection, canonical if preferred == physical else physical, 1)
    reserved = max(1, limit//4)
    captured = _page(connection, canonical, limit-reserved)
    internal = _page(connection, physical, limit-len(captured))
    if len(captured)+len(internal) < limit:
        captured += _page(connection, canonical, limit-len(captured)-len(internal), captured)
    # Rotate the first item as well: even a time budget that applies just one
    # identity per transaction must occasionally service internal work.
    queues = {canonical: deque(captured), physical: deque(internal)}
    pattern, rows, index = (canonical, canonical, canonical, physical), [], int(current['version']) % 4
    while queues[canonical] or queues[physical]:
        owner = pattern[index % 4]; index += 1
        if queues[owner]:
            rows.append(queues[owner].popleft())
    return rows


def compact(rows):
    """Two queues may name one identity; its old contribution is replaced once."""
    unique = {}
    for row in rows:
        unique.setdefault((row['entity_type'], row['entity_id']), row)
    return list(unique.values())


def acknowledge(connection, current, selected, consumed):
    """Never delete an unselected row in the other namespace, even for same ID."""
    from app import console_read_models as models, console_membership_barrier as membership
    from app import console_generation_rebuild as rebuild
    rebuild.mirror(connection, current, selected, consumed)
    applied = set(consumed)
    owners = defaultdict(list)
    for row in selected:
        key = row['entity_type'], row['entity_id']
        if key in applied:
            owners[row['tenant_id']].append(key)
    for tenant, identities in owners.items():
        connection.execute(delete(models.changes).where(models.changes.c.tenant_id == tenant,
            models.entity_predicate(models.changes, identities)))
        if tenant != current['tenant_id']:
            membership.acknowledge(connection, tenant, identities)


def oldest_probes(current):
    """An indexed first-row seek for each independent capture owner."""
    from app import console_read_models as models
    changes = models.changes.c
    return [select(changes.queued_at).where(changes.tenant_id == owner)
            .order_by(changes.queued_at).limit(1).scalar_subquery() for owner in input_tenants(current)]


def oldest(connection, current):
    values = connection.execute(select(*oldest_probes(current))).one()
    return min((value for value in values if value is not None), default=None)


def sample(connection, current, limit=21):
    from app import console_read_models as models
    if not 1 <= limit <= 65:
        raise ValueError('Invalid capture diagnostic sample')
    table = models.changes
    rows = [dict(row) for owner in input_tenants(current) for row in connection.execute(select(
        table.c.entity_type, table.c.entity_id, table.c.queued_at, table.c.bootstrap)
        .where(table.c.tenant_id == owner).order_by(table.c.queued_at, table.c.entity_type, table.c.entity_id)
        .limit(limit)).mappings()]
    return sorted(rows, key=lambda row: (row['queued_at'], row['entity_type'], row['entity_id']))[:limit]


def pending(connection, tenant, *, entity_type=None, source_id=None, unknown_objects=False):
    """Separate fixed-prefix seeks, including the immutable producer inbox."""
    from app import console_read_models as models
    table = models.changes
    for owner in for_tenant(connection, tenant):
        base = select(table.c.entity_id).where(table.c.tenant_id == owner)
        if entity_type is not None:
            base = base.where(table.c.entity_type == entity_type)
        predicates = ([table.c.source_id == source_id, table.c.previous_source_id == source_id]
            if source_id is not None else [None])
        if unknown_objects:
            from sqlalchemy import and_
            predicates.append(and_(table.c.entity_type == 'objects', table.c.source_id.is_(None)))
        for predicate in predicates:
            query = base if predicate is None else base.where(predicate)
            if connection.execute(query.limit(1)).first() is not None:
                return True
    return False
