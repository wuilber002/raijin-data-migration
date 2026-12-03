"""Compensable reason counts and indexed samples; private, not a public reader.

Root owns the transaction, admission and generation. Only the writer resolves
the three sample object keys, by PK. Readers seek persisted groups in legacy
order; they never fold provider results or join the operational inventory.
Capture, owner repair and namespace lifecycle must be integrated before use.
"""

from collections import defaultdict
import json

from sqlalchemy import (BigInteger, Column, Index, Integer, MetaData, String, Table,
                        Text, delete, func, literal, select, true, tuple_, union_all)

from app import console_batch_recovery as recovery, restore_diagnostics as kernel

metadata = MetaData()
groups = Table('console_batch_reason_groups', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('attempt_id', BigInteger, primary_key=True),
    Column('reason_id', String(64), primary_key=True),
    Column('policy_version', Integer, nullable=False),
    Column('code', String(128).with_variant(String(128, collation='C'), 'postgresql'), nullable=False),
    Column('http_status', Integer),
    Column('message', String(500), nullable=False),
    Column('count', BigInteger, nullable=False),
    Column('sort_count', BigInteger, nullable=False),
    Column('first_result_id', BigInteger, nullable=False),
    Column('samples_json', Text, nullable=False),
    Index('ix_console_batch_reason_order', 'tenant_id', 'attempt_id', 'sort_count',
          'code', 'first_result_id', 'reason_id'))

GROUP_PAGE = 64
READ_PAGE = 100
# ensure_ascii encodes astral code points as TWO six-character surrogates.
# Keep the established three 2048-character samples even in that worst case.
MAX_SAMPLES_JSON = 3*(2048*12+2)+4


def _chunks(values, amount):
    values = list(values)
    for offset in range(0, len(values), amount):
        yield values[offset:offset+amount]


def _members(connection, tenant, keys):
    """One index seek returning at most three members per selected group."""
    refs = recovery.references
    found = defaultdict(list)
    for chunk in _chunks(sorted(keys), GROUP_PAGE):
        if connection.dialect.name == 'postgresql':
            # A constant dense reason can make the planner prefer the short
            # (tenant,result) PK, filtering thousands of unrelated members
            # before LIMIT. Materialize only these <=64 selector keys, not
            # membership. Correlated parameters preserve the full owner/reason
            # seek, regardless of one unusually dense group's selectivity.
            selected = union_all(*(select(literal(attempt).label('attempt_id'),
                literal(reason).label('reason_id')) for attempt, reason in chunk)).cte(
                    'selected_batch_reasons').prefix_with('MATERIALIZED')
            bounded = select(refs.c.result_id, refs.c.object_id).where(
                refs.c.tenant_id == tenant, refs.c.attempt_id == selected.c.attempt_id,
                refs.c.reason_id == selected.c.reason_id).order_by(refs.c.result_id).limit(3).lateral()
            statement = select(selected.c.attempt_id, selected.c.reason_id,
                bounded.c.result_id, bounded.c.object_id).select_from(selected.join(bounded, true()))
            for row in connection.execute(statement).mappings():
                found[row['attempt_id'], row['reason_id']].append((row['result_id'], row['object_id']))
            continue
        branches = []
        for attempt, reason in chunk:
            bounded = select(refs.c.result_id, refs.c.object_id).where(
                refs.c.tenant_id == tenant, refs.c.attempt_id == attempt,
                refs.c.reason_id == reason).order_by(refs.c.result_id).limit(3).subquery()
            branches.append(select(literal(attempt).label('attempt_id'),
                literal(reason).label('reason_id'), bounded.c.result_id, bounded.c.object_id))
        if branches:
            for row in connection.execute(union_all(*branches)).mappings():
                found[row['attempt_id'], row['reason_id']].append((row['result_id'], row['object_id']))
    return {key: sorted(values) for key, values in found.items()}


def _evidence(row):
    reason = [row['code'], row['http_status'], row['message']]
    if (type(row['policy_version']) is not int or row['policy_version'] != kernel.VERSION
            or not isinstance(row['code'], str) or not 1 <= len(row['code']) <= 128
            or not isinstance(row['message'], str) or len(row['message']) > 500
            or row['http_status'] is not None and (type(row['http_status']) is not int
                or not -2**31 <= row['http_status'] < 2**31)
            or row['reason_id'] != kernel.reason_identity(reason)
            or type(row['count']) is not int or row['count'] <= 0
            or row['sort_count'] != -row['count']):
        raise ValueError('Incompatible or inconsistent persisted Batch reason')
    return reason


def read_columns():
    """Bound provider-derived strings before they enter reader Python memory."""
    return [func.substr(column, 1, MAX_SAMPLES_JSON+1).label(column.name)
        if column.name == 'samples_json' else
        func.substr(column, 1, 501 if column.name == 'message' else 129).label(column.name)
        if column.name in ('message', 'code') else column for column in groups.c]


def decode(row):
    """One canonical strict decoder for report pages and generation proof."""
    _evidence(row)
    recovery._identity(row['first_result_id'])
    raw = row['samples_json']
    if (type(row['count']) is not int or not 0 < row['count'] < 2**63
            or type(row['sort_count']) is not int or not isinstance(raw, str)
            or len(raw) > MAX_SAMPLES_JSON):
        raise ValueError('Invalid persisted Batch reason envelope')
    try:
        samples = json.loads(raw)
    except (ValueError, RecursionError) as error:
        raise ValueError('Invalid persisted Batch sample encoding') from error
    if samples is None:
        from app.console_batch_results import BatchInputPending
        raise BatchInputPending('Batch reason samples are awaiting object reconciliation')
    if (not isinstance(samples, list) or len(samples) != min(row['count'], 3)
            or any(not isinstance(key, str) or len(key) > 2048 for key in samples)):
        raise ValueError('Inconsistent persisted Batch reason samples')
    return dict(code=row['code'], http_status=row['http_status'], message=row['message'],
        count=row['count'], sample_keys=samples)


def replace(connection, current, identities, packets):
    """Replace one <=512-result page atomically with Root's ledger/counters.

    Old applied membership, not current domain ownership, supplies subtraction.
    Corrections, deletion, reparent and duplicate delivery therefore compensate.
    The caller must provide validated result packets (or omit deleted members).
    """
    from app import main, console_batch_results as results, console_read_models as rm
    tenant, identities = recovery._owned(connection, current), recovery._page(identities)
    if not set(packets) <= set(identities):
        raise ValueError('Batch reason packet was not selected by this page')
    if not identities:
        return
    refs = recovery.references
    previous = list(connection.execute(select(refs.c.attempt_id, refs.c.reason_id).where(
        refs.c.tenant_id == tenant, refs.c.result_id.in_(identities))).mappings())
    deltas, evidence, owners = defaultdict(int), {}, {}
    for row in previous:
        if row['reason_id'] is not None:
            deltas[row['attempt_id'], row['reason_id']] -= 1
    for identity, packet in packets.items():
        results.validate(packet)
        owners[identity] = dict(attempt_id=packet['batch_a'], wave_id=packet['w'],
            source_id=packet['s'], object_id=packet['batch_o'], reason_id=packet['batch_reason_id'])
        if packet['batch_reason_id'] is not None:
            key = packet['batch_a'], packet['batch_reason_id']
            deltas[key] += 1
            if key in evidence and evidence[key] != packet['batch_reason']:
                raise ValueError('Conflicting Batch reason identity')
            evidence[key] = packet['batch_reason']
    existing = {}
    for chunk in _chunks(sorted(deltas), GROUP_PAGE):
        for row in connection.execute(select(groups).where(groups.c.tenant_id == tenant,
                tuple_(groups.c.attempt_id, groups.c.reason_id).in_(chunk))).mappings():
            key = row['attempt_id'], row['reason_id']
            exact = _evidence(row)
            if key in evidence and evidence[key] != exact:
                raise ValueError('Conflicting persisted Batch reason identity')
            evidence[key], existing[key] = exact, row['count']
    counts = {key: existing.get(key, 0)+delta for key, delta in deltas.items()}
    if any(value < 0 for value in counts.values()):
        raise ValueError('Batch reason subtraction has no applied count')
    recovery.replace_references(connection, current, identities, owners)
    members = _members(connection, tenant, counts)
    selected_objects = {packet['batch_o'] for packet in packets.values() if packet['batch_reason_id'] is not None}
    object_ids = sorted(selected_objects | {identity for values in members.values() for _, identity in values})
    keys = {}
    for chunk in _chunks(object_ids, recovery.MAX_PAGE):
        keys.update(connection.execute(select(main.ObjectRecord.id, main.ObjectRecord.object_key).where(
            main.ObjectRecord.id.in_(chunk))).all())
    if any(identity not in keys or not isinstance(keys[identity], str) or len(keys[identity]) > 2048
           for identity in selected_objects):
        raise results.BatchInputPending('Selected Batch object needs reconciliation')
    rows, removed, missing_objects = [], [], set()
    for key, count in counts.items():
        samples = members.get(key, [])
        if len(samples) != min(count, 3):
            raise results.BatchInputPending('Batch reason membership needs reconciliation')
        if not count:
            removed.append(key)
            continue
        code, status, message = evidence[key]
        missing = {identity for _, identity in samples if identity not in keys}
        if any(identity in keys and (not isinstance(keys[identity], str) or len(keys[identity]) > 2048)
               for _, identity in samples):
            raise results.BatchInputPending('Batch reason object key needs reconciliation')
        missing_objects.update(missing)
        rows.append(dict(tenant_id=tenant, attempt_id=key[0], reason_id=key[1],
            policy_version=kernel.VERSION, code=code, http_status=status, message=message,
            count=count, sort_count=-count, first_result_id=samples[0][0],
            # A paged delete may leave old applied references to an object
            # already removed in the domain TX. Do not deadlock the first
            # page, invent shortened samples, or advertise partial data.
            samples_json=rm.dumps(None if missing else [keys[identity] for _, identity in samples])))
    if rows:
        rm._upsert(connection, groups, rows, ('tenant_id', 'attempt_id', 'reason_id'),
            ('policy_version', 'code', 'http_status', 'message', 'count', 'sort_count',
             'first_result_id', 'samples_json'), bulk_parameters=True)
    for chunk in _chunks(removed, GROUP_PAGE):
        connection.execute(delete(groups).where(groups.c.tenant_id == tenant,
            tuple_(groups.c.attempt_id, groups.c.reason_id).in_(chunk)))
    for chunk in _chunks(sorted(missing_objects), recovery.MAX_PAGE):
        stamp = rm.now()
        rm._upsert(connection, rm.changes, [dict(tenant_id=tenant,
            entity_type=recovery.capture.OBJECT_HINT, entity_id=identity, bootstrap=False,
            queued_at=stamp, changed_at=stamp) for identity in chunk],
            ('tenant_id','entity_type','entity_id'), ('changed_at',), bulk_parameters=True)


def validate_after(after):
    if after is None:return None
    if (not isinstance(after, (list, tuple)) or len(after) != 4
            or type(after[0]) is not int or not -2**63 < after[0] < 0
            or not isinstance(after[1], str) or not 1 <= len(after[1]) <= 128
            or type(after[2]) is not int or not 0 < after[2] < 2**63
            or not isinstance(after[3], str) or len(after[3]) != 64
            or any(value not in '0123456789abcdef' for value in after[3])):
        raise ValueError('Invalid Batch reason cursor')
    return tuple(after)


def page(connection, tenant, attempt, *, after=None, limit=50):
    """Private bounded reader, no coverage claim or operational table access.

    The eventual report composer must prove the generation, policy and capture
    fence before exposing pages. This function cannot establish that proof.
    """
    recovery._identity(attempt)
    if not isinstance(tenant, str) or not 1 <= len(tenant) <= 64:
        raise ValueError('Invalid Batch namespace')
    if type(limit) is not int or not 1 <= limit <= READ_PAGE:
        raise ValueError('Invalid Batch reason page size')
    ordering = (groups.c.sort_count, groups.c.code, groups.c.first_result_id, groups.c.reason_id)
    query = select(*read_columns()).where(groups.c.tenant_id == tenant, groups.c.attempt_id == attempt)
    if after is not None:
        query = query.where(tuple_(*ordering) > validate_after(after))
    rows = list(connection.execute(query.order_by(*ordering).limit(limit+1)).mappings())
    # Validate lookahead too: an invalid ordering key must never become a
    # continuation token that silently skips malformed persisted evidence.
    items = [decode(row) for row in rows]
    last = rows[limit-1] if len(rows) > limit else None
    cursor = tuple(last[column.name] for column in ordering) if last is not None else None
    return dict(items=items[:limit], next=cursor)
