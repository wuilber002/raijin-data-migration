"""Bounded Batch packets and compensable Root counters, not a public reader.

Physical capture and public reading remain staged. Explicitly prepared owner
recovery now runs in Root. These hooks let its admitted transaction use the operational
diagnostic kernel, without enumerating an attempt or loading provider bodies.
"""

import json

from sqlalchemy import func, select

from app import console_batch_capture as capture, restore_diagnostics as kernel

VERSION = 2
LEGACY_VERSION = 1
SCOPE = 'batch-attempt'
DIMENSION = 'counts'
MAX_COUNTER_JSON = 2048
MAX_PAGE = 512
# A delimiter starting inside the retained 500 characters must be seen in full
# before the legacy split/truncate operation. SQL substr counts characters.
MESSAGE_PREFIX = 512
FIELDS = frozenset({'batch_v', 's', 'w', 'batch_a', 'batch_o', 'batch_counter',
                    'batch_reason', 'batch_reason_id'})


class BatchInputPending(ValueError):
    pass


def _identity(value):
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError('Invalid Batch packet identity')
    return value


def validate(payload, *, legacy=False):
    if (not isinstance(payload, dict) or type(payload.get('batch_v')) is not int
            or payload['batch_v'] not in ({LEGACY_VERSION, VERSION} if legacy else {VERSION})):
        raise BatchInputPending('Batch packet policy is missing or obsolete')
    if set(payload) != FIELDS:
        raise ValueError('Incomplete or oversized Batch packet fields')
    for name in ('s', 'w', 'batch_a', 'batch_o'):
        _identity(payload[name])
    counter, reason = payload['batch_counter'], payload['batch_reason']
    if counter not in kernel.COUNTERS:
        raise ValueError('Invalid Batch counter')
    if counter == 'raw_succeeded':
        if reason is not None or payload['batch_reason_id'] is not None:
            raise ValueError('Successful Batch result has contradictory reason evidence')
        return payload
    if (not isinstance(reason, list) or len(reason) != 3
            or not isinstance(reason[0], str) or not 1 <= len(reason[0]) <= 128
            or reason[1] is not None and (type(reason[1]) is not int or not -2**31 <= reason[1] < 2**31)
            or not isinstance(reason[2], str) or len(reason[2]) > 500
            or payload['batch_reason_id'] != kernel.reason_identity(reason)
            or counter == 'accepted_equivalent' and reason[0] not in kernel.ACCEPTED_EQUIVALENT_ERROR_CODES
            or counter == 'unexpected_failed' and reason[0] in kernel.ACCEPTED_EQUIVALENT_ERROR_CODES):
        raise ValueError('Invalid Batch reason evidence')
    return payload


def encode(row):
    counter, reason = kernel.contribution(row['task_status'], row['error_code'], row['http_status'], row['error_message'])
    return validate(dict(batch_v=VERSION, s=row['source_id'], w=row['wave_id'], batch_a=row['attempt_id'],
        batch_o=row['object_id'], batch_counter=counter, batch_reason=list(reason) if reason is not None else None,
        batch_reason_id=kernel.reason_identity(reason) if reason is not None else None))


def payloads(connection, current, identities):
    """At most 512 indexed result/parent/object PKs; never fetch the object key.

    Ownership is current attempt→wave→source, not the outbox source hint and
    not the source/wave of the referenced object. The latter may differ in
    legacy data; preserve the authoritative diagnostic's object-existence join.
    """
    from app import main, console_batch_recovery as recovery, console_read_scope as scopes
    identities = list(identities)
    if len(identities) > MAX_PAGE:
        raise ValueError('Invalid bounded Batch identity page')
    for identity in identities:
        _identity(identity)
    if identities != sorted(set(identities)):
        raise ValueError('Invalid bounded Batch identity page')
    if not identities:
        return {}
    recovery._owned(connection, current)
    result, attempt, wave, obj = (main.RestoreObjectResult.__table__, main.RestoreAttempt.__table__,
                                 main.Wave.__table__, main.ObjectRecord.__table__)
    query = select(result.c.id, result.c.attempt_id, result.c.object_id, wave.c.id.label('wave_id'), wave.c.source_id,
        result.c.task_status, result.c.error_code, result.c.http_status,
        func.substr(result.c.error_message, 1, MESSAGE_PREFIX).label('error_message')).select_from(
            result.join(attempt, attempt.c.id == result.c.attempt_id).join(wave, wave.c.id == attempt.c.wave_id)
            .join(obj, obj.c.id == result.c.object_id)).where(result.c.id.in_(identities))
    return {row['id']: encode(row) for row in connection.execute(query).mappings()
            if scopes.source_allowed(connection, row['source_id'])}


def contributions(payload):
    if not payload:
        return {}
    # V1 is accepted only as an applied predecessor to compensate. The raw
    # resolver and reference/reason replacement always require a current V2
    # packet, so replay moves rather than duplicates the old global counts.
    validate(payload, legacy=True)
    key = (('global', 0, 'batch-attempt:'+str(payload['batch_a'])) if payload['batch_v'] == LEGACY_VERSION
           else (SCOPE, payload['batch_a'], DIMENSION))
    return {key: dict(objects=1, **{payload['batch_counter']: 1})}


def _counts(raw):
    if not isinstance(raw, str) or len(raw) > MAX_COUNTER_JSON:
        raise ValueError('Invalid persisted Batch counter size')
    values = json.loads(raw)
    fields = {'objects', *kernel.COUNTERS}
    if (not isinstance(values, dict) or not set(values) <= fields or 'objects' not in values
            or any(type(value) is not int or not 0 <= value < 2**63 for value in values.values())
            or values['objects'] <= 0
            or sum(values.get(name, 0) for name in kernel.COUNTERS) != values['objects']):
        raise ValueError('Inconsistent persisted Batch counters')
    return {name: values.get(name, 0) for name in ('objects', *kernel.COUNTERS)}


def _tenant(tenant):
    if not isinstance(tenant, str) or not 1 <= len(tenant) <= 64:
        raise ValueError('Invalid Batch counter namespace')


def counts(connection, tenant, attempt):
    """Private exact PK read. Absence is None, NOT proof of zero/coverage.

    The eventual report composer must establish capture/generation/replay
    fences first. This reader does not start/assist consolidation or inspect
    operational results, references or the previous global dimensions.
    """
    from app import console_read_models as rm
    _tenant(tenant)
    _identity(attempt)
    raw = connection.scalar(select(func.substr(rm.cells.c.metrics_json, 1, MAX_COUNTER_JSON+1)).where(
        rm.cells.c.tenant_id == tenant, rm.cells.c.scope_type == SCOPE,
        rm.cells.c.scope_id == attempt, rm.cells.c.dimension == DIMENSION))
    return _counts(raw) if raw is not None else None


def counts_page(connection, tenant, *, after=None, limit=100):
    """Private numeric PK page, including one validated lookahead row.

    One dimension is allowed per attempt. Do not filter unexpected dimensions
    then skip a large prefix, nor hide an unexpected lookahead at the same ID
    by returning an ID-only cursor past it. No readiness/comparison claim.
    """
    from app import console_read_models as rm
    _tenant(tenant)
    if type(limit) is not int or not 1 <= limit <= MAX_PAGE:
        raise ValueError('Invalid Batch counter page size')
    if after is not None:
        _identity(after)
    query = select(rm.cells.c.scope_id, rm.cells.c.dimension,
        func.substr(rm.cells.c.metrics_json, 1, MAX_COUNTER_JSON+1).label('metrics_json')).where(
            rm.cells.c.tenant_id == tenant, rm.cells.c.scope_type == SCOPE)
    if after is not None:
        query = query.where(rm.cells.c.scope_id > after)
    rows = list(connection.execute(query.order_by(rm.cells.c.scope_id, rm.cells.c.dimension).limit(limit+1)).mappings())
    items = []
    for row in rows:
        _identity(row['scope_id'])
        if row['dimension'] != DIMENSION:
            raise ValueError('Unexpected persisted Batch counter dimension')
        items.append(dict(attempt_id=row['scope_id'], counts=_counts(row['metrics_json'])))
    return dict(items=items[:limit], next=rows[limit-1]['scope_id'] if len(rows) > limit else None)


def sync_references(connection, current, replacements):
    """Root's ledger/cell transaction owns references, reasons and samples."""
    from app import console_batch_reasons as reasons
    values = {identity: payload for (kind, identity), payload in replacements.items() if kind == capture.RESULTS}
    identities = sorted(values)
    for offset in range(0, len(identities), MAX_PAGE):
        page = identities[offset:offset+MAX_PAGE]
        packets = {}
        for identity in page:
            payload = values[identity]
            if payload:
                validate(payload)
                packets[identity] = payload
        reasons.replace(connection, current, page, packets)
