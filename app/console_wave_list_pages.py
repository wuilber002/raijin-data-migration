"""Sparse offsets into the existing ASCII wave snapshot, not a second publication."""
import hashlib
import json

from sqlalchemy import delete, func, select

from app import console_read_facts as facts

SCOPE = 'wave-offset-v1'
SIZE = 100
MAX_CHARS = 1024 * 1024


def _key(identity):
    return f'{identity:019d}'


def _prefix(table, tenant, source):
    return (table.c.tenant_id == tenant, table.c.scope_type == SCOPE, table.c.scope_id == source)


def discard(connection, tenant, source):
    from app.console_read_models import cells
    connection.execute(delete(cells).where(*_prefix(cells, tenant, source)))


def encode(payload):
    """Serialize each group once; spans exclude the surrounding list brackets."""
    from app.console_read_models import dumps
    items = payload.get('items')
    if set(payload) != {'items'} or not isinstance(items, list) or len(items) <= SIZE:
        return dumps(payload), []
    parts = ['{"items":[']
    offset, previous, entries = len(parts[0]), 0, []
    for start in range(0, len(items), SIZE):
        group = items[start:start+SIZE]
        before = previous
        for item in group:
            identity = item['id']
            if type(identity) is not int or not previous < identity < 2**63:
                raise ValueError('Invalid wave order')
            previous = identity
        body = dumps(group)[1:-1]
        if len(body) > MAX_CHARS:
            return dumps(payload), []
        if start:
            parts.append(',')
            offset += 1
        entries.append((previous, before, offset, len(body), hashlib.sha256(body.encode('ascii')).hexdigest()))
        parts.append(body)
        offset += len(body)
    parts.append(']}')
    return ''.join(parts), entries


def _stamp(row):
    return [row['generation'], row['contract_version'], row['version'], facts.timestamp(row['computed_at']).isoformat()]


def _matches_index(connection, row, entries):
    """Compare only compact offsets, one bounded keyset page at a time."""
    from app.console_read_models import cells, dumps
    stamp, last = _stamp(row), entries[-1][0]
    query = select(cells.c.dimension, func.substr(cells.c.metrics_json, 1, 513)).where(
        *_prefix(cells, row['tenant_id'], row['scope_id'])).order_by(cells.c.dimension)
    for start in range(0, len(entries), SIZE):
        page = entries[start:start+SIZE]
        # Include one sentinel on the last page to detect a spurious tail.
        final = start + len(page) == len(entries)
        statement = query if not start else query.where(cells.c.dimension > _key(entries[start-1][0]))
        rows = connection.execute(statement.limit(len(page) + int(final))).all()
        if len(rows) != len(page):
            return False
        for (dimension, body), entry in zip(rows, page):
            if dimension != _key(entry[0]) or body != dumps([stamp, last, *entry]):
                return False
    return True


def ensure(connection, row, entries):
    from app.console_read_models import snapshots
    if _matches_index(connection, row, entries):
        return
    # A competing publication may have replaced the parent since _store
    # compared the serialized values. Never overwrite the new offsets.
    parent = select(snapshots.c.scope_id).where(snapshots.c.scope_type == 'ui/waves',
        *(snapshots.c[name] == value for name, value in row.items())).with_for_update()
    if connection.scalar(parent) is not None and not _matches_index(connection, row, entries):
        publish(connection, row, entries)


def publish(connection, row, entries):
    from app import console_read_models as rm
    tenant, source = row['tenant_id'], row['scope_id']
    discard(connection, tenant, source)
    if not entries:
        return
    stamp = _stamp(row)
    last = entries[-1][0]
    for start in range(0, len(entries), 100):
        connection.execute(rm.cells.insert(), [dict(tenant_id=tenant, scope_type=SCOPE, scope_id=source,
            dimension=_key(entry[0]), metrics_json=rm.dumps([stamp, last, *entry]))
            for entry in entries[start:start+100]])


def decode_small(full, after, limit):
    from app import console_read_models as rm
    items = json.loads(full, parse_float=rm._finite_json_float, parse_constant=rm._reject_json_constant)['items']
    if not isinstance(items, list):
        raise ValueError('Invalid wave list')
    previous, result = 0, []
    for item in items:
        identity = item['id']
        if type(identity) is not int or not previous < identity < 2**63:
            raise ValueError('Invalid wave order')
        previous = identity
        if identity > after and len(result) < limit:
            result.append(item)
    return {'items': result}


def verify_pages(connection, tenant, source, payload):
    """Administrative check only. Never repair an index during comparison."""
    import time
    from app import console_read_models as rm
    items = payload.get('items')
    if set(payload) != {'items'} or not isinstance(items, list):
        raise rm.ProjectionUnavailable('Lista de waves incompatível.')
    snapshots = rm.snapshots.c
    row = connection.execute(select(snapshots.tenant_id, snapshots.scope_type, snapshots.scope_id,
        snapshots.generation, snapshots.contract_version, snapshots.version, snapshots.computed_at).where(
            snapshots.tenant_id == tenant, snapshots.scope_type == 'ui/waves',
            snapshots.scope_id == source)).mappings().one_or_none()
    if row is None:
        raise rm.ProjectionUnavailable('Publicação de waves ausente.')
    deadline = time.monotonic() + 5
    after = 0
    try:
        indexed = connection.scalar(select(rm.cells.c.dimension).where(
            *_prefix(rm.cells, tenant, source)).limit(1)) is not None
        if not indexed:
            # Legacy documents are decoded in full even for a single page.
            # Validate their order and bounded size once, not once per cursor.
            if read(connection, row, 0, len(items)+1)['items'] != items:
                raise ValueError('Legacy wave list mismatch')
            return
        last = items[-1]['id'] if items else 0
        for start in range(0, max(1, len(items)), SIZE):
            page = read(connection, row, after, SIZE, expected_last=last)['items']
            if page != items[start:start+SIZE]:
                raise ValueError('Wave page mismatch')
            if time.monotonic() > deadline:
                raise rm.ProjectionUnavailable('Prazo de validação das páginas de waves excedido.')
            if page:
                after = page[-1]['id']
        if connection.scalar(select(rm.cells.c.dimension).where(
                *_prefix(rm.cells, tenant, source), rm.cells.c.dimension > _key(last)).limit(1)) is not None:
            raise ValueError('Unexpected wave index tail')
    except (ValueError, TypeError, KeyError, RecursionError):
        raise rm.ProjectionUnavailable('Páginas de waves incompatíveis; leitura não promovida.') from None


def read(connection, row, after, limit, *, expected_last=None):
    from app import console_read_models as rm
    cells, snapshots = rm.cells, rm.snapshots
    predicate = [snapshots.c[name] == row[name] for name in
                 ('tenant_id','scope_type','scope_id','generation','contract_version','version','computed_at')]
    prefix = _prefix(cells, row['tenant_id'], row['scope_id'])
    entries = connection.execute(select(cells.c.dimension, func.substr(cells.c.metrics_json, 1, 513))
        .where(*prefix, cells.c.dimension > _key(after)).order_by(cells.c.dimension).limit(2)).all()
    if not entries:
        # Verify the final block, even when the requested cursor is beyond it.
        tail = connection.execute(select(cells.c.dimension, func.substr(cells.c.metrics_json, 1, 513))
            .where(*prefix).order_by(cells.c.dimension.desc()).limit(1)).first()
        if tail:
            entries = [tail]
    if not entries:
        # Small lists and pre-upgrade snapshots. Existing readers
        # remain compatible without repairing or writing anything on a GET.
        # The legacy path must not transfer more than two indexed blocks.
        # A duplicate publication can restore missing offsets in the worker.
        budget = 2 * MAX_CHARS + 1
        full = connection.scalar(select(func.substr(snapshots.c.payload_json, 1, budget + 1)).where(*predicate))
        if full is None:
            raise ValueError('Wave publication changed')
        if len(full) > budget:
            raise ValueError('Wave publication requires a page index')
        return decode_small(full, after, limit)
    spans = []
    previous, end = None, None
    for key, raw in entries:
        stamp, last, identity, before, offset, length, digest = json.loads(raw)
        if (stamp != _stamp(row) or any(type(n) is not int for n in (last, identity, before, offset, length))
                or not 0 <= before < identity <= last < 2**63 or key != _key(identity)
                or (expected_last is not None and last != expected_last)
                or not 0 <= offset < 2**31 or not 1 <= length <= MAX_CHARS
                or (previous is None and not (before <= after < identity or after >= identity == last))
                or (previous is not None and (before != previous or end != last
                    or offset != spans[-1][2]+spans[-1][3]+1))):
            raise ValueError('Invalid wave page index')
        spans.append((before, identity, offset, length, digest))
        previous, end = identity, last
        # A full aligned block always satisfies the request. If the cursor
        # lies inside it, read both adjacent blocks in a single TOAST access.
        if after == before or identity == last:
            break
    start = spans[0][2]
    size = spans[-1][2]+spans[-1][3]-start
    chunk = connection.scalar(select(func.substr(snapshots.c.payload_json, start+1, size)).where(*predicate))
    if chunk is None or len(chunk) != size:
        raise ValueError('Wave publication changed')
    result = []
    for before, identity, offset, length, digest in spans:
        body = chunk[offset-start:offset-start+length]
        if (offset != start and chunk[offset-start-1] != ',') or hashlib.sha256(body.encode()).hexdigest() != digest:
            raise ValueError('Wave page changed')
        items = json.loads('['+body+']', parse_float=rm._finite_json_float, parse_constant=rm._reject_json_constant)
        if not 1 <= len(items) <= SIZE or (identity < last and len(items) != SIZE):
            raise ValueError('Invalid wave page size')
        previous, end = before, last
        for item in items:
            if type(item['id']) is not int or not previous < item['id'] <= identity:
                raise ValueError('Invalid wave page order')
            previous = item['id']
            if previous > after:
                result.append(item)
        if previous != identity:
            raise ValueError('Invalid wave page boundary')
        if len(result) >= limit or previous == last:
            return {'items': result[:limit]}
    raise ValueError('Missing wave page')
