"""Publish a small ID-ordered sample with the report, never a request-time count.

Membership shares the quantitative generation's accounted prefix and commit.
Only twenty selected PKs can cross to bounded point metadata; revision and owner
checks prevent current names being mixed with an older applied inventory row.
"""

import json

from sqlalchemy import func, select, union_all

from app import console_report_vectors as vectors

LIMIT = 20
TEXT_BOUNDS = dict(object_key=2048, destination_object_key=2048, etag=128, version_id=1024)


def compose(view, wave, quantitative):
    from app import console_read_models as rm, console_read_panels as panels
    if panels.current(view.session) is not view:
        raise RuntimeError('Object sample requires the private report builder')
    total = quantitative['objects']
    generation = quantitative['quantitative_generation']
    version = quantitative.get('quantitative_version')
    def same_revision():
        row = view.connection.execute(select(vectors.heads.c.active_generation, vectors.heads.c.version,
            vectors.heads.c.enabled, vectors.heads.c.error_code).where(vectors.heads.c.tenant_id == view.tenant)).mappings().first()
        if (type(version) is not int or row is None or not row['enabled'] or row['error_code']
                or row['active_generation'] != generation or row['version'] != version):
            raise rm.ProjectionUnavailable('Amostra do relatório aguarda a mesma revisão quantitativa.')
    same_revision()
    ids = list(view.connection.scalars(select(vectors.members.c.object_id).where(
        vectors.members.c.tenant_id == view.tenant, vectors.members.c.generation == generation,
        vectors.members.c.wave_id == wave).order_by(vectors.members.c.object_id).limit(LIMIT)))
    if len(ids) != min(LIMIT, total):
        raise rm.ProjectionUnavailable('Amostra do relatório aguardando a mesma geração dos totais.')
    if not ids:
        same_revision()
        return dict(items=[], total=total, limit=LIMIT, offset=0, order='OBJECT_ID_ASC', reference='APPLIED_REPORT_SAMPLE')
    packets = {}
    try:
        # A fixed union of exact PKs prevents a skewed namespace from turning
        # an IN-list into a broad prefix scan followed by an ID filter.
        points = union_all(*(select(rm.ledger.c.entity_id,
            func.substr(rm.ledger.c.payload_json, 1, vectors.MAX_PACKET+1)).where(
                rm.ledger.c.tenant_id == view.tenant, rm.ledger.c.entity_type == 'objects',
                rm.ledger.c.entity_id == identity) for identity in ids))
        for identity, raw in view.connection.execute(points):
            if not isinstance(raw, str) or len(raw) > vectors.MAX_PACKET:
                raise ValueError('Invalid applied sample packet')
            payload = json.loads(raw)
            if (not isinstance(payload, dict) or payload.get('w') != wave or type(payload.get('b')) is not int
                    or payload['b'] < 0 or not isinstance(payload.get('t'), str) or not isinstance(payload.get('i'), str)):
                raise ValueError('Invalid applied sample identity')
            packets[identity] = payload
        # Indexed IDs only; no scope scan, ordering by raw key, or full ORM row.
        rows = {row['id']: row for row in view.report_object_details(ids, wave)}
        items = []
        for identity in ids:
            row, payload = rows.get(identity), packets.get(identity)
            if (row is None or payload is None or row['source_id'] != payload.get('s')
                    or any(row[name] is not None and (not isinstance(row[name], str) or len(row[name]) > limit) for name, limit in TEXT_BOUNDS.items())
                    or rm.object_revision_digest(row) != payload['i']):
                raise ValueError('Object sample metadata changed before application')
            items.append(dict(id=identity, key=row['object_key'], size_bytes=payload['b'], state=payload['t'],
                etag=row['etag'], storage_class=payload.get('k')))
    except (ValueError, TypeError, KeyError, RecursionError, OverflowError) as error:
        raise rm.ProjectionUnavailable('Amostra do relatório aguardando metadados da mesma revisão aplicada.') from error
    same_revision()
    return dict(items=items, total=total, limit=LIMIT, offset=0, order='OBJECT_ID_ASC', reference='APPLIED_REPORT_SAMPLE')
