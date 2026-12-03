"""Bounded financial comparison inputs at an explicitly common frozen point.

This reader is not a promotion authority or scheduler. The coordinator must
start the two frames together and retain their generations while comparing.
Money alone is insufficient evidence: unknown tariffs can hide unequal bytes.
Only named physical identities are omitted; semantic inputs are retained.
"""

import json
import re

from sqlalchemy import func, select

from app import console_cost_parent_builds as builds, console_cost_parent_state as state
from app import console_cost_parent_driver as driver, console_cost_frames as frames
from app import console_cost_wave_frames as waves, console_cost_parent_context as context
from app import console_cost_parent_reads as reads, console_cost_inputs as inputs
from app import cost_aggregates as math, cost_wave_metadata, cost_quantities

VERSION = 1
POINT_FIELDS = {'version', 'namespace', 'scope', 'identity', 'document', 'frame', 'basis',
    'reference_at', 'part_mib', 'policy_version', 'header', 'header_hash'}


def validate_point(point):
    """Closed, bounded private manifest; identities are never caller SQL names."""
    if (not isinstance(point, dict) or set(point) != POINT_FIELDS or type(point['version']) is not int
            or point['version'] != VERSION or not isinstance(point['namespace'], str)
            or not 1 <= len(point['namespace']) <= 64
            or point['scope'] not in {'source', 'project'} or type(point['identity']) is not int or point['identity'] <= 0
            or any(not isinstance(point[key], str) or not re.fullmatch('[0-9a-f]{32}', point[key]) for key in ('document', 'frame'))
            or any(not isinstance(point[key], str) or not re.fullmatch('[0-9a-f]{64}', point[key]) for key in ('basis', 'header_hash'))
            or type(point['part_mib']) is not int or not 16 <= point['part_mib'] <= 512
            or type(point['policy_version']) is not int or point['policy_version'] != cost_quantities.QUANTITY_VERSION
            or not isinstance(point['reference_at'], str) or len(point['reference_at']) > 40
            or inputs.digest(point['header']) != point['header_hash']):
        raise ValueError('Invalid financial comparison point')
    if driver._time(point['reference_at']) is None:
        raise ValueError('Invalid financial comparison reference')
    reads.validate_header(point['scope'], point['header'], point['identity'])
    return point


def describe(connection, current, scope, identity):
    value = driver.read_document(connection, current, scope, identity, include_parts=False)
    row, header = value['manifest'], value['header']
    reads.validate_header(scope, header, identity)
    return validate_point(dict(version=VERSION, namespace=current['tenant_id'], scope=scope, identity=identity,
        document=row['document_generation'], frame=row['frame_generation'],
        basis=frames.get(connection, current, row['frame_generation'])['basis_version'],
        reference_at=driver._time(row['reference_at']).isoformat(), part_mib=row['part_mib'],
        policy_version=row['policy_version'], header=header, header_hash=row['header_hash']))


def _point(connection, current, point):
    frames._owned(connection, current)
    validate_point(point)
    if point['namespace'] != current['tenant_id']:
        raise ValueError('Invalid financial comparison point')
    document = builds.get(connection, current, point['document'])
    frame = frames.get(connection, current, point['frame'])
    if (not document or document['state'] != 'SEALED' or not frame or frame['state'] != 'SEALED'
            or document['scope_type'] != point['scope'] or document['scope_id'] != point['identity']
            or document['basis_version'] != point['basis'] or frame['basis_version'] != point['basis']
            or driver._time(document['reference_at']) != driver._time(point['reference_at'])
            or driver._time(frame['reference_at']) != driver._time(point['reference_at'])
            or frame['part_mib'] != point['part_mib'] or frame['policy_version'] != point['policy_version']
            or frame['membership_version'] != cost_wave_metadata.VERSION
            or point['policy_version'] != cost_quantities.QUANTITY_VERSION):
        raise ValueError('Financial comparison generation changed or is incompatible')
    return frame


def comparable(left, right):
    """Never call two independent wall-clock captures the same observation."""
    validate_point(left)
    validate_point(right)
    if any(left[key] != right[key] for key in ('version', 'scope', 'identity', 'part_mib', 'policy_version')) or (
            driver._time(left['reference_at']) != driver._time(right['reference_at'])):
        raise ValueError('Financial comparison needs a common reference and policy')
    return True


def _contexts(connection, point, identities):
    rows = connection.execute(select(state.contexts.c.source_id,
        func.substr(state.contexts.c.payload_json, 1, 65537)).where(
        state.contexts.c.tenant_id == point['namespace'], state.contexts.c.document_generation == point['document'],
        state.contexts.c.source_id.in_(identities))).all() if identities else []
    result = {}
    for identity, raw in rows:
        if not isinstance(raw, str) or len(raw) > 65536:
            raise ValueError('Invalid financial comparison context size')
        value = context.validate(json.loads(raw))
        if value['source_id'] != identity or (point['scope'] == 'source' and identity != point['identity']) or (
                point['scope'] == 'project' and value['project_id'] != point['identity']):
            raise ValueError('Financial comparison context has another owner')
        result[identity] = value
    if set(result) != set(identities):
        raise ValueError('Financial comparison context is missing')
    return result


def _quantities(connection, point, scope, identities):
    rows = connection.execute(select(frames.quantities.c.scope_id,
        func.substr(frames.quantities.c.metrics_json, 1, frames.MAX_METRICS_BYTES+1),
        frames.quantities.c.latest_active_start_us).where(
        frames._key(frames.quantities, point['namespace'], point['frame']),
        frames.quantities.c.scope_type == scope, frames.quantities.c.scope_id.in_(identities))).all() if identities else []
    result = {}
    for identity, raw, latest in rows:
        values, observed = frames._metrics(raw, driver._time(point['reference_at']), latest)
        # These declared integer coefficients have sparse zero semantics.
        # Never apply this normalization to nullable money or UI DTO fields.
        result[identity] = dict(metrics={key:value for key,value in values.items() if value != 0},
            latest_active_start_us=latest, observed_gib_months=observed)
    if set(result) != set(identities):
        raise ValueError('Financial comparison coefficients are missing')
    return result


def page(connection, current, point, *, phase, after=0, limit=100):
    """A bounded PK page, including excluded/empty EOF in its unit charge.

    The caller persists its cursor and running digest together. Generation
    UUIDs and local epoch counters are provenance, not comparable values.
    """
    _point(connection, current, point)
    if (phase not in {'contexts', 'waves'} or type(after) is not int or after < 0
            or type(limit) is not int or not 1 <= limit <= 1000):
        raise ValueError('Invalid financial comparison cursor')
    if phase == 'contexts':
        identities = list(connection.scalars(select(state.contexts.c.source_id).where(
            state.contexts.c.tenant_id == point['namespace'], state.contexts.c.document_generation == point['document'],
            state.contexts.c.source_id > after).order_by(state.contexts.c.source_id).limit(limit)))
        contexts = _contexts(connection, point, identities)
        quantities = _quantities(connection, point, 'source', identities)
        values = [dict(source_id=identity, context=contexts[identity], quantities=quantities[identity]) for identity in identities]
    else:
        rows = connection.execute(select(builds.parts.c.wave_id, func.substr(builds.parts.c.packet_json, 1, 16385),
            func.substr(builds.parts.c.row_json, 1, 4097), func.substr(builds.parts.c.row_hash, 1, 65)).where(
            builds._key(builds.parts, point['namespace'], point['document']), builds.parts.c.wave_id > after)
            .order_by(builds.parts.c.wave_id).limit(limit)).all()
        identities = [row[0] for row in rows]
        quantities = _quantities(connection, point, 'wave', identities)
        policies = {}
        for identity, owner, raw in connection.execute(select(waves.copies.c.wave_id, waves.copies.c.source_id,
                func.substr(waves.copies.c.packet_json, 1, waves.MAX_PACKET_BYTES+1)).where(
                frames._key(waves.copies, point['namespace'], point['frame']), waves.copies.c.wave_id.in_(identities))) if identities else []:
            if not isinstance(raw, str) or len(raw) > waves.MAX_PACKET_BYTES:
                raise ValueError('Invalid financial comparison wave policy')
            policy = cost_wave_metadata.validate(json.loads(raw))
            if policy['source_id'] != owner:
                raise ValueError('Financial comparison wave owner changed')
            policies[identity] = policy
        if set(policies) != set(identities):
            raise ValueError('Financial comparison wave policy is missing')
        _contexts(connection, point, sorted({value['source_id'] for value in policies.values()}))
        values = []
        for identity, raw, public_raw, proof in rows:
            if (not isinstance(raw, str) or len(raw) > 16384 or
                    not isinstance(public_raw, str) or len(public_raw) > 4096):
                raise ValueError('Oversized financial comparison part')
            packet, public = json.loads(raw), json.loads(public_raw)
            math.validate_packet(packet)
            if packet['wave_id'] != identity or inputs.digest(public) != proof or public != math.wave_row(packet):
                raise ValueError('Financial comparison part proof changed')
            values.append(dict(wave_id=identity, policy=policies[identity], quantities=quantities[identity],
                priced=packet, public=public))
    return dict(values=values, cursor=identities[-1] if identities else after,
        done=len(identities) < limit, used=max(1, len(identities)))
