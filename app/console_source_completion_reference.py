"""Paid, durable original-data reference capture for a source publication.

Only explicit administration requests this work. A Root turn persists one
original page/fragment and its cursor atomically. The independent object fold
keeps exact source counters and per-wave original MIN/MAX values, including
foreign objects. No original inventory is copied wholesale into the journal.

INPUTS_CAPTURED alone is NOT MATCH. Full-value equality also needs a CURRENT
two-pass raw closure, unchanged operational cookies and the exact published
parent tuple throughout capture. Diagnostic requests without that fence can
never authorize a reader. This module never writes a route flag.
"""
from datetime import timedelta
import hashlib
import json
import time
from uuid import uuid4

from sqlalchemy import (BigInteger, CheckConstraint, Column, DateTime, Index,
    Integer, MetaData, String, Table, Text, delete, func, inspect, select, text, tuple_, update)
from sqlalchemy.exc import IntegrityError, OperationalError

from app import console_source_completion_originals as originals
from app import console_source_completion_publication as publication
from app import console_source_completion_watch as watch
from app import console_source_reference_windows as reference_windows
from app import console_source_reference_idle as reference_idle
from app import console_source_reference_batches as reference_batches
from app import console_source_reference_curve as reference_curve
from app import console_source_reference_series as reference_series
from app import console_source_reference_report as reference_report
from app import console_source_raw_epochs as raw_epochs, console_source_raw_closure as raw_closure
from app.console_completion_windows import _time

VERSION = 1
MAX_CONTROL = 16384
MAX_ROW = 12 * (originals.PART_CHARS+1) + originals.ROW_BYTES
MAX_METADATA = 12 * originals.MAX_BASIS + 2 * originals.ROW_BYTES
KINDS = ('waves', 'objects', 'transfer_queue_items', 'transfer_lane_segments',
    'transfer_dispatch_batches', 'transfer_lane_measurements', 'events')
PHASES = ('METADATA', 'FRONTIERS', 'PAGES', 'FOREIGN_QUEUES', 'FOREIGN_OBJECTS',
    'FOREIGN_WAVES', *reference_windows.PHASES, 'TEXTS', *reference_batches.PHASES, *reference_curve.PHASES,
    *reference_series.PHASES, *reference_idle.PHASES, *reference_report.PHASES, 'DONE', 'CLEAR')
STATES = {'WORKING', 'INPUTS_CAPTURED', 'STALE', 'BLOCKED', 'CANCELLED'}
COUNTERS = ('current_objects', 'current_bytes', 'verified_objects', 'accepted_objects',
    'transferred_objects', 'waves', 'items_with_retry', 'lane_segments', 'empty_lane_segments',
    'segment_bytes', 'lease_recovery_events')
metadata = MetaData()
jobs = Table('console_source_completion_references', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('source_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False), Column('root_generation', String(32), nullable=False),
    Column('request_id', String(32), nullable=False), Column('previous_request_id', String(32)),
    Column('state', String(32), nullable=False), Column('phase', String(32), nullable=False),
    Column('reference_json', Text, nullable=False), Column('ceilings_json', Text, nullable=False),
    Column('summary_json', Text, nullable=False), Column('kind_index', Integer, nullable=False),
    Column('cursor_id', BigInteger, nullable=False), Column('text_field', Integer, nullable=False),
    Column('text_offset', BigInteger, nullable=False), Column('clear_index', Integer, nullable=False),
    Column('max_bytes', BigInteger, nullable=False), Column('last_served', BigInteger, nullable=False),
    Column('retry_at', DateTime(timezone=True)), Column('failures', Integer, nullable=False),
    Column('error_code', String(80)), Column('requested_at', DateTime(timezone=True), nullable=False),
    Column('updated_at', DateTime(timezone=True), nullable=False),
    CheckConstraint(f'length(reference_json)<={MAX_CONTROL} AND length(ceilings_json)<={MAX_CONTROL} '
        f'AND length(summary_json)<={MAX_CONTROL}', name='ck_source_reference_control_size'),
    Index('ix_source_completion_reference_due', 'tenant_id', 'root_generation', 'protocol', 'state',
        'last_served', 'source_id'))
rows = Table('console_source_completion_reference_rows', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('request_id', String(32), primary_key=True),
    Column('entity_type', String(64), primary_key=True), Column('entity_id', BigInteger, primary_key=True),
    Column('part_id', BigInteger, primary_key=True), Column('protocol', Integer, nullable=False),
    Column('root_generation', String(32), nullable=False), Column('source_id', BigInteger, nullable=False),
    Column('owner_source_id', BigInteger), Column('wave_id', BigInteger), Column('queue_id', BigInteger),
    Column('object_id', BigInteger), Column('at', DateTime(timezone=True)),
    Column('payload_json', Text, nullable=False), Column('checksum', String(64), nullable=False),
    CheckConstraint(f'length(payload_json)<={MAX_ROW}', name='ck_source_reference_row_size'),
    Index('ix_source_reference_chronological', 'tenant_id', 'request_id', 'entity_type', 'at', 'entity_id', 'part_id'))
documents = Table('console_source_completion_reference_metadata', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('request_id', String(32), primary_key=True),
    Column('protocol', Integer, nullable=False), Column('root_generation', String(32), nullable=False),
    Column('source_id', BigInteger, nullable=False), Column('body_json', Text, nullable=False),
    Column('checksum', String(64), nullable=False),
    CheckConstraint(f'length(body_json)<={MAX_METADATA}', name='ck_source_reference_metadata_size'))


class Changed(ValueError): pass


def _key(table, current, source):
    return table.c.tenant_id == current['tenant_id'], table.c.source_id == source


def _request_key(table, current, request):
    return table.c.tenant_id == current['tenant_id'], table.c.request_id == request


def _json(value): return originals._json(value)


def _checksum(current, job, kind, identity, part, body):
    return hashlib.sha256(_json(dict(protocol=VERSION, tenant=current['tenant_id'],
        root_generation=current['generation'], source_id=job['source_id'], request_id=job['request_id'],
        kind=kind, identity=identity, part=part, body=body)).encode('ascii')).hexdigest()


def _parse(raw, bound):
    if not isinstance(raw, str) or len(raw) > bound: raise ValueError('Reference envelope exceeded')
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result: raise ValueError('Duplicate reference field')
            result[key] = value
        return result
    value = json.loads(raw, object_pairs_hook=pairs)
    # Reject NaN/Infinity too, without a decoder accepting arbitrary objects.
    if len(_json(value)) > bound: raise ValueError('Reference envelope exceeded')
    return value


def _row(connection, current, source):
    return connection.execute(select(*(func.substr(column, 1, MAX_CONTROL+1).label(column.name)
        if column.name.endswith('_json') else column for column in jobs.c)).where(*_key(jobs, current, source))).mappings().first()


def _decode(row, current):
    if (not row or row['protocol'] != VERSION or row['root_generation'] != current['generation']
            or row['state'] not in STATES or row['phase'] not in PHASES
            or not originals._integer(row['source_id'], minimum=1)
            or not publication.signing._hex(row['request_id'])
            or row['previous_request_id'] is not None and not publication.signing._hex(row['previous_request_id'])
            or any(not originals._integer(row[name]) for name in (
                'cursor_id', 'last_served', 'failures', 'text_offset'))
            or not originals._integer(row['max_bytes'], minimum=1, maximum=originals.MAX_BYTES)
            or not originals._integer(row['kind_index'], maximum=len(KINDS))
            or not originals._integer(row['text_field'], maximum=len(originals.TEXT_FIELDS)-1)
            or not originals._integer(row['clear_index'], maximum=2)
            or row['phase'] == 'CLEAR' and row['clear_index'] >= 2
            or row['text_offset'] > 2**31-1
            or (row['phase'] == 'CLEAR') != (row['previous_request_id'] is not None)
            or row['state'] == 'INPUTS_CAPTURED' and row['phase'] != 'DONE'):
        raise ValueError('Invalid source reference checkpoint')
    reference, ceilings, summary = (_parse(row[name], MAX_CONTROL) for name in ('reference_json', 'ceilings_json', 'summary_json'))
    if (not isinstance(reference, dict) or set(reference) not in (
                {'stamp','version','computed_at','parent_sha256'}, {'stamp','version','computed_at','parent_sha256','raw_fence'})
            or not isinstance(reference['stamp'], dict) or reference['stamp'].get('source_id') != row['source_id']
            or reference['stamp'].get('root_generation') != current['generation']
            or not originals._integer(reference['version'], minimum=1)
            or not publication.signing._hex(reference['parent_sha256'], 64)
            or not isinstance(ceilings, dict) or set(ceilings) != set(KINDS)
            or any(not originals._integer(value) for value in ceilings.values())
            or not isinstance(summary, dict) or set(summary) != set(COUNTERS)
            or any(type(value) is not int or value < 0 for value in summary.values())
            or row['phase'] == 'PAGES' and row['kind_index'] >= len(KINDS)):
        raise ValueError('Invalid source reference controls')
    if 'raw_fence' in reference:
        fence=reference['raw_fence']
        if (not isinstance(fence,dict) or set(fence)!={'closure','parent_xmin'} or not isinstance(fence['parent_xmin'],str)
                or not fence['parent_xmin'].isascii() or not fence['parent_xmin'].isdecimal()
                or not 1<=len(fence['parent_xmin'])<=10 or str(int(fence['parent_xmin']))!=fence['parent_xmin']
                or not 0<int(fence['parent_xmin'])<2**32):raise ValueError('Invalid raw original reference fence')
        raw_closure.validate_receipt(fence['closure'],current,row['source_id'])
    _time(reference['computed_at'])
    return dict(row, reference=reference, ceilings=ceilings, summary=summary)


def _save(connection, current, job, **values):
    from app import console_read_models as rm
    connection.execute(update(jobs).where(*_key(jobs, current, job['source_id']),
        jobs.c.request_id == job['request_id'], jobs.c.protocol == VERSION,
        jobs.c.root_generation == current['generation']).values(updated_at=rm.now(), **values))


def _check(connection, current):
    from app import console_read_models as rm
    rm.source_completion_driver.builds.frames._check(connection, current)


def _parent_tuple(connection,current,source):
    from app import console_read_models as rm
    if connection.dialect.name!='postgresql':raise Changed('REFERENCE_RAW_FENCE_CHANGED')
    value=connection.scalar(select(text('xmin::text')).select_from(rm.snapshots).where(
        rm.snapshots.c.tenant_id==current['tenant_id'],rm.snapshots.c.scope_type==publication.SCOPE,rm.snapshots.c.scope_id==source))
    own=connection.scalar(text('SELECT pg_current_xact_id_if_assigned()::text'))
    if value is None or own is not None and int(own)%(2**32)==int(value):raise Changed('REFERENCE_RAW_FENCE_CHANGED')
    return value


def _point(connection, current, job, *, admitted=True):
    """Pinned applied parent and, when requested, original operational fence."""
    from app import console_read_models as rm
    if admitted:_check(connection, current)
    else:rm.failure_groups._owned(connection,current)
    if current['state']!='SHADOW' or not current['capture_enabled'] or not current['baseline_complete']:
        raise Changed('REFERENCE_POINT_CHANGED')
    ref, source = job['reference'], job['source_id']
    parent = publication._metadata(connection, current, source)
    policy = watch.status(connection, current, source)
    stamp = ref['stamp']
    if (not publication._valid_metadata(parent, current) or parent['version'] != ref['version']
            or _time(parent['computed_at']) != _time(ref['computed_at'])
            or publication._key(connection)['generation'] != stamp['signing_generation']
            or not policy.get('enabled') or policy['state'] != 'CURRENT'
            or policy.get('desired_revision') != stamp['input_revision']
            or policy.get('last_generation') != stamp['generation'] or policy.get('global_invalidation_pending')):
        raise Changed('REFERENCE_POINT_CHANGED')
    if not rm.scopes.source_allowed(connection, source): raise Changed('REFERENCE_COHORT_CHANGED')
    if 'raw_fence' in ref:
        fence=ref['raw_fence']
        if (not raw_closure.unchanged(connection,current,fence['closure'])
                or _parent_tuple(connection,current,source)!=fence['parent_xmin']):
            raise Changed('REFERENCE_RAW_FENCE_CHANGED')


def _report(row):
    return dict({name: row[name] for name in ('source_id', 'request_id', 'state', 'phase', 'kind_index',
        'cursor_id', 'text_field', 'text_offset', 'max_bytes', 'last_served', 'failures', 'error_code')},
        matches=False, promoted=False, readers_enabled=False,
        original_fence_complete=False, independent_comparison_complete=False)


def status(connection, current, source):
    row = _row(connection, current, source)
    if row is None: return dict(source_id=source, state='NOT_REQUESTED', matches=False, promoted=False)
    try:
        job=_decode(row,current);result=_report(job)
        if job['state']=='INPUTS_CAPTURED' and job['phase']=='DONE':
            result.update(_comparison_flags(connection,current,job,reference_report.captured(connection,current,job)))
        return result
    except (ValueError, KeyError, TypeError, RecursionError, OverflowError):
        return dict(source_id=source, state='INCOMPATIBLE', matches=False, promoted=False)


def configure(engine, source, *, cancel=False, max_bytes=originals.DEFAULT_BYTES):
    """Metadata request only; neither original scans nor reader promotion."""
    from app import console_read_models as rm, console_wave_report_gate as admission
    rm.generation_context.require_active()
    if (not originals._integer(source, minimum=1) or type(cancel) is not bool
            or not originals._integer(max_bytes, minimum=1, maximum=originals.MAX_BYTES)):
        raise ValueError('Exact source and reference admission required')
    with admission._writer(engine) as connection:
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+admission.WRITER_SECONDS)
        current = rm.state(connection)
        previous = _row(connection, current, source)
        if previous:
            previous = _decode(previous, current)  # Never overwrite future/corrupt control.
            if cancel:
                _save(connection, current, previous, state='CANCELLED', retry_at=None, error_code=None)
                return status(connection, current, source)
            if previous['state'] == 'WORKING': return _report(previous)
            if previous['phase'] == 'CLEAR':
                # Cancellation/failure during cleanup must not orphan the
                # older request by replacing its only retirement pointer.
                _save(connection, current, previous, state='WORKING', failures=0,
                    retry_at=None, error_code=None, max_bytes=max_bytes)
                return status(connection, current, source)
        elif cancel: return dict(source_id=source, state='NOT_REQUESTED', matches=False, promoted=False)
        if current['state'] != 'SHADOW' or not current['capture_enabled'] or not current['baseline_complete']:
            raise rm.ProjectionUnavailable('Prepare primeiro baseline/captura da referência.')
        body = publication.payload(connection, current, source, include_tokens=False)
        ref = dict(stamp=body[publication.FIELD], version=body['read_model']['version'],
            computed_at=_time(body['read_model']['computed_at']).isoformat(),
            parent_sha256=hashlib.sha256(_json({key: value for key, value in body.items() if key != 'read_model'}).encode()).hexdigest())
        if raw_epochs.requested(connection):
            ref['raw_fence']=dict(closure=raw_closure.receipt(connection,current,source),
                parent_xmin=_parent_tuple(connection,current,source))
        values = dict(tenant_id=current['tenant_id'], source_id=source, protocol=VERSION,
            root_generation=current['generation'], request_id=uuid4().hex,
            previous_request_id=previous['request_id'] if previous else None, state='WORKING',
            phase='CLEAR' if previous else 'METADATA', reference_json=_json(ref),
            ceilings_json=_json(dict.fromkeys(KINDS, 0)), summary_json=_json(dict.fromkeys(COUNTERS, 0)),
            kind_index=0, cursor_id=0, text_field=0, text_offset=0, clear_index=0,
            max_bytes=max_bytes, last_served=0, retry_at=None, failures=0, error_code=None,
            requested_at=rm.now(), updated_at=rm.now())
        _point(connection, current, _decode(values, current))
        rm._upsert(connection, jobs, values, ('tenant_id', 'source_id'),
            tuple(key for key in values if key not in {'tenant_id', 'source_id'}))
        return status(connection, current, source)


def next_due(connection, current):
    from app import console_read_models as rm
    if current['state'] != 'SHADOW' or not current['capture_enabled'] or not current['baseline_complete']: return None
    return connection.execute(select(jobs.c.source_id, jobs.c.last_served).where(
        jobs.c.tenant_id == current['tenant_id'], jobs.c.root_generation == current['generation'],
        jobs.c.protocol == VERSION, jobs.c.state == 'WORKING',
        (jobs.c.retry_at.is_(None)) | (jobs.c.retry_at <= rm.now()))
        .order_by(jobs.c.last_served, jobs.c.source_id).limit(1)).mappings().first()


def diagnostics(connection, current):
    selected = list(connection.execute(select(jobs.c.source_id, jobs.c.protocol, jobs.c.state, jobs.c.phase,
        jobs.c.error_code).where(jobs.c.tenant_id == current['tenant_id']).order_by(jobs.c.source_id).limit(11)).mappings())
    return dict(jobs=[dict(row) for row in selected[:10]], more=len(selected)>10, readers_enabled=False,
        independent_comparison_complete=False)


def _stored(connection, current, job, kind, identities):
    if not identities: return {}
    selected = connection.execute(select(rows.c.entity_id, rows.c.protocol, rows.c.root_generation,
        rows.c.source_id, rows.c.checksum, rows.c.owner_source_id, rows.c.wave_id, rows.c.queue_id, rows.c.object_id,
        rows.c.at, func.substr(rows.c.payload_json, 1, originals.ROW_BYTES+1).label('payload_json')).where(
            *_request_key(rows, current, job['request_id']), rows.c.entity_type == kind,
            rows.c.part_id == -1, rows.c.entity_id.in_(identities))).mappings()
    result = {}
    for row in selected:
        if row['protocol'] != VERSION or row['root_generation'] != current['generation'] or row['source_id'] != job['source_id']:
            raise ValueError('Incompatible original reference row')
        body = _parse(row['payload_json'], originals.ROW_BYTES)
        if row['checksum'] != _checksum(current, job, kind, row['entity_id'], -1, body):
            raise ValueError('Original reference row checksum changed')
        if kind in originals.FIELDS and body is not None:
            expected = {'id', *originals.FIELDS[kind]}
            if kind == 'transfer_dispatch_batches': expected.update(field+'_bytes' for field in originals.TEXT_FIELDS)
            if not isinstance(body, dict) or set(body) != expected or body['id'] != row['entity_id']:
                raise ValueError('Original reference row contract changed')
        elif kind == 'wave-objects' and (not isinstance(body, dict) or set(body) != {'objects', 'requested_at', 'available_at'}):
            raise ValueError('Original reference wave fold contract changed')
        if any((_time(row[name]) if name == 'at' else row[name]) != value for name, value in _indexes(body).items()):
            raise ValueError('Original reference row indexes changed')
        result[row['entity_id']] = body
    return result


def _indexes(body):
    values = body if isinstance(body, dict) else {}
    return dict(owner_source_id=values.get('source_id'), wave_id=values.get('wave_id'),
        queue_id=values.get('queue_item_id'), object_id=values.get('object_id'),
        at=_time(values.get('started_at') or values.get('observed_at')))


def _store(connection, current, job, kind, identity, body, *, part=-1):
    raw = _json(body)
    if len(raw) > (MAX_ROW if kind.startswith('text/') else originals.ROW_BYTES):
        raise ValueError('Original reference record exceeded envelope')
    connection.execute(rows.insert().values(tenant_id=current['tenant_id'], request_id=job['request_id'],
        entity_type=kind, entity_id=identity, part_id=part, protocol=VERSION,
        root_generation=current['generation'], source_id=job['source_id'], **_indexes(body), payload_json=raw,
        checksum=_checksum(current, job, kind, identity, part, body)))


def captured_metadata(connection, current, job):
    """Independent journal input only; no original/current-settings fallback."""
    row = connection.execute(select(documents.c.protocol, documents.c.root_generation, documents.c.source_id,
        documents.c.checksum, func.substr(documents.c.body_json, 1, MAX_METADATA+1).label('body_json')).where(
            *_request_key(documents, current, job['request_id']))).mappings().first()
    if (row is None or row['protocol'] != VERSION or row['root_generation'] != current['generation']
            or row['source_id'] != job['source_id']):
        raise ValueError('Original reference metadata missing/incompatible')
    body = _parse(row['body_json'], MAX_METADATA)
    if (not isinstance(body, dict) or set(body) != {'source', 'settings'}
            or not isinstance(body['source'], dict)
            or set(body['source']) != {'id', 'completion_estimate_json', *originals.SOURCE_FIELDS}
            or body['source']['id'] != job['source_id'] or not isinstance(body['settings'], dict)
            or set(body['settings']) != set(originals.SETTINGS_FIELDS)
            or row['checksum'] != _checksum(current, job, 'metadata', job['source_id'], -1, body)):
        raise ValueError('Original reference metadata checksum changed')
    return body


def captured_text(connection, current, job, batch, field, offset=0):
    """One original journal fragment, not an HTTP authorization or approval."""
    if (not originals._integer(batch, minimum=1) or field not in originals.TEXT_FIELDS
            or not originals._integer(offset, maximum=2**31-1)):
        raise ValueError('Invalid original reference text part')
    kind = 'text/'+field
    row = connection.execute(select(rows.c.protocol, rows.c.root_generation, rows.c.source_id,
        rows.c.checksum, func.substr(rows.c.payload_json, 1, MAX_ROW+1).label('payload_json')).where(
            *_request_key(rows, current, job['request_id']), rows.c.entity_type == kind,
            rows.c.entity_id == batch, rows.c.part_id == offset)).mappings().first()
    if (row is None or row['protocol'] != VERSION or row['root_generation'] != current['generation']
            or row['source_id'] != job['source_id']):
        raise ValueError('Original reference text missing/incompatible')
    body = _parse(row['payload_json'], MAX_ROW)
    if row['checksum'] != _checksum(current, job, kind, batch, offset, body):
        raise ValueError('Original reference text checksum changed')
    return body


def captured_windows(connection, current, job):
    """Original-journal geometry only, not a snapshot or promotion receipt."""
    return reference_windows.captured(connection, current, job)


def captured_idle(connection, current, job):
    """Independent journal-only classification, not approval of a snapshot."""
    return reference_idle.captured(connection, current, job)


def captured_batches(connection, current, job):
    """Independent original dispatch metrics, not reader approval."""
    return reference_batches.captured(connection, current, job)


def captured_curve_page(connection, current, job, *, after=-1, limit=100):
    """Original-only curve page with numeric values and full-text identities."""
    return reference_curve.page(connection, current, job, after=after, limit=limit)


def captured_series_page(connection, current, job, *, resolution=180, after=-1, limit=100):
    """Independent original series metadata and one point page, not approval."""
    return reference_series.page(connection,current,job,resolution=resolution,after=after,limit=limit)


def captured_report_comparison(connection, current, job):
    """Complete independent equality needs the same CURRENT original fence."""
    result=reference_report.captured(connection,current,job)
    return dict(result,**_comparison_flags(connection,current,job,result))


def _comparison_flags(connection,current,job,comparison):
    complete=comparison['curve_comparison_complete'] and comparison['full_text_comparison_complete']
    equal=all(comparison[name] for name in ('metadata_equal','series_equal','curve_equal','full_text_equal'))
    fenced=False
    if 'raw_fence' in job['reference'] and job['state']=='INPUTS_CAPTURED' and job['phase']=='DONE':
        try:_point(connection,current,job,admitted=False);fenced=True
        except (Changed,ValueError,KeyError,TypeError,RecursionError,OverflowError):pass
    state=('STALE' if 'raw_fence' in job['reference'] and not fenced else 'MISMATCH' if not equal
        else 'INCOMPLETE' if not complete else 'MATCH' if fenced else 'FENCE_REQUIRED')
    return dict(original_fence_complete=fenced,independent_comparison_complete=fenced and complete,
        full_value_comparison_complete=complete,matches=fenced and complete and equal,comparison_state=state)


def _page_stored(connection, current, job, kind, limit):
    selected = list(connection.execute(select(rows.c.entity_id).where(
        *_request_key(rows, current, job['request_id']), rows.c.entity_type == kind,
        rows.c.part_id == -1, rows.c.entity_id > job['cursor_id'])
        .order_by(rows.c.entity_id).limit(limit)).scalars())
    found = _stored(connection, current, job, kind, selected)
    return [dict(entity_id=identity, body=found[identity]) for identity in selected]


def _object_fold(connection, current, job, items):
    summary = dict(job['summary'])
    waves = _stored(connection, current, job, 'waves', list({row['wave_id'] for row in items if row['wave_id'] is not None}))
    eligible = {identity for identity, row in waves.items() if row and row['source_id'] == job['source_id']}
    folds = _stored(connection, current, job, 'wave-objects', list(eligible))
    for item in items:
        if item['source_id'] == job['source_id'] and item['is_current_revision']:
            summary['current_objects'] += 1
            summary['current_bytes'] += item['size_bytes']
            summary['verified_objects'] += item['state'] == 'VERIFIED'
            summary['accepted_objects'] += item['delivery_integrity_status'] == 'OCI_ACCEPTED'
            summary['transferred_objects'] += item['state'] in {'TRANSFERRED', 'VERIFIED'}
        if item['wave_id'] not in eligible: continue
        fold = folds.setdefault(item['wave_id'], dict(objects=0, requested_at=None, available_at=None))
        fold['objects'] += 1
        requested, available = _time(item['restore_requested_at']), _time(item['restored_at'])
        if requested is not None and (fold['requested_at'] is None or requested < _time(fold['requested_at'])):
            fold['requested_at'] = requested.isoformat()
        if available is not None and (fold['available_at'] is None or available > _time(fold['available_at'])):
            fold['available_at'] = available.isoformat()
    from app import console_read_models as rm
    for identity, fold in folds.items():
        raw = _json(fold)
        rm._upsert(connection, rows, dict(tenant_id=current['tenant_id'], request_id=job['request_id'],
            entity_type='wave-objects', entity_id=identity, part_id=-1, protocol=VERSION,
            root_generation=current['generation'], source_id=job['source_id'], payload_json=raw,
            checksum=_checksum(current, job, 'wave-objects', identity, -1, fold)),
            ('tenant_id', 'request_id', 'entity_type', 'entity_id', 'part_id'), ('payload_json', 'checksum'))
    return summary


def _pages(connection, current, job, limit):
    kind = KINDS[job['kind_index']]
    with originals.Originals(connection, job['source_id'], budget_seconds=30, max_bytes=job['max_bytes']) as reader:
        page = reader.page(kind, after=job['cursor_id'], ceiling=job['ceilings'][kind], limit=limit)
    items, summary = page['items'], dict(job['summary'])
    if kind == 'objects': summary = _object_fold(connection, current, job, items)
    else:
        linked = _stored(connection, current, job, 'transfer_queue_items', list({row['queue_item_id'] for row in items
            if kind == 'transfer_lane_segments' and row['queue_item_id'] is not None})) if kind == 'transfer_lane_segments' else {}
        for item in items:
            owned = item['source_id'] == job['source_id']
            if kind == 'events':
                summary['lease_recovery_events'] += owned and item['kind'] == 'CONTINUOUS_TRANSFER_LEASES_RECOVERED'
                continue
            if not owned and not (kind == 'transfer_lane_segments' and item['queue_item_id'] in linked): continue
            _store(connection, current, job, kind, item['id'], item)
            if kind == 'waves': summary['waves'] += 1
            if kind == 'transfer_queue_items': summary['items_with_retry'] += item['attempts'] > 1
            if kind == 'transfer_lane_segments' and owned:
                summary['lane_segments'] += 1
                summary['empty_lane_segments'] += item['bytes_transferred'] <= 0
                summary['segment_bytes'] += item['bytes_transferred']
    index = job['kind_index'] + int(page['done'])
    _save(connection, current, job, summary_json=_json(summary), kind_index=index,
        cursor_id=0 if page['done'] else page['after'], phase='FOREIGN_QUEUES' if index == len(KINDS) else 'PAGES')
    return max(1, len(items))


def _foreign(connection, current, job, limit):
    specification = {'FOREIGN_QUEUES': ('transfer_lane_segments', 'queue_item_id', 'transfer_queue_items', 'FOREIGN_OBJECTS'),
        'FOREIGN_OBJECTS': ('transfer_queue_items', 'object_id', 'objects', 'FOREIGN_WAVES'),
        'FOREIGN_WAVES': ('transfer_lane_segments', 'wave_id', 'waves', 'WAVE_WINDOWS')}
    owner, field, kind, following = specification[job['phase']]
    records = _page_stored(connection, current, job, owner, limit)
    ids = list({record['body'][field] for record in records if record['body'] is not None and record['body'][field] is not None})
    known = _stored(connection, current, job, kind, ids)
    missing = [identity for identity in ids if identity not in known]
    if missing:
        with originals.Originals(connection, job['source_id'], budget_seconds=30, max_bytes=job['max_bytes']) as reader:
            found = reader.lookup(kind, missing)
        for identity, body in found.items(): _store(connection, current, job, kind, identity, body)
    done = len(records) < limit
    _save(connection, current, job, phase=following if done else job['phase'],
        cursor_id=0 if done else records[-1]['entity_id'])
    return max(1, len(records))


def _texts(connection, current, job):
    field = originals.TEXT_FIELDS[job['text_field']]
    batch = connection.scalar(select(rows.c.entity_id).where(*_request_key(rows, current, job['request_id']),
        rows.c.entity_type == 'transfer_dispatch_batches', rows.c.part_id == -1,
        rows.c.entity_id > job['cursor_id']).order_by(rows.c.entity_id).limit(1))
    if batch is None:
        reference_batches.start(connection, current, job)
        return 1
    with originals.Originals(connection, job['source_id'], budget_seconds=30, max_bytes=job['max_bytes']) as reader:
        part = reader.text(batch, field, offset=job['text_offset'])
    _store(connection, current, job, 'text/'+field, batch, part, part=job['text_offset'])
    offset, ordinal = part['next_offset'], job['text_field']
    if offset is None: ordinal += 1
    finished = ordinal == len(originals.TEXT_FIELDS)
    _save(connection, current, job, cursor_id=batch if finished else job['cursor_id'],
        text_field=0 if finished else ordinal, text_offset=offset or 0)
    return 1


def _clear(connection, current, job, limit):
    table = (rows, documents)[job['clear_index']]
    pk = [column for column in table.primary_key if column.name not in {'tenant_id', 'request_id'}]
    selected = list(connection.execute(select(*pk, table.c.protocol, table.c.root_generation, table.c.source_id).where(
        *_request_key(table, current, job['previous_request_id'])).order_by(*pk).limit(limit)).mappings())
    if any(row['protocol'] != VERSION or row['root_generation'] != current['generation']
            or row['source_id'] != job['source_id'] for row in selected):
        raise ValueError('Future/foreign reference artifact preserved')
    if table is rows:
        known = {*KINDS, 'wave-objects', *reference_windows.ARTIFACTS, *reference_idle.ARTIFACTS,
            *reference_batches.ARTIFACTS, *reference_curve.ARTIFACTS, *reference_report.ARTIFACTS,
            *('text/'+field for field in originals.TEXT_FIELDS)}
        if any((row['entity_type'] not in known and not reference_series.recognizes(row['entity_type'])) or not originals._integer(row['entity_id'], minimum=1)
                or (not originals._integer(row['part_id'], maximum=2**31-1) if row['entity_type'].startswith('text/')
                    else row['part_id'] != -1) for row in selected):
            raise ValueError('Future/unknown reference row preserved')
        # Window folds have their own nested protocol inside the v1 journal
        # envelope. Validate that contract too before retiring a known page;
        # an older binary must not delete a future fold with a valid checksum.
        previous = dict(job, request_id=job['previous_request_id'])
        for kind in reference_windows.ARTIFACTS:
            identities = [row['entity_id'] for row in selected if row['entity_type'] == kind]
            for body in _stored(connection, current, previous, kind, identities).values():
                reference_windows.validate_artifact(kind, body)
        for kind in reference_idle.ARTIFACTS:
            identities = [row['entity_id'] for row in selected if row['entity_type'] == kind]
            for body in _stored(connection, current, previous, kind, identities).values():
                reference_idle.validate_artifact(kind, body)
        for kind in reference_batches.ARTIFACTS:
            identities = [row['entity_id'] for row in selected if row['entity_type'] == kind]
            for body in _stored(connection, current, previous, kind, identities).values():
                reference_batches.validate_artifact(kind, body)
        for kind in reference_curve.ARTIFACTS:
            identities = [row['entity_id'] for row in selected if row['entity_type'] == kind]
            for body in _stored(connection, current, previous, kind, identities).values():
                reference_curve.validate_artifact(kind, body)
        for kind in reference_report.ARTIFACTS:
            identities = [row['entity_id'] for row in selected if row['entity_type'] == kind]
            for identity,body in _stored(connection, current, previous, kind, identities).items():
                reference_report.validate_artifact(kind,body,identity=identity,source=job['source_id'])
        for kind in {row['entity_type'] for row in selected if reference_series.recognizes(row['entity_type'])}:
            identities = [row['entity_id'] for row in selected if row['entity_type'] == kind]
            for identity,body in _stored(connection,current,previous,kind,identities).items():
                reference_series.validate_artifact(kind,body,identity=identity,source=job['source_id'])
    if selected:
        query = delete(table).where(*_request_key(table, current, job['previous_request_id']))
        if pk: query = query.where(tuple_(*pk).in_([tuple(row[column.name] for column in pk) for row in selected]))
        connection.execute(query)
    index = job['clear_index'] + int(len(selected) < limit)
    _save(connection, current, job, clear_index=index, phase='METADATA' if index == 2 else 'CLEAR',
        previous_request_id=None if index == 2 else job['previous_request_id'])
    return max(1, len(selected))


def _advance(connection, current, job, limit):
    if job['phase'] == 'CLEAR': return _clear(connection, current, job, limit)
    _point(connection, current, job)
    if job['phase'] == 'METADATA':
        with originals.Originals(connection, job['source_id'], budget_seconds=30, max_bytes=job['max_bytes']) as reader:
            value = reader.metadata()
        connection.execute(documents.insert().values(tenant_id=current['tenant_id'], request_id=job['request_id'],
            protocol=VERSION, root_generation=current['generation'], source_id=job['source_id'], body_json=_json(value),
            checksum=_checksum(current, job, 'metadata', job['source_id'], -1, value)))
        _save(connection, current, job, phase='FRONTIERS')
        return 1
    if job['phase'] == 'FRONTIERS':
        kind = KINDS[job['kind_index']]
        with originals.Originals(connection, job['source_id'], budget_seconds=30, max_bytes=job['max_bytes']) as reader:
            ceiling = reader.frontier(kind)
        ceilings = dict(job['ceilings'], **{kind: ceiling})
        index = job['kind_index']+1
        _save(connection, current, job, ceilings_json=_json(ceilings), kind_index=0 if index == len(KINDS) else index,
            phase='PAGES' if index == len(KINDS) else 'FRONTIERS')
        return 1
    if job['phase'] == 'PAGES': return _pages(connection, current, job, limit)
    if job['phase'].startswith('FOREIGN_'): return _foreign(connection, current, job, limit)
    if job['phase'] in reference_windows.PHASES:
        return reference_windows.advance(connection, current, job, limit)
    if job['phase'] in reference_idle.PHASES:
        return reference_idle.advance(connection, current, job, limit)
    if job['phase'] in reference_batches.PHASES:
        return reference_batches.advance(connection, current, job, limit)
    if job['phase'] in reference_curve.PHASES:
        return reference_curve.advance(connection, current, job, limit)
    if job['phase'] in reference_series.PHASES:
        return reference_series.advance(connection,current,job,limit)
    if job['phase'] in reference_report.PHASES:
        return reference_report.advance(connection,current,job,limit)
    if job['phase'] == 'TEXTS': return _texts(connection, current, job)
    raise ValueError('Invalid original reference continuation')


def advance(connection, current, *, limit=100):
    from app import console_read_models as rm
    _check(connection, current)
    if not originals._integer(limit, minimum=1, maximum=1000): raise ValueError('Invalid reference page limit')
    due = next_due(connection, current)
    if due is None: return 0
    original = _row(connection, current, due['source_id'])
    try:
        job = _decode(original, current)
        with connection.begin_nested():
            used = _advance(connection, current, job, min(limit, originals.MAX_PAGE))
            _check(connection, current)
            if job['phase']!='CLEAR':_point(connection,current,job)
            _save(connection, current, job, last_served=current['version']+1, failures=0, error_code=None, retry_at=None)
        return used
    except (Changed, ValueError, KeyError, TypeError, OverflowError, RecursionError, OperationalError, IntegrityError, rm.ProjectionUnavailable) as error:
        if isinstance(error, (OperationalError, IntegrityError)) and error.connection_invalidated: raise
        budget=connection.info.get('console_projection_budget')
        if budget and budget[0] is connection.get_transaction() and time.monotonic()>=budget[1]:
            # The savepoint already discarded this page. Exhausting Root's
            # shared deadline is a yield, not an input fault or a 30s retry.
            return 0
        failures = original['failures']+1 if originals._integer(original['failures']) else 3
        code = str(error) if isinstance(error, (Changed, originals.OriginalInputUnavailable)) else 'REFERENCE_INPUT_UNAVAILABLE'
        if code not in {'REFERENCE_POINT_CHANGED', 'REFERENCE_COHORT_CHANGED', 'REFERENCE_RAW_FENCE_CHANGED', 'ORIGINAL_REFERENCE_BYTE_ADMISSION',
                'ORIGINAL_REFERENCE_TIME_BUDGET', 'ORIGINAL_REFERENCE_FOREIGN_TEXT', 'ORIGINAL_REFERENCE_BATCH_MISSING'}:
            code = 'REFERENCE_INPUT_UNAVAILABLE'
        state = 'STALE' if isinstance(error, Changed) else 'BLOCKED' if failures >= 3 or code == 'ORIGINAL_REFERENCE_BYTE_ADMISSION' else 'WORKING'
        _save(connection, current, original, state=state, failures=failures, error_code=code,
            last_served=current['version']+1, retry_at=rm.now()+timedelta(seconds=30) if state == 'WORKING' else None)
        return 1
