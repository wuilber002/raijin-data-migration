"""Independent native report arithmetic and paid full-value comparison.

Only the ORIGINAL journal supplies the expected values. Producer signatures
identify the candidate, never establish equality. Numeric curves and complete
canonical texts are compared in bounded resumable units. The raw operational
fence remains a separate, still-required certification gate.
"""
import hashlib
import json

from sqlalchemy import LargeBinary, func, select

from app import console_source_completion_originals as originals
from app import console_source_reference_batches as numbers
from app import console_source_reference_windows as windows
from app import console_source_reference_text_encoding as encoding
from app import console_completion_texts as canonical
from app.throughput import planning_mbps

VERSION = 1
CONTROL = 'original-report-comparison'
ARTIFACTS = (CONTROL,)
PHASES = ('REPORT_METADATA', 'REPORT_SERIES', 'REPORT_CURVE', 'REPORT_TEXT')
FIELDS = {'protocol', 'phase', 'resolution', 'metadata_equal', 'series_equal', 'series_after',
    'series_points', 'sealed', 'expected_available', 'curve_equal', 'full_text_equal',
    'curve_after', 'curve_count', 'text_count', 'curve_checked', 'texts_checked',
    'text', 'text_cursor', 'text_part', 'text_chain'}


def statistics(connection, current, job, *, curve=None):
    """Complete native statistics; curve texts remain separately paged inputs.

    A caller can supply its independently reconstructed curve for comparison.
    The paid metadata comparator uses an empty curve on BOTH sides, explicitly
    leaving curve membership, numeric points and full strings unproven.
    """
    from app import console_source_completion_reference as reference
    metadata = reference.captured_metadata(connection, current, job)
    source, settings, summary = metadata['source'], metadata['settings'], job['summary']
    count = summary['current_objects']
    complete = source['status'] == 'DISCOVERED' and count > 0 and (
        summary['verified_objects'] == count or summary['transferred_objects'] == count
        and summary['accepted_objects'] == count)
    if not complete:
        return dict(available=False, reason='Aguardando a conclusão e a verificação de integridade da source.')
    if not summary['waves']:
        return dict(available=False, reason='A source não possui waves com execução concluída.')
    geometry = reference.captured_windows(connection, current, job)
    expected, restored, copied = (geometry[name] for name in ('restore_expected','restore_actual','transfer_actual'))
    idle = reference.captured_idle(connection, current, job)
    batches = reference.captured_batches(connection, current, job)
    # Native statistics rejects malformed JSON rather than silently resetting
    # it. The series has its own, deliberately different compatibility rule.
    basis = json.loads(source['completion_estimate_json'] or '{}')
    if not isinstance(basis, dict): raise ValueError('Original report estimate is not an object')
    recorded = basis.get('link_mbps')
    link = int(settings['max_throughput_mbps'] if recorded is None else recorded)
    estimate_mbps = float(basis.get('planning_mbps') or planning_mbps(link))
    configured = float(summary['current_bytes'])*8/max(1., estimate_mbps*1_000_000)
    frozen = source['completion_estimated_transfer_seconds']
    estimate = int(configured if frozen is None else frozen)
    duration = copied['active_seconds']
    effective = float(summary['current_bytes'])*8/duration/1_000_000 if duration else 0.
    if not all(numbers._number(value) for value in (estimate_mbps, configured, effective)):
        raise ValueError('Nonfinite original completion arithmetic')
    avoidable = sum(int(idle.get(key, 0) or 0) for key in ('dispatch_or_lease_seconds',
        'worker_unavailable_seconds','throttle_retry_seconds','capacity_limited_seconds'))
    if curve is None: curve = []
    if not isinstance(curve, list) or len(curve) > 121: raise ValueError('Invalid independent curve')
    return dict(available=True, estimate_created_at=windows._time(source['completion_estimate_created_at']),
        configured_link_mbps=link, estimate_basis=basis,
        transfer=dict(estimated_seconds=estimate, actual_seconds=duration, difference_seconds=duration-estimate,
            effective_mbps=round(effective, 2), observed_link_mbps=batches['observed_link_mbps'], configured_mbps=link,
            utilization_percent=round(100*effective/link, 1) if link > 0 else None,
            overhead=dict(link_model_seconds=int(configured), above_link_model_seconds=max(0,duration-int(configured)),
                idle_restore_supply_seconds=int(idle.get('awaiting_restore_seconds',0)),
                idle_dispatch_or_lease_seconds=int(idle.get('dispatch_or_lease_seconds',0)),
                idle_worker_unavailable_seconds=int(idle.get('worker_unavailable_seconds',0)),
                idle_throttle_retry_seconds=int(idle.get('throttle_retry_seconds',0)),
                idle_capacity_limited_seconds=int(idle.get('capacity_limited_seconds',0)))),
        restore=dict(estimated_seconds=expected['active_seconds'],actual_seconds=restored['active_seconds'],
            difference_seconds=restored['active_seconds']-expected['active_seconds']),
        idle=dict(transfer_lane_seconds=copied['idle_seconds'],restore_queue_seconds=restored['idle_seconds'],
            potentially_avoidable_seconds=avoidable,
            potentially_avoidable_percent=round(100*avoidable/max(1,copied['idle_seconds']),1), **idle),
        closure=dict(delivery_accepted_objects=int(summary['accepted_objects']),
            destination_validation=source['destination_validation_status'] or 'NOT_RUN',
            destination_validated_at=windows._time(source['destination_validation_at']), destination_differences=dict(
                missing=int(source['destination_missing_count'] or 0),
                size_mismatches=int(source['destination_size_mismatch_count'] or 0),
                metadata_mismatches=int(source['destination_metadata_mismatch_count'] or 0),
                extras=int(source['destination_extra_count'] or 0)), deep_audited_objects=int(summary['verified_objects'])),
        autoscaling=dict(samples=batches['samples'],peak_workers=batches['peak_workers'],average_workers=batches['average_workers'],
            minimum_marginal_gain_mbps=float(settings['continuous_transfer_min_marginal_gain_mbps'] or 0),curve=curve),
        telemetry=dict(items_with_retry=int(summary['items_with_retry']),lease_recovery_events=int(summary['lease_recovery_events']),
            lane_segments=int(summary['lane_segments']),empty_lane_segments=int(summary['empty_lane_segments']),
            repeated_payload_bytes=max(0,int(summary['segment_bytes'])-int(summary['current_bytes']))),
        evidence=dict(restore_windows=restored['windows'],transfer_windows=copied['windows'],waves=summary['waves']))


def validate_artifact(kind, body, *, identity=None, source=None):
    if (kind != CONTROL or not isinstance(body, dict) or set(body) != FIELDS
            or type(body['protocol']) is not int or body['protocol'] != VERSION
            or not originals._integer(body['resolution'],minimum=24,maximum=360)
            or body['phase'] not in {*PHASES,'DONE'}
            or any(type(body[key]) is not bool for key in ('metadata_equal','series_equal','sealed',
                'expected_available','curve_equal','full_text_equal','curve_checked','texts_checked'))
            or not originals._integer(body['series_after'],minimum=-1,maximum=body['resolution']-1)
            or not originals._integer(body['series_points'],maximum=body['resolution'])
            or not originals._integer(body['curve_after'],minimum=-1,maximum=120)
            or not originals._integer(body['curve_count'],maximum=121)
            or body['curve_count']!=body['curve_after']+1
            or not originals._integer(body['text_count'],maximum=body['curve_count'])
            or not originals._integer(body['text_cursor']) or not originals._integer(body['text_part'])
            or not canonical._hex(body['text_chain'],64)
            or (body['text'] is not None)!=(body['phase']=='REPORT_TEXT')
            or body['sealed'] != (body['phase'] == 'DONE')
            or body['phase'] == 'REPORT_METADATA' and (
                body['series_after'] != -1 or body['series_points'] or not body['metadata_equal'] or not body['series_equal'])
            or body['series_points'] > body['series_after']+1
            or body['texts_checked'] and (not body['curve_checked'] or body['text_count']!=body['curve_count'])
            or body['sealed'] and not body['curve_checked']
            or body['phase'] in {'REPORT_METADATA','REPORT_SERIES'} and (
                body['curve_count'] or body['curve_checked'] or body['texts_checked']
                or not body['curve_equal'] or not body['full_text_equal'])
            or body['text'] is None and (body['text_cursor'] or body['text_part'] or body['text_chain']!=canonical.INITIAL_CHAIN)):
        raise ValueError('Invalid original report comparison')
    if body['text'] is not None:
        text=encoding.validate(body['text'])
        if text['mode']=='DONE' or text['chars']!=body['text_cursor'] or body['text_part']>body['text_cursor']//canonical.PART_CHARS+1:
            raise ValueError('Incoherent original full-text comparison')
        if source is not None and text['source_id']!=source:raise ValueError('Foreign original comparison text')
    if source is not None and identity!=source:raise ValueError('Original comparison identity changed')
    return dict(body)


def _read(reference, connection, current, job):
    body = reference._stored(connection,current,job,CONTROL,[job['source_id']]).get(job['source_id'])
    return validate_artifact(CONTROL,body,identity=job['source_id'],source=job['source_id'])


def _write(reference, connection, current, job, body, *, create=False):
    body = validate_artifact(CONTROL,body,identity=job['source_id'],source=job['source_id'])
    if create: reference._store(connection,current,job,CONTROL,job['source_id'],body);return
    table = reference.rows
    result = connection.execute(table.update().where(
        *reference._request_key(table,current,job['request_id']),table.c.entity_type==CONTROL,
        table.c.entity_id==job['source_id'],table.c.part_id==-1,table.c.protocol==reference.VERSION,
        table.c.root_generation==current['generation'],table.c.source_id==job['source_id']).values(
            payload_json=reference._json(body),checksum=reference._checksum(current,job,CONTROL,job['source_id'],-1,body)))
    if result.rowcount != 1: raise ValueError('Original report checkpoint missing')


def _initial(resolution=180):
    return validate_artifact(CONTROL,dict(protocol=VERSION,phase='REPORT_METADATA',
        resolution=resolution,metadata_equal=True,series_equal=True,
        series_after=-1,series_points=0,sealed=False,expected_available=False,curve_equal=True,full_text_equal=True,
        curve_after=-1,curve_count=0,text_count=0,curve_checked=False,texts_checked=False,
        text=None,text_cursor=0,text_part=0,text_chain=canonical.INITIAL_CHAIN))


def start(connection, current, job):
    from app import console_source_completion_reference as reference
    _write(reference,connection,current,job,_initial(reference.reference_series.DEFAULT_RESOLUTION),create=True)
    reference._save(connection,current,job,phase='REPORT_METADATA',cursor_id=0,kind_index=0,text_field=0,text_offset=0)


def _parent(reference, connection, current, job, *, reserve):
    """Admit bytes before reading the signed bounded candidate; never rebuild."""
    from app import console_read_models as rm
    table = rm.snapshots
    where = (table.c.tenant_id==current['tenant_id'],table.c.scope_type==reference.publication.SCOPE,
        table.c.scope_id==job['source_id'])
    size = func.octet_length(table.c.payload_json) if connection.dialect.name == 'postgresql' else func.length(table.c.payload_json.cast(LargeBinary))
    length = connection.scalar(select(size).where(*where))
    if not originals._integer(length,minimum=1) or length+reserve > job['max_bytes']:
        raise originals.OriginalInputUnavailable('ORIGINAL_REFERENCE_BYTE_ADMISSION')
    body = reference.publication.payload(connection,current,job['source_id'],include_tokens=False)
    raw = reference._json({key:value for key,value in body.items() if key != 'read_model'})
    if hashlib.sha256(raw.encode('ascii')).hexdigest() != job['reference']['parent_sha256']:
        raise reference.Changed('REFERENCE_POINT_CHANGED')
    return body


def _same(reference, left, right):
    # Canonical comparison preserves NULL/empty, extra keys, integer precision
    # and int-vs-float representation. Dates normalize at the native UTC boundary.
    return reference._json(left) == reference._json(right)


def _done(state, *, coverage=True):
    state.update(sealed=True,phase='DONE',curve_checked=True,
        texts_checked=coverage and state['text_count']==state['curve_count'])


def _curve(reference,connection,current,job,state,candidate):
    if not state['expected_available']:
        # No curve exists for an unavailable native report. Available-vs-
        # unavailable divergence was already retained by metadata comparison.
        state['curve_equal']=not candidate['available']
        state['full_text_equal']=not candidate['available']
        _done(state,coverage=not candidate['available'])
        return
    page=reference.captured_curve_page(connection,current,job,after=state['curve_after'],limit=1)
    actual=candidate['autoscaling']['curve'] if candidate['available'] else []
    if not page['items']:
        coverage=len(actual)==state['curve_count']
        state['curve_equal']=state['curve_equal'] and coverage
        state['full_text_equal']=state['full_text_equal'] and coverage
        _done(state,coverage=coverage)
        return
    point=page['items'][0]
    ordinal=point['ordinal']
    if ordinal!=state['curve_count']:raise ValueError('Original curve comparison ordinal changed')
    state.update(curve_after=ordinal,curve_count=state['curve_count']+1)
    if ordinal>=len(actual):
        state.update(curve_equal=False,full_text_equal=False)
        return
    numeric={key:value for key,value in point.items() if key not in {'ordinal','batch_id'}}
    observed={key:value for key,value in actual[ordinal].items() if key!='text_reference'}
    state['curve_equal']=state['curve_equal'] and _same(reference,numeric,observed)
    batch=reference._stored(connection,current,job,'transfer_dispatch_batches',[point['batch_id']]).get(point['batch_id'])
    if batch is None:raise ValueError('Original curve decision missing')
    canonical.pinned(connection,actual[ordinal]['text_reference'],batch_id=point['batch_id'],
        source_id=job['source_id'],wave_id=batch['wave_id'])
    state.update(phase='REPORT_TEXT',text=encoding.start(batch))


def _consume(connection,ref,state,piece):
    """Compare <=6144 ASCII chars; read at most two canonical 8192 parts."""
    if state['text_cursor']+len(piece)>ref['chars']:return False
    offset=0
    while offset<len(piece):
        part=state['text_cursor']//canonical.PART_CHARS
        inner=state['text_cursor']%canonical.PART_CHARS
        body,digest=canonical.part(connection,ref,part)
        size=min(len(piece)-offset,len(body)-inner)
        if size<=0:raise ValueError('Canonical original comparison cursor changed')
        if piece[offset:offset+size]!=body[inner:inner+size]:return False
        offset+=size;state['text_cursor']+=size
        if inner+size==len(body):
            if state['text_part']!=part:raise ValueError('Canonical text chain cursor changed')
            state['text_chain']=canonical.chain(state['text_chain'],part,body,digest)
            state['text_part']=part+1
    return True


def _texts(reference,connection,current,job,state,candidate):
    item=candidate['autoscaling']['curve'][state['curve_after']]
    text=state['text']
    ref=canonical.pinned(connection,item['text_reference'],batch_id=text['batch_id'],
        source_id=job['source_id'],wave_id=text['wave_id'])
    if text['source_id']!=job['source_id']:raise ValueError('Original text belongs to another source')
    result=encoding.step(text,lambda field,offset:reference.captured_text(
        connection,current,job,text['batch_id'],field,offset))
    equal=_consume(connection,ref,state,result['body'])
    if equal and result['done']:
        equal=(state['text_cursor']==ref['chars'] and state['text_part']==ref['parts'] and state['text_chain']==ref['checksum'])
        if equal:state['text_count']+=1
    if result['done'] or not equal:
        state.update(phase='REPORT_CURVE',text=None,text_cursor=0,text_part=0,text_chain=canonical.INITIAL_CHAIN)
    else:state['text']=result['checkpoint']
    state['full_text_equal']=state['full_text_equal'] and equal


def advance(connection, current, job, limit):
    from app import console_source_completion_reference as reference
    state = _read(reference,connection,current,job)
    if state['sealed'] or state['phase'] != job['phase']: raise ValueError('Original comparison phase changed')
    # Admit the candidate AND the bounded original journal/artifact inputs of
    # this unit before transferring either body. This is an input-byte bound,
    # not a claim that Python allocates exactly that much working memory.
    reserves=dict(REPORT_METADATA=reference.MAX_METADATA+8*originals.ROW_BYTES,
        REPORT_SERIES=(min(100,limit)+4)*originals.ROW_BYTES,REPORT_CURVE=10*originals.ROW_BYTES,
        REPORT_TEXT=reference.MAX_ROW+6*originals.ROW_BYTES+2*canonical.PART_CHARS)
    candidate = _parent(reference,connection,current,job,reserve=reserves[state['phase']])
    if state['phase'] == 'REPORT_METADATA':
        actual = {key:value for key,value in candidate.items()
            if key not in {'read_model','throughput',reference.publication.FIELD}}
        # Only curve is excluded. Unknown/extra metadata is still a mismatch.
        if actual.get('available') is True:
            actual = dict(actual,autoscaling=dict(actual['autoscaling'],curve=[]))
        expected=statistics(connection,current,job)
        state.update(metadata_equal=_same(reference,expected,actual),phase='REPORT_SERIES',expected_available=expected['available'])
    elif state['phase']=='REPORT_SERIES':
        page = reference.captured_series_page(connection,current,job,resolution=state['resolution'],
            after=state['series_after'],limit=min(100,limit))
        history = candidate['throughput']
        metadata = {key:value for key,value in history.items() if key != 'points'}
        actual = history['points'][state['series_points']:state['series_points']+len(page['points'])]
        state['series_equal'] = state['series_equal'] and _same(reference,page['metadata'],metadata) and _same(reference,page['points'],actual)
        state['series_points'] += len(page['points'])
        sizes=page['metadata']
        bins=min(state['resolution'],max(1,sizes['samples'],sizes['measurement_samples'])) if sizes['samples'] or sizes['measurement_samples'] else 0
        state['series_after'] = page['next_after'] if page['next_after'] is not None else bins-1
        if page['next_after'] is None:
            state.update(phase='REPORT_CURVE',series_equal=state['series_equal'] and state['series_points']==len(history['points']))
    elif state['phase']=='REPORT_CURVE':_curve(reference,connection,current,job,state,candidate)
    else:_texts(reference,connection,current,job,state,candidate)
    _write(reference,connection,current,job,state)
    reference._save(connection,current,job,phase='DONE' if state['sealed'] else state['phase'],
        state='INPUTS_CAPTURED' if state['sealed'] else 'WORKING')
    # Each bin is a paid unit even when it contributes no visible point.
    return min(100,limit) if job['phase']=='REPORT_SERIES' else 1


def captured(connection, current, job):
    from app import console_source_completion_reference as reference
    state = _read(reference,connection,current,job)
    if not state['sealed']: raise ValueError('Original full-value comparison incomplete')
    return dict(metadata_equal=state['metadata_equal'],series_equal=state['series_equal'],
        compared_series_points=state['series_points'],curve_equal=state['curve_equal'],full_text_equal=state['full_text_equal'],
        compared_curve_points=state['curve_count'],compared_full_texts=state['text_count'],
        curve_comparison_complete=state['curve_checked'],full_text_comparison_complete=state['texts_checked'],
        original_fence_complete=False,matches=False)
