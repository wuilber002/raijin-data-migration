"""Private resumable source-completion producer, never a partial public DTO.

One paid Root page freezes inputs or advances a persisted fold. The lane,
idle/series dependency closure is a subsequent phase, not an invented zero.
No request/startup/automatic driver starts these builds before that integration.
"""
import json
from datetime import timedelta

from sqlalchemy import (BigInteger, Column, DateTime, Float, Index, Integer,
    MetaData, String, Table, Text, func, select, tuple_, update)

from app import console_completion_contexts as contexts, console_completion_frames as frames
from app import console_completion_inputs as inputs, console_completion_windows as windows
from app import console_completion_resolve as resolve

VERSION = 1
MAX_SUMMARY = 8192
PHASES = ('CAPTURE_GEOMETRY', 'CAPTURE_SOURCE', 'OBJECTS', 'WAVES',
    'RESTORE_EXPECTED', 'RESTORE_ACTUAL', 'LANE_INTERVALS', 'LANE_DEPENDENCIES')
COUNTERS = ('current_objects', 'current_bytes', 'accepted_objects', 'verified_objects',
    'transferred_objects', 'historical_objects', 'waves', 'lane_segments', 'empty_lane_segments',
    'segment_bytes', 'lane_gaps')
metadata = MetaData()
jobs = Table('console_source_completion_builds', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('protocol', Integer, nullable=False), Column('root_generation', String(32), nullable=False),
    Column('source_id', BigInteger, nullable=False), Column('state', String(16), nullable=False),
    Column('phase', String(32), nullable=False), Column('object_cursor', BigInteger, nullable=False),
    Column('wave_cursor', BigInteger, nullable=False), Column('active_wave_id', BigInteger),
    Column('lane_cursor_at', DateTime(timezone=True)), Column('lane_cursor_id', BigInteger),
    Column('range_cursor_start', DateTime(timezone=True)), Column('range_cursor_end', DateTime(timezone=True)),
    Column('range_cursor_id', BigInteger), Column('summary_json', Text, nullable=False))
wave_folds = Table('console_source_completion_waves', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('wave_id', BigInteger, primary_key=True), Column('protocol', Integer, nullable=False),
    Column('restore_tier', String(16), nullable=False), Column('planned_at', DateTime(timezone=True)),
    Column('predicted_seconds', Float), Column('requested_at', DateTime(timezone=True)),
    Column('available_at', DateTime(timezone=True)), Column('object_cursor', BigInteger, nullable=False),
    Column('object_count', BigInteger, nullable=False))
ranges = Table('console_source_completion_ranges', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('kind', String(32), primary_key=True), Column('entity_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False), Column('started_at', DateTime(timezone=True), nullable=False),
    Column('completed_at', DateTime(timezone=True), nullable=False),
    Index('ix_console_source_completion_ranges_time', 'tenant_id', 'generation', 'kind',
        'started_at', 'completed_at', 'entity_id'))


def _key(table, current, generation):
    return table.c.tenant_id == current['tenant_id'], table.c.generation == generation


def _summary(raw):
    if not isinstance(raw, str) or len(raw) > MAX_SUMMARY:
        raise ValueError('Invalid source completion fold size')
    value = json.loads(raw)
    if (not isinstance(value, dict) or set(value) != {*COUNTERS, 'restore_expected', 'restore_actual', 'transfer_actual'}
            or any(type(value[field]) is not int or not 0 <= value[field] <= windows.MAX_COUNT
                for field in COUNTERS if field not in {'current_bytes', 'segment_bytes'})
            or type(value['current_bytes']) is not int
            or not 0 <= value['current_bytes'] <= value['current_objects']*windows.MAX_COUNT
            or type(value['segment_bytes']) is not int
            or not 0 <= value['segment_bytes'] <= value['lane_segments']*windows.MAX_COUNT
            or value['empty_lane_segments'] > value['lane_segments'] or value['lane_gaps'] > value['lane_segments']
            or any(value[field] > value['current_objects'] for field in (
                'accepted_objects', 'verified_objects', 'transferred_objects'))
            or value['current_objects']+value['historical_objects'] > windows.MAX_COUNT):
        raise ValueError('Invalid source completion fold counters')
    for field in ('restore_expected', 'restore_actual', 'transfer_actual'):
        value[field] = windows._checkpoint(value[field])
    return value


def _get(connection, current, generation):
    from app import console_read_models as rm
    context = contexts._get(connection, current, generation)
    job = connection.execute(select(*(func.substr(column, 1, MAX_SUMMARY+1).label(column.name)
        if column.name == 'summary_json' else column for column in jobs.c))
        .where(*_key(jobs, current, generation))).mappings().first()
    try:
        if (not job or job['protocol'] != VERSION or job['root_generation'] != current['generation']
                or job['source_id'] != context['source_id'] or job['phase'] not in PHASES
                or job['state'] not in {'BUILDING', 'ABORTED'}
                or any(type(job[field]) is not int or not 0 <= job[field] <= windows.MAX_COUNT
                    for field in ('object_cursor', 'wave_cursor'))
                or job['active_wave_id'] is not None and (
                    type(job['active_wave_id']) is not int or not job['wave_cursor'] < job['active_wave_id'] <= windows.MAX_COUNT)):
            raise ValueError('Invalid source completion producer checkpoint')
        cursor = tuple(job[field] for field in ('range_cursor_start', 'range_cursor_end', 'range_cursor_id'))
        if any(item is None for item in cursor) and not all(item is None for item in cursor):
            raise ValueError('Incomplete source completion range cursor')
        if cursor[-1] is not None and (type(cursor[-1]) is not int or not 0 < cursor[-1] <= windows.MAX_COUNT):
            raise ValueError('Invalid source completion range cursor')
        lane_cursor = job['lane_cursor_at'], job['lane_cursor_id']
        if ((lane_cursor[0] is None) != (lane_cursor[1] is None)
                or lane_cursor[1] is not None and (type(lane_cursor[1]) is not int
                    or not 0 < lane_cursor[1] <= context['frontiers']['transfer_lane_segments'])):
            raise ValueError('Invalid source completion lane cursor')
        phase = PHASES.index(job['phase'])
        summary = _summary(job['summary_json'])
        if (context['state'] != ('CAPTURING' if job['state'] == 'BUILDING' else 'ABORTED')
                or job['state'] == 'BUILDING' and context['frame']['state'] == 'ABORTED'
                or phase > 0 and context['frame']['state'] != 'SEALED'
                or phase > 1 and context['kind_index'] != len(contexts.KINDS)
                or job['object_cursor'] > context['frontiers']['objects']
                or job['wave_cursor'] > context['frontiers']['waves']
                or job['active_wave_id'] is not None and (
                    job['phase'] != 'WAVES' or job['active_wave_id'] > context['frontiers']['waves'])
                or cursor[-1] is not None and job['phase'] not in {'RESTORE_EXPECTED', 'RESTORE_ACTUAL'}
                or lane_cursor[1] is not None and phase < PHASES.index('LANE_INTERVALS')
                or summary['restore_expected']['sealed'] != (phase >= PHASES.index('RESTORE_ACTUAL'))
                or summary['restore_actual']['sealed'] != (phase >= PHASES.index('LANE_INTERVALS'))
                or summary['transfer_actual']['sealed'] != (phase >= PHASES.index('LANE_DEPENDENCIES'))):
            raise ValueError('Incoherent source completion phase')
        return dict(job, summary=summary, context=context)
    except (ValueError, KeyError, TypeError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Produtor de conclusão incompatível; checkpoint preservado.') from error


def begin(connection, current, source_id):
    """Private Root entry, no reader flag or live-domain aggregate."""
    from app import console_read_models as rm
    frames._check(connection, current)
    with connection.begin_nested():
        if rm.scopes.configuration(connection)['source_ids'] is not None:
            raise rm.ProjectionUnavailable('Conclusão exige cobertura das dependências estrangeiras das waves.')
        context = contexts.begin(connection, current, source_id)
        summary = dict.fromkeys(COUNTERS, 0)
        summary.update(restore_expected=windows.empty(), restore_actual=windows.empty(), transfer_actual=windows.empty())
        connection.execute(jobs.insert().values(tenant_id=current['tenant_id'], generation=context['generation'],
            protocol=VERSION, root_generation=current['generation'], source_id=source_id,
            state='BUILDING', phase=PHASES[0], object_cursor=0, wave_cursor=0, summary_json=rm.dumps(summary)))
        frames._check(connection, current)
        return _get(connection, current, context['generation'])


def _save(connection, current, job, summary, **values):
    from app import console_read_models as rm
    encoded = rm.dumps(summary)
    _summary(encoded)
    connection.execute(update(jobs).where(*_key(jobs, current, job['generation']))
        .values(summary_json=encoded, **values))


def _objects(connection, current, job, limit):
    page = contexts.page(connection, current, job['generation'], 'objects', after=job['object_cursor'], limit=limit)
    summary = job['summary']
    for packet in page['items'].values():
        obj = inputs.packet('objects', packet)
        if obj['source_id'] != job['source_id']: raise ValueError('Object fold ownership changed')
        if not obj['is_current_revision']:
            summary['historical_objects'] += 1
            continue
        summary['current_objects'] += 1
        summary['current_bytes'] += obj['size_bytes']
        summary['accepted_objects'] += int(obj['delivery_integrity_status'] == 'OCI_ACCEPTED')
        summary['verified_objects'] += int(obj['state'] == 'VERIFIED')
        summary['transferred_objects'] += int(obj['state'] in {'TRANSFERRED', 'VERIFIED'})
    _save(connection, current, job, summary,
        object_cursor=max(page['items'], default=job['object_cursor']),
        phase='OBJECTS' if page['next_after'] is not None else 'WAVES')
    return max(1, len(page['items']))


def _wave(connection, current, job, limit):
    from app import console_read_models as rm
    generation = job['generation']
    if job['active_wave_id'] is None:
        page = contexts.page(connection, current, generation, 'waves', after=job['wave_cursor'], limit=1)
        if not page['items']:
            _save(connection, current, job, job['summary'], phase='RESTORE_EXPECTED')
            return 1
        identity, packet = next(iter(page['items'].items()))
        wave = inputs.packet('waves', packet)
        if wave['source_id'] != job['source_id']: raise ValueError('Wave fold ownership changed')
        connection.execute(wave_folds.insert().values(tenant_id=current['tenant_id'], generation=generation,
            wave_id=identity, protocol=VERSION, restore_tier=wave['restore_tier'],
            planned_at=windows._time(wave['planned_restore_at']), predicted_seconds=wave['predicted_restore_complete_seconds'],
            object_cursor=0, object_count=0))
        job['summary']['waves'] += 1
        _save(connection, current, job, job['summary'], active_wave_id=identity)
        return 1
    wave = connection.execute(select(wave_folds).where(*_key(wave_folds, current, generation),
        wave_folds.c.wave_id == job['active_wave_id'])).mappings().one()
    if (wave['protocol'] != VERSION or type(wave['object_cursor']) is not int
            or not 0 <= wave['object_cursor'] <= job['context']['frontiers']['objects']
            or type(wave['object_count']) is not int or not 0 <= wave['object_count'] <= windows.MAX_COUNT):
        raise rm.ProjectionUnavailable('Fold de wave incompatível; dados preservados.')
    page = contexts.wave_objects(connection, current, generation, wave['wave_id'], after=wave['object_cursor'], limit=limit)
    requested, available = windows._time(wave['requested_at']), windows._time(wave['available_at'])
    for packet in page['items'].values():
        obj = inputs.packet('objects', packet)
        left, right = windows._time(obj['restore_requested_at']), windows._time(obj['restored_at'])
        if left is not None: requested = min(requested, left) if requested is not None else left
        if right is not None: available = max(available, right) if available is not None else right
    connection.execute(update(wave_folds).where(*_key(wave_folds, current, generation),
        wave_folds.c.wave_id == wave['wave_id']).values(requested_at=requested, available_at=available,
            object_cursor=page['after'], object_count=wave['object_count']+len(page['items'])))
    if page['done']:
        from app.main import restore_service_window_seconds
        planned = windows._time(wave['planned_at']) or requested
        periods = {}
        if planned is not None:
            periods['restore_expected'] = (planned, planned+timedelta(seconds=(
                wave['predicted_seconds'] or restore_service_window_seconds(wave['restore_tier']))))
        if requested is not None and available is not None:
            periods['restore_actual'] = (requested, available)
        if periods:
            connection.execute(ranges.insert(), [dict(tenant_id=current['tenant_id'], generation=generation,
                kind=kind, entity_id=wave['wave_id'], protocol=VERSION, started_at=left, completed_at=right)
                for kind, (left, right) in periods.items()])
        _save(connection, current, job, job['summary'], wave_cursor=wave['wave_id'], active_wave_id=None)
    return page['processed']


def _restore_ranges(connection, current, job, limit):
    from app import console_read_models as rm
    kind = job['phase'].lower()
    cursor = (job['range_cursor_start'], job['range_cursor_end'], job['range_cursor_id'])
    predicate = (tuple_(ranges.c.started_at, ranges.c.completed_at, ranges.c.entity_id) > tuple_(
        windows._time(cursor[0]), windows._time(cursor[1]), cursor[2])) if cursor[2] is not None else True
    page = list(connection.execute(select(ranges).where(*_key(ranges, current, job['generation']),
        ranges.c.kind == kind, predicate).order_by(ranges.c.started_at, ranges.c.completed_at, ranges.c.entity_id)
        .limit(limit)).mappings())
    if any(row['protocol'] != VERSION for row in page):
        raise rm.ProjectionUnavailable('Período de conclusão incompatível; dados preservados.')
    summary = job['summary']
    summary[kind] = windows.advance(summary[kind], [(row['started_at'], row['completed_at']) for row in page])['checkpoint']
    values = dict(range_cursor_start=page[-1]['started_at'], range_cursor_end=page[-1]['completed_at'],
        range_cursor_id=page[-1]['entity_id']) if page else {}
    if len(page) < limit:
        summary[kind] = windows.seal(summary[kind])
        values.update(phase='RESTORE_ACTUAL' if kind == 'restore_expected' else 'LANE_INTERVALS',
            range_cursor_start=None, range_cursor_end=None, range_cursor_id=None)
    _save(connection, current, job, summary, **values)
    return max(1, len(page))


def _lane(connection, current, job, limit):
    """Freeze bounded PK joins and fold all segments, including zero payload."""
    generation = job['generation']
    after = (job['lane_cursor_at'], job['lane_cursor_id']) if job['lane_cursor_id'] is not None else None
    page = frames.page(connection, current, generation, 'transfer_lane_segments', after=after, limit=limit)
    segments = page['items']
    queue_ids = sorted({row['queue_item_id'] for row in segments if row['wave_id'] is not None})
    queues = contexts.lookup(connection, current, generation, 'transfer_queue_items', queue_ids)
    references = resolve.references(segments, queues)
    objects = contexts.lookup(connection, current, generation, 'objects', references['objects'])
    waves = contexts.lookup(connection, current, generation, 'waves', references['waves'])
    intervals = resolve.intervals(segments, queues=queues, objects=objects, waves=waves)
    summary = job['summary']
    summary['lane_segments'] += len(segments)
    for row in segments:
        size = row['bytes_transferred']
        if type(size) is not int or not 0 <= size <= windows.MAX_COUNT:
            raise ValueError('Invalid completion segment payload')
        summary['segment_bytes'] += size
        summary['empty_lane_segments'] += int(size == 0)
    result = windows.advance(summary['transfer_actual'], intervals)
    summary['transfer_actual'] = result['checkpoint']
    if result['gaps']:
        connection.execute(ranges.insert(), [dict(tenant_id=current['tenant_id'], generation=generation,
            kind='actual_lane_gap', entity_id=summary['lane_gaps']+index+1, protocol=VERSION,
            started_at=windows._time(gap['left_end']), completed_at=windows._time(gap['right_start']))
            for index, gap in enumerate(result['gaps'])])
        summary['lane_gaps'] += len(result['gaps'])
    values = dict(lane_cursor_at=segments[-1]['started_at'], lane_cursor_id=segments[-1]['entity_id']) if segments else {}
    if page['next_after'] is None:
        summary['transfer_actual'] = windows.seal(summary['transfer_actual'])
        values['phase'] = 'LANE_DEPENDENCIES'
    _save(connection, current, job, summary, **values)
    return max(1, len(segments))


def advance(connection, current, generation, *, limit=100):
    """One bounded, transactional producer page. No whole-report claim."""
    from app import console_read_models as rm
    frames._check(connection, current, limit)
    with connection.begin_nested():
        job = _get(connection, current, generation)
        if job['state'] != 'BUILDING' or job['context']['state'] != 'CAPTURING':
            raise rm.ProjectionUnavailable('Produtor de conclusão não está em captura.')
        if job['phase'] == 'LANE_DEPENDENCIES':
            return 0  # Private extension boundary; not scheduled/promoted/complete.
        if job['phase'] == 'CAPTURE_GEOMETRY':
            frame = frames._get(connection, current, generation)
            used = frames.advance(connection, current, generation, limit=limit) if frame['state'] == 'CAPTURING' else 1
            if frames._get(connection, current, generation)['state'] == 'SEALED':
                _save(connection, current, job, job['summary'], phase='CAPTURE_SOURCE')
        elif job['phase'] == 'CAPTURE_SOURCE':
            context = job['context']
            used = contexts.advance(connection, current, generation, limit=limit) if context['kind_index'] < len(contexts.KINDS) else 1
            if contexts._get(connection, current, generation)['kind_index'] == len(contexts.KINDS):
                _save(connection, current, job, job['summary'], phase='OBJECTS')
        elif job['phase'] == 'OBJECTS': used = _objects(connection, current, job, limit)
        elif job['phase'] == 'WAVES': used = _wave(connection, current, job, limit)
        elif job['phase'] == 'LANE_INTERVALS': used = _lane(connection, current, job, limit)
        else: used = _restore_ranges(connection, current, job, limit)
        frames._check(connection, current, limit)
        return used


def abort(connection, current, generation):
    """Cancel only this private build and release its before-image capture."""
    frames._check(connection, current)
    with connection.begin_nested():
        # Cancellation must also release known private work after a broken
        # fold or an auxiliary numeric-frame abort. Do not parse its summary.
        # Future job identities remain protected from an older administrator.
        from app import console_read_models as rm
        context = contexts._get(connection, current, generation)
        job = connection.execute(select(jobs.c.protocol, jobs.c.root_generation, jobs.c.source_id, jobs.c.state)
            .where(*_key(jobs, current, generation))).mappings().first()
        if (not job or job['protocol'] != VERSION or job['root_generation'] != current['generation']
                or job['source_id'] != context['source_id'] or job['state'] not in {'BUILDING', 'ABORTED'}):
            raise rm.ProjectionUnavailable('Produtor futuro/incompatível preservado; cancelamento recusado.')
        if job['state'] == 'ABORTED': return
        contexts.abort(connection, current, generation, RuntimeError('Private completion build cancelled'))
        connection.execute(update(jobs).where(*_key(jobs, current, generation)).values(state='ABORTED'))
        frames._check(connection, current)
