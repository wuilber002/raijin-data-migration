"""Private resumable source-completion producer, never a partial public DTO.

One paid Root page freezes inputs or advances a persisted fold through the
sealed final document. Explicit administrative jobs continue in the admitted
Root driver; HTTP/startup never create work. Public rollout remains separate.
"""
import json
from datetime import timedelta

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Float, Index, Integer,
    MetaData, String, Table, Text, func, inspect, literal_column, select, text, tuple_, update)

from app import console_completion_contexts as contexts, console_completion_frames as frames
from app import console_completion_inputs as inputs, console_completion_windows as windows
from app import console_completion_resolve as resolve
from app import console_completion_queue_links as queue_links
from app import console_source_series as series
from app import console_completion_batch_stats as batch_stats
from app import console_source_completion_curve as curve
from app import console_completion_events as completion_events

VERSION = 2
JOB_VERSION = 5  # Numeric child tables keep their independently valid v2 protocol.
MAX_SUMMARY = 8192
PHASES = ('CAPTURE_GEOMETRY', 'CAPTURE_SOURCE', 'OBJECTS', 'WAVES',
    'RESTORE_EXPECTED', 'RESTORE_ACTUAL', 'LANE_INTERVALS', 'LANE_DEPENDENCIES',
    'QUEUE_LINKS', 'QUEUE_PREFIX', 'IDLE_GAPS', 'SERIES_INPUTS', 'COMPLETION_TELEMETRY', 'AUTOSCALE_CURVE',
    'LINK_CERTIFICATE', 'COMPLETION_DOCUMENT')
COUNTERS = ('current_objects', 'current_bytes', 'accepted_objects', 'verified_objects',
    'transferred_objects', 'historical_objects', 'waves', 'lane_segments', 'empty_lane_segments',
    'segment_bytes', 'lane_gaps', 'queue_items', 'items_with_retry', 'lease_recovery_events')
IDLE = ('initial_restore_wait_seconds', 'awaiting_restore_seconds', 'dispatch_or_lease_seconds',
    'worker_unavailable_seconds', 'throttle_retry_seconds', 'capacity_limited_seconds', 'unknown_seconds')
metadata = MetaData()
jobs = Table('console_source_completion_builds', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('protocol', Integer, nullable=False), Column('root_generation', String(32), nullable=False),
    Column('source_id', BigInteger, nullable=False), Column('state', String(16), nullable=False),
    Column('phase', String(32), nullable=False), Column('object_cursor', BigInteger, nullable=False),
    Column('wave_cursor', BigInteger, nullable=False), Column('active_wave_id', BigInteger),
    Column('lane_cursor_at', DateTime(timezone=True)), Column('lane_cursor_id', BigInteger),
    Column('queue_cursor', BigInteger, nullable=False, server_default='0'),
    Column('link_queue_cursor', BigInteger, nullable=False, server_default='0'),
    Column('link_segment_cursor', BigInteger, nullable=False, server_default='0'),
    Column('link_parent_complete', Boolean, nullable=False, server_default=text('false')),
    Column('prefix_cursor_at', DateTime(timezone=True)), Column('prefix_cursor_id', BigInteger),
    Column('prefix_max_at', DateTime(timezone=True)), Column('gap_cursor', BigInteger, nullable=False, server_default='0'),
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
queues = Table('console_source_completion_queues', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('queue_id', BigInteger, primary_key=True), Column('protocol', Integer, nullable=False),
    Column('available_at', DateTime(timezone=True)), Column('attempts', BigInteger, nullable=False),
    Column('links_done', Boolean, nullable=False), Column('max_segment_at', DateTime(timezone=True)),
    Column('prefix_ready', Boolean, nullable=False), Column('prefix_max_segment_at', DateTime(timezone=True)),
    Index('ix_completion_source_queue_availability', 'tenant_id', 'generation', 'available_at', 'queue_id'))
QUEUE_BAD = (queues.c.protocol != literal_column(str(VERSION))) | queues.c.links_done.is_(False)
Index('ix_completion_source_queue_bad', queues.c.tenant_id, queues.c.generation, queues.c.queue_id,
    postgresql_where=QUEUE_BAD, sqlite_where=QUEUE_BAD)
PREFIX_MISSING = queues.c.available_at.is_not(None) & queues.c.prefix_ready.is_(False)
Index('ix_completion_source_queue_prefix_missing', queues.c.tenant_id, queues.c.generation, queues.c.queue_id,
    postgresql_where=PREFIX_MISSING, sqlite_where=PREFIX_MISSING)


def install(connection):
    """Empty DDL/constant nullable/default columns only; no work activation."""
    metadata.create_all(connection)
    present = {column['name'] for column in inspect(connection).get_columns(jobs.name)}
    for name in ('queue_cursor', 'link_queue_cursor', 'link_segment_cursor', 'link_parent_complete', 'prefix_cursor_at',
            'prefix_cursor_id', 'prefix_max_at', 'gap_cursor'):
        if name not in present:
            column = jobs.c[name]
            suffix = '' if column.nullable else ' NOT NULL DEFAULT '+('false' if isinstance(column.type, Boolean) else '0')
            connection.execute(text(f'ALTER TABLE {jobs.name} ADD COLUMN {name} '
                f'{column.type.compile(dialect=connection.dialect)}{suffix}'))


def _key(table, current, generation):
    return table.c.tenant_id == current['tenant_id'], table.c.generation == generation


def _summary(raw):
    if not isinstance(raw, str) or len(raw) > MAX_SUMMARY:
        raise ValueError('Invalid source completion fold size')
    value = json.loads(raw)
    if (not isinstance(value, dict) or set(value) != {*COUNTERS, 'restore_expected', 'restore_actual', 'transfer_actual', 'idle', 'batch_stats'}
            or any(type(value[field]) is not int or not 0 <= value[field] <= windows.MAX_COUNT
                for field in COUNTERS if field not in {'current_bytes', 'segment_bytes'})
            or type(value['current_bytes']) is not int
            or not 0 <= value['current_bytes'] <= value['current_objects']*windows.MAX_COUNT
            or type(value['segment_bytes']) is not int
            or not 0 <= value['segment_bytes'] <= value['lane_segments']*windows.MAX_COUNT
            or value['empty_lane_segments'] > value['lane_segments'] or value['lane_gaps'] > value['lane_segments']
            or any(value[field] > value['current_objects'] for field in (
                'accepted_objects', 'verified_objects', 'transferred_objects'))
            or value['current_objects']+value['historical_objects'] > windows.MAX_COUNT
            or value['items_with_retry'] > value['queue_items']
            or not isinstance(value['idle'], dict) or set(value['idle']) != set(IDLE)
            or any(type(number) is not int or not 0 <= number <= windows.MAX_SECONDS for number in value['idle'].values())):
        raise ValueError('Invalid source completion fold counters')
    for field in ('restore_expected', 'restore_actual', 'transfer_actual'):
        value[field] = windows._checkpoint(value[field])
    value['batch_stats'] = batch_stats.decode(value['batch_stats'])
    return value


def _get(connection, current, generation):
    from app import console_read_models as rm
    context = contexts._get(connection, current, generation)
    job = connection.execute(select(*(func.substr(column, 1, MAX_SUMMARY+1).label(column.name)
        if column.name == 'summary_json' else column for column in jobs.c))
        .where(*_key(jobs, current, generation))).mappings().first()
    try:
        if (not job or job['protocol'] != JOB_VERSION or job['root_generation'] != current['generation']
                or job['source_id'] != context['source_id'] or job['phase'] not in PHASES
                or job['state'] not in {'BUILDING', 'DONE', 'ABORTED'}
                or any(type(job[field]) is not int or not 0 <= job[field] <= windows.MAX_COUNT
                    for field in ('object_cursor', 'wave_cursor', 'queue_cursor', 'link_queue_cursor', 'link_segment_cursor', 'gap_cursor'))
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
        summary = _summary(job['summary_json'])
        if summary['batch_stats']['last_id'] is not None and summary['batch_stats']['last_id'] > context['frame']['batch_frontier']:
            raise ValueError('Source completion dispatch cursor exceeds its frontier')
        if ((job['prefix_cursor_at'] is None) != (job['prefix_cursor_id'] is None)
                or job['prefix_cursor_id'] is not None and (type(job['prefix_cursor_id']) is not int
                    or not 0 < job['prefix_cursor_id'] <= context['frontiers']['transfer_queue_items'])
                or job['queue_cursor'] > context['frontiers']['transfer_queue_items']
                or job['link_queue_cursor'] > context['frontiers']['transfer_queue_items']
                or job['gap_cursor'] > summary['lane_gaps']):
            raise ValueError('Invalid source completion queue/gap cursor')
        if (type(job['link_parent_complete']) is not bool
                or job['link_parent_complete'] and (job['link_queue_cursor'] == 0 or job['link_segment_cursor'] != 0)
                or not job['link_parent_complete'] and (
                    (job['link_queue_cursor'] == 0) != (job['link_segment_cursor'] == 0)
                    or job['link_segment_cursor'] > context['frontiers']['transfer_lane_segments'])):
            raise ValueError('Invalid source completion parent frontier')
        if job['link_queue_cursor']:
            parent = connection.execute(select(queues.c.protocol, queues.c.links_done).where(
                *_key(queues, current, generation), queues.c.queue_id == job['link_queue_cursor'])).mappings().first()
            if not parent or parent['protocol'] != VERSION or parent['links_done'] != job['link_parent_complete']:
                raise ValueError('Source completion parent checkpoint lost its receipt')
        phase = PHASES.index(job['phase'])
        expected_context = ({'CAPTURING', 'SEALED'} if phase >= PHASES.index('SERIES_INPUTS') else {'CAPTURING'})
        if context['state']=='SEALED' and phase<PHASES.index('SERIES_INPUTS') and job['state']=='BUILDING':
            from app import console_source_completion_replay as replay
            if replay.owned(connection,current,generation):expected_context={'SEALED'}
        if (context['state'] not in (expected_context if job['state'] in {'BUILDING', 'DONE'} else {'ABORTED'})
                or job['state'] == 'DONE' and (job['phase'] != 'COMPLETION_DOCUMENT' or context['state'] != 'SEALED')
                or job['state'] in {'BUILDING', 'DONE'} and context['frame']['state'] == 'ABORTED'
                or phase > 0 and context['frame']['state'] != 'SEALED'
                or phase > 1 and context['kind_index'] != len(contexts.KINDS)
                or job['object_cursor'] > context['frontiers']['objects']
                or job['wave_cursor'] > context['frontiers']['waves']
                or job['active_wave_id'] is not None and (
                    job['phase'] != 'WAVES' or job['active_wave_id'] > context['frontiers']['waves'])
                or cursor[-1] is not None and job['phase'] not in {'RESTORE_EXPECTED', 'RESTORE_ACTUAL'}
                or lane_cursor[1] is not None and phase < PHASES.index('LANE_INTERVALS')
                or summary['batch_stats']['batches'] > context['frame']['batch_frontier']
                or summary['batch_stats']['batches'] and phase < PHASES.index('COMPLETION_TELEMETRY')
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
        if not queue_links.ready(connection, current):
            raise rm.ProjectionUnavailable('Conclusão aguarda cobertura dos vínculos reversos da fila.')
        recoveries = completion_events.total(connection,current,source_id)
        context = contexts.begin(connection, current, source_id)
        queue_links.bind(connection, current, context)
        summary = dict.fromkeys(COUNTERS, 0)
        summary['lease_recovery_events'] = recoveries
        summary.update(restore_expected=windows.empty(), restore_actual=windows.empty(), transfer_actual=windows.empty())
        summary['idle'] = dict.fromkeys(IDLE, 0)
        summary['batch_stats'] = batch_stats.empty()
        connection.execute(jobs.insert().values(tenant_id=current['tenant_id'], generation=context['generation'],
            protocol=JOB_VERSION, root_generation=current['generation'], source_id=source_id,
            state='BUILDING', phase=PHASES[0], object_cursor=0, wave_cursor=0,
            link_parent_complete=False, summary_json=rm.dumps(summary)))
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


def _queues(connection, current, job, limit):
    from app import console_read_models as rm
    page = contexts.page(connection, current, job['generation'], 'transfer_queue_items', after=job['queue_cursor'], limit=limit)
    output = []
    for identity, packet in page['items'].items():
        value = inputs.packet('transfer_queue_items', packet)
        if value['source_id'] != job['source_id']: raise ValueError('Queue fold ownership changed')
        output.append(dict(tenant_id=current['tenant_id'], generation=job['generation'], queue_id=identity,
            protocol=VERSION, available_at=windows._time(value['available_at']), attempts=value['attempts'],
            links_done=False, max_segment_at=None, prefix_ready=False, prefix_max_segment_at=None))
        job['summary']['queue_items'] += 1
        job['summary']['items_with_retry'] += int(value['attempts'] > 1)
    if output: connection.execute(queues.insert(), output)
    _save(connection, current, job, job['summary'], queue_cursor=max(page['items'], default=job['queue_cursor']),
        phase='QUEUE_LINKS' if page['next_after'] is None else 'LANE_DEPENDENCIES')
    return max(1, len(output))


def _queue_bad(connection, current, generation):
    return connection.execute(select(queues.c.queue_id).where(*_key(queues, current, generation), QUEUE_BAD).limit(1)).first() is not None


def _links(connection, current, job, limit):
    from app import console_read_models as rm
    frontier = (queues.c.queue_id > job['link_queue_cursor']) if job['link_parent_complete'] else (queues.c.queue_id >= job['link_queue_cursor'])
    parents = list(connection.execute(select(queues).where(*_key(queues, current, job['generation']),
        frontier, queues.c.links_done.is_(False))
        .order_by(queues.c.queue_id).limit(min(limit, queue_links.MAX_PARENTS))).mappings())
    if not parents:
        if _queue_bad(connection, current, job['generation']):
            raise rm.ProjectionUnavailable('Vínculos incompletos/futuros; prefixo não será publicado.')
        _save(connection, current, job, job['summary'], phase='QUEUE_PREFIX')
        return 1
    if any(row['protocol'] != VERSION for row in parents):
        raise rm.ProjectionUnavailable('Fila congelada incompatível; dados preservados.')
    point = queue_links.page(connection, current, job['generation'], [row['queue_id'] for row in parents],
        after=(job['link_queue_cursor'], job['link_segment_cursor']), limit=limit)
    output = {row['queue_id']:dict(row) for row in parents}
    for item in point['items']:
        row = output[item['queue_id']]
        previous = windows._time(row['max_segment_at'])
        row['max_segment_at'] = max(previous, item['started_at']) if previous is not None else item['started_at']
    completed = 0
    for identity, row in output.items():
        if point['done'] or identity < point['after'][0]:
            row['links_done'] = True
            completed += 1
    rm._upsert(connection, queues, list(output.values()), ('tenant_id', 'generation', 'queue_id'),
        ('max_segment_at', 'links_done'), bulk_parameters=True)
    cursor = (parents[-1]['queue_id'], 0) if point['done'] else point['after']
    _save(connection, current, job, job['summary'], link_queue_cursor=cursor[0], link_segment_cursor=cursor[1],
        link_parent_complete=point['done'])
    return max(point['processed'], completed)


def _prefix(connection, current, job, limit):
    from app import console_read_models as rm
    if _queue_bad(connection, current, job['generation']):
        raise rm.ProjectionUnavailable('Fila congelada incompleta; prefixo preservado.')
    after = ((queues.c.available_at, queues.c.queue_id), (job['prefix_cursor_at'], job['prefix_cursor_id']))
    predicate = tuple_(*after[0]) > tuple_(windows._time(after[1][0]), after[1][1]) if after[1][1] is not None else True
    page = list(connection.execute(select(queues).where(*_key(queues, current, job['generation']),
        queues.c.available_at.is_not(None), predicate).order_by(queues.c.available_at, queues.c.queue_id).limit(limit)).mappings())
    running = windows._time(job['prefix_max_at'])
    output = []
    for raw in page:
        row = dict(raw)
        if row['protocol'] != VERSION or row['links_done'] is not True:
            raise rm.ProjectionUnavailable('Prefixo de fila incompatível; dados preservados.')
        start = windows._time(row['max_segment_at'])
        if start is not None: running = max(running, start) if running is not None else start
        row.update(prefix_ready=True, prefix_max_segment_at=running)
        output.append(row)
    if output: rm._upsert(connection, queues, output, ('tenant_id', 'generation', 'queue_id'),
        ('prefix_ready', 'prefix_max_segment_at'), bulk_parameters=True)
    values = dict(prefix_max_at=running)
    if page: values.update(prefix_cursor_at=page[-1]['available_at'], prefix_cursor_id=page[-1]['queue_id'])
    if len(page) < limit:
        if connection.execute(select(queues.c.queue_id).where(*_key(queues, current, job['generation']), PREFIX_MISSING).limit(1)).first():
            raise rm.ProjectionUnavailable('Prefixo de disponibilidade ainda tem páginas ausentes.')
        first = connection.scalar(select(queues.c.available_at).where(*_key(queues, current, job['generation']),
            queues.c.available_at.is_not(None)).order_by(queues.c.available_at, queues.c.queue_id).limit(1))
        beginning = windows._time(job['summary']['transfer_actual']['first_at'])
        if first is not None and beginning is not None:
            job['summary']['idle']['initial_restore_wait_seconds'] = max(0, int((beginning-windows._time(first)).total_seconds()))
        values['phase'] = 'IDLE_GAPS'
    _save(connection, current, job, job['summary'], **values)
    return max(1, len(page))


def _idle(connection, current, job):
    from app import console_read_models as rm
    if (_queue_bad(connection, current, job['generation']) or connection.execute(select(queues.c.queue_id)
            .where(*_key(queues, current, job['generation']), PREFIX_MISSING).limit(1)).first()):
        raise rm.ProjectionUnavailable('Prefixo de disponibilidade incompatível; lacunas preservadas.')
    gap = connection.execute(select(ranges).where(*_key(ranges, current, job['generation']),
        ranges.c.kind == 'actual_lane_gap', ranges.c.entity_id > job['gap_cursor'])
        .order_by(ranges.c.entity_id).limit(1)).mappings().first()
    if gap is None:
        # All foreign dependency closures are complete now. Heavy numeric
        # materialization only reads frozen rows and must not pin the single
        # before-image capture slot while another source needs to freeze.
        if job['context']['state']=='CAPTURING':
            contexts.close(connection, current, job['generation'])
        _save(connection, current, job, job['summary'], phase='SERIES_INPUTS')
        return 1
    if gap['protocol'] != VERSION: raise rm.ProjectionUnavailable('Lacuna incompatível; dados preservados.')
    left, right = windows._time(gap['started_at']), windows._time(gap['completed_at'])
    seconds = int(max(0, (right-left).total_seconds()))
    if seconds:
        maximum = connection.scalar(select(queues.c.prefix_max_segment_at).where(*_key(queues, current, job['generation']),
            queues.c.available_at <= left, queues.c.prefix_ready.is_(True))
            .order_by(queues.c.available_at.desc(), queues.c.queue_id.desc()).limit(1))
        kind = 'awaiting_restore_seconds'
        if maximum is not None and windows._time(maximum) >= right:
            batch = frames.first_at_or_after(connection, current, job['generation'], 'transfer_dispatch_batches', right)
            packet = contexts.lookup(connection, current, job['generation'], 'transfer_dispatch_batches',
                [batch['entity_id']])[batch['entity_id']] if batch else None
            kind = resolve.idle_kind(packet)
        job['summary']['idle'][kind] += seconds
    _save(connection, current, job, job['summary'], gap_cursor=gap['entity_id'])
    return 1


def advance(connection, current, generation, *, limit=100):
    """One bounded, transactional producer page. No whole-report claim."""
    from app import console_read_models as rm
    frames._check(connection, current, limit)
    with connection.begin_nested():
        job = _get(connection, current, generation)
        if job['state'] == 'DONE': return 0
        if job['state'] != 'BUILDING' or job['context']['state'] not in {'CAPTURING', 'SEALED'}:
            raise rm.ProjectionUnavailable('Produtor de conclusão não está em captura.')
        if PHASES.index(job['phase']) >= PHASES.index('SERIES_INPUTS') and job['context']['state'] == 'CAPTURING':
            # Resume private work still retaining its capture slot. A read
            # never performs this transition; the owner pays a Root unit.
            contexts.close(connection, current, generation)
            frames._check(connection, current, limit)
            return 1
        if job['phase'] == 'COMPLETION_DOCUMENT':
            from app import console_source_completion_document as document
            return document.produce(connection, current, generation)
        if job['phase'] == 'LINK_CERTIFICATE':
            from app import console_completion_link_snapshots as snapshots
            page = snapshots.advance(connection, current, generation, limit=limit)
            used = page['used']
            if page['done']:
                _save(connection, current, job, job['summary'], phase='COMPLETION_DOCUMENT')
        elif job['phase'] == 'AUTOSCALE_CURVE':
            child = connection.execute(select(curve.jobs.c.state).where(*curve._key(curve.jobs, current, generation))).first()
            if child is None:
                curve.begin(connection, current, generation)
                used = 1
            else:
                used = max(1, curve.advance(connection, current, generation, limit=limit))
                if curve._get(connection, current, generation)['state'] == 'DONE':
                    _save(connection, current, job, job['summary'], phase='LINK_CERTIFICATE')
        elif job['phase'] == 'CAPTURE_GEOMETRY':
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
        elif job['phase'] == 'LANE_DEPENDENCIES': used = _queues(connection, current, job, limit)
        elif job['phase'] == 'QUEUE_LINKS': used = _links(connection, current, job, limit)
        elif job['phase'] == 'QUEUE_PREFIX': used = _prefix(connection, current, job, limit)
        elif job['phase'] == 'IDLE_GAPS': used = _idle(connection, current, job)
        elif job['phase'] == 'COMPLETION_TELEMETRY':
            stats = job['summary']['batch_stats']
            cursor = (stats['last_at'], stats['last_id']) if stats['last_at'] is not None else None
            page = frames.page(connection, current, generation, 'transfer_dispatch_batches', after=cursor, limit=limit)
            frozen = contexts.lookup(connection, current, generation, 'transfer_dispatch_batches',
                [row['entity_id'] for row in page['items']])
            rows = []
            for row in page['items']:
                packet = frozen[row['entity_id']]
                item = inputs.packet('transfer_dispatch_batches', packet)
                if item['source_id'] != job['source_id'] or windows._time(item['started_at']) != row['started_at']:
                    raise rm.ProjectionUnavailable('Telemetria e geometria não pertencem ao mesmo ponto.')
                rows.append((row['entity_id'], packet))
            job['summary']['batch_stats'] = batch_stats.fold(stats, rows)
            _save(connection, current, job, job['summary'],
                phase='AUTOSCALE_CURVE' if page['next_after'] is None else 'COMPLETION_TELEMETRY')
            used = max(1, len(rows))
        elif job['phase'] == 'SERIES_INPUTS':
            child = connection.execute(select(series.jobs.c.phase).where(
                *series._key(series.jobs, current, generation, 180))).first()
            if child is None:
                series.begin(connection, current, generation)
                used = 1
            else:
                used = max(1, series.advance(connection, current, generation, limit=limit))
                if series._get(connection, current, generation, 180)['phase'] == 'DONE':
                    _save(connection, current, job, job['summary'], phase='COMPLETION_TELEMETRY')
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
        if (not job or job['protocol'] not in {1, VERSION, 3, 4, JOB_VERSION} or job['root_generation'] != current['generation']
                or job['source_id'] != context['source_id'] or job['state'] not in {'BUILDING', 'ABORTED'}):
            raise rm.ProjectionUnavailable('Produtor futuro/incompatível preservado; cancelamento recusado.')
        if job['state'] == 'ABORTED': return
        contexts.abort(connection, current, generation, RuntimeError('Private completion build cancelled'))
        connection.execute(update(jobs).where(*_key(jobs, current, generation)).values(state='ABORTED'))
        frames._check(connection, current)
