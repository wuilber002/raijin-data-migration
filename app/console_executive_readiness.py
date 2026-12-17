"""Project-local bootstrap coverage in Root's existing, bounded apply lane.

The existing scope cursor catalog stores coverage, NOT totals. Indexed source
pages go through Root's normal payload/apply/compensation and inventory member
publication. Kei owns this single producer; no competing aggregate, reader
promotion or HTTP preparation writes are introduced.
"""
import json
import math
import time

from sqlalchemy import and_, exists, func, inspect, or_, select, text, update

from app import console_generation_context as context
from app import console_inventory_generations as inventory
from app import console_read_scope as scopes

KIND = 'executive-objects-v1'
PROGRESS = 'executive-progress-v1'
ROTATION = 'executive-inputs-v1'
SCAN_ROTATION = 'executive-scans-v1'
PUBLICATION_ROTATION = 'executive-publications-v1'
LANE_ROTATION = 'executive-lanes-v1'
PHASE_ROTATION = 'executive-phases-v1'
TURN = 'executive-turn-v1'
ADMISSION = 'executive-admission-v1'
MAX_SOURCES = 5000
# Bound catalog scans and inbox probes in each opportunity. The rotation cursor
# advances even when this page has no work, so a large idle prefix cannot starve
# a later source. It is committed or rolled back with the Root transaction.
COMPLETED_SOURCE_PROBES = 16


def _key(current, source_id, kind=KIND):
    c = scopes.cursors.c
    return (c.tenant_id == current['tenant_id'], c.entity_type == kind, c.owner_id == source_id)


def _decode(row):
    try:
        data = json.loads(row['cursor_key'])
        if (set(data) != {'generation', 'token', 'key'} or not isinstance(data['key'], (str, type(None)))
                or len(row['cursor_key'].encode()) > 16384):
            return None
        return data
    except (ValueError, TypeError, KeyError):
        return None


def _matches(current, row, source):
    data = _decode(row) if row else None
    return bool(data and data['generation'] == current['generation']
                and data['token'] == inventory.completion(source) and data['token'])


def _project_rows(payload):
    rows = payload.get('sources')
    if (not isinstance(rows, list) or len(rows) > MAX_SOURCES or any(
            not isinstance(row, dict) or type(row.get('source_id')) is not int or row['source_id'] <= 0
            or not isinstance(row.get('partial_inventory'), dict) for row in rows)
            or len({row['source_id'] for row in rows}) != len(rows)):
        from app import console_read_models as rm
        raise rm.ProjectionUnavailable('EXECUTIVE_SNAPSHOT_INVALID')
    return rows


def enabled(connection, current):
    if (context.slot() != 1 or current['baseline_complete'] or not current['capture_enabled']
            or current['state'] == 'SUSPENDED' or scopes.configuration(connection)['kind'] != 'ALL'):
        return False
    from app import executive_export_policy as policy
    if not inspect(connection).has_table(policy.settings.name):
        return False
    if connection.scalar(select(policy.settings.c.automatic_summaries).where(policy.settings.c.id == 1)) is not True:
        return False
    # Never silently substitute a full source scan on an old/broken schema.
    # This checks only index metadata; no DDL or inventory validation here.
    return any(index['column_names'][:3] == ['source_id', 'object_key', 'id']
               for index in inspect(connection).get_indexes('objects'))


def _source(connection, source_id, *, lock=False):
    # Only work admission may skip a busy row; it is never completeness proof.
    suffix = ' FOR SHARE SKIP LOCKED' if lock and connection.dialect.name == 'postgresql' else ''
    return connection.execute(text('SELECT * FROM sources WHERE id=:id'+suffix), {'id': source_id}).mappings().first()


def _unfinished(connection, current, excluded=()):
    # Equal circular admission, independent of discovery counts/bytes and Root
    # versions. Reuse the existing durable pointer without resetting coverage.
    base = ('SELECT s.id FROM sources s LEFT JOIN console_read_scope_cursors c '
        'ON c.tenant_id=:tenant AND c.entity_type=:kind AND c.owner_id=s.id '
        'LEFT JOIN console_inventory_heads h ON h.tenant_id=:tenant AND h.source_id=s.id '
        "WHERE s.status='DISCOVERED' AND s.discovery_completed_at IS NOT NULL "
        'AND (c.owner_id IS NULL OR c.done=false) AND coalesce(h.paused,false)=false ')
    args = {'tenant': current['tenant_id'], 'kind': KIND}
    if excluded:
        base += 'AND s.id NOT IN ('+','.join(':skip'+str(i) for i in range(len(excluded)))+') '
        args.update({'skip'+str(i):identity for i,identity in enumerate(excluded)})
    after = connection.scalar(select(scopes.cursors.c.cursor_id).where(*_key(current, 0, SCAN_ROTATION))) or 0
    identity = connection.scalar(text(base+'AND s.id>:after ORDER BY s.id LIMIT 1'), dict(args, after=after))
    if identity is None:
        identity = connection.scalar(text(base+'ORDER BY s.id LIMIT 1'), args)
    if identity is not None:
        _rotation(connection, current, SCAN_ROTATION, identity)
    return identity


def _rotation(connection, current, kind, identity):
    from app import console_read_models as rm
    rm._upsert(connection, scopes.cursors, dict(tenant_id=current['tenant_id'], entity_type=kind, owner_id=0,
        cursor_key='{}', cursor_id=identity, done=False), ('tenant_id', 'entity_type', 'owner_id'), ('cursor_id',))


def preparation_turn(connection,current):
    """A time opportunity, not just an entity reservation after a costly flush."""
    previous = connection.scalar(select(scopes.cursors.c.cursor_id).where(*_key(current,0,PHASE_ROTATION))) or 0
    phase = previous % 4
    _rotation(connection,current,PHASE_ROTATION,(phase+1) % 4)
    return phase


def _completed_turn(connection, current, excluded=()):
    """Rotate sources with real captured work, not empty already-ready sources."""
    from app import console_read_models as rm
    c = scopes.cursors
    after = connection.scalar(select(c.c.cursor_id).where(*_key(current, 0, ROTATION))) or 0
    base = select(c.c.owner_id).where(c.c.tenant_id == current['tenant_id'], c.c.entity_type == KIND, c.c.done.is_(True))
    base=base.where(text("EXISTS (SELECT 1 FROM sources eligible_source "
        "WHERE eligible_source.id=console_read_scope_cursors.owner_id "
        "AND eligible_source.status='DISCOVERED' AND eligible_source.discovery_completed_at IS NOT NULL)"))
    paused = exists(select(inventory.heads.c.source_id).where(
        inventory.heads.c.tenant_id == current['tenant_id'], inventory.heads.c.source_id == c.c.owner_id,
        inventory.heads.c.paused.is_(True)))
    base = base.where(~paused)
    # Enumerate a small catalog page first. Correlating inbox EXISTS probes to
    # the catalog causes PostgreSQL to repeatedly scan the giant capture inbox
    # for idle sources; on production this hits statement_timeout before Root
    # can advance even an unrelated initial scan. Direct point probes keep the
    # source identity constant in each query and use the existing indexes.
    change = rm.changes.c
    owners = rm.capture_namespace.input_tenants(current)
    if excluded:
        base = base.where(c.c.owner_id.not_in(excluded))
    candidates = list(connection.scalars(base.where(c.c.owner_id > after)
        .order_by(c.c.owner_id).limit(COMPLETED_SOURCE_PROBES)))
    if len(candidates) < COMPLETED_SOURCE_PROBES and after:
        candidates.extend(connection.scalars(base.where(c.c.owner_id <= after)
            .order_by(c.c.owner_id).limit(COMPLETED_SOURCE_PROBES-len(candidates))))
    for identity in candidates:
        for owner in owners:
            for predicate in (change.source_id == identity, change.previous_source_id == identity,
                    and_(change.entity_type == 'sources', change.entity_id == identity)):
                if connection.scalar(select(change.entity_id).where(
                        change.tenant_id == owner, predicate).limit(1)) is not None:
                    # Bootstrap keys can coalesce later real changes; include them.
                    _rotation(connection, current, ROTATION, identity)
                    return identity
    if candidates:
        _rotation(connection, current, ROTATION, candidates[-1])
    return None


def _input_lock_query(connection, owner, identities):
    """Exact, bounded point locks in one round trip; never a replenished scan."""
    from app import console_read_models as rm
    table = rm.changes
    if connection.dialect.name == 'postgresql':
        from sqlalchemy import BigInteger, String, column, true, values
        keys = values(column('kind', String), column('identity', BigInteger),
            name='input_candidates').data(sorted(identities))
        # A plain IN list can become a sequential scan of a busy inbox. The
        # correlated locking subquery retains a PK point seek per admitted key
        # inside ONE database round trip, including under generic plans.
        locked = select(table).where(table.c.tenant_id == owner,
            table.c.entity_type == keys.c.kind, table.c.entity_id == keys.c.identity)
        locked = locked.with_for_update(skip_locked=True).correlate(keys).lateral('locked_input')
        return select(*locked.c).select_from(keys.join(locked, true()))
    return select(table).where(table.c.tenant_id == owner,
        rm.entity_predicate(table, identities)).order_by(table.c.entity_type, table.c.entity_id)


def _inputs(connection, current, source, limit):
    """Fixed index-prefix pages, including metadata with no source_id in old bootstrap rows."""
    from app import console_read_models as rm
    table = rm.changes
    predicates = [table.c.source_id == source['id'], table.c.previous_source_id == source['id'],
        and_(table.c.entity_type == 'sources', table.c.entity_id == source['id'])]
    if source.get('migration_project_id') is not None:
        predicates.append(and_(table.c.entity_type == 'migration_projects', table.c.entity_id == source['migration_project_id']))
    if source.get('aws_connection_id') is not None:
        predicates.append(and_(table.c.entity_type == 'aws_connections', table.c.entity_id == source['aws_connection_id']))
    rows, seen, spent = [], set(), 0
    for owner in rm.capture_namespace.input_tenants(current):
        for predicate in predicates:
            if spent >= limit:
                return rows, spent-len(rows)
            # There is no source/type/id ordering index on this inbox. Sorting
            # a source's entire backlog would defeat LIMIT. Bound candidates
            # FIRST, then lock exact PKs, never walk an unbounded locked prefix.
            query = select(table).where(table.c.tenant_id == owner, predicate).limit(limit-spent)
            candidates = []
            for row in connection.execute(query).mappings():
                key = row['tenant_id'], row['entity_type'], row['entity_id']
                if key not in seen:
                    seen.add(key); spent += 1
                    candidates.append(key)
            if candidates:
                # Lock only the already bounded candidate keys in one query,
                # not one round trip per changed object. SKIP LOCKED must not
                # replenish this page by walking the source's remaining inbox.
                locked = _input_lock_query(connection, owner,
                    [(kind, identity) for _, kind, identity in candidates])
                if connection.dialect.name == 'postgresql':
                    from app import console_preparation_timing as timing
                    candidate = timing.capture_lock_candidate()
                actual = {(row['tenant_id'], row['entity_type'], row['entity_id']):row
                    for row in connection.execute(locked).mappings()}
                if connection.dialect.name == 'postgresql':
                    timing.capture_lock_acquired(candidate, len(actual))
                # Preserve the admitted candidate order and charge missing or
                # locked rows as overhead, exactly as the per-key path did.
                rows.extend(actual[key] for key in candidates if key in actual)
    return rows, spent-len(rows)


def page(connection, current, limit):
    """Offer a bounded page; advance its cursor only after Root actually applies it."""
    empty = dict(work=[], selected=[], source=None, rows=[], eof=False, overhead=0)
    if limit <= 0 or not enabled(connection, current):
        return empty
    # Reserve alternating opportunities for delivery deltas without depending
    # on unrelated global version increments. An empty delta lane donates its
    # slot to initial scans; failed/skipped work never resets an object cursor.
    lane = connection.scalar(select(scopes.cursors.c.cursor_id).where(*_key(current,0,LANE_ROTATION))) or 0
    changes_turn = lane == 0
    _rotation(connection,current,LANE_ROTATION,1 if changes_turn else 0)
    skipped = []
    source = None
    for _ in range(inventory.MAX_SOURCE_PROBES):
        source_id = _completed_turn(connection, current, skipped) if changes_turn else None
        if source_id is None:
            source_id = _unfinished(connection, current, skipped)
        if source_id is None and not changes_turn:
            source_id = _completed_turn(connection,current,skipped)
        if source_id is None:
            break
        skipped.append(source_id)
        candidate = _source(connection, source_id, lock=True)
        paused = connection.scalar(select(inventory.heads.c.paused).where(
            inventory.heads.c.tenant_id==current['tenant_id'],inventory.heads.c.source_id==source_id))
        if candidate and inventory.completion(candidate) and not paused:
            source = candidate
            break
        _skipped(connection, current, source_id,
            'SOURCE_LOCKED_OR_REMOVED' if candidate is None else 'SOURCE_PAUSED' if paused else 'DISCOVERY_CHANGED')
    if source is None:
        return empty
    cursor = connection.execute(select(scopes.cursors).where(*_key(current, source_id))).mappings().first()
    if not _matches(current, cursor, source):
        data = dict(generation=current['generation'], token=inventory.completion(source), key=None)
        from app import console_read_models as rm
        rm._upsert(connection, scopes.cursors, dict(tenant_id=current['tenant_id'], entity_type=KIND,
            owner_id=source_id, cursor_key=json.dumps(data), cursor_id=0, done=False),
            ('tenant_id', 'entity_type', 'owner_id'), ('cursor_key', 'cursor_id', 'done'))
        cursor = dict(cursor_key=json.dumps(data), cursor_id=0, done=False)
    if cursor['done']:
        started = _turn(connection,current,source,'CHANGES')
        selected, overhead = _inputs(connection, current, source, limit)
        return dict(empty, work=selected, selected=selected, overhead=overhead,
            metric_source=source, started=started, limit=limit)
    started = _turn(connection,current,source,'ENUMERATION')
    data = _decode(cursor)
    after = '' if data['key'] is None else ' AND (object_key,id)>(:key,:id)'
    rows = list(connection.execute(text('SELECT id,object_key,is_current_revision FROM objects WHERE source_id=:source'+after+
        ' ORDER BY object_key,id LIMIT :limit'), dict(source=source_id, key=data['key'], id=cursor['cursor_id'], limit=limit)).mappings())
    # EOF itself is a paid Root entity (also publishes a genuinely empty source).
    work = [dict(entity_type='objects', entity_id=row['id']) for row in rows] or [dict(entity_type='sources', entity_id=source_id)]
    return dict(empty, work=work, source=source, rows=rows, eof=len(rows) < limit,
        start=(data['key'],cursor['cursor_id']), started=started, limit=limit)


def _skipped(connection, current, source_id, reason):
    """Bounded admission evidence, never a progress/coverage heartbeat."""
    from app import console_read_models as rm
    row = connection.execute(select(scopes.cursors).where(*_key(current,source_id,ADMISSION))).mappings().first()
    try:
        data = json.loads(row['cursor_key']) if row else {}
        if not isinstance(data,dict) or data.get('generation') != current['generation']:
            data = {}
    except (ValueError,TypeError,RecursionError):
        data = {}
    skips=data.get('skips',{})
    counts = {key:value for key,value in (skips.items() if isinstance(skips,dict) else ())
        if key in {'SOURCE_LOCKED_OR_REMOVED','SOURCE_PAUSED','DISCOVERY_CHANGED'} and type(value) is int and value>=0}
    counts[reason] = counts.get(reason,0)+1
    rm._upsert(connection,scopes.cursors,dict(tenant_id=current['tenant_id'],entity_type=ADMISSION,
        owner_id=source_id,cursor_id=0,done=False,cursor_key=json.dumps(dict(
            generation=current['generation'],skips=counts,last_reason=reason,last_skipped_at=_clock()))),
        ('tenant_id','entity_type','owner_id'),('cursor_key',))


def admission_diagnostics(current, row):
    try:
        data=json.loads(row['cursor_key'])
        if data['generation'] != current['generation']:
            return None
        allowed={'SOURCE_LOCKED_OR_REMOVED','SOURCE_PAUSED','DISCOVERY_CHANGED'}
        counts={k:v for k,v in data['skips'].items() if k in allowed and type(v) is int and v>=0}
        stamp=_progress_clock(current,row,field='last_skipped_at')
        return dict(skips=counts,last_reason=data['last_reason'] if data['last_reason'] in allowed else None,
            last_skipped_at=stamp)
    except (KeyError,ValueError,TypeError,AttributeError,RecursionError):
        return None


def acknowledge(connection, current, page, consumed):
    counted = _acknowledge(connection, current, page, consumed)
    source = page.get('source') or page.get('metric_source')
    if source and page.get('started') is not None:
        if page.get('metric_source'):
            selected = {(r['entity_type'], r['entity_id']) for r in page['selected']}
            counted = sum(kind == 'objects' for kind, identity in consumed if (kind, identity) in selected)
        _finish_turn(connection, current, source, page['started'], counted or 0, page['limit'])


def _acknowledge(connection, current, page, consumed):
    if page['source'] is None:
        return
    applied = set(consumed)
    rows = page['rows']
    prefix = []
    for row in rows:
        if ('objects', row['id']) not in applied:
            break
        prefix.append(row)
    if not prefix and (rows or ('sources', page['source']['id']) not in applied):
        return
    previous = connection.execute(select(scopes.cursors).where(*_key(current,page['source']['id']))).mappings().first()
    previous_data = _decode(previous) if previous else None
    if 'start' in page and (not previous_data or page['start']!=(previous_data['key'],previous['cursor_id'])):
        return  # A retried/stale page cannot advance or regress the checkpoint.
    if not rows and previous and previous['done'] and page['eof']:
        return  # Repeated EOF is not new progress/heartbeat evidence.
    start = (previous_data['key'],previous['cursor_id']) if previous_data and previous_data['key'] is not None else None
    # Count the committed contiguous prefix, not the object IDs, queued work or
    # merely attempted page size. Repeated acknowledgement cannot double count.
    fresh=prefix
    for index,row in enumerate(prefix):
        if (row['object_key'],row['id'])==start:
            fresh=prefix[index+1:]
            break
    if prefix and not fresh:
        return
    counted = sum(int(bool(row.get('is_current_revision',True))) for row in fresh)
    telemetry = dict(delta=counted,previous=previous['cursor_id'] if previous else 0,
        from_start=bool(previous_data and previous_data['key'] is None and previous['cursor_id']==0))
    if not rows:
        connection.execute(update(scopes.cursors).where(*_key(current, page['source']['id'])).values(done=page['eof']))
        _progress(connection, current, page['source']['id'], enumeration=telemetry)
        return counted  # EOF preserves the last applied key, including across restarts.
    values = dict(generation=current['generation'], token=inventory.completion(page['source']),
        key=prefix[-1]['object_key'] if prefix else None)
    connection.execute(update(scopes.cursors).where(*_key(current, page['source']['id'])).values(
        cursor_key=json.dumps(values), cursor_id=prefix[-1]['id'] if prefix else 0,
        done=page['eof'] and len(prefix) == len(rows)))
    _progress(connection, current, page['source']['id'], enumeration=telemetry)
    return counted


def _clock():
    from app import console_read_models as rm
    return rm.now().isoformat()


def _turn(connection,current,source,phase):
    """Admission clock, separate from proof that applied work made progress."""
    from app import console_read_models as rm
    previous = connection.execute(select(scopes.cursors).where(*_key(current,source['id'],TURN))).mappings().first()
    token = inventory.completion(source)
    prior = _progress_data(current,previous,token)
    metrics = prior.get('performance', {})
    if not metrics:
        try:
            old = json.loads(previous['cursor_key']) if previous else {}
            if not isinstance(old,dict):
                old = {}
        except (ValueError,TypeError,RecursionError):
            old = {}
        old_metrics = old.get('performance') or {}
        # Count real checkpoint invalidations, not controller/container restarts.
        restarted = bool(previous and (old.get('generation') != current['generation'] or old.get('token') != token))
        metrics = dict(measured_since=_clock(), restarts=int(old_metrics.get('restarts',0))+int(restarted), phases={})
    stamp = _clock()
    from datetime import datetime
    finished = prior.get('finished_at')
    wait = max(0., (datetime.fromisoformat(stamp)-datetime.fromisoformat(finished)).total_seconds()) if finished else 0.
    rm._upsert(connection,scopes.cursors,dict(tenant_id=current['tenant_id'],entity_type=TURN,
        owner_id=source['id'],cursor_id=0,done=False,cursor_key=json.dumps(dict(
            generation=current['generation'],token=token,turn_at=stamp,phase=phase,
            finished_at=finished, wait_seconds=wait, performance=metrics, open=True))),
        ('tenant_id','entity_type','owner_id'),('cursor_key',))
    return time.monotonic()


def _finish_turn(connection,current,source,started,objects,limit):
    """Metrics commit/rollback with the exact checkpoint; no attempted work counts."""
    row = connection.execute(select(scopes.cursors).where(*_key(current,source['id'],TURN))).mappings().one()
    data = _progress_data(current,row,inventory.completion(source))
    if not data.get('open'):
        return  # Repeated acknowledgement is not another turn or more work.
    data['open'] = False
    metrics = data['performance']
    phase = metrics['phases'].setdefault(data['phase'],dict(objects=0,work_seconds=0.,wait_seconds=0.,turns=0))
    elapsed = max(0.,time.monotonic()-started)
    phase.update(objects=phase['objects']+objects,work_seconds=phase['work_seconds']+elapsed,
        wait_seconds=phase['wait_seconds']+data['wait_seconds'],turns=phase['turns']+1,
        last_objects=objects,last_work_seconds=elapsed,last_batch_limit=limit)
    data['finished_at'] = _clock()
    connection.execute(update(scopes.cursors).where(*_key(current,source['id'],TURN)).values(cursor_key=json.dumps(data)))


def performance(current,turn,token):
    """Allowlisted small metadata only. Rates exclude time waiting for a turn."""
    data = _progress_data(current,turn,token)
    metrics = data.get('performance')
    metrics = metrics if isinstance(metrics,dict) else {}
    phases = metrics.get('phases')
    phases = phases if isinstance(phases,dict) else {}
    result = {}
    fields = ('objects','work_seconds','wait_seconds','turns','last_objects','last_work_seconds','last_batch_limit')
    for name in ('ENUMERATION','PUBLICATION','CHANGES'):
        item = phases.get(name)
        if (not isinstance(item,dict) or any(type(item.get(k)) not in (int,float)
                or not math.isfinite(item[k]) or item[k]<0 for k in fields)):
            continue
        result[name] = {k:round(item[k],6) for k in fields}
        result[name]['objects_per_second'] = round(item['objects']/item['work_seconds'],3) if item['work_seconds']>0 else None
        elapsed=item['work_seconds']+item['wait_seconds']
        result[name]['objects_per_wall_second'] = round(item['objects']/elapsed,3) if elapsed>0 else None
    finished = _progress_clock(current,turn,token,field='finished_at')
    restarts = metrics.get('restarts')
    return dict(scope='LOCAL_PREPARATION_LANE',phases=result,measured_since=metrics.get('measured_since') if result else None,
        preparation_restarts=restarts if type(restarts) is int and restarts>=0 else None,
        last_finished_at=finished)


def _progress(connection, current, source_id, *, enumeration=None):
    """Only admitted, committed work advances this timestamp, never a read/probe."""
    row = connection.execute(select(scopes.cursors).where(*_key(current, source_id))).mappings().first()
    data = _decode(row) if row else None
    if data and data['generation'] == current['generation']:
        from app import console_read_models as rm
        previous=connection.execute(select(scopes.cursors).where(*_key(current,source_id,PROGRESS))).mappings().first()
        prior=_progress_data(current,previous,data['token'])
        counter=prior.get('enumeration')
        valid=(isinstance(counter,dict) and type(counter.get('objects')) is int and counter['objects']>=0
            and type(counter.get('from_start')) is bool)
        if enumeration is not None:
            continuous=bool(valid and previous['cursor_id']==enumeration['previous'])
            counter=dict(objects=(counter['objects'] if continuous else 0)+enumeration['delta'],
                from_start=counter['from_start'] if continuous else enumeration['from_start'])
        elif not valid:
            counter=None
        # Separate telemetry from the coverage cursor protocol: a rollback to
        # the previous release still reads/resumes exactly the same checkpoint.
        rm._upsert(connection, scopes.cursors, dict(tenant_id=current['tenant_id'], entity_type=PROGRESS,
            owner_id=source_id, cursor_key=json.dumps(dict(generation=data['generation'],token=data['token'],
                progress_at=_clock(),enumeration=counter)),cursor_id=row['cursor_id'],done=row['done']),
            ('tenant_id','entity_type','owner_id'),('cursor_key','cursor_id','done'))


def _progress_clock(current, row, token=None, *, field='progress_at'):
    from datetime import datetime
    try:
        data=json.loads(row['cursor_key'])
        value=data[field]
        if data['generation']!=current['generation'] or token is not None and data['token']!=token:
            return None
        if not isinstance(value,str) or len(value)>40 or datetime.fromisoformat(value).tzinfo is None:
            return None
        return value
    except (KeyError,ValueError,TypeError):
        return None


def _progress_data(current,row,token):
    try:
        data=json.loads(row['cursor_key'])
        return data if data['generation']==current['generation'] and data['token']==token else {}
    except (KeyError,ValueError,TypeError,RecursionError):
        return {}


def cached_total(source):
    if not inventory.completion(source):
        return None
    total=source.get('discovery_inventory_objects')
    if type(total) is int and total>=0:
        return total
    # Only the first discovery's inserted checkpoint is an inventory total.
    if int(source.get('discovery_generation') or 0)<=1 and inventory.completion(source):
        count=source.get('discovery_objects_inserted')
        if type(count) is int and count>0:
            return count
        if source.get('discovery_size_bytes')==0:
            return 0
    return None


def publication_counts(connection,current,heads):
    """Frozen aggregate metadata only; never count members/live/original rows."""
    ids=[head['building_generation'] for head in heads.values() if head['building_generation']]
    if not ids:
        return {}
    g=inventory.generations.c
    result={}
    for row in connection.execute(select(g.generation,g.source_id,g.token,
            func.substr(g.summary_json,1,8193).label('summary')).where(
            g.tenant_id==current['tenant_id'],g.generation.in_(ids),g.state=='BUILDING').limit(MAX_SOURCES)).mappings():
        try:
            if len(row['summary'])>8192:
                continue
            count=json.loads(row['summary'])['totals']['objects']
            if type(count) is int and count>=0:
                result[row['generation']]=dict(objects=count,token=row['token'],source_id=row['source_id'])
        except (ValueError,KeyError,TypeError,RecursionError):
            pass
    return result


def preparation(current, source, head, cursor, progress=None, turn=None, publication=None):
    """Safe, stable checkpoint metadata; IDs are not counts or percentages."""
    matched = cursor and _matches(current, cursor, source)
    if current['state'] == 'SUSPENDED' or head and head['paused']:
        phase, message = 'PAUSED', 'Preparação pausada.'
    elif not current['baseline_complete'] and (not matched or not cursor['done']):
        phase = 'ENUMERATING' if matched else 'WAITING_ENUMERATION'
        message = 'Lendo inventário em lotes.' if matched else 'Aguardando turno de leitura inicial.'
    elif head and head['building_generation']:
        phase, message = 'BUILDING_INVENTORY', 'Publicando inventário em lotes.'
    else:
        phase, message = 'WAITING_PUBLICATION', 'Aguardando aplicação das alterações e publicação.'
    total=cached_total(source)
    data=_progress_data(current,progress,inventory.completion(source))
    counter=data.get('enumeration')
    count=None; lower=False; scope=None; percentage=None
    done=bool(matched and cursor['done'])
    if (matched and progress and progress['cursor_id']==cursor['cursor_id'] and isinstance(counter,dict)
            and type(counter.get('objects')) is int and counter['objects']>=0):
        count=counter['objects'];lower=counter.get('from_start') is not True;scope='ENUMERATION'
    if not matched and phase=='WAITING_ENUMERATION':
        count=0;scope='ENUMERATION'
    if done:
        scope='ENUMERATION';percentage=100.;lower=False
        if total is not None:
            count=total
        elif not isinstance(counter,dict) or counter.get('from_start') is not True:
            count=None
    if head and head.get('building_generation') and (done or current['baseline_complete']):
        scope='PUBLICATION';count=None;percentage=None;lower=False
        if (publication and publication.get('token')==inventory.completion(source)
                and publication.get('source_id')==source['id']
                and type(publication.get('objects')) is int and publication['objects']>=0):
            count=publication['objects']
    if percentage is None and count is not None and total is not None and total>0 and count<=total:
        percentage=min(99.99,(count*10000//total)/100 if lower else round(count*100/total,4))
    return dict(phase=phase, message=message, checkpoint_id=cursor['cursor_id'] if matched else None,
        processed_objects=count,total_objects=total,processed_percentage=percentage,
        percentage_lower_bound=lower,progress_scope=scope,
        enumerated=bool(matched and cursor['done']), last_progress_at=_progress_clock(current,progress,inventory.completion(source)),
        performance=performance(current,turn,inventory.completion(source)),
        last_turn_at=_progress_clock(current,turn,inventory.completion(source),field='turn_at'))


def covered(connection, current, source):
    row = connection.execute(select(scopes.cursors).where(*_key(current, source['id']))).mappings().first()
    return bool(row and row['done'] and _matches(current, row, source))


def advance_inventory(connection, current, limit):
    """Reuse the same frozen inventory generations, only for proven sources."""
    from app import console_read_models as rm
    if limit<=0:
        return dict(processed=0,touched=set())
    if not rm.transfer_evidence.ready(connection, current):
        # This imports only the old per-source maxima catalog, not objects.
        # Publish the initial source point after its retained timestamp exists.
        return dict(processed=0, touched=set())
    c, h = scopes.cursors.c, inventory.heads.c
    query = select(c.owner_id).join(inventory.heads,
        and_(h.tenant_id == c.tenant_id, h.source_id == c.owner_id)).where(
        c.tenant_id == current['tenant_id'], c.entity_type == KIND, c.done.is_(True), h.paused.is_(False),
        or_(h.building_generation.is_not(None), and_(h.complete.is_(True), or_(
            h.active_token.is_(None), h.active_token != h.requested_token, h.rebuild_requested.is_(True)))))
    after=connection.scalar(select(c.cursor_id).where(*_key(current,0,PUBLICATION_ROTATION))) or 0
    candidates=list(connection.scalars(query.where(c.owner_id>after).order_by(c.owner_id).limit(inventory.MAX_SOURCE_PROBES)))
    if len(candidates)<inventory.MAX_SOURCE_PROBES:
        candidates.extend(connection.scalars(query.where(c.owner_id<=after).order_by(c.owner_id)
            .limit(inventory.MAX_SOURCE_PROBES-len(candidates))))
    for candidate in candidates:
        _rotation(connection,current,PUBLICATION_ROTATION,candidate)
        source = _source(connection, candidate, lock=True)
        if source is None:
            # A locked row is not a deleted source or an invalid checkpoint.
            # Rotate this bounded prefix so >8 busy sources cannot starve a
            # ready source behind them. Only scheduling metadata changes.
            connection.execute(update(inventory.heads).where(h.tenant_id == current['tenant_id'],
                h.source_id == candidate).values(checked_at=rm.now()))
            continue
        if not covered(connection, current, source):
            connection.execute(update(scopes.cursors).where(*_key(current, candidate)).values(done=False))
            return dict(processed=1, touched={candidate})
        started = _turn(connection,current,source,'PUBLICATION')
        advanced = inventory.advance(connection, current['tenant_id'], limit, source_id=candidate,
            covered_bootstrap=True)
        _finish_turn(connection,current,source,started,advanced.get('copied_objects',0),limit)
        if advanced['processed']:
            _progress(connection, current, candidate)
            return advanced
    return dict(processed=0, touched=set())


def pending(connection, current, source_id, *, before=None):
    """Coverage makes only UNKNOWN-OWNER BOOTSTRAP objects irrelevant locally.

    Real/late/moved changes are never waived. Prefix seeks use existing indexes.
    """
    return _pending_sources(connection, current, [source_id], before=before)


def _pending_sources(connection, current, ids, *, before=None):
    from app import console_read_models as rm
    table = rm.changes
    for owner in rm.capture_namespace.input_tenants(current):
        base = select(table.c.entity_id).where(table.c.tenant_id == owner)
        if before is not None:
            base = base.where(table.c.queued_at <= before)
        for predicate in (table.c.source_id.in_(ids), table.c.previous_source_id.in_(ids),
                and_(table.c.entity_type == 'sources', table.c.entity_id.in_(ids)),
                and_(table.c.entity_type == 'objects', table.c.source_id.is_(None), table.c.bootstrap.is_(False))):
            if connection.execute(base.where(predicate).limit(1)).first() is not None:
                return True
    # Opt-in raw capture is an independent input protocol, not proof of native
    # inbox emptiness. Its own source/settings fence must also be clear.
    from app import console_source_raw_epochs as raw
    if connection.dialect.name == 'postgresql' and raw.requested(connection):
        if not raw.ready(connection) or connection.execute(select(raw.changes.c.source_id).where(
                raw.changes.c.source_id.in_([0, *ids])).limit(1)).first() is not None:
            return True
    return False


def project_complete(connection, current, project_id, payload):
    """Small read-only membership/token checks. Never read original objects."""
    sources = list(connection.execute(text('SELECT id,status,discovery_generation,discovery_completed_at,discovery_requested_at '
        'FROM sources WHERE migration_project_id=:id '
        'ORDER BY id LIMIT 5001'), dict(id=project_id)).mappings())
    if len(sources) > MAX_SOURCES:
        return False
    rows = _project_rows(payload)
    if {s['id'] for s in sources} != {r.get('source_id') for r in rows}:
        return False
    by_id = {r['source_id']: r for r in rows}
    ids = list(by_id)
    cursors = {row['owner_id']: row for row in connection.execute(select(scopes.cursors).where(
        scopes.cursors.c.tenant_id == current['tenant_id'], scopes.cursors.c.entity_type == KIND,
        scopes.cursors.c.owner_id.in_(ids))).mappings()} if ids else {}
    heads = {row['source_id']: row for row in connection.execute(select(inventory.heads).where(
        inventory.heads.c.tenant_id == current['tenant_id'], inventory.heads.c.source_id.in_(ids))).mappings()} if ids else {}
    for source in sources:
        row = by_id[source['id']]
        cursor = cursors.get(source['id'])
        if not cursor or not cursor['done'] or not _matches(current, cursor, source):
            return False
        head = heads.get(source['id'])
        if (not head or head['active_token'] != inventory.completion(source)
                or head['active_generation'] != row.get('inventory_generation')
                or head['paused'] or head['building_generation'] or head['rebuild_requested']
                or row.get('inventory_status') != 'COMPLETE'
                or (row.get('partial_inventory') or {}).get('awaiting_publication')):
            return False
    return True


def project_pending(connection, current, project_id, payload, *, before=None):
    from app import console_read_models as rm
    table = rm.changes
    rows = _project_rows(payload)
    if not rm.transfer_evidence.ready(connection, current):
        return True
    # The minimal legacy adapters have no account link. This small catalog
    # probe never hydrates source error/history/settings fields in HTTP.
    # Public v2 has the production schema contract already; no catalog
    # reflection/SQLite PRAGMA per refresh. Only legacy private adapters may
    # lack this optional account field.
    account = 'aws_connection_id'
    if not payload.get('coverage'):
        columns = {column['name'] for column in inspect(connection).get_columns('sources')}
        account = 'aws_connection_id' if 'aws_connection_id' in columns else 'NULL AS aws_connection_id'
    members = list(connection.execute(text('SELECT id,'+account+' FROM sources '
        'WHERE migration_project_id=:id ORDER BY id LIMIT 5001'), {'id': project_id}))
    if {r.id for r in members} != {r['source_id'] for r in rows} or len(members) > MAX_SOURCES:
        return True
    ids = {row['source_id'] for row in rows if not payload.get('coverage')
        or row['summary']['state'] == 'AVAILABLE'}
    accounts = {r.aws_connection_id for r in members if r.id in ids and r.aws_connection_id is not None}
    for owner in rm.capture_namespace.input_tenants(current):
        base = select(table.c.entity_id).where(table.c.tenant_id == owner)
        if before is not None:
            base = base.where(table.c.queued_at <= before)
        predicates = [and_(table.c.entity_type == 'migration_projects', table.c.entity_id == project_id)]
        if accounts:
            predicates.append(and_(table.c.entity_type == 'aws_connections', table.c.entity_id.in_(accounts)))
        # The retained maxima import above and this source's captured receipts
        # are authoritative. Unrelated global receipt enumeration is NOT a
        # project dependency (a busy foreign source may keep it nonempty).
        if any(connection.execute(base.where(p).limit(1)).first() is not None for p in predicates):
            return True
    return _pending_sources(connection, current, ids, before=before)


def preparation_status(connection, current, project_id, *, automatic=True):
    """Bounded catalog-only explanation, even before a project point exists.

    No raw error/history fields, original objects, inventory counts, writes or
    reader promotion. Unknown sources remain blockers, never invented zeros.
    """
    rows = list(connection.execute(text('SELECT id,name,status,discovery_completed_at '
        'FROM sources WHERE migration_project_id=:id ORDER BY id LIMIT 5001'), {'id': project_id}).mappings())
    blockers = []
    failed = 0
    for row in rows[:MAX_SOURCES]:
        if row['status'] != 'DISCOVERED' or row['discovery_completed_at'] is None:
            failed += int(row['status'] == 'DISCOVERY_FAILED')
            blockers.append(dict(source_id=row['id'], source_name=row['name'][:200],
                status=row['status'], reason_code='DISCOVERY_FAILED' if row['status']=='DISCOVERY_FAILED'
                else 'DISCOVERY_NOT_COMPLETE'))
    reasons = []
    failures = int(current.get('consecutive_failures') or 0)
    if failures:
        reasons.append('CONSOLIDATION_ERROR')
    if failed:
        reasons.append('DISCOVERY_FAILED')
    if len(blockers) > failed:
        reasons.append('DISCOVERY_NOT_COMPLETE')
    if len(rows) > MAX_SOURCES:
        reasons.append('EXECUTIVE_EXPORT_SOURCE_LIMIT')
    if not automatic or current['state'] == 'SUSPENDED':
        state = 'PAUSED'
        message = 'A preparação do resumo está pausada. Revise a configuração administrativa.'
    elif failures:
        state = 'ERROR'
        message = ('O consolidador registrou falhas; ainda não há um resumo atualizado disponível. '
            'A tela continuará verificando, mas isso não comprova avanço da preparação.')
    elif len(rows) > MAX_SOURCES:
        state = 'BLOCKED'
        message = 'O limite de sources por resumo foi excedido; necessária revisão administrativa.'
    else:
        state = 'PREPARING'
        message = ('O primeiro resumo está sendo preparado em segundo plano, em lotes com checkpoints. '
            'Sources com impedimentos serão identificadas individualmente, sem bloquear as demais. '
            'A tela acompanhará automaticamente; reabrir não reinicia a preparação.')
    if blockers:
        message += (f' {len(blockers)} source(s) sem inventário completo, sendo {failed} com falha de discovery. '
            'Revise as sources indicadas; inventário desconhecido não será tratado como zero.')
    safe_errors = {'OperationalError', 'DBAPIError', 'IntegrityError', 'DataError', 'ProgrammingError',
        'LOCK_NOT_AVAILABLE', 'STATEMENT_CANCELED', 'DEADLOCK_DETECTED', 'SERIALIZATION_FAILURE'}
    return dict(state=state, message=message, reason_codes=reasons,
        preparation=dict(blocked_sources=blockers[:20], blocked_count=len(blockers),
            more=len(blockers)>20, failed_discoveries=failed, source_limit_exceeded=len(rows)>MAX_SOURCES,
            consecutive_failures=failures,
            last_error_code=(current.get('last_error_code') if current.get('last_error_code') in safe_errors
                else 'CONSOLIDATION_ERROR') if failures else None,
            last_error_at=current.get('last_error_at') if failures else None))


def diagnostics(connection, current):
    c, h = scopes.cursors.c, inventory.heads.c
    rows = list(connection.execute(select(c.owner_id.label('source_id'), c.done.label('enumerated'),
        c.cursor_id.label('last_applied_object_id'), h.active_generation, h.building_generation)
        .outerjoin(inventory.heads, and_(h.tenant_id == c.tenant_id, h.source_id == c.owner_id))
        .where(c.tenant_id == current['tenant_id'], c.entity_type == KIND).order_by(c.owner_id).limit(21)).mappings())
    telemetry=list(connection.execute(select(scopes.cursors).where(
        c.tenant_id==current['tenant_id'],c.entity_type.in_((PROGRESS,TURN)),
        c.owner_id.in_([r['source_id'] for r in rows[:20]]))).mappings())
    clocks={row['owner_id']:row for row in telemetry if row['entity_type']==PROGRESS}
    turns={row['owner_id']:row for row in telemetry if row['entity_type']==TURN}
    sources = []
    for row in rows[:20]:
        item = dict(row)
        item['last_progress_at'] = _progress_clock(current,clocks.get(row['source_id']))
        item['last_turn_at'] = _progress_clock(current,turns.get(row['source_id']),field='turn_at')
        sources.append(item)
    return dict(protocol=1, global_baseline_complete=bool(current['baseline_complete']),
        sources=sources, more=len(rows) > 20)


def source_diagnostics(connection, current, *, limit=1000):
    """Catalog/checkpoint evidence only; never object keys, secrets or COUNTs.

    Two bundles can prove cursor advancement even when a source has not yet
    published. Existing checkpoints without a progress clock report null, not
    an invented timestamp. A heartbeat alone is never evidence of progress.
    """
    from app import console_read_models as rm
    if type(limit) is not int or not 1 <= limit <= MAX_SOURCES:
        raise ValueError('Invalid executive diagnostics limit')
    sources = list(connection.execute(text('SELECT id,substr(name,1,200) AS name,migration_project_id,status,'
        'discovery_inventory_objects,discovery_objects_inserted,discovery_size_bytes,'
        'discovery_generation,discovery_requested_at,discovery_completed_at FROM sources ORDER BY id LIMIT :cap'),
        dict(cap=limit+1)).mappings())
    ids = [s['id'] for s in sources[:limit]]
    h, c = inventory.heads.c, scopes.cursors.c
    heads = {r['source_id']:r for r in connection.execute(select(inventory.heads).where(
        h.tenant_id == current['tenant_id'], h.source_id.in_(ids))).mappings()} if ids else {}
    cursor_rows = list(connection.execute(select(scopes.cursors).where(
        c.tenant_id == current['tenant_id'], c.entity_type.in_((KIND,PROGRESS,TURN,ADMISSION)), c.owner_id.in_(ids))).mappings()) if ids else []
    cursors = {r['owner_id']:r for r in cursor_rows if r['entity_type']==KIND}
    clocks = {r['owner_id']:r for r in cursor_rows if r['entity_type']==PROGRESS}
    turns = {r['owner_id']:r for r in cursor_rows if r['entity_type']==TURN}
    admissions = {r['owner_id']:r for r in cursor_rows if r['entity_type']==ADMISSION}
    g = inventory.generations.c
    builds = [row['building_generation'] for row in heads.values() if row['building_generation']]
    checkpoints = dict(connection.execute(select(g.generation, g.cursor_id).where(
        g.tenant_id == current['tenant_id'], g.generation.in_(builds))).all()) if builds else {}
    s = rm.snapshots.c
    publications = dict(connection.execute(select(s.scope_id, s.computed_at).where(
        s.tenant_id == current['tenant_id'], s.scope_type == 'source', s.generation == current['generation'],
        s.scope_id.in_(ids))).all()) if ids else {}
    building_counts=publication_counts(connection,current,heads)
    rows = []
    for source in sources[:limit]:
        identity = source['id']
        head, cursor = heads.get(identity), cursors.get(identity)
        progress = preparation(current, source, head, cursor,clocks.get(identity),turns.get(identity),
            building_counts.get(head['building_generation']) if head else None)
        if source['status'] == 'DISCOVERY_FAILED':
            progress.update(phase='BLOCKED', message='Falha no discovery.')
        elif inventory.completion(source) is None:
            progress.update(phase='WAITING_DISCOVERY', message='Discovery ainda não concluído.')
        elif (current['state'] != 'SUSPENDED' and head and head['active_token'] == inventory.completion(source)
                and not head['building_generation'] and not head['rebuild_requested'] and not head['paused']):
            progress.update(phase='INVENTORY_PUBLISHED', message='Geração de inventário publicada; alterações são diferenciais.')
        from datetime import datetime
        finished = progress['performance']['last_finished_at']
        # Live wait belongs in diagnostics, not the stable UI snapshot identity.
        # A completed/idle source is not waiting for initial preparation.
        waiting = progress['phase'] in {'ENUMERATING','WAITING_ENUMERATION','BUILDING_INVENTORY','WAITING_PUBLICATION'}
        progress['performance']['current_wait_seconds'] = max(0.,(
            datetime.fromisoformat(_clock())-datetime.fromisoformat(finished)).total_seconds()) if finished and waiting else None
        rows.append(dict(source_id=identity, source_name=source['name'], project_id=source['migration_project_id'],
            admission=admission_diagnostics(current,admissions.get(identity)),
            **progress, active_generation=head['active_generation'] if head else None,
            building_generation=head['building_generation'] if head else None,
            inventory_checkpoint_id=checkpoints.get(head['building_generation']) if head else None,
            last_source_publication_at=publications.get(identity)))
    return dict(protocol=2, global_baseline_complete=bool(current['baseline_complete']),
        consolidation_state=current['state'], consolidation_version=current.get('version'),
        consolidator_updated_at=current.get('updated_at'), consecutive_failures=current.get('consecutive_failures',0),
        sources=rows, more=len(sources)>limit, limit=limit,
        checkpoint_note='IDs são checkpoints, não contagens nem percentuais. Compare capturas sucessivas.',
        last_error_code=(
            current.get('last_error_code') if current.get('last_error_code') in {
                'LOCK_NOT_AVAILABLE','STATEMENT_CANCELED','DEADLOCK_DETECTED','SERIALIZATION_FAILURE'} else None))
