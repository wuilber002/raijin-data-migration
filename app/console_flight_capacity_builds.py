"""Private same-point capacity companion of an observed lane, owned by Root.

Retained protocol1 points use paid ID pages; new protocol2 points freeze only
project membership and the useful temporal prefix, with first images. Both
select from the immutable journal, never from live data. This does not query
object inventory, publish a board, infer configured/live rates, activate a
reader or choose an automatic retention policy.
"""
from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Float, Index,
    Integer, MetaData, String, Table, Text, func, inspect, select, text, update)

from app import console_flight_capacity_inputs as inputs
from app import console_flight_capacity_sampling as sampling
from app import console_flight_lane_builds as lane

VERSION = 1
PREFIX_VERSION = 2
KNOWN_PROTOCOLS = (VERSION, PREFIX_VERSION)
FAMILY = 'flight-capacity-build'
MAX_CONTROL = 4096
MAX_ROWS = 100000
# Private-family admission guard, not a public retention/eviction policy. DONE
# and ABORTED journals still occupy storage and must consume an opening slot.
# Together with MAX_ROWS this bounds our typed writers to 800k copied rows per
# namespace. Explicit paid point retirement releases these slots.
MAX_RETAINED_BUILDS = 8
MAX_PAGE = inputs.MAX_PAGE
PHASES = ('CAPTURE', 'MEMBER', 'SAMPLES', 'DONE')
PREFIX_PHASES = ('OWNERS', 'PREFIX_MEMBER', 'PREFIX', 'MEMBER', 'SAMPLES', 'DONE')


class CapacityQuotaExceeded(ValueError):
    """Stable private error code; never truncate inputs to make a point fit."""


metadata = MetaData()
jobs = Table('console_flight_capacity_builds', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('protocol', Integer, nullable=False), Column('root_generation', String(32), nullable=False),
    Column('source_version', BigInteger, nullable=False), Column('sampled_at', DateTime(timezone=True), nullable=False),
    Column('scope', String(16), nullable=False), Column('project_id', BigInteger),
    Column('configured_mbps', Float, nullable=False), Column('state', String(16), nullable=False),
    Column('phase', String(16), nullable=False), Column('control_json', Text, nullable=False),
    Column('selection_json', Text, nullable=False), Column('error_code', String(80)),
    Index('ix_flight_capacity_build_due', 'tenant_id', 'root_generation', 'state', 'generation'))
copies = Table('console_flight_capacity_copies', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('entity_type', String(64), primary_key=True), Column('entity_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False), Column('present', Boolean, nullable=False),
    Column('project_id', BigInteger), Column('source_id', BigInteger),
    Column('observed_at', DateTime(timezone=True)), Column('mbps', Float),
    Index('ix_flight_capacity_copy_project', 'tenant_id', 'generation', 'entity_type', 'project_id', 'present', 'entity_id'),
    Index('ix_flight_capacity_copy_global', 'tenant_id', 'generation', 'entity_type', 'present', 'observed_at', 'entity_id'),
    Index('ix_flight_capacity_copy_time', 'tenant_id', 'generation', 'entity_type', 'source_id', 'present', 'observed_at', 'entity_id'))


def preflight(connection, *, mandatory=False):
    inspector = inspect(connection)
    found = [inspector.has_table(t.name) for t in metadata.sorted_tables]
    if not any(found) and not mandatory:
        return False
    if not all(found):
        raise ValueError('Frozen capacity family is absent or partial')
    for table in metadata.sorted_tables:
        actual = {c['name']: c for c in inspector.get_columns(table.name)}
        if set(actual) != set(table.c.keys()) or inspector.get_pk_constraint(table.name)['constrained_columns'] != [c.name for c in table.primary_key]:
            raise ValueError('Frozen capacity shape is incompatible')
        for expected in table.c:
            field = actual[expected.name]
            compatible = isinstance(field['type'], type(expected.type))
            if isinstance(expected.type, BigInteger) and connection.dialect.name == 'sqlite':
                compatible = isinstance(field['type'], Integer)
            if isinstance(expected.type, String) and not isinstance(expected.type, Text):
                compatible = compatible and field['type'].length == expected.type.length
            if isinstance(expected.type, DateTime) and connection.dialect.name == 'postgresql':
                compatible = compatible and field['type'].timezone
            if not compatible or field['nullable'] != expected.nullable:
                raise ValueError('Frozen capacity field is incompatible')
        actual_indices = {i['name']: i for i in inspector.get_indexes(table.name)}
        for index in table.indexes:
            stored = actual_indices.get(index.name, {})
            if stored.get('column_names') != [c.name for c in index.columns] or stored.get('unique'):
                raise ValueError('Frozen capacity index is incompatible')
    return True


def install(connection):
    revision = connection.scalar(text('SELECT version FROM raijin_schema_revisions ORDER BY version DESC LIMIT 1')) \
        if inspect(connection).has_table('raijin_schema_revisions') else 0
    if not preflight(connection, mandatory=(revision or 0) >= 146):
        metadata.create_all(connection)


def _key(table, current, generation):
    return table.c.tenant_id == current['tenant_id'], table.c.generation == generation


def _binding(job):
    return sampling.context(dict(tenant=job['tenant_id'], root_generation=job['root_generation'],
        source_version=job['source_version'], point=job['generation'], sampled_at=lane.timestamp(job['sampled_at']).isoformat(),
        scope=job['scope'], project_id=job['project_id'], configured_mbps=job['configured_mbps']))


def _kinds(job):
    return (inputs.RUNTIME,) if job['scope'] == 'RUNTIME' else ('sources', inputs.SOURCE)


def _active(connection, current):
    return list(connection.execute(select(jobs.c.generation, jobs.c.protocol, jobs.c.state).where(
        jobs.c.tenant_id == current['tenant_id'], jobs.c.root_generation == current['generation'],
        jobs.c.state.not_in(('DONE', 'ABORTED'))).order_by(jobs.c.generation).limit(2)))


def _namespace_quota(connection, current):
    from app import console_read_models as rm
    lane._check(connection, current)
    # Read at most eight tiny headers by the existing tenant/generation PK.
    # Never COUNT all history, read selection bodies, evict a prior result or
    # ignore aborted/foreign-generation work just to make a fresh point fit.
    retained = list(connection.execute(_namespace_query(current)))
    if any(row.protocol not in KNOWN_PROTOCOLS for row in retained):
        raise rm.ProjectionUnavailable('Retenção de capacidade futura/incompatível; preservada.')
    if len(retained) >= MAX_RETAINED_BUILDS:
        raise CapacityQuotaExceeded('Frozen capacity namespace build quota exceeded')


def _namespace_query(current):
    return select(jobs.c.generation, jobs.c.protocol).where(
        jobs.c.tenant_id == current['tenant_id']).order_by(jobs.c.generation).limit(MAX_RETAINED_BUILDS)


def _get(connection, current, generation, *, retirement_lease=None):
    from app import console_read_models as rm
    lane._check(connection, current)
    from app import console_flight_retention
    console_flight_retention.readable(connection,current,generation,retirement_lease)
    sampling._hex(generation)
    row = connection.execute(select(*(func.substr(c, 1, (sampling.MAX_STATE if c.name == 'selection_json' else MAX_CONTROL)+1).label(c.name)
        if c.name in ('selection_json', 'control_json') else c for c in jobs.c)).where(*_key(jobs, current, generation))).mappings().first()
    try:
        if (not row or row['protocol'] not in KNOWN_PROTOCOLS or row['root_generation'] != current['generation']
                or row['source_version'] > current['version'] or row['state'] not in ('CAPTURING', 'BUILDING', 'DONE', 'ABORTED')
                or row['phase'] not in (PHASES if row['protocol']==VERSION else PREFIX_PHASES)):
            raise ValueError('Invalid frozen capacity owner')
        cur = lane._load(row['control_json'], MAX_CONTROL)
        state = sampling.checkpoint(lane._load(row['selection_json'], sampling.MAX_STATE))
        fields={'frontiers', 'kind', 'after', 'rows', 'member_after', 'active_source'}
        if row['protocol']==PREFIX_VERSION:
            from app import console_flight_capacity_prefix as prefix
            fields |= prefix.FIELDS
        if state['context'] != _binding(row) or type(cur) is not dict or set(cur) != fields:
            raise ValueError('Invalid frozen capacity binding')
        kinds = _kinds(row)
        if type(cur['frontiers']) is not dict or set(cur['frontiers']) != set(kinds):
            raise ValueError('Invalid frozen capacity frontiers')
        for value in (*cur['frontiers'].values(), cur['kind'], cur['after'], cur['rows'], cur['member_after']):
            sampling._count(value)
        if cur['kind'] > len(kinds) or cur['rows'] > MAX_ROWS or cur['active_source'] is not None and type(cur['active_source']) is not int:
            raise ValueError('Frozen capacity cursor exceeds quota')
        capturing=row['phase'] in ('CAPTURE','OWNERS','PREFIX_MEMBER','PREFIX')
        if capturing:
            if row['state'] not in ('CAPTURING', 'ABORTED') or cur['kind'] >= len(kinds) or cur['after'] > cur['frontiers'][kinds[cur['kind']]]:
                raise ValueError('Invalid frozen capacity capture')
        elif cur['kind'] != len(kinds) or cur['after'] or row['state'] not in ('BUILDING', 'DONE', 'ABORTED'):
            raise ValueError('Unsealed capacity inputs')
        if cur['rows'] < state['seen']:
            raise ValueError('Sample coverage exceeds captured inputs')
        if capturing and state != sampling.empty(_binding(row)):
            raise ValueError('Unsealed capture cannot contain a selection')
        if row['state'] != 'ABORTED' and ((row['phase'] == 'DONE') != (row['state'] == 'DONE') or (row['phase'] == 'DONE') != state['sealed']):
            raise ValueError('Invalid frozen capacity completion')
        if row['phase'] == 'SAMPLES':
            if row['scope'] == 'RUNTIME' and cur['active_source'] != 0 or row['scope'] == 'PROJECT' and cur['active_source'] != cur['member_after']:
                raise ValueError('Invalid frozen sample stream')
            if row['scope'] == 'PROJECT':
                inputs._id(cur['active_source'])
        elif cur['active_source'] is not None:
            raise ValueError('Unbound frozen sample stream')
        if row['phase'] == 'MEMBER' and row['scope'] != 'PROJECT':
            raise ValueError('Runtime cannot enumerate project sources')
        if row['phase'] == 'MEMBER' and (state['stream'] or 0) != cur['member_after']:
            raise ValueError('Frozen project membership cursor disagrees')
        if row['protocol']==PREFIX_VERSION:
            prefix.validate(row,cur)
            if state['seen']>cur['prefix_work']:
                raise ValueError('Sample coverage exceeds prefix work')
        return dict(row, control=cur, selection=state)
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError, AttributeError) as error:
        raise rm.ProjectionUnavailable('Captura de capacidade incompatível; nenhum resultado foi inventado.') from error


def _save(connection, current, job, **fields):
    connection.execute(update(jobs).where(*_key(jobs, current, job['generation'])).values(
        control_json=lane._json(job['control'], MAX_CONTROL), selection_json=lane._json(job['selection'], sampling.MAX_STATE), **fields))


def begin(connection, current, wave_ids, *, scope, project_id, configured_mbps, prefix=True, lane_generation=None):
    """Enroll a new lane, or a companion in that lane's admission transaction.

    Configured limit is still an explicit administrative same-transaction input;
    An existing committed lane can never receive a newly captured basis.
    Public group hierarchy/settings admission remains a separate owner concern.
    """
    from app import console_read_models as rm
    lane._check(connection, current)
    if type(prefix) is not bool: raise ValueError('Invalid capacity capture policy')
    with connection.begin_nested():
        if _active(connection, current):
            raise rm.ProjectionUnavailable('Outra captura de capacidade está em preparo.')
        _namespace_quota(connection, current)
        if lane_generation is None:
            generation = lane.begin(connection, current, wave_ids)
        else:
            # Only the admission transaction can enroll another companion.
            # A persisted lane is NOT a license to recapture today's history
            # under yesterday's point/time/version.
            if connection.info.get('console_lane_admitted') != (
                    connection.get_transaction(), current['tenant_id'], lane_generation):
                raise rm.ProjectionUnavailable('Acompanhante exige a transação de admissão da lane.')
            generation = lane_generation
        parent = lane._get(connection, current, generation)
        if (type(wave_ids) not in (list, tuple) or any(type(w) is not int for w in wave_ids)
                or sorted(wave_ids) != [w['id'] for w in parent['cohort']]
                or parent['source_version'] != current['version'] or parent['phase'] != 'CAPTURE'
                or any(parent['cursor'][k] for k in ('wave','after','seen','raw','merged','order'))):
            raise rm.ProjectionUnavailable('Acompanhante exige a mesma coorte recém-admitida.')
        binding = sampling.context(dict(tenant=current['tenant_id'], root_generation=current['generation'], source_version=parent['source_version'],
            point=generation, sampled_at=lane.timestamp(parent['sampled_at']).isoformat(), scope=scope, project_id=project_id, configured_mbps=configured_mbps))
        if rm.scopes.configuration(connection)['kind'] != 'ALL':
            raise rm.ProjectionUnavailable('Captura de capacidade exige cobertura global.')
        kinds = (inputs.RUNTIME,) if scope == 'RUNTIME' else ('sources', inputs.SOURCE)
        frontiers = {}
        for kind in kinds:
            inputs.require_ready(connection, current, kind)
            t = inputs.owners if kind == 'sources' else inputs.observations
            identity = t.c.source_id if kind == 'sources' else t.c.entity_id
            query = select(identity).where(t.c.tenant_id == current['tenant_id'])
            if kind != 'sources':
                query = query.where(t.c.entity_type == kind)
            frontiers[kind] = connection.scalar(query.order_by(identity.desc()).limit(1)) or 0
        if prefix:
            from app import console_flight_capacity_prefix as prefix_capture
            prefix_capture.require_known(connection,current,kinds)
        if scope == 'PROJECT':
            sources = {w['source_id'] for w in parent['cohort']}
            owners = {r.source_id: r.project_id for r in connection.execute(select(inputs.owners.c.source_id, inputs.owners.c.project_id)
                .where(inputs.owners.c.tenant_id == current['tenant_id'], inputs.owners.c.source_id.in_(sources), inputs.owners.c.valid.is_(True),
                    inputs.owners.c.protocol == inputs.VERSION))} if sources else {}
            if set(owners) != sources or any(p != project_id for p in owners.values()):
                raise rm.ProjectionUnavailable('Waves e capacidade devem pertencer ao mesmo projeto aplicado.')
        control = dict(frontiers=frontiers, kind=0, after=0, rows=0, member_after=0, active_source=None)
        if prefix: control.update(prefix_capture.empty(scope))
        connection.execute(jobs.insert().values(tenant_id=current['tenant_id'], generation=generation, protocol=PREFIX_VERSION if prefix else VERSION,
            root_generation=current['generation'], source_version=parent['source_version'], sampled_at=parent['sampled_at'],
            scope=scope, project_id=project_id, configured_mbps=binding['configured_mbps'], state='CAPTURING',
            phase=('PREFIX' if scope=='RUNTIME' else 'OWNERS') if prefix else 'CAPTURE',
            control_json=lane._json(control, MAX_CONTROL), selection_json=lane._json(sampling.empty(binding), sampling.MAX_STATE)))
        stamp = rm.now()
        rm._upsert(connection, rm.facts.panel_jobs, dict(tenant_id=current['tenant_id'], family=FAMILY, scope_id=0,
            queued_at=stamp, due_at=stamp, attempts=0, requested_version=current['version']),
            ('tenant_id', 'family', 'scope_id'), ('queued_at', 'due_at', 'attempts', 'requested_version'))
        _get(connection, current, generation)
        return generation


def _live(connection, current, kind, ids=None, *, after=None, frontier=None, limit=MAX_PAGE):
    t = inputs.owners if kind == 'sources' else inputs.observations
    identity = t.c.source_id if kind == 'sources' else t.c.entity_id
    query = select(t).where(t.c.tenant_id == current['tenant_id'])
    if kind != 'sources':
        query = query.where(t.c.entity_type == kind)
    if ids is not None:
        query = query.where(identity.in_(ids))
    else:
        query = query.where(identity > after, identity <= frontier)
    return list(connection.execute(query.order_by(identity).limit(limit)).mappings())


def _store(connection, current, job, kind, ids):
    """First image wins, including ABSENT holes below the opening frontier."""
    saved = set(connection.scalars(select(copies.c.entity_id).where(*_key(copies, current, job['generation']),
        copies.c.entity_type == kind, copies.c.entity_id.in_(ids)))) if ids else set()
    missing = [i for i in ids if i not in saved]
    if not missing:
        return
    if job['control']['rows'] + len(missing) > MAX_ROWS:
        raise CapacityQuotaExceeded('Frozen capacity journal row quota exceeded')
    live = {r['source_id'] if kind == 'sources' else r['entity_id']: r for r in _live(connection, current, kind, missing, limit=len(missing))}
    rows = []
    for identity in missing:
        old = live.get(identity)
        value = dict(tenant_id=current['tenant_id'], generation=job['generation'], entity_type=kind, entity_id=identity,
            protocol=VERSION, present=old is not None, project_id=None, source_id=None, observed_at=None, mbps=None)
        if old is not None:
            if old['protocol'] != inputs.VERSION or (old['valid'] is not True if kind == 'sources' else old['classification'] != 'POSITIVE'):
                raise ValueError('Unknown applied capacity input cannot be frozen')
            if kind == 'sources':
                value['project_id'] = inputs._id(old['project_id'], True)
            else:
                packet = inputs._packet(kind, dict(id=identity, source_id=old['source_id'], observed_at=lane.timestamp(old['observed_at']).isoformat(), mbps=old['mbps']))
                if packet['mbps'] <= 0:
                    raise ValueError('Invalid sparse capacity positive')
                value.update(source_id=packet['source_id'], observed_at=lane.timestamp(packet['observed_at']), mbps=packet['mbps'])
        rows.append(value)
    connection.execute(copies.insert(), rows)
    job['control']['rows'] += len(rows)


def observe(connection, current, changes):
    """Called before sparse replacement in Root's SAME transaction."""
    if not any(k in inputs.KINDS for k, _ in changes):
        return
    active = _active(connection, current)
    if not active:
        return
    if len(active) != 1 or active[0].protocol not in KNOWN_PROTOCOLS or active[0].state not in ('CAPTURING','BUILDING'):
        from app import console_read_models as rm
        raise rm.ProjectionUnavailable('Ambiguous or incompatible capacity capture')
    if active[0].state != 'CAPTURING':
        return
    generation = active[0].generation
    try:
        with connection.begin_nested():
            job = _get(connection, current, generation)
            for kind in _kinds(job):
                ids = [i for k, i in changes if k == kind and i <= job['control']['frontiers'][kind]]
                _store(connection, current, job, kind, ids)
            _save(connection, current, job)
            lane._check(connection, current)
    except Exception as error:
        # Never let ordinary apply silently overtake an unrecorded image.
        connection.execute(update(jobs).where(*_key(jobs, current, generation), jobs.c.protocol == active[0].protocol,
            jobs.c.state == 'CAPTURING').values(state='ABORTED', error_code=type(error).__name__[:80]))


def _capture(connection, current, job, limit):
    cur = job['control']
    kind = _kinds(job)[cur['kind']]
    old = list(connection.scalars(select(copies.c.entity_id).where(*_key(copies, current, job['generation']),
        copies.c.entity_type == kind, copies.c.entity_id > cur['after'], copies.c.entity_id <= cur['frontiers'][kind])
        .order_by(copies.c.entity_id).limit(limit)))
    live = _live(connection, current, kind, after=cur['after'], frontier=cur['frontiers'][kind], limit=limit)
    ids = sorted(set(old + [r['source_id'] if kind == 'sources' else r['entity_id'] for r in live]))[:limit]
    _store(connection, current, job, kind, ids)
    if ids:
        cur['after'] = ids[-1]
    else:
        cur.update(kind=cur['kind']+1, after=0)
    fields = {}
    if cur['kind'] == len(_kinds(job)):
        fields.update(state='BUILDING', phase='SAMPLES' if job['scope'] == 'RUNTIME' else 'MEMBER')
        cur['active_source'] = 0 if job['scope'] == 'RUNTIME' else None
    _save(connection, current, job, **fields)
    return max(1, len(ids))


def _seal(connection, current, job):
    state = job['selection']
    job['selection'] = sampling.seal(state, dict(context=_binding(job), streams=state['streams'], last_source=state['stream'] or 0, eof=True))
    job['control']['active_source'] = None
    _save(connection, current, job, state='DONE', phase='DONE')


def _member(connection, current, job):
    row = connection.execute(select(copies.c.entity_id, copies.c.protocol).where(*_key(copies, current, job['generation']),
        copies.c.entity_type == 'sources', copies.c.project_id == job['project_id'], copies.c.present.is_(True),
        copies.c.entity_id > job['control']['member_after']).order_by(copies.c.entity_id).limit(1)).first()
    if row is None:
        _seal(connection, current, job)
    else:
        if row.protocol != VERSION:
            raise ValueError('Unknown frozen project owner')
        job['control'].update(member_after=inputs._id(row.entity_id), active_source=row.entity_id)
        _save(connection, current, job, phase='SAMPLES')
    return 1


def _samples(connection, current, job, limit):
    from sqlalchemy import tuple_
    state = job['selection']; stream = job['control']['active_source']
    same = stream == state['stream']
    after = state['after'] if same else None
    remaining = sampling.MAX_SAMPLES - len(state['stream_ids']) if same else sampling.MAX_SAMPLES
    count = min(limit, remaining)
    kind = inputs.RUNTIME if job['scope'] == 'RUNTIME' else inputs.SOURCE
    query = select(copies).where(*_key(copies, current, job['generation']), copies.c.entity_type == kind,
        copies.c.source_id.is_(None) if stream == 0 else copies.c.source_id == stream, copies.c.present.is_(True))
    if after is not None:
        query = query.where(tuple_(copies.c.observed_at, copies.c.entity_id) < (lane.timestamp(after[0]), after[1]))
    rows = list(connection.execute(query.order_by(copies.c.observed_at.desc(), copies.c.entity_id.desc()).limit(count)).mappings())
    packets = []
    for row in rows:
        if row['protocol'] != VERSION:
            raise ValueError('Unknown frozen observation')
        packets.append(dict(id=row['entity_id'], source_id=row['source_id'], observed_at=lane.timestamp(row['observed_at']).isoformat(), mbps=row['mbps']))
    job['selection'] = sampling.advance(state, dict(context=_binding(job), stream=stream, after=after, items=packets, eof=len(rows)<count), limit=limit)
    finished = job['selection']['eof'] or len(job['selection']['stream_ids']) == sampling.MAX_SAMPLES
    if finished and stream == 0:
        _seal(connection, current, job)
    else:
        if finished:
            job['control']['active_source'] = None
        _save(connection, current, job, phase='MEMBER' if finished else 'SAMPLES')
    return max(1, len(rows))


def advance(connection, current, limit):
    """Pay for one page, or mark an exhausted private build after rollback.

    A hard row quota cannot become true by retrying the identical page. Keep
    its checkpoint/evidence, but do not poison the shared Root queue forever.
    Deadlines, unknown protocols and other faults still propagate unchanged.
    """
    lane._check(connection, current)
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError('Invalid frozen capacity budget')
    active = _active(connection, current)
    if not active:
        return 1, True
    if len(active) != 1 or active[0].protocol not in KNOWN_PROTOCOLS:
        raise ValueError('Unknown capacity work is preserved')
    try:
        with connection.begin_nested():
            job = _get(connection, current, active[0].generation)
            limit = min(limit, MAX_PAGE)
            if job['phase'] in ('OWNERS','PREFIX_MEMBER','PREFIX'):
                from app import console_flight_capacity_prefix as prefix_capture
                used=prefix_capture.advance(connection,current,job,limit)
            else:
                used = (_capture(connection, current, job, limit) if job['phase'] == 'CAPTURE' else
                    _member(connection, current, job) if job['phase'] == 'MEMBER' else _samples(connection, current, job, limit))
            lane._check(connection, current)
            _get(connection, current, job['generation'])
            return used, False
    except CapacityQuotaExceeded:
        # The page's savepoint MUST have rolled back before this durable mark.
        # Revalidate the owner/budget; a paused or swapped Root cannot even
        # acknowledge exhaustion. Protect this mark with its own savepoint so
        # a caller catching a deadline cannot commit it after the budget ended.
        with connection.begin_nested():
            job = _get(connection, current, active[0].generation)
            from app import console_read_models as rm
            if job['state'] not in ('CAPTURING', 'BUILDING'):
                raise rm.ProjectionUnavailable('Estado do ponto de capacidade mudou; preservado.')
            changed = connection.execute(update(jobs).where(*_key(jobs, current, job['generation']),
                jobs.c.protocol == job['protocol'], jobs.c.root_generation == current['generation'],
                jobs.c.state == job['state']).values(state='ABORTED', error_code='CapacityQuotaExceeded'))
            if changed.rowcount != 1:
                raise rm.ProjectionUnavailable('Dono do ponto de capacidade mudou; preservado.')
            lane._check(connection, current)
        return 1, False  # One paid header; the next queue turn observes EOF.


def result(connection, current, generation, *, lease_id=None):
    from app import console_read_models as rm
    job = _get(connection, current, generation, retirement_lease=lease_id)
    if job['state'] != 'DONE':
        raise rm.ProjectionUnavailable('Capacidade congelada ainda indisponível.')
    return dict(profile=sampling.result(job['selection']), source_version=job['source_version'],
        sampled_at=lane.timestamp(job['sampled_at']), point=job['generation'], scope=job['scope'], project_id=job['project_id'])
