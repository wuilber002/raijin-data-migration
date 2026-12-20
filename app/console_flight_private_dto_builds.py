"""Resumable private DTO producer over already-sealed board evidence.

One call advances at most one wave or one lane page.  The producer owns no
operational capture and has no scheduler/HTTP reader; it reuses the existing
Root coordinator, immutable lane pages and private wave references.
"""
import hashlib
import json
import re

from sqlalchemy import (BigInteger, Column, DateTime, Index, Integer, MetaData,
                        String, Table, Text, exists, func, inspect, select,
                        update)

from app import console_flight_board_composition as composition
from app import console_flight_board_requests as requests
from app import console_flight_idle_builds as idle_builds
from app import console_flight_lane_builds as lanes
from app import console_flight_private_dto as dto
from app import console_flight_restore_governance as governance
from app import console_flight_private_materials as materials
from app import console_flight_queue_frames as forecasts
from app import console_read_models as rm
from app import console_source_raw_epochs as raw
from app.console_read_facts import timestamp


PROTOCOL = 1
FAMILY = 'flight-private-dto'
PHASES = ('WAVES', 'OBSERVED', 'FORECAST', 'FINALIZE', 'DONE')
KINDS = ('OBSERVED', 'FORECAST')
MAX_MATERIAL = 65536
MAX_PAGE = 65536
MAX_MANIFEST = 65536
INITIAL_DIGEST = hashlib.sha256(b'').hexdigest()
metadata = MetaData()
builds = Table('console_flight_dto_builds', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('generation', String(32), primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('root_generation', String(32), nullable=False),
    Column('source_version', BigInteger, nullable=False),
    Column('sampled_at', DateTime(timezone=True), nullable=False),
    Column('state', String(16), nullable=False),
    Column('phase', String(16), nullable=False),
    Column('wave_after', BigInteger, nullable=False),
    Column('observed_after', BigInteger, nullable=False),
    Column('forecast_after', BigInteger, nullable=False),
    Column('wave_count', Integer, nullable=False),
    Column('observed_pages', Integer, nullable=False),
    Column('forecast_pages', Integer, nullable=False),
    Column('materials_digest', String(64), nullable=False),
    Column('manifest_json', Text),
    Column('error_code', String(80)),
    Index('ix_flight_dto_due', 'tenant_id', 'root_generation', 'state',
          'generation'))
wave_rows = Table('console_flight_dto_waves', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('generation', String(32), primary_key=True),
    Column('wave_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('source_id', BigInteger, nullable=False),
    Column('payload_json', Text, nullable=False))
page_rows = Table('console_flight_dto_pages', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('generation', String(32), primary_key=True),
    Column('kind', String(16), primary_key=True),
    Column('ordinal', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('after_cursor', BigInteger, nullable=False),
    Column('next_cursor', BigInteger),
    Column('payload_json', Text, nullable=False),
    Index('ix_flight_dto_page_order', 'tenant_id', 'generation', 'kind',
          'ordinal'))


def _hex(value):
    if type(value) is not str or re.fullmatch(r'[a-f0-9]{32}', value) is None:
        raise ValueError('Invalid private DTO build identity')
    return value


def _shape(connection, table):
    catalog = inspect(connection)
    if not catalog.has_table(table.name):
        raise raw.Unavailable('BOARD_DTO_STORAGE_UNAVAILABLE')
    actual = {column['name']: column for column in catalog.get_columns(table.name)}
    if (set(actual) != set(table.c.keys())
            or catalog.get_pk_constraint(table.name).get('constrained_columns')
            != [column.name for column in table.primary_key]):
        raise raw.Unavailable('BOARD_DTO_STORAGE_INCOMPATIBLE')
    for column in table.c:
        field = actual[column.name]
        compatible = isinstance(field['type'], type(column.type))
        if connection.dialect.name == 'sqlite' and isinstance(column.type, BigInteger):
            compatible = isinstance(field['type'], Integer)
        if isinstance(column.type, String) and not isinstance(column.type, Text):
            compatible = compatible and field['type'].length == column.type.length
        if (not compatible or field['nullable'] != column.nullable
                or isinstance(column.type, DateTime)
                and connection.dialect.name == 'postgresql'
                and not field['type'].timezone):
            raise raw.Unavailable('BOARD_DTO_STORAGE_INCOMPATIBLE')
    indices = {index['name']: index['column_names']
               for index in catalog.get_indexes(table.name)}
    if any(indices.get(index.name) != [column.name for column in index.columns]
           for index in table.indexes):
        raise raw.Unavailable('BOARD_DTO_STORAGE_INCOMPATIBLE')


def preflight(connection, *, mandatory=False):
    if mandatory and connection.dialect.name == 'postgresql':
        from app import console_flight_board_reference_jobs as references
        references.validate_indexed_storage(connection, metadata.sorted_tables, 'BOARD_DTO_STORAGE')
        return True
    catalog = inspect(connection)
    present = [catalog.has_table(table.name) for table in metadata.sorted_tables]
    if not any(present) and not mandatory:
        return False
    if not all(present):
        raise raw.Unavailable('BOARD_DTO_STORAGE_INCOMPATIBLE')
    for table in metadata.sorted_tables:
        _shape(connection, table)
    return True


def install(connection):
    """Explicit private installation; no work or reader is enabled."""
    if not preflight(connection):
        metadata.create_all(connection)
    preflight(connection, mandatory=True)


def empty(connection):
    preflight(connection, mandatory=True)
    return all(connection.execute(select(table).limit(1)).first() is None
               for table in (builds, wave_rows, page_rows))


def prepare_governance_upgrade(connection):
    """Discard only derived private DTOs so the extended manifest is rebuilt."""
    from app import console_flight_private_dto_verifications as verifications
    preflight(connection, mandatory=True)
    verifications.preflight(connection, mandatory=True)
    for table, protocol in ((verifications.verifications,
                             verifications.PROTOCOL),
                            (page_rows, PROTOCOL), (wave_rows, PROTOCOL),
                            (builds, PROTOCOL)):
        if connection.execute(select(table.c.protocol).where(
                table.c.protocol != protocol).limit(1)).first():
            raise raw.Unavailable('BOARD_DTO_FUTURE_PROTOCOL_PRESERVED')
    connection.execute(verifications.verifications.delete())
    connection.execute(page_rows.delete())
    connection.execute(wave_rows.delete())
    connection.execute(builds.delete())


def _key(table, current, generation):
    return (table.c.tenant_id == current['tenant_id'],
            table.c.generation == generation)


def _load(raw_value, maximum, code):
    if type(raw_value) is not str or len(raw_value) > maximum:
        raise raw.Unavailable(code)
    try:
        return json.loads(raw_value)
    except (ValueError, TypeError, RecursionError) as error:
        raise raw.Unavailable(code) from error


def _get(connection, current, generation, *, lock=False):
    _hex(generation)
    query = select(*(func.substr(column, 1, MAX_MANIFEST + 1).label(column.name)
        if column.name == 'manifest_json' else column for column in builds.c)
        ).where(*_key(builds, current, generation))
    if lock:
        query = query.with_for_update()
    row = connection.execute(query).mappings().first()
    if (not row or row['protocol'] != PROTOCOL
            or row['root_generation'] != current['generation']
            or current.get('version') != row['source_version']
            or type(row['source_version']) is not int
            or not 0 <= row['source_version'] < 2**63
            or timestamp(row['sampled_at']) is None
            or row['state'] not in ('BUILDING', 'DONE', 'ABORTED')
            or row['phase'] not in PHASES
            or (row['state'] == 'DONE') != (row['phase'] == 'DONE')
            or any(type(row[name]) is not int or not 0 <= row[name] < 2**63
                   for name in ('wave_after', 'observed_after', 'forecast_after',
                                'wave_count', 'observed_pages', 'forecast_pages'))
            or type(row['materials_digest']) is not str
            or re.fullmatch(r'[a-f0-9]{64}', row['materials_digest']) is None
            or (row['manifest_json'] is not None
                and (type(row['manifest_json']) is not str
                     or len(row['manifest_json']) > MAX_MANIFEST))
            or (row['state'] == 'DONE') != (row['manifest_json'] is not None)):
        raise raw.Unavailable('BOARD_DTO_BUILD_INCOMPATIBLE')
    lane = (lanes.sealed if row['state'] == 'DONE' and not lock else
            lanes._get)(connection, current, generation)
    if (lane['protocol'] != 2 or lane['state'] != 'DONE'
            or lane['root_generation'] != row['root_generation']
            or lane['source_version'] != row['source_version']
            or timestamp(lane['sampled_at']) != timestamp(row['sampled_at'])
            or row['wave_count'] > len(lane['cohort'])
            or (row['wave_count'] == 0) != (row['wave_after'] == 0)
            or row['wave_after'] not in ({0} | {item['id'] for item in lane['cohort']})
            or row['observed_after'] > lane['cursor']['merged']
            or row['forecast_after'] > lane['cursor']['forecast']['runs']
            or PHASES.index(row['phase']) >= PHASES.index('OBSERVED')
            and row['wave_count'] != len(lane['cohort'])
            or PHASES.index(row['phase']) >= PHASES.index('FORECAST')
            and row['observed_after'] != lane['cursor']['merged']
            or PHASES.index(row['phase']) >= PHASES.index('FINALIZE')
            and row['forecast_after'] != lane['cursor']['forecast']['runs']):
        raise raw.Unavailable('BOARD_DTO_LANE_CHANGED')
    if row['state'] == 'DONE':
        manifest = _load(row['manifest_json'], MAX_MANIFEST,
                         'BOARD_DTO_MANIFEST_INCOMPATIBLE')
        try:
            manifest = dto.validate_paged_manifest(manifest)
        except (ValueError, TypeError, KeyError, OverflowError) as error:
            raise raw.Unavailable('BOARD_DTO_MANIFEST_INCOMPATIBLE') from error
        if (manifest.get('sha256') is None
                or manifest.get('lane_generation') != generation
                or manifest.get('materials_digest') != row['materials_digest']
                or manifest.get('wave_count') != row['wave_count']
                or manifest.get('observed_page_count') != row['observed_pages']
                or manifest.get('forecast_page_count') != row['forecast_pages']
                or manifest.get('reader_approved') is not False):
            raise raw.Unavailable('BOARD_DTO_MANIFEST_INCOMPATIBLE')
    return dict(row, lane=lane)


def _digest(previous, kind, identity, encoded):
    header = json.dumps([kind, identity], separators=(',', ':')).encode('ascii')
    return hashlib.sha256(bytes.fromhex(previous) + header
                          + encoded.encode('ascii')).hexdigest()


def _encoded(value, maximum, code):
    try:
        result = json.dumps(value, sort_keys=True, separators=(',', ':'),
                            ensure_ascii=True, allow_nan=False)
    except (ValueError, TypeError, OverflowError, RecursionError) as error:
        raise raw.Unavailable(code) from error
    if len(result) > maximum:
        raise raw.Unavailable(code)
    return result


def begin(connection, current, generation):
    """Enroll one complete sealed lane; existing identical work resumes."""
    preflight(connection, mandatory=True)
    generation = _hex(generation)
    existing = connection.execute(select(builds.c.protocol).where(
        *_key(builds, current, generation))).first()
    if existing:
        return _get(connection, current, generation)
    lane = lanes._get(connection, current, generation)
    if lane['protocol'] != 2 or lane['state'] != 'DONE' or not lane['cohort']:
        raise raw.Unavailable('BOARD_DTO_LANE_INCOMPLETE')
    status = composition.cohort_status(connection, current, generation)
    if not status['complete'] or not status['commit_fenced']:
        raise raw.Unavailable('BOARD_DTO_COMPOSITION_INCOMPLETE')
    identities = {(member['source_id'], member['id']) for member in lane['cohort']}
    rows = list(connection.execute(select(requests.requests.c.source_id,
        requests.requests.c.wave_id, requests.requests.c.state,
        requests.requests.c.lane_generation).where(
            requests.requests.c.tenant_id == current['tenant_id'],
            requests.requests.c.generation == current['generation'],
            requests.requests.c.lane_generation == generation)
        .limit(len(identities) + 1)))
    if ({(row.source_id, row.wave_id) for row in rows} != identities
            or len(rows) != len(identities)
            or any(row.state != 'DONE' for row in rows)):
        raise raw.Unavailable('BOARD_DTO_REQUEST_COHORT_CHANGED')
    connection.execute(builds.insert().values(tenant_id=current['tenant_id'],
        generation=generation, protocol=PROTOCOL,
        root_generation=current['generation'],
        source_version=lane['source_version'], sampled_at=lane['sampled_at'],
        state='BUILDING', phase='WAVES', wave_after=0, observed_after=0,
        forecast_after=0, wave_count=0, observed_pages=0,
        forecast_pages=0, materials_digest=INITIAL_DIGEST,
        manifest_json=None, error_code=None))
    return _get(connection, current, generation)


def begin_scope(connection, current, generation, scope_generation):
    """Enroll the exact lane owned by one completed private scope build."""
    from app import console_flight_scope_builds as scopes

    preflight(connection, mandatory=True)
    generation, scope_generation = _hex(generation), _hex(scope_generation)
    existing = connection.execute(select(builds.c.protocol).where(
        *_key(builds, current, generation))).first()
    if existing:
        return _get(connection, current, generation)
    owner = scopes._get(connection, current, scope_generation, lock=True)
    lane = lanes._get(connection, current, generation)
    expected = sorted((item['wave_id'], item['source_id'])
                      for item in owner['membership'])
    actual = [(item['id'], item['source_id']) for item in lane['cohort']]
    if (owner['state'] != 'BUILDING' or owner['phase'] != 'DTO'
            or owner['lane_state'] != 'DONE'
            or owner['lane_generation'] != generation
            or lane['protocol'] != 2 or lane['state'] != 'DONE'
            or not lane['cohort'] or actual != expected
            or lane['root_generation'] != current['generation']
            or lane['source_version'] != owner['source_version']):
        raise raw.Unavailable('BOARD_DTO_SCOPE_OWNER_CHANGED')
    connection.execute(builds.insert().values(tenant_id=current['tenant_id'],
        generation=generation, protocol=PROTOCOL,
        root_generation=current['generation'],
        source_version=lane['source_version'], sampled_at=lane['sampled_at'],
        state='BUILDING', phase='WAVES', wave_after=0, observed_after=0,
        forecast_after=0, wave_count=0, observed_pages=0,
        forecast_pages=0, materials_digest=INITIAL_DIGEST,
        manifest_json=None, error_code=None))
    return _get(connection, current, generation)


def _execution(connection, current, generation, member):
    if requests.preflight(connection):
        saved = requests._row(connection, current, member['source_id'],
                              member['id'], lock=False)
        if saved is not None:
            row = requests._decode(saved, current)
            if row['state'] != 'DONE' or row['lane_generation'] != generation:
                raise raw.Unavailable('BOARD_DTO_REQUEST_CHANGED')
            return row['execution_id']
    from app import console_flight_scope_builds as scopes
    return scopes.execution(connection, current, generation,
                            member['source_id'], member['id'])


def _save(connection, current, job, **values):
    changed = connection.execute(update(builds).where(
        *_key(builds, current, job['generation']),
        builds.c.protocol == PROTOCOL, builds.c.state == job['state'],
        builds.c.phase == job['phase']).values(**values)).rowcount
    if changed != 1:
        raise raw.Unavailable('BOARD_DTO_BUILD_CONFLICT')


def _wave_turn(connection, current, job):
    pending = [member for member in job['lane']['cohort']
               if member['id'] > job['wave_after']]
    if not pending:
        _save(connection, current, job, phase='OBSERVED')
        return 1
    member = pending[0]
    value = materials.wave(connection, current, member['source_id'],
        member['id'], _execution(connection, current, job['generation'], member))
    encoded = _encoded(value, MAX_MATERIAL,
                       'BOARD_DTO_WAVE_MATERIAL_EXCEEDS_BUDGET')
    connection.execute(wave_rows.insert().values(
        tenant_id=current['tenant_id'], generation=job['generation'],
        wave_id=member['id'], protocol=PROTOCOL,
        source_id=member['source_id'], payload_json=encoded))
    _save(connection, current, job, wave_after=member['id'],
        wave_count=job['wave_count'] + 1,
        materials_digest=_digest(job['materials_digest'], 'WAVE',
                                 member['id'], encoded))
    return 1


def _page_turn(connection, current, job, kind):
    cursor_name = 'observed_after' if kind == 'OBSERVED' else 'forecast_after'
    count_name = 'observed_pages' if kind == 'OBSERVED' else 'forecast_pages'
    after = job[cursor_name]
    unit = (lanes.page(connection, current, job['generation'], after=after,
                       limit=dto.MAX_PAGE) if kind == 'OBSERVED'
            else forecasts.page(connection, current, job['generation'],
                                after=after, limit=dto.MAX_PAGE))
    items = unit['items']
    next_cursor = unit['next']
    if not items:
        _save(connection, current, job,
              phase='FORECAST' if kind == 'OBSERVED' else 'FINALIZE')
        return 1
    names = {member['id']: member['name'] for member in job['lane']['cohort']}
    value = dto.lane_page(kind, items, names=names, after=after,
                          next_cursor=next_cursor)
    encoded = _encoded(value, MAX_PAGE, 'BOARD_DTO_PAGE_EXCEEDS_BUDGET')
    ordinal = job[count_name] + 1
    connection.execute(page_rows.insert().values(
        tenant_id=current['tenant_id'], generation=job['generation'],
        kind=kind, ordinal=ordinal, protocol=PROTOCOL, after_cursor=after,
        next_cursor=next_cursor, payload_json=encoded))
    terminal = (job['lane']['cursor']['merged'] if kind == 'OBSERVED'
                else job['lane']['cursor']['forecast']['runs'])
    new_after = next_cursor if next_cursor is not None else terminal
    values = {cursor_name: new_after, count_name: ordinal,
              'materials_digest': _digest(job['materials_digest'], kind,
                                          ordinal, encoded)}
    if next_cursor is None:
        values['phase'] = 'FORECAST' if kind == 'OBSERVED' else 'FINALIZE'
    _save(connection, current, job, **values)
    return 1


def _capacity(job):
    checkpoint = job['lane']['cursor']['forecast']
    return dict(tenant=job['tenant_id'], generation=job['root_generation'],
        version=job['source_version'],
        rates=[[row[0], row[1] * 8 / 1_000_000, row[3]]
               for row in checkpoint['sources']],
        waves=[list(row) for row in checkpoint['waves']])


def _finalize(connection, current, job):
    from app import console_flight_backlog_totals as backlog
    idle = idle_builds.attached_results(connection, current, job['generation'])
    idle_by_source = {value['source_id']: value['idle_breakdown']
                      for value in idle}
    descriptions = [[member['id'], member['source_id'], member['name']]
                    for member in job['lane']['cohort']]
    source_ids = sorted({member['source_id'] for member in job['lane']['cohort']})
    backlog_by_source = {source: backlog.source_total(
        connection, current, source) for source in source_ids}
    saved_waves = list(connection.execute(select(
        func.substr(wave_rows.c.payload_json, 1, MAX_MATERIAL + 1)).where(
            wave_rows.c.tenant_id == current['tenant_id'],
            wave_rows.c.generation == job['generation']).order_by(
                wave_rows.c.wave_id)).scalars())
    if len(saved_waves) != job['wave_count']:
        raise raw.Unavailable('BOARD_DTO_GOVERNANCE_COVERAGE_CHANGED')
    runs = {}
    try:
        for encoded in saved_waves:
            material = dto.validate_wave(_load(
                encoded, MAX_MATERIAL, 'BOARD_DTO_MATERIAL_INCOMPATIBLE'))
            if material['run_id'] is not None:
                previous = runs.setdefault(material['run_id'], material['run'])
                if previous != material['run']:
                    raise ValueError('Private DTO run scalar changed')
        settings = materials._payload(connection, current, 'runtime_settings', 1)
    except (ValueError, TypeError, KeyError, OverflowError) as error:
        raise raw.Unavailable('BOARD_DTO_GOVERNANCE_INPUT_INCOMPATIBLE') from error
    governance_by_run = governance.snapshot(connection, current, runs,
        settings, _capacity(job), backlog_by_source)
    value = dto.paged_manifest(generation=job['root_generation'],
        lane_generation=job['generation'], source_version=job['source_version'],
        sampled_at=job['sampled_at'], wave_descriptions=descriptions,
        idle_by_source=idle_by_source, wave_count=job['wave_count'],
        observed_page_count=job['observed_pages'],
        forecast_page_count=job['forecast_pages'],
        materials_digest=job['materials_digest'], capacity_basis=_capacity(job),
        backlog_by_source=backlog_by_source,
        restore_governance_by_run=governance_by_run)
    encoded = _encoded(value, MAX_MANIFEST,
                       'BOARD_DTO_MANIFEST_EXCEEDS_BUDGET')
    _save(connection, current, job, state='DONE', phase='DONE',
          manifest_json=encoded)
    return 1


def advance(connection, current, generation):
    """Advance exactly one bounded material unit through the Root owner."""
    job = _get(connection, current, generation, lock=True)
    if job['state'] == 'DONE':
        return dict(used=0, done=True, phase='DONE')
    if job['state'] != 'BUILDING':
        raise raw.Unavailable('BOARD_DTO_BUILD_ABORTED')
    used = {'WAVES': _wave_turn, 'OBSERVED': lambda c, s, j:
            _page_turn(c, s, j, 'OBSERVED'), 'FORECAST': lambda c, s, j:
            _page_turn(c, s, j, 'FORECAST'), 'FINALIZE': _finalize
            }[job['phase']](connection, current, job)
    saved = _get(connection, current, generation)
    return dict(used=used, done=saved['state'] == 'DONE',
                phase=saved['phase'])


def _next_generation(connection, current):
    active = connection.scalar(select(builds.c.generation).where(
        builds.c.tenant_id == current['tenant_id'],
        builds.c.root_generation == current['generation'],
        builds.c.source_version == current['version'],
        builds.c.protocol == PROTOCOL, builds.c.state == 'BUILDING')
        .order_by(builds.c.generation).limit(1))
    if active is not None:
        return active, False
    # A DONE request is only one member. Let the shared driver finish the
    # others, and never enroll a sealed lane from an earlier Root version.
    peer = requests.requests.alias('peer')
    candidate = connection.scalar(select(requests.requests.c.lane_generation)
        .join(lanes.jobs, (lanes.jobs.c.tenant_id == requests.requests.c.tenant_id)
            & (lanes.jobs.c.generation == requests.requests.c.lane_generation))
        .where(requests.requests.c.tenant_id == current['tenant_id'],
            lanes.jobs.c.root_generation == current['generation'],
            lanes.jobs.c.source_version == current['version'],
            ~exists(select(peer.c.wave_id).where(
                peer.c.tenant_id == current['tenant_id'],
                peer.c.generation == current['generation'],
                peer.c.lane_generation == requests.requests.c.lane_generation,
                peer.c.state != 'DONE')),
            requests.requests.c.generation == current['generation'],
            requests.requests.c.protocol == requests.PROTOCOL,
            requests.requests.c.state == 'DONE',
            requests.requests.c.lane_generation.is_not(None),
            ~exists(select(builds.c.generation).where(
                builds.c.tenant_id == current['tenant_id'],
                builds.c.generation == requests.requests.c.lane_generation)))
        .order_by(requests.requests.c.updated_at,
                  requests.requests.c.source_id,
                  requests.requests.c.wave_id).limit(1))
    return (candidate, candidate is not None)


def work_pending(connection, current):
    """Bounded private-journal probe; never inspects operational entities."""
    preflight(connection, mandatory=True)
    generation, _new = _next_generation(connection, current)
    return generation is not None


def advance_next(connection, current):
    """Use one shared Root turn to enroll or advance the oldest private DTO."""
    preflight(connection, mandatory=True)
    generation, new = _next_generation(connection, current)
    if generation is None:
        return dict(used=0, done=True, phase='IDLE')
    if new:
        job = begin(connection, current, generation)
        return dict(used=1, done=False, phase=job['phase'],
                    lane_generation=generation)
    result = advance(connection, current, generation)
    return dict(result, lane_generation=generation)


def manifest(connection, current, generation):
    job = _get(connection, current, generation)
    if job['state'] != 'DONE':
        raise raw.Unavailable('BOARD_DTO_NOT_READY')
    return _load(job['manifest_json'], MAX_MANIFEST,
                 'BOARD_DTO_MANIFEST_INCOMPATIBLE')
