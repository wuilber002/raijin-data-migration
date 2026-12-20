"""Resumable verification of persisted private flight-board DTO children."""
import re

from sqlalchemy import (BigInteger, Column, Index, Integer, MetaData, String,
                        Table, inspect, select, update)

from app import console_flight_private_dto as dto
from app import console_flight_private_dto_builds as builds
from app import console_source_raw_epochs as raw


PROTOCOL = 1
PHASES = ('WAVES', 'OBSERVED', 'FORECAST', 'FINALIZE', 'DONE')
metadata = MetaData()
verifications = Table('console_flight_dto_verifications', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('generation', String(32), primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('root_generation', String(32), nullable=False),
    Column('state', String(16), nullable=False),
    Column('phase', String(16), nullable=False),
    Column('wave_after', BigInteger, nullable=False),
    Column('observed_after', BigInteger, nullable=False),
    Column('forecast_after', BigInteger, nullable=False),
    Column('wave_count', Integer, nullable=False),
    Column('observed_pages', Integer, nullable=False),
    Column('forecast_pages', Integer, nullable=False),
    Column('materials_digest', String(64), nullable=False),
    Column('manifest_sha256', String(64), nullable=False),
    Column('error_code', String(80)),
    Index('ix_flight_dto_verification_due', 'tenant_id', 'root_generation',
          'state', 'generation'))


def preflight(connection, *, mandatory=False):
    if mandatory and connection.dialect.name == 'postgresql':
        from app import console_flight_board_reference_jobs as references
        references.validate_indexed_storage(connection, [verifications], 'BOARD_DTO_VERIFICATION_STORAGE')
        return True
    catalog = inspect(connection)
    if not catalog.has_table(verifications.name):
        if mandatory:
            raise raw.Unavailable('BOARD_DTO_VERIFICATION_STORAGE_UNAVAILABLE')
        return False
    try:
        builds._shape(connection, verifications)
    except raw.Unavailable as error:
        raise raw.Unavailable(
            'BOARD_DTO_VERIFICATION_STORAGE_INCOMPATIBLE') from error
    return True


def install(connection):
    if not preflight(connection):
        metadata.create_all(connection)
    preflight(connection, mandatory=True)


def empty(connection):
    preflight(connection, mandatory=True)
    return connection.execute(select(verifications).limit(1)).first() is None


def _key(current, generation):
    return (verifications.c.tenant_id == current['tenant_id'],
            verifications.c.generation == generation)


def _row(connection, current, generation, *, lock=False):
    query = select(verifications).where(*_key(current, generation))
    if lock:
        query = query.with_for_update()
    row = connection.execute(query).mappings().first()
    if (not row or row['protocol'] != PROTOCOL
            or row['root_generation'] != current['generation']
            or row['state'] not in ('VERIFYING', 'DONE', 'ABORTED')
            or row['phase'] not in PHASES
            or (row['state'] == 'DONE') != (row['phase'] == 'DONE')
            or any(type(row[name]) is not int or not 0 <= row[name] < 2**63
                   for name in ('wave_after', 'observed_after', 'forecast_after',
                                'wave_count', 'observed_pages', 'forecast_pages'))
            or any(type(row[name]) is not str
                   or re.fullmatch(r'[a-f0-9]{64}', row[name]) is None
                   for name in ('materials_digest', 'manifest_sha256'))):
        raise raw.Unavailable('BOARD_DTO_VERIFICATION_INCOMPATIBLE')
    return dict(row)


def begin(connection, current, generation):
    builds.preflight(connection, mandatory=True)
    preflight(connection, mandatory=True)
    job = builds._get(connection, current, generation)
    if job['state'] != 'DONE':
        raise raw.Unavailable('BOARD_DTO_NOT_READY')
    existing = connection.execute(select(verifications.c.protocol).where(
        *_key(current, generation))).first()
    if existing:
        return _row(connection, current, generation)
    manifest = builds.manifest(connection, current, generation)
    connection.execute(verifications.insert().values(
        tenant_id=current['tenant_id'], generation=generation,
        protocol=PROTOCOL, root_generation=current['generation'],
        state='VERIFYING', phase='WAVES', wave_after=0, observed_after=0,
        forecast_after=0, wave_count=0, observed_pages=0, forecast_pages=0,
        materials_digest=builds.INITIAL_DIGEST,
        manifest_sha256=manifest['sha256'], error_code=None))
    return _row(connection, current, generation)


def _canonical(raw_value, validator, maximum, code):
    value = builds._load(raw_value, maximum, code)
    try:
        validated = validator(value)
    except (ValueError, TypeError, KeyError, OverflowError) as error:
        raise raw.Unavailable(code) from error
    encoded = builds._encoded(validated, maximum, code)
    if encoded != raw_value:
        raise raw.Unavailable(code)
    return encoded


def _save(connection, current, row, **values):
    changed = connection.execute(update(verifications).where(
        *_key(current, row['generation']),
        verifications.c.state == row['state'],
        verifications.c.phase == row['phase']).values(**values)).rowcount
    if changed != 1:
        raise raw.Unavailable('BOARD_DTO_VERIFICATION_CONFLICT')


def _wave_turn(connection, current, row, job):
    item = connection.execute(select(builds.wave_rows).where(
        builds.wave_rows.c.tenant_id == current['tenant_id'],
        builds.wave_rows.c.generation == row['generation'],
        builds.wave_rows.c.wave_id > row['wave_after'])
        .order_by(builds.wave_rows.c.wave_id).limit(1)).mappings().first()
    if item is None:
        _save(connection, current, row, phase='OBSERVED')
        return
    member = next((value for value in job['lane']['cohort']
                   if value['id'] == item['wave_id']), None)
    if (item['protocol'] != builds.PROTOCOL or member is None
            or item['source_id'] != member['source_id']):
        raise raw.Unavailable('BOARD_DTO_WAVE_INCOMPATIBLE')
    encoded = _canonical(item['payload_json'], dto.validate_wave,
                         builds.MAX_MATERIAL, 'BOARD_DTO_WAVE_INCOMPATIBLE')
    _save(connection, current, row, wave_after=item['wave_id'],
          wave_count=row['wave_count'] + 1,
          materials_digest=builds._digest(row['materials_digest'], 'WAVE',
                                          item['wave_id'], encoded))


def _page_turn(connection, current, row, job, kind):
    column = 'observed_after' if kind == 'OBSERVED' else 'forecast_after'
    count = 'observed_pages' if kind == 'OBSERVED' else 'forecast_pages'
    item = connection.execute(select(builds.page_rows).where(
        builds.page_rows.c.tenant_id == current['tenant_id'],
        builds.page_rows.c.generation == row['generation'],
        builds.page_rows.c.kind == kind,
        builds.page_rows.c.ordinal > row[column])
        .order_by(builds.page_rows.c.ordinal).limit(1)).mappings().first()
    if item is None:
        _save(connection, current, row,
              phase='FORECAST' if kind == 'OBSERVED' else 'FINALIZE')
        return
    expected = row[count] + 1
    if (item['protocol'] != builds.PROTOCOL or item['ordinal'] != expected
            or item['after_cursor'] != row[column]):
        raise raw.Unavailable('BOARD_DTO_PAGE_CHAIN_INCOMPATIBLE')
    names = {member['id']: member['name'] for member in job['lane']['cohort']}
    encoded = _canonical(item['payload_json'],
        lambda value: dto.validate_lane_page(value, kind, names),
        builds.MAX_PAGE, 'BOARD_DTO_PAGE_INCOMPATIBLE')
    value = builds._load(item['payload_json'], builds.MAX_PAGE,
                         'BOARD_DTO_PAGE_INCOMPATIBLE')
    if (value['after'] != item['after_cursor']
            or value['next'] != item['next_cursor']):
        raise raw.Unavailable('BOARD_DTO_PAGE_CHAIN_INCOMPATIBLE')
    terminal = (job['lane']['cursor']['merged'] if kind == 'OBSERVED'
                else job['lane']['cursor']['forecast']['runs'])
    next_after = item['next_cursor'] if item['next_cursor'] is not None else terminal
    _save(connection, current, row, **{column: next_after, count: expected,
        'materials_digest': builds._digest(row['materials_digest'], kind,
                                           item['ordinal'], encoded)})


def _finalize(connection, current, row, job):
    manifest = builds.manifest(connection, current, row['generation'])
    saved = list(connection.scalars(select(builds.wave_rows.c.payload_json).where(
        builds.wave_rows.c.tenant_id == current['tenant_id'],
        builds.wave_rows.c.generation == row['generation']).order_by(
            builds.wave_rows.c.wave_id).limit(dto.MAX_WAVES + 1)))
    try:
        run_ids = sorted({builds._load(value,
            builds.MAX_MATERIAL, 'BOARD_DTO_WAVE_INCOMPATIBLE').get('run_id')
            for value in saved} - {None})
        governance_ids = sorted(int(value) for value in
            manifest['restore_governance_by_run'])
    except (ValueError, TypeError, KeyError, OverflowError) as error:
        raise raw.Unavailable('BOARD_DTO_VERIFICATION_MISMATCH') from error
    if (manifest['sha256'] != row['manifest_sha256']
            or manifest['materials_digest'] != row['materials_digest']
            or manifest['wave_count'] != row['wave_count']
            or manifest['observed_page_count'] != row['observed_pages']
            or manifest['forecast_page_count'] != row['forecast_pages']
            or job['materials_digest'] != row['materials_digest']
            or len(saved) != row['wave_count']
            or governance_ids != run_ids):
        raise raw.Unavailable('BOARD_DTO_VERIFICATION_MISMATCH')
    _save(connection, current, row, state='DONE', phase='DONE')


def advance(connection, current, generation):
    row = _row(connection, current, generation, lock=True)
    if row['state'] == 'DONE':
        return {'used': 0, 'done': True, 'phase': 'DONE'}
    if row['state'] != 'VERIFYING':
        raise raw.Unavailable('BOARD_DTO_VERIFICATION_ABORTED')
    job = builds._get(connection, current, generation)
    {'WAVES': _wave_turn,
     'OBSERVED': lambda c, s, r, j: _page_turn(c, s, r, j, 'OBSERVED'),
     'FORECAST': lambda c, s, r, j: _page_turn(c, s, r, j, 'FORECAST'),
     'FINALIZE': _finalize}[row['phase']](connection, current, row, job)
    saved = _row(connection, current, generation)
    return {'used': 1, 'done': saved['state'] == 'DONE', 'phase': saved['phase']}


def _next(connection, current):
    active = connection.scalar(select(verifications.c.generation).where(
        verifications.c.tenant_id == current['tenant_id'],
        verifications.c.root_generation == current['generation'],
        verifications.c.generation.in_(select(builds.builds.c.generation).where(
            builds.builds.c.tenant_id == current['tenant_id'],
            builds.builds.c.root_generation == current['generation'],
            builds.builds.c.source_version == current['version'])),
        verifications.c.state == 'VERIFYING').order_by(
            verifications.c.generation).limit(1))
    if active:
        return active, False
    candidate = connection.scalar(select(builds.builds.c.generation).where(
        builds.builds.c.tenant_id == current['tenant_id'],
        builds.builds.c.root_generation == current['generation'],
        builds.builds.c.source_version == current['version'],
        builds.builds.c.state == 'DONE',
        ~select(verifications.c.generation).where(
            verifications.c.tenant_id == current['tenant_id'],
            verifications.c.generation == builds.builds.c.generation).exists()
        ).order_by(builds.builds.c.generation).limit(1))
    return candidate, candidate is not None


def work_pending(connection, current):
    preflight(connection, mandatory=True)
    return _next(connection, current)[0] is not None


def advance_next(connection, current):
    generation, new = _next(connection, current)
    if generation is None:
        return {'used': 0, 'done': True, 'phase': 'IDLE'}
    if new:
        row = begin(connection, current, generation)
        return {'used': 1, 'done': False, 'phase': row['phase'],
                'lane_generation': generation}
    return dict(advance(connection, current, generation),
                lane_generation=generation)
