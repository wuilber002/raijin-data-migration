"""Durable private owner for one exact public flight-board scope.

Enrollment reads only the applied scope index.  It does not inspect operational
tables, start a lane, schedule public work or approve a reader.  Later bounded
units may attach references/capacity/lane evidence to this immutable cohort.
"""
import json
import math
import re
import uuid
from datetime import datetime, timezone

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Float, Index,
                        Integer, MetaData, String, Table, Text, func, inspect,
                        and_, delete, select, update)

from app import console_flight_scope_waves as scope_waves
from app import console_source_raw_epochs as raw
from app.console_read_facts import timestamp


PROTOCOL = 1
MAX_MEMBERSHIP = 65536
MAX_BASIS = 2 * 1024 * 1024
SCOPE_TYPES = frozenset(('GLOBAL', 'SOURCE', 'RUN', 'PROJECT'))
PHASES = frozenset(('ADMITTED', 'REFERENCES', 'CAPACITY', 'LANE', 'DTO',
                    'VERIFY', 'DONE'))
metadata = MetaData()
heads = Table('console_flight_scope_build_heads', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('scope_type', String(16), primary_key=True),
    Column('scope_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('generation', String(32), nullable=False))
builds = Table('console_flight_scope_builds', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('generation', String(32), primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('root_generation', String(32), nullable=False),
    Column('source_version', BigInteger, nullable=False),
    Column('scope_type', String(16), nullable=False),
    Column('scope_id', BigInteger, nullable=False),
    Column('state', String(16), nullable=False),
    Column('phase', String(16), nullable=False),
    Column('sampled_at', DateTime(timezone=True), nullable=False),
    Column('wave_count', Integer, nullable=False),
    Column('source_count', Integer, nullable=False),
    Column('truncated', Boolean, nullable=False),
    Column('membership_json', Text, nullable=False),
    Column('lane_generation', String(32)),
    Column('lane_state', String(16), nullable=False),
    Column('basis_json', Text),
    Column('error_code', String(80)),
    Index('ix_flight_scope_build_due', 'tenant_id', 'root_generation',
          'state', 'generation'),
    Index('ix_flight_scope_build_owner', 'tenant_id', 'scope_type',
          'scope_id', 'source_version'))
member_rows = Table('console_flight_scope_build_members', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('generation', String(32), primary_key=True),
    Column('wave_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('ordinal', Integer, nullable=False),
    Column('source_id', BigInteger, nullable=False),
    Column('execution_id', String(32)),
    Column('state', String(16), nullable=False),
    Column('phase', String(16), nullable=False),
    Column('updated_at', DateTime(timezone=True), nullable=False),
    Index('ix_flight_scope_member_due', 'tenant_id', 'generation', 'state',
          'ordinal', 'wave_id'))
source_rows = Table('console_flight_scope_build_sources', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('generation', String(32), primary_key=True),
    Column('source_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('ordinal', Integer, nullable=False),
    Column('capacity_generation', String(32)),
    Column('state', String(16), nullable=False),
    Column('phase', String(16), nullable=False),
    Column('configured_mbps', Float),
    Column('effective_mbps', Float),
    Column('basis', String(40)),
    Column('sampled_at', DateTime(timezone=True)),
    Column('updated_at', DateTime(timezone=True), nullable=False),
    Index('ix_flight_scope_source_due', 'tenant_id', 'generation', 'state',
          'ordinal', 'source_id'))


def _shape(connection, table):
    catalog = inspect(connection)
    if not catalog.has_table(table.name):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_STORAGE_UNAVAILABLE')
    actual = {column['name']: column
              for column in catalog.get_columns(table.name)}
    if (set(actual) != set(table.c.keys())
            or catalog.get_pk_constraint(table.name).get(
                'constrained_columns')
            != [column.name for column in table.primary_key]):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_STORAGE_INCOMPATIBLE')
    for column in table.c:
        field = actual[column.name]
        compatible = isinstance(field['type'], type(column.type))
        if connection.dialect.name == 'sqlite' and isinstance(
                column.type, BigInteger):
            compatible = isinstance(field['type'], Integer)
        if isinstance(column.type, String) and not isinstance(column.type, Text):
            compatible = compatible and field['type'].length == column.type.length
        if (isinstance(column.type, DateTime)
                and connection.dialect.name == 'postgresql'):
            compatible = compatible and field['type'].timezone
        if not compatible or field['nullable'] != column.nullable:
            raise raw.Unavailable('FLIGHT_SCOPE_BUILD_STORAGE_INCOMPATIBLE')
    indices = {item['name']: item['column_names']
               for item in catalog.get_indexes(table.name)}
    if any(indices.get(index.name) != [column.name
            for column in index.columns] for index in table.indexes):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_STORAGE_INCOMPATIBLE')


def preflight(connection, *, mandatory=False):
    catalog = inspect(connection)
    present = [catalog.has_table(table.name) for table in metadata.sorted_tables]
    if not any(present) and not mandatory:
        return False
    if not all(present):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_STORAGE_INCOMPATIBLE')
    for table in metadata.sorted_tables:
        _shape(connection, table)
    return True


def install(connection):
    if not preflight(connection):
        metadata.create_all(connection)
    preflight(connection, mandatory=True)


def empty(connection):
    preflight(connection, mandatory=True)
    return all(connection.execute(select(table).limit(1)).first() is None
               for table in (heads, builds, member_rows, source_rows))


def _scope(*, source_id=None, run_id=None, project_id=None):
    selected = [('SOURCE', source_id), ('RUN', run_id),
                ('PROJECT', project_id)]
    selected = [(kind, identity) for kind, identity in selected
                if identity is not None]
    if len(selected) > 1 or any(type(identity) is not int or identity <= 0
                                for _kind, identity in selected):
        raise ValueError('Invalid private flight-board scope')
    return selected[0] if selected else ('GLOBAL', 0)


def _decode_membership(value):
    if type(value) is not str or len(value) > MAX_MEMBERSHIP:
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_MEMBERSHIP_INCOMPATIBLE')
    try:
        values = json.loads(value)
    except (ValueError, TypeError, RecursionError) as error:
        raise raw.Unavailable(
            'FLIGHT_SCOPE_BUILD_MEMBERSHIP_INCOMPATIBLE') from error
    if (type(values) is not list or len(values) > scope_waves.MAX_SCOPE_WAVES
            or any(type(item) is not dict
                   or set(item) != {'wave_id', 'source_id'}
                   or type(item['wave_id']) is not int
                   or not 0 < item['wave_id'] < 2**63
                   or type(item['source_id']) is not int
                   or not 0 < item['source_id'] < 2**63
                   for item in values)
            or len({item['wave_id'] for item in values}) != len(values)):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_MEMBERSHIP_INCOMPATIBLE')
    return values


def _get(connection, current, generation, *, lock=False):
    if (type(generation) is not str
            or re.fullmatch(r'[a-f0-9]{32}', generation) is None):
        raise ValueError('Invalid private flight scope build identity')
    query = select(*(func.substr(column, 1,
        (MAX_MEMBERSHIP if column.name == 'membership_json'
         else MAX_BASIS) + 1).label(column.name)
        if column.name in ('membership_json', 'basis_json') else column
        for column in builds.c)).where(
            builds.c.tenant_id == current['tenant_id'],
            builds.c.generation == generation)
    if lock:
        query = query.with_for_update()
    row = connection.execute(query).mappings().first()
    if (not row or row['protocol'] != PROTOCOL
            or row['root_generation'] != current['generation']
            or type(row['source_version']) is not int
            or not 0 <= row['source_version'] <= current['version']
            or row['scope_type'] not in SCOPE_TYPES
            or type(row['scope_id']) is not int
            or (row['scope_type'] == 'GLOBAL') != (row['scope_id'] == 0)
            or row['scope_type'] != 'GLOBAL' and row['scope_id'] <= 0
            or row['state'] not in ('BUILDING', 'DONE', 'ABORTED')
            or row['phase'] not in PHASES
            or (row['state'] == 'DONE') != (row['phase'] == 'DONE')
            or timestamp(row['sampled_at']) is None
            or type(row['wave_count']) is not int
            or type(row['source_count']) is not int
            or not 0 <= row['wave_count'] <= scope_waves.MAX_SCOPE_WAVES
            or not 0 <= row['source_count'] <= row['wave_count']
            or type(row['truncated']) is not bool
            or row['lane_state'] not in ('PENDING', 'BUILDING', 'DONE',
                                         'EMPTY')
            or (row['lane_generation'] is None)
            != (row['lane_state'] in ('PENDING', 'EMPTY'))
            or row['lane_generation'] is not None and (
                type(row['lane_generation']) is not str
                or re.fullmatch(r'[a-f0-9]{32}', row['lane_generation'])
                is None)
            or (row['basis_json'] is None)
            != (row['lane_state'] in ('PENDING', 'EMPTY'))
            or row['basis_json'] is not None and (
                type(row['basis_json']) is not str
                or len(row['basis_json']) > MAX_BASIS)
            or row['phase'] not in ('LANE', 'DTO', 'VERIFY', 'DONE')
            and row['lane_state'] != 'PENDING'
            or row['phase'] in ('DTO', 'VERIFY', 'DONE')
            and row['lane_state'] not in ('DONE', 'EMPTY')
            or row['lane_state'] == 'EMPTY' and row['wave_count'] != 0):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_INCOMPATIBLE')
    membership = _decode_membership(row['membership_json'])
    if (len(membership) != row['wave_count']
            or len({item['source_id'] for item in membership})
            != row['source_count']):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_INCOMPATIBLE')
    if row['basis_json'] is not None:
        from app import console_flight_queue_projection as projection
        try:
            basis = json.loads(row['basis_json'])
            if (type(basis) is not dict
                    or set(basis) != {'tenant', 'generation', 'version',
                                      'configured_mbps', 'rates', 'waves'}
                    or basis['tenant'] != current['tenant_id']
                    or basis['generation'] != row['root_generation']
                    or basis['version'] != row['source_version']
                    or [[value[0], value[1]] for value in basis['waves']]
                    != sorted(([item['wave_id'], item['source_id']]
                               for item in membership),
                              key=lambda value: value[0])):
                raise ValueError('Lane basis changed')
            projection.empty(row['sampled_at'], basis['waves'],
                             basis['rates'], basis['configured_mbps'])
        except (ValueError, TypeError, KeyError, RecursionError,
                OverflowError, json.JSONDecodeError) as error:
            raise raw.Unavailable(
                'FLIGHT_SCOPE_BUILD_BASIS_INCOMPATIBLE') from error
    saved = list(connection.execute(select(
        member_rows.c.wave_id, member_rows.c.source_id,
        member_rows.c.ordinal, member_rows.c.protocol,
        member_rows.c.execution_id, member_rows.c.state,
        member_rows.c.phase).where(
            member_rows.c.tenant_id == current['tenant_id'],
            member_rows.c.generation == generation).order_by(
                member_rows.c.ordinal).limit(
                    scope_waves.MAX_SCOPE_WAVES + 1)))
    if (len(saved) != len(membership)
            or [row.ordinal for row in saved] != list(range(len(saved)))
            or any(row.protocol != PROTOCOL
                   or row.wave_id != member['wave_id']
                   or row.source_id != member['source_id']
                   or row.state not in ('WAITING', 'WORKING', 'READY')
                   or row.phase not in ('PENDING', 'OBJECTS', 'ATTEMPTS',
                                        'TASKS', 'RECHECK', 'DONE')
                   or (row.execution_id is None) != (row.phase == 'PENDING')
                   or row.state == 'READY' and row.phase != 'DONE'
                   for row, member in zip(saved, membership))):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_CHILDREN_INCOMPATIBLE')
    if (row['phase'] not in ('ADMITTED', 'REFERENCES')
            and any(child.state != 'READY' for child in saved)):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_CHILDREN_INCOMPLETE')
    expected_sources = list(dict.fromkeys(
        item['source_id'] for item in membership))
    saved_sources = list(connection.execute(select(source_rows).where(
        source_rows.c.tenant_id == current['tenant_id'],
        source_rows.c.generation == generation).order_by(
            source_rows.c.ordinal).limit(
                scope_waves.MAX_SCOPE_WAVES + 1)).mappings())
    if (len(saved_sources) != len(expected_sources)
            or [row['ordinal'] for row in saved_sources]
            != list(range(len(saved_sources)))
            or [row['source_id'] for row in saved_sources] != expected_sources
            or any(row['protocol'] != PROTOCOL
                   or row['state'] not in ('WAITING', 'WORKING', 'READY')
                   or row['phase'] not in ('PENDING', 'CAPTURE',
                                           'CAPACITY_START', 'CAPACITY',
                                           'DONE')
                   or (row['capacity_generation'] is None)
                   != (row['phase'] == 'PENDING')
                   or (row['state'] == 'READY') != (row['phase'] == 'DONE')
                   or (row['phase'] == 'DONE') != all(
                       value is not None for value in (
                           row['configured_mbps'], row['effective_mbps'],
                           row['basis'], row['sampled_at']))
                   or row['configured_mbps'] is not None and (
                       type(row['configured_mbps']) not in (int, float)
                       or not math.isfinite(row['configured_mbps'])
                       or row['configured_mbps'] < 0)
                   or row['effective_mbps'] is not None and (
                       type(row['effective_mbps']) not in (int, float)
                       or not math.isfinite(row['effective_mbps'])
                       or row['effective_mbps'] < 0)
                   or row['basis'] is not None and (
                       type(row['basis']) is not str or not row['basis'])
                   or row['sampled_at'] is not None
                   and timestamp(row['sampled_at']) is None
                   for row in saved_sources)):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_SOURCES_INCOMPATIBLE')
    if (row['phase'] in ('LANE', 'DTO', 'VERIFY', 'DONE')
            and any(source['state'] != 'READY' for source in saved_sources)):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_SOURCES_INCOMPLETE')
    return dict(row, membership=membership)


def _members(connection, current, *, source_id=None, run_id=None,
             project_id=None):
    page = scope_waves.page(connection, current, source_id=source_id,
                            run_id=run_id, project_id=project_id)
    identities = page['wave_ids']
    rows = list(connection.execute(select(scope_waves.waves.c.wave_id,
        scope_waves.waves.c.source_id).where(
        scope_waves.waves.c.tenant_id == current['tenant_id'],
        scope_waves.waves.c.valid.is_(True),
        scope_waves.waves.c.wave_id.in_(identities)))) if identities else []
    owners = {wave_id: source for wave_id, source in rows}
    if set(owners) != set(identities):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_MEMBERSHIP_CHANGED')
    return ([{'wave_id': identity, 'source_id': owners[identity]}
             for identity in identities], page['truncated'])


def _retire_lane(connection, current, job):
    """Release only private captures detached from panel_jobs by lane_turn."""
    from app import console_flight_idle_builds as idle
    from app import console_flight_lane_builds as lane
    from app import console_flight_queue_frames as frames

    generation = job['lane_generation']
    parent = lane._get(connection, current, generation)
    members = sorted((m['wave_id'], m['source_id']) for m in job['membership'])
    if (parent['protocol'] != frames.BUILD_VERSION
            or parent['source_version'] != job['source_version']
            or [(w['id'], w['source_id']) for w in parent['cohort']] != members):
        raise raw.Unavailable('FLIGHT_SCOPE_LANE_OWNERSHIP_CONFLICT')

    # One primary-key lookup batch and one update even for multi-source scopes.
    children = {idle.attached_generation(generation, source): source
                for _, source in members}
    table = idle.jobs
    owned = (table.c.tenant_id == current['tenant_id'],
             table.c.root_generation == current['generation'],
             table.c.protocol == idle.ATTACHED_VERSION,
             table.c.source_version == job['source_version'],
             table.c.generation.in_(children.keys()))
    rows = connection.execute(select(table.c.generation, table.c.source_id,
        table.c.state).where(*owned).with_for_update()).all()
    active = ('CAPTURING', 'BUILDING')
    if (len(rows) != len(children) or any(
            children[row.generation] != row.source_id
            or row.state not in (*active, 'DONE', 'ABORTED') for row in rows)):
        raise raw.Unavailable('FLIGHT_SCOPE_LANE_OWNERSHIP_CONFLICT')
    connection.execute(update(table).where(*owned, table.c.state.in_(active))
                       .values(state='ABORTED', error_code='SCOPE_SUPERSEDED'))
    if parent['state'] == 'BUILDING':
        lane.abort(connection, current, generation, raw.Unavailable('SCOPE_SUPERSEDED'))
    connection.execute(update(builds).where(
        builds.c.tenant_id == current['tenant_id'],
        builds.c.generation == job['generation'],
        builds.c.state == 'BUILDING').values(state='ABORTED', error_code='SCOPE_SUPERSEDED'))


def begin(connection, current, *, source_id=None, run_id=None,
          project_id=None):
    """Freeze one exact applied membership without starting expensive work."""
    preflight(connection, mandatory=True)
    scope_type, scope_id = _scope(source_id=source_id, run_id=run_id,
                                  project_id=project_id)
    members, truncated = _members(connection, current, source_id=source_id,
                                  run_id=run_id, project_id=project_id)
    encoded = json.dumps(members, sort_keys=True, separators=(',', ':'))
    if len(encoded) > MAX_MEMBERSHIP:
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_MEMBERSHIP_TOO_LARGE')
    existing = connection.execute(select(heads.c.generation).where(
        heads.c.tenant_id == current['tenant_id'],
        heads.c.scope_type == scope_type,
        heads.c.scope_id == scope_id)).scalar()
    if existing is not None:
        job = _get(connection, current, existing, lock=True)
        if (job['scope_type'], job['scope_id']) != (scope_type, scope_id):
            raise raw.Unavailable('FLIGHT_SCOPE_BUILD_CONFLICT')
        if (job['source_version'] == current['version']
                and job['membership'] == members
                and job['truncated'] == truncated
                and job['state'] != 'ABORTED'):
            from app import console_flight_scope_labels as labels
            labels.freeze(connection, current, generation=job['generation'],
                scope_type=scope_type, scope_id=scope_id,
                source_version=job['source_version'])
            return job
        if job['phase'] == 'LANE' and job['lane_state'] == 'BUILDING':
            _retire_lane(connection, current, job)
    generation = uuid.uuid4().hex
    connection.execute(builds.insert().values(
        tenant_id=current['tenant_id'], generation=generation,
        protocol=PROTOCOL, root_generation=current['generation'],
        source_version=current['version'], scope_type=scope_type,
        scope_id=scope_id, state='BUILDING', phase='ADMITTED',
        sampled_at=func.now(), wave_count=len(members),
        source_count=len({item['source_id'] for item in members}),
        truncated=truncated, membership_json=encoded, lane_generation=None,
        lane_state='PENDING', basis_json=None, error_code=None))
    from app import console_flight_scope_labels as labels
    labels.freeze(connection, current, generation=generation,
        scope_type=scope_type, scope_id=scope_id,
        source_version=current['version'])
    if members:
        admitted_at = datetime.now(timezone.utc)
        connection.execute(member_rows.insert(), [dict(
            tenant_id=current['tenant_id'], generation=generation,
            wave_id=item['wave_id'], protocol=PROTOCOL, ordinal=ordinal,
            source_id=item['source_id'], execution_id=None,
            state='WAITING', phase='PENDING', updated_at=admitted_at)
            for ordinal, item in enumerate(members)])
        source_ids = list(dict.fromkeys(item['source_id'] for item in members))
        connection.execute(source_rows.insert(), [dict(
            tenant_id=current['tenant_id'], generation=generation,
            source_id=source_id, protocol=PROTOCOL, ordinal=ordinal,
            capacity_generation=None, state='WAITING', phase='PENDING',
            configured_mbps=None, effective_mbps=None, basis=None,
            sampled_at=None, updated_at=admitted_at)
            for ordinal, source_id in enumerate(source_ids)])
    from app import console_read_models as rm
    rm._upsert(connection, heads, dict(tenant_id=current['tenant_id'],
        scope_type=scope_type, scope_id=scope_id, protocol=PROTOCOL,
        generation=generation), ('tenant_id', 'scope_type', 'scope_id'),
        ('protocol', 'generation'))
    return _get(connection, current, generation)


def current(connection, state, *, source_id=None, run_id=None,
            project_id=None):
    """Return only the private owner; this is not a public DTO reader."""
    scope_type, scope_id = _scope(source_id=source_id, run_id=run_id,
                                  project_id=project_id)
    generation = connection.scalar(select(heads.c.generation).where(
        heads.c.tenant_id == state['tenant_id'],
        heads.c.scope_type == scope_type, heads.c.scope_id == scope_id,
        heads.c.protocol == PROTOCOL))
    if generation is None:
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_NOT_ADMITTED')
    return _get(connection, state, generation)


def _lease_extension(before, after, identity):
    """Lease deadline only. Never follow a claim, release or retry as progress."""
    from app import console_completion_inputs as inputs, console_flight_queue_inputs as queue
    from app import console_read_models as rm
    if (not isinstance(before, dict) or not isinstance(after, dict)
            or after.get('t') != 'LEASED' or after.get('queue_owner_mismatch')
            or not queue.known(after)):
        return False
    try:
        old = datetime.fromisoformat(before['lease_expires_at'])
        new = datetime.fromisoformat(after['lease_expires_at'])
        item = queue.packet(after, identity)
        evidence = inputs.packet(queue.KIND, after)
        return (old.tzinfo is not None and new.tzinfo is not None and old < new
                and item['state'] == after['t'] and item['size_bytes'] == after['b']
                and item['priority_score'] == after['priority_score']
                and item['object_id'] == after['object_id']
                and all(item[k] == evidence[k] for k in ('object_id', 'source_id', 'wave_id'))
                and rm.dumps({**before, 'lease_expires_at': after['lease_expires_at']})
                    == rm.dumps(after))
    except (inputs.InputUpgradePending, KeyError, ValueError, TypeError, OverflowError):
        return False


def _session_renewal(before, after):
    """Only the clocks of the same still-active session may move forward."""
    from app import console_auth_statistics as auth, console_read_models as rm
    if (not isinstance(before, dict) or not isinstance(after, dict)
            or after.get('auth_version') != auth.VERSION
            or after.get('session_nav_version') != 1
            or after.get('session_active') is not True
            or after.get('session_history') is not False):
        return False
    try:
        return (datetime.fromisoformat(after['session_issued_at'])
                <= datetime.fromisoformat(before['session_seen_at'])
                < datetime.fromisoformat(after['session_seen_at'])
                <= rm.now() < datetime.fromisoformat(before['auth_expires_at'])
                <= datetime.fromisoformat(after['auth_expires_at'])
                and rm.dumps({**before, 'session_seen_at': after['session_seen_at'],
                              'auth_expires_at': after['auth_expires_at']}) == rm.dumps(after))
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def follow_copy_progress(connection, current, generation, selected, batch):
    """Same Root transaction only. References compare durable milestones,
    not transient bytes, elapsed seconds or lease extensions. Their closure
    and execution fences remain mandatory. Capacity uses segments and
    measurements. Advance the unpublished point BEFORE any lane reads
    elapsed seconds or governance reads remaining bytes. Never relabel a lane.
    """
    from app import console_flight_scope_labels as labels
    from app import console_panel_routing, console_read_models as rm
    if len(selected) != len(batch['ledger']):
        return False
    for item in selected:
        key = item['entity_type'], item['entity_id']
        after = batch['ledger'].get(key)
        if item['bootstrap'] or not after:
            return False
        before = json.loads(batch['previous'].get(key) or 'null')
        if key[0] == 'console_sessions':
            if (item['source_id'] is not None or item['previous_source_id'] is not None
                    or not _session_renewal(before, after)):
                return False
            continue
        if key[0] == 'tasks':
            # Task capture has no source column. Both ledger packets must
            # agree on the source resolved via the applied wave identity.
            if (item['source_id'] is not None or item['previous_source_id'] is not None
                    or not console_panel_routing.transfer_heartbeat(before, after)):
                return False
            continue
        if (not item['source_id'] or item['previous_source_id'] != item['source_id']
                or item['source_id'] != after.get('s')):
            return False
        if key[0] == 'transfer_queue_items':
            # A reason-only READY signal may share this page with a real
            # checkpoint. Require the entire same-owner packet, not just state.
            if rm._unchanged_ready(item, after, batch['previous']):
                continue
            if not _lease_extension(before, after, key[1]):
                return False
        elif key[0] != 'objects' or not console_panel_routing.copy_checkpoint(before, after):
            return False
    owner = connection.execute(select(builds.c.scope_type, builds.c.scope_id)
        .join(heads, and_(heads.c.tenant_id == builds.c.tenant_id,
            heads.c.scope_type == builds.c.scope_type, heads.c.scope_id == builds.c.scope_id,
            heads.c.generation == builds.c.generation)).where(
            heads.c.protocol == PROTOCOL, builds.c.protocol == PROTOCOL,
            builds.c.tenant_id == current['tenant_id'], builds.c.generation == generation,
            builds.c.root_generation == current['generation'],
            builds.c.source_version == current['version'], builds.c.state == 'BUILDING',
            builds.c.phase.in_(('REFERENCES', 'CAPACITY', 'LANE')), builds.c.lane_state == 'PENDING',
            builds.c.lane_generation.is_(None), builds.c.basis_json.is_(None))
        .with_for_update()).first()
    if owner is None:
        return False
    label = labels.labels
    changed = connection.execute(update(label).where(
        label.c.tenant_id == current['tenant_id'], label.c.generation == generation,
        label.c.protocol == labels.PROTOCOL, label.c.root_generation == current['generation'],
        label.c.scope_type == owner.scope_type, label.c.scope_id == owner.scope_id,
        label.c.source_version == current['version'])
        .values(source_version=current['version'] + 1)).rowcount
    if changed != 1:
        return False
    connection.execute(update(builds).where(builds.c.tenant_id == current['tenant_id'],
        builds.c.generation == generation).values(source_version=current['version'] + 1,
        sampled_at=func.now()))
    return True


def _refresh_head(connection, state, generation, remaining, renew):
    """Replace a stale private point only within its admitted membership."""
    from app import console_source_raw_closure as closure
    previous = _get(connection, state, generation, lock=True)
    cost = 1 + previous['wave_count'] + 2 * previous['source_count']
    if cost > remaining or not scope_waves.ready(connection, state):
        return dict(used=0, phase='DEFERRED', done=False)
    kind = previous['scope_type']
    args = {} if kind == 'GLOBAL' else {kind.lower() + '_id': previous['scope_id']}
    members, truncated = _members(connection, state, **args)
    if members != previous['membership'] or truncated != previous['truncated']:
        return dict(used=0, phase='MEMBERSHIP_CHANGED', done=False)
    sources = sorted({m['source_id'] for m in members})
    if not all(closure.ready(connection, state, source) for source in sources):
        if renew and closure.renew_covered(connection, state, sources):
            return dict(used=cost, phase='COVERAGE_REQUESTED', done=False)
        return dict(used=0, phase='CLOSURE_CHANGED', done=False)
    replacement = begin(connection, state, **args)
    return dict(used=cost, phase='READMITTED', done=False,
                generation=replacement['generation'])


def worker_turn(connection, state, generation, remaining, *, refresh=False, renew=False):
    """Advance only the requested current head, at most one unit per Root turn."""
    if type(remaining) is not int or not 2 <= remaining <= 1000:
        raise ValueError('Invalid private scope budget')
    head = connection.execute(select(builds.c.phase, builds.c.source_version, builds.c.state).join(heads, and_(
        heads.c.tenant_id == builds.c.tenant_id,
        heads.c.scope_type == builds.c.scope_type,
        heads.c.scope_id == builds.c.scope_id,
        heads.c.generation == builds.c.generation)).where(
            heads.c.protocol == PROTOCOL, builds.c.protocol == PROTOCOL,
            builds.c.tenant_id == state['tenant_id'],
            builds.c.root_generation == state['generation'],
            builds.c.generation == generation,
            builds.c.state.in_(('BUILDING', 'DONE'))).with_for_update()).first()
    if head is None or head.state == 'DONE' and head.source_version >= state['version']:
        return dict(used=0, phase='INACTIVE', done=False)
    if head.source_version != state['version']:
        if refresh and head.source_version < state['version']:
            return _refresh_head(connection, state, generation, remaining, renew)
        return dict(used=0, phase='STALE', done=False)
    phase = head.phase
    if phase in ('DTO', 'VERIFY'):
        step = dto_turn if phase == 'DTO' else verify_turn
        result = step(connection, state, generation)
    elif phase == 'CAPACITY':
        result = capacity_turn(connection, state, generation, remaining, yield_to_panels=True)
    else:
        step = {'ADMITTED': reference_turn, 'REFERENCES': reference_turn,
                'LANE': lane_turn}.get(phase)
        if step is None:
            raise raw.Unavailable('FLIGHT_SCOPE_BUILD_INCOMPATIBLE')
        result = step(connection, state, generation, remaining)
    if not 0 <= result['used'] <= remaining:
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_BUDGET_EXCEEDED')
    return dict(result, owner_phase=phase, done=phase == 'VERIFY' and result['done'])


def _member(connection, current, generation, *, lock=False):
    query = select(member_rows).where(
        member_rows.c.tenant_id == current['tenant_id'],
        member_rows.c.generation == generation,
        member_rows.c.state != 'READY').order_by(
            member_rows.c.ordinal, member_rows.c.wave_id).limit(1)
    if lock:
        query = query.with_for_update()
    return connection.execute(query).mappings().first()


def _save_member(connection, current, row, **values):
    changed = connection.execute(update(member_rows).where(
        member_rows.c.tenant_id == current['tenant_id'],
        member_rows.c.generation == row['generation'],
        member_rows.c.wave_id == row['wave_id'],
        member_rows.c.protocol == PROTOCOL,
        member_rows.c.state == row['state'],
        member_rows.c.phase == row['phase'])
        .values(updated_at=func.now(), **values)).rowcount
    if changed != 1:
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_CHILD_CONFLICT')


def _recheck(connection, current, row, remaining):
    from app import console_flight_board_attempt_verify as attempt_verify
    from app import console_flight_board_task_verify as task_verify

    if raw.pending(connection, row['source_id']):
        return {'phase': 'REPLAY_PENDING', 'used': 1}
    args = (connection, current, row['source_id'], row['wave_id'],
            row['execution_id'])
    _first, digest = attempt_verify._first(*args)
    stamp, state = attempt_verify._decode(
        attempt_verify._row(connection, row['source_id'], row['wave_id']),
        current, row['source_id'], row['wave_id'], row['execution_id'], digest)
    try:
        attempt_verify._live(connection, stamp)
    except raw.Unavailable as error:
        if str(error) != 'BOARD_ATTEMPT_VERIFY_CHANGED':
            raise
        restarted = attempt_verify.restart_changed(*args,
                                                    work_budget=remaining)
        return {'phase': 'ATTEMPT_RECHECK_STARTED',
                'used': restarted['used']}
    if not state['done']:
        advanced = attempt_verify.advance(*args, work_budget=remaining)
        return {'phase': ('ATTEMPT_RECHECK_READY'
                          if advanced['state']['done']
                          else 'ATTEMPT_RECHECK'), 'used': advanced['used']}
    if remaining < 3:
        return {'phase': 'DEFERRED', 'used': 1}
    attempt = attempt_verify.compare(*args)
    task = task_verify.compare(*args)
    if attempt.get('agreement') is not True or task.get('agreement') is not True:
        raise raw.Unavailable('FLIGHT_SCOPE_REFERENCE_DISAGREEMENT')
    return {'phase': 'REFERENCES_DONE', 'used': 3,
            'attempt_comparison': attempt, 'task_comparison': task}


def reference_turn(connection, state, generation, remaining):
    """Advance one member reference; never starts capacity or a lane."""
    if type(remaining) is not int or not 2 <= remaining <= 1000:
        raise ValueError('Invalid private scope reference budget')
    job = _get(connection, state, generation, lock=True)
    if job['state'] != 'BUILDING' or job['phase'] not in (
            'ADMITTED', 'REFERENCES'):
        return {'used': 0, 'done': job['phase'] != 'REFERENCES',
                'phase': job['phase']}
    row = _member(connection, state, generation, lock=True)
    if row is None:
        changed = connection.execute(update(builds).where(
            builds.c.tenant_id == state['tenant_id'],
            builds.c.generation == generation,
            builds.c.protocol == PROTOCOL,
            builds.c.state == 'BUILDING',
            builds.c.phase.in_(('ADMITTED', 'REFERENCES')))
            .values(phase='CAPACITY')).rowcount
        if changed != 1:
            raise raw.Unavailable('FLIGHT_SCOPE_BUILD_CONFLICT')
        return {'used': 1, 'done': True, 'phase': 'CAPACITY'}
    if row['phase'] == 'PENDING':
        from app import console_source_raw_closure as closure
        receipt = closure.receipt(connection, state, row['source_id'])
        execution = receipt['execution_id']
        if (type(execution) is not str
                or re.fullmatch(r'[a-f0-9]{32}', execution) is None):
            raise raw.Unavailable('FLIGHT_SCOPE_REFERENCE_IDENTITY_INVALID')
        _save_member(connection, state, row, state='WORKING',
                     phase='OBJECTS', execution_id=execution)
        connection.execute(update(builds).where(
            builds.c.tenant_id == state['tenant_id'],
            builds.c.generation == generation,
            builds.c.phase == 'ADMITTED').values(phase='REFERENCES'))
        return {'used': 1, 'done': False, 'phase': 'OBJECTS',
                'wave_id': row['wave_id']}
    from app import console_source_raw_closure as closure
    receipt = closure.receipt(connection, state, row['source_id'])
    if receipt['execution_id'] != row['execution_id']:
        raise raw.Unavailable('FLIGHT_SCOPE_REFERENCE_CLOSURE_CHANGED')
    if row['phase'] == 'RECHECK':
        result = _recheck(connection, state, row, remaining)
    else:
        from app import console_flight_board_reference_jobs as references
        target = (row['source_id'], row['wave_id'])
        if row['phase'] == 'ATTEMPTS':
            target += ('attempts',)
        elif row['phase'] == 'TASKS':
            target += ('tasks',)
        result = references.residual_turn(connection, state, target, remaining,
                                          _scope_receipt=receipt)
    transition = {
        ('OBJECTS', 'OBJECTS_COMPARED'): 'ATTEMPTS',
        ('ATTEMPTS', 'ATTEMPTS_COMPARED'): 'TASKS',
        ('TASKS', 'TASKS_COMPARED'): 'RECHECK',
        ('RECHECK', 'REFERENCES_DONE'): 'DONE',
    }.get((row['phase'], result['phase']))
    if transition is not None:
        _save_member(connection, state, row,
            state='READY' if transition == 'DONE' else 'WORKING',
            phase=transition)
    return dict(result, done=False, wave_id=row['wave_id'],
                member_phase=transition or row['phase'])


def _source(connection, current, generation, *, lock=False):
    query = select(source_rows).where(
        source_rows.c.tenant_id == current['tenant_id'],
        source_rows.c.generation == generation,
        source_rows.c.state != 'READY').order_by(
            source_rows.c.ordinal, source_rows.c.source_id).limit(1)
    if lock:
        query = query.with_for_update()
    return connection.execute(query).mappings().first()


def _save_source(connection, current, row, **values):
    changed = connection.execute(update(source_rows).where(
        source_rows.c.tenant_id == current['tenant_id'],
        source_rows.c.generation == row['generation'],
        source_rows.c.source_id == row['source_id'],
        source_rows.c.protocol == PROTOCOL,
        source_rows.c.state == row['state'],
        source_rows.c.phase == row['phase'])
        .values(updated_at=func.now(), **values)).rowcount
    if changed != 1:
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_SOURCE_CONFLICT')


def capacity_turn(connection, state, generation, remaining, *, yield_to_panels=False):
    """Advance one source calibration; never starts the shared lane."""
    if type(remaining) is not int or not 2 <= remaining <= 1000:
        raise ValueError('Invalid private scope capacity budget')
    job = _get(connection, state, generation, lock=True)
    if job['state'] != 'BUILDING' or job['phase'] != 'CAPACITY':
        return {'used': 0, 'done': job['phase'] != 'CAPACITY',
                'phase': job['phase']}
    row = _source(connection, state, generation, lock=True)
    if row is None and yield_to_panels:
        from app import console_read_models as rm
        if connection.execute(select(rm.facts.panel_jobs.c.scope_id).where(
                rm.facts.panel_jobs.c.tenant_id == state['tenant_id'],
                rm.facts.panel_jobs.c.due_at <= rm.now()).limit(1)).first():
            return {'used': 1, 'done': False, 'phase': 'PANEL_PENDING'}
    if row is None:
        changed = connection.execute(update(builds).where(
            builds.c.tenant_id == state['tenant_id'],
            builds.c.generation == generation,
            builds.c.protocol == PROTOCOL,
            builds.c.state == 'BUILDING',
            builds.c.phase == 'CAPACITY').values(phase='LANE')).rowcount
        if changed != 1:
            raise raw.Unavailable('FLIGHT_SCOPE_BUILD_CONFLICT')
        return {'used': 1, 'done': True, 'phase': 'LANE'}

    from app import console_flight_source_capacity as capacity
    from app import console_source_series_inputs as capture

    source_id = row['source_id']
    if row['phase'] == 'PENDING':
        head = capture._head(connection, state)
        if (head and head['protocol'] == capture.VERSION
                and head['capturing_generation']):
            return {'used': 0, 'done': False, 'phase': 'CAPTURE_BUSY',
                    'source_id': source_id}
        point = capture.begin(connection, state, source_id)
        point_generation = point['generation']
        if (type(point_generation) is not str
                or re.fullmatch(r'[a-f0-9]{32}', point_generation) is None):
            raise raw.Unavailable('FLIGHT_SCOPE_CAPACITY_IDENTITY_INVALID')
        _save_source(connection, state, row, state='WORKING', phase='CAPTURE',
                     capacity_generation=point_generation)
        return {'used': 1, 'done': False, 'phase': 'CAPTURE_STARTED',
                'source_id': source_id}

    point = capture._get(connection, state, row['capacity_generation'])
    if point['source_id'] != source_id:
        raise raw.Unavailable('FLIGHT_SCOPE_CAPACITY_OWNER_CHANGED')
    if row['phase'] == 'CAPTURE':
        if point['state'] == 'ABORTED':
            raise raw.Unavailable('FLIGHT_SCOPE_CAPACITY_CAPTURE_ABORTED')
        used = (1 if point['state'] == 'SEALED' else capture.advance(
            connection, state, row['capacity_generation'],
            limit=max(1, remaining - 1)))
        point = capture._get(connection, state, row['capacity_generation'])
        if point['state'] == 'SEALED':
            _save_source(connection, state, row, phase='CAPACITY_START')
            return {'used': min(remaining, used + 1), 'done': False,
                    'phase': 'CAPTURE_READY', 'source_id': source_id}
        return {'used': used, 'done': False, 'phase': 'CAPTURE',
                'source_id': source_id}
    if point['state'] != 'SEALED':
        raise raw.Unavailable('FLIGHT_SCOPE_CAPACITY_CAPTURE_CHANGED')
    if row['phase'] == 'CAPACITY_START':
        capacity.begin_from_capture(connection, state,
                                    row['capacity_generation'],
                                    _enqueue=False)
        _save_source(connection, state, row, phase='CAPACITY')
        return {'used': 1, 'done': False, 'phase': 'CAPACITY_STARTED',
                'source_id': source_id}

    capacity_job = capacity._get(connection, state,
                                 row['capacity_generation'])
    if (capacity_job['source_id'] != source_id
            or capacity_job['source_version'] != point['source_version']):
        raise raw.Unavailable('FLIGHT_SCOPE_CAPACITY_RESULT_CHANGED')
    if capacity_job['state'] != 'DONE':
        used, _done = capacity.advance_generation(
            connection, state, row['capacity_generation'],
            max(1, remaining - 1))
        return {'used': used, 'done': False, 'phase': 'CAPACITY',
                'source_id': source_id}
    answer = capacity.result(connection, state, row['capacity_generation'])
    profile = answer['profile']
    configured = capacity_job['data']['configured']
    effective = profile['effective_mbps']
    basis = profile['basis']
    if (type(configured) not in (int, float)
            or type(effective) not in (int, float)
            or not math.isfinite(configured) or configured < 0
            or not math.isfinite(effective) or effective < 0
            or type(basis) is not str or not basis or len(basis) > 40
            or answer['source_id'] != source_id
            or answer['source_version'] != point['source_version']
            or timestamp(answer['sampled_at']) is None):
        raise raw.Unavailable('FLIGHT_SCOPE_CAPACITY_RESULT_INVALID')
    _save_source(connection, state, row, state='READY', phase='DONE',
                 configured_mbps=float(configured),
                 effective_mbps=float(effective), basis=basis,
                 sampled_at=timestamp(answer['sampled_at']))
    return {'used': 1, 'done': False, 'phase': 'CAPACITY_READY',
            'source_id': source_id}


def _lane_basis(connection, state, job):
    from app import console_flight_board_requests as requests
    from app import console_flight_queue_projection as projection

    sources = list(connection.execute(select(source_rows).where(
        source_rows.c.tenant_id == state['tenant_id'],
        source_rows.c.generation == job['generation']).order_by(
            source_rows.c.source_id)).mappings())
    if (len(sources) != job['source_count']
            or any(row['state'] != 'READY' or row['phase'] != 'DONE'
                   for row in sources)):
        raise raw.Unavailable('FLIGHT_SCOPE_CAPACITY_INCOMPLETE')
    rates = [[row['source_id'], row['effective_mbps'], row['basis']]
             for row in sources]
    waves = sorted(([item['wave_id'], item['source_id'],
        requests._wave_name(connection, state, item['source_id'],
                            item['wave_id'])]
        for item in job['membership']), key=lambda value: value[0])
    basis = dict(tenant=state['tenant_id'], generation=state['generation'],
                 version=state['version'], configured_mbps=0.,
                 rates=rates, waves=waves)
    projection.empty(job['sampled_at'], waves, rates, 0.)
    encoded = json.dumps(basis, sort_keys=True, separators=(',', ':'),
                         ensure_ascii=True, allow_nan=False)
    if len(encoded) > MAX_BASIS:
        raise raw.Unavailable('FLIGHT_SCOPE_LANE_BASIS_TOO_LARGE')
    return basis, encoded


def _refresh_expired_capacity(connection, state, job):
    from app import console_flight_board_requests as requests
    from app import console_read_models as rm

    now = rm.now()
    expired = connection.execute(select(source_rows).where(
        source_rows.c.tenant_id == state['tenant_id'],
        source_rows.c.generation == job['generation'],
        source_rows.c.state == 'READY',
        source_rows.c.phase == 'DONE',
        source_rows.c.basis == 'ACTIVE_SNAPSHOT').order_by(
            source_rows.c.ordinal).limit(1)).mappings().first()
    if (expired is None or (now - timestamp(expired['sampled_at'])).total_seconds()
            <= requests.MAX_CAPACITY_AGE_SECONDS):
        return False
    changed = connection.execute(update(source_rows).where(
        source_rows.c.tenant_id == state['tenant_id'],
        source_rows.c.generation == job['generation'],
        source_rows.c.source_id == expired['source_id'],
        source_rows.c.protocol == PROTOCOL,
        source_rows.c.state == 'READY', source_rows.c.phase == 'DONE')
        .values(capacity_generation=None, state='WAITING', phase='PENDING',
                configured_mbps=None, effective_mbps=None, basis=None,
                sampled_at=None, updated_at=func.now())).rowcount
    if changed != 1:
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_SOURCE_CONFLICT')
    changed = connection.execute(update(builds).where(
        builds.c.tenant_id == state['tenant_id'],
        builds.c.generation == job['generation'],
        builds.c.protocol == PROTOCOL, builds.c.state == 'BUILDING',
        builds.c.phase == 'LANE', builds.c.lane_state == 'PENDING')
        .values(phase='CAPACITY')).rowcount
    if changed != 1:
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_CONFLICT')
    return True


def lane_turn(connection, state, generation, remaining):
    """Advance the single exact lane and its attached idle companions."""
    if type(remaining) is not int or not 2 <= remaining <= 1000:
        raise ValueError('Invalid private scope lane budget')
    job = _get(connection, state, generation, lock=True)
    if job['state'] != 'BUILDING' or job['phase'] != 'LANE':
        return {'used': 0, 'done': job['phase'] != 'LANE',
                'phase': job['phase']}
    if job['lane_state'] == 'PENDING':
        if not job['membership']:
            changed = connection.execute(update(builds).where(
                builds.c.tenant_id == state['tenant_id'],
                builds.c.generation == generation,
                builds.c.protocol == PROTOCOL,
                builds.c.state == 'BUILDING', builds.c.phase == 'LANE',
                builds.c.lane_state == 'PENDING')
                .values(phase='DTO', lane_state='EMPTY')).rowcount
            if changed != 1:
                raise raw.Unavailable('FLIGHT_SCOPE_BUILD_CONFLICT')
            return {'used': 1, 'done': True, 'phase': 'DTO'}
        if _refresh_expired_capacity(connection, state, job):
            return {'used': 1, 'done': False,
                    'phase': 'CAPACITY_REFRESH_REQUIRED'}
        from app import console_completion_geometry as geometry
        from app import console_completion_queue_links as links
        if not geometry.ready(connection, state, links.KIND):
            scheduled = geometry.request_replay(
                connection, state, links.KIND, limit=min(remaining, 100))
            return {'used': max(1, scheduled), 'done': False,
                    'phase': 'IDLE_GEOMETRY_PREPARING'}
        if not links.ready(connection, state):
            links.request(connection, state)
            return {'used': 1, 'done': False,
                    'phase': 'IDLE_LINKS_PREPARING'}
        from app import console_flight_idle_builds as idle
        if not idle.attached_admission_available(connection, state):
            return {'used': 1, 'done': False,
                    'phase': 'IDLE_COMPANION_BUSY'}
        from app import console_flight_lane_builds as lane
        from app import console_flight_queue_frames as frames
        from app import console_read_models as rm
        basis, encoded = _lane_basis(connection, state, job)
        lane_generation = frames.begin(connection, state,
            [item['wave_id'] for item in job['membership']], basis)
        idle.begin_attached(connection, state, lane_generation)
        for family in (lane.FAMILY, idle.FAMILY):
            removed = connection.execute(delete(rm.facts.panel_jobs).where(
                rm.facts.panel_jobs.c.tenant_id == state['tenant_id'],
                rm.facts.panel_jobs.c.family == family,
                rm.facts.panel_jobs.c.scope_id == 0)).rowcount
            if removed != 1:
                raise raw.Unavailable('FLIGHT_SCOPE_LANE_OWNERSHIP_CONFLICT')
        changed = connection.execute(update(builds).where(
            builds.c.tenant_id == state['tenant_id'],
            builds.c.generation == generation,
            builds.c.protocol == PROTOCOL, builds.c.state == 'BUILDING',
            builds.c.phase == 'LANE', builds.c.lane_state == 'PENDING')
            .values(lane_generation=lane_generation, lane_state='BUILDING',
                    basis_json=encoded)).rowcount
        if changed != 1:
            raise raw.Unavailable('FLIGHT_SCOPE_BUILD_CONFLICT')
        return {'used': 2, 'done': False, 'phase': 'LANE_STARTED',
                'lane_generation': lane_generation}

    from app import console_flight_idle_builds as idle
    from app import console_flight_lane_builds as lane
    lane_job = lane._get(connection, state, job['lane_generation'])
    used = 0
    lane_done = lane_job['state'] == 'DONE'
    if not lane_done:
        lane_budget = max(1, remaining // 2)
        spent, lane_done = lane.advance(connection, state, lane_budget)
        used += spent
    idle_done = False
    if used < remaining:
        spent, idle_done = idle.advance(connection, state,
                                        max(1, remaining - used))
        used += spent
    if not lane_done or not idle_done:
        return {'used': max(1, used), 'done': False,
                'phase': 'LANE_BUILD',
                'lane_generation': job['lane_generation']}
    lane._get(connection, state, job['lane_generation'])
    idle.attached_results(connection, state, job['lane_generation'])
    changed = connection.execute(update(builds).where(
        builds.c.tenant_id == state['tenant_id'],
        builds.c.generation == generation,
        builds.c.protocol == PROTOCOL, builds.c.state == 'BUILDING',
        builds.c.phase == 'LANE', builds.c.lane_state == 'BUILDING',
        builds.c.lane_generation == job['lane_generation'])
        .values(phase='DTO', lane_state='DONE')).rowcount
    if changed != 1:
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_CONFLICT')
    return {'used': max(1, used), 'done': True, 'phase': 'DTO',
            'lane_generation': job['lane_generation']}


def execution(connection, state, lane_generation, source_id, wave_id):
    """Resolve one exact reference identity for the owned sealed lane."""
    if any(type(value) is not int or value <= 0
           for value in (source_id, wave_id)):
        raise ValueError('Invalid private scope member identity')
    candidates = list(connection.scalars(select(builds.c.generation).where(
        builds.c.tenant_id == state['tenant_id'],
        builds.c.root_generation == state['generation'],
        builds.c.lane_generation == lane_generation).limit(2)))
    if len(candidates) != 1:
        raise raw.Unavailable('FLIGHT_SCOPE_LANE_OWNER_AMBIGUOUS')
    job = _get(connection, state, candidates[0])
    if (job['state'] != 'BUILDING' or job['phase'] not in (
            'DTO', 'VERIFY') or job['lane_state'] != 'DONE'):
        raise raw.Unavailable('FLIGHT_SCOPE_LANE_OWNER_CHANGED')
    row = connection.execute(select(member_rows).where(
        member_rows.c.tenant_id == state['tenant_id'],
        member_rows.c.generation == job['generation'],
        member_rows.c.wave_id == wave_id,
        member_rows.c.source_id == source_id).limit(1)).mappings().first()
    if (row is None or row['protocol'] != PROTOCOL
            or row['state'] != 'READY' or row['phase'] != 'DONE'
            or type(row['execution_id']) is not str
            or re.fullmatch(r'[a-f0-9]{32}', row['execution_id']) is None):
        raise raw.Unavailable('FLIGHT_SCOPE_REFERENCE_IDENTITY_CHANGED')
    return row['execution_id']


def dto_turn(connection, state, generation):
    """Advance one persisted DTO unit for the owned lane."""
    job = _get(connection, state, generation, lock=True)
    if job['state'] != 'BUILDING' or job['phase'] != 'DTO':
        return {'used': 0, 'done': job['phase'] != 'DTO',
                'phase': job['phase']}
    if job['lane_state'] == 'EMPTY':
        changed = connection.execute(update(builds).where(
            builds.c.tenant_id == state['tenant_id'],
            builds.c.generation == generation,
            builds.c.protocol == PROTOCOL, builds.c.state == 'BUILDING',
            builds.c.phase == 'DTO', builds.c.lane_state == 'EMPTY')
            .values(phase='VERIFY')).rowcount
        if changed != 1:
            raise raw.Unavailable('FLIGHT_SCOPE_BUILD_CONFLICT')
        return {'used': 1, 'done': True, 'phase': 'VERIFY'}
    from app import console_flight_private_dto_builds as dto_builds
    admitted = connection.execute(select(dto_builds.builds.c.protocol).where(
        dto_builds.builds.c.tenant_id == state['tenant_id'],
        dto_builds.builds.c.generation == job['lane_generation'])).first()
    if admitted is None:
        dto = dto_builds.begin_scope(connection, state, job['lane_generation'],
                                     generation)
        return {'used': 1, 'done': False, 'phase': dto['phase'],
                'lane_generation': job['lane_generation']}
    result = dto_builds.advance(connection, state, job['lane_generation'])
    if result['done']:
        changed = connection.execute(update(builds).where(
            builds.c.tenant_id == state['tenant_id'],
            builds.c.generation == generation,
            builds.c.protocol == PROTOCOL, builds.c.state == 'BUILDING',
            builds.c.phase == 'DTO', builds.c.lane_state == 'DONE',
            builds.c.lane_generation == job['lane_generation'])
            .values(phase='VERIFY')).rowcount
        if changed != 1:
            raise raw.Unavailable('FLIGHT_SCOPE_BUILD_CONFLICT')
    return dict(result, phase='VERIFY' if result['done'] else result['phase'],
                lane_generation=job['lane_generation'])


def verify_turn(connection, state, generation):
    """Advance one independent persisted verification unit."""
    job = _get(connection, state, generation, lock=True)
    if job['state'] != 'BUILDING' or job['phase'] != 'VERIFY':
        return {'used': 0, 'done': job['state'] == 'DONE',
                'phase': job['phase']}
    if job['lane_state'] == 'EMPTY':
        changed = connection.execute(update(builds).where(
            builds.c.tenant_id == state['tenant_id'],
            builds.c.generation == generation,
            builds.c.protocol == PROTOCOL, builds.c.state == 'BUILDING',
            builds.c.phase == 'VERIFY', builds.c.lane_state == 'EMPTY')
            .values(state='DONE', phase='DONE')).rowcount
        if changed != 1:
            raise raw.Unavailable('FLIGHT_SCOPE_BUILD_CONFLICT')
        return {'used': 1, 'done': True, 'phase': 'DONE'}
    from app import console_flight_private_dto_verifications as verification
    admitted = connection.execute(select(
        verification.verifications.c.protocol).where(
            verification.verifications.c.tenant_id == state['tenant_id'],
            verification.verifications.c.generation
            == job['lane_generation'])).first()
    if admitted is None:
        row = verification.begin(connection, state, job['lane_generation'])
        return {'used': 1, 'done': False, 'phase': row['phase'],
                'lane_generation': job['lane_generation']}
    result = verification.advance(connection, state, job['lane_generation'])
    if result['done']:
        changed = connection.execute(update(builds).where(
            builds.c.tenant_id == state['tenant_id'],
            builds.c.generation == generation,
            builds.c.protocol == PROTOCOL, builds.c.state == 'BUILDING',
            builds.c.phase == 'VERIFY', builds.c.lane_state == 'DONE',
            builds.c.lane_generation == job['lane_generation'])
            .values(state='DONE', phase='DONE')).rowcount
        if changed != 1:
            raise raw.Unavailable('FLIGHT_SCOPE_BUILD_CONFLICT')
    return dict(result, lane_generation=job['lane_generation'])
