"""Protected private flight-board publication pointers.

Promotion requires repeated exact matches for one unchanged owner/material.
This module exposes no HTTP route, installs no scheduler and does not enable a
reader; it only records and verifies the candidate that may be considered by a
later explicit rollout.
"""
import re

from sqlalchemy import (BigInteger, Column, DateTime, Index, Integer, MetaData,
                        String, Table, func, inspect, select)

from app import console_flight_private_comparisons as comparisons
from app import console_flight_private_public as private_public
from app import console_flight_scope_builds as scopes
from app import console_source_raw_epochs as raw
from app.console_read_facts import timestamp


PROTOCOL = 1
MIN_MATCHES = 3
MIN_MATCH_SPAN_SECONDS = 60
metadata = MetaData()
pointers = Table('console_flight_private_publications', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('scope_type', String(16), primary_key=True),
    Column('scope_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('root_generation', String(32), nullable=False),
    Column('source_version', BigInteger, nullable=False),
    Column('scope_generation', String(32), nullable=False),
    Column('material_generation', String(32), nullable=False),
    Column('match_count', Integer, nullable=False),
    Column('first_matched_at', DateTime(timezone=True), nullable=False),
    Column('last_matched_at', DateTime(timezone=True), nullable=False),
    Column('published_at', DateTime(timezone=True), nullable=False),
    Index('ix_flight_private_publication_generation', 'tenant_id',
          'scope_generation', 'material_generation'))


def _shape(connection):
    catalog = inspect(connection)
    if not catalog.has_table(pointers.name):
        raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_STORAGE_UNAVAILABLE')
    actual = {column['name']: column
              for column in catalog.get_columns(pointers.name)}
    if (set(actual) != set(pointers.c.keys())
            or catalog.get_pk_constraint(pointers.name).get(
                'constrained_columns')
            != [column.name for column in pointers.primary_key]):
        raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_STORAGE_INCOMPATIBLE')
    for column in pointers.c:
        field = actual[column.name]
        compatible = isinstance(field['type'], type(column.type))
        if connection.dialect.name == 'sqlite' and isinstance(
                column.type, BigInteger):
            compatible = isinstance(field['type'], Integer)
        if isinstance(column.type, String):
            compatible = compatible and field['type'].length == column.type.length
        if (isinstance(column.type, DateTime)
                and connection.dialect.name == 'postgresql'):
            compatible = compatible and field['type'].timezone
        if not compatible or field['nullable'] != column.nullable:
            raise raw.Unavailable(
                'FLIGHT_PRIVATE_PUBLICATION_STORAGE_INCOMPATIBLE')
    indices = {item['name']: item['column_names']
               for item in catalog.get_indexes(pointers.name)}
    if any(indices.get(index.name) != [column.name
            for column in index.columns] for index in pointers.indexes):
        raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_STORAGE_INCOMPATIBLE')


def preflight(connection, *, mandatory=False):
    if mandatory and connection.dialect.name == 'postgresql':
        # Bound reader-side catalogue round trips. Keep the exact column,
        # primary key and secondary index gates even in read-only sessions.
        from app import console_flight_board_reference_jobs as references
        references.validate_indexed_storage(connection, [pointers], 'FLIGHT_PRIVATE_PUBLICATION_STORAGE')
        return True
    if not inspect(connection).has_table(pointers.name):
        if mandatory:
            raise raw.Unavailable(
                'FLIGHT_PRIVATE_PUBLICATION_STORAGE_UNAVAILABLE')
        return False
    _shape(connection)
    return True


def install(connection):
    if not preflight(connection):
        metadata.create_all(connection)
    preflight(connection, mandatory=True)


def empty(connection):
    preflight(connection, mandatory=True)
    return connection.execute(select(pointers).limit(1)).first() is None


def _material(owner):
    return owner['lane_generation'] or owner['generation']


def _validate(value, current):
    try:
        row = dict(value)
        first = timestamp(row['first_matched_at'])
        last = timestamp(row['last_matched_at'])
        published = timestamp(row['published_at'])
        invalid = (row['protocol'] != PROTOCOL
            or row['tenant_id'] != current['tenant_id']
            or row['root_generation'] != current['generation']
            or row['scope_type'] not in scopes.SCOPE_TYPES
            or type(row['scope_id']) is not int
            or (row['scope_type'] == 'GLOBAL') != (row['scope_id'] == 0)
            or row['scope_type'] != 'GLOBAL' and row['scope_id'] <= 0
            or type(row['source_version']) is not int
            or not 0 <= row['source_version'] <= current['version']
            or any(type(row[name]) is not str
                   or re.fullmatch(r'[a-f0-9]{32}', row[name]) is None
                   for name in ('scope_generation', 'material_generation'))
            or type(row['match_count']) is not int
            or row['match_count'] < MIN_MATCHES
            or first is None or last is None or published is None
            or first > last or last > published
            or (last - first).total_seconds() < MIN_MATCH_SPAN_SECONDS)
    except (KeyError, TypeError, ValueError, OverflowError):
        invalid = True
    if invalid:
        raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_INCOMPATIBLE')
    if row['source_version'] < current['version']:
        raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_STALE')
    return row


def _owner(connection, current, arguments, *, lock=False):
    owner = scopes.current(connection, current, **arguments)
    if lock:
        owner = scopes._get(connection, current, owner['generation'], lock=True)
    if (owner['scope_type'], owner['scope_id']) != scopes._scope(**arguments):
        raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_SCOPE_CHANGED')
    if (owner['state'] != 'DONE' or owner['phase'] != 'DONE'
            or owner['lane_state'] not in ('DONE', 'EMPTY')
            or (owner['lane_state'] == 'DONE')
            != (owner['lane_generation'] is not None)
            or owner['source_version'] != current['version']):
        raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_OWNER_NOT_READY')
    if owner['scope_type'] == 'GLOBAL':
        # A pointer built before the active-only policy may still have the
        # same Root version. Check the bounded projection, never raw objects.
        members, truncated = scopes._members(connection, current)
        if members != owner['membership'] or truncated != owner['truncated']:
            raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_SCOPE_CHANGED')
    return owner


def _pending_board_input(connection, tenant):
    """Two primary-key ranges per inbox, not a scan past many session rows."""
    from app import console_capture_namespace as capture, console_read_models as rm

    # Session state is checked by the HTTP guard, never projected into the
    # board. Unknown kinds and all other changes must still block the read.
    table = rm.changes
    for inbox in capture.for_tenant(connection, tenant):
        base = select(table.c.entity_id).where(table.c.tenant_id == inbox)
        kind = table.c.entity_type
        if connection.scalar(select(
                base.where(kind < 'console_sessions').exists()
                | base.where(kind > 'console_sessions').exists())):
            return True
    return False


def _require_fresh(connection, current, owner, *, reading=False):
    """Reject a proven point while newer Root/raw input is waiting.

    Promotion and rollout require an empty inbox. Reading an existing
    publication excludes only console session changes, never a new Root
    version. Raw changes still use one bounded source-prefix query for
    the frozen membership plus the global settings owner.
    """
    from app import console_capture_namespace as capture

    pending = _pending_board_input if reading else capture.pending
    if pending(connection, current['tenant_id']):
        raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_ROOT_PENDING')
    source_ids = {0}
    source_ids.update(item['source_id'] for item in owner['membership'])
    if owner['scope_type'] == 'SOURCE':
        source_ids.add(owner['scope_id'])
    if connection.execute(select(raw.changes.c.source_id).where(
            raw.changes.c.source_id.in_(sorted(source_ids))).limit(1)).first():
        raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_ORIGINAL_PENDING')


def _arguments(*, source_id=None, run_id=None, project_id=None):
    scope_type, scope_id = scopes._scope(source_id=source_id, run_id=run_id,
                                         project_id=project_id)
    arguments = ({'source_id': scope_id} if scope_type == 'SOURCE' else
                 {'run_id': scope_id} if scope_type == 'RUN' else
                 {'project_id': scope_id} if scope_type == 'PROJECT' else {})
    return scope_type, scope_id, arguments


def promote(connection, current, *, source_id=None, run_id=None,
            project_id=None):
    """Advance one private pointer only after repeated exact equivalence."""
    if connection.get_transaction() is None:
        raise RuntimeError('Private publication requires a transaction')
    preflight(connection, mandatory=True)
    comparisons.preflight(connection, mandatory=True)
    _scope_type, _scope_id, arguments = _arguments(source_id=source_id,
        run_id=run_id, project_id=project_id)
    owner = _owner(connection, current, arguments, lock=True)
    _require_fresh(connection, current, owner)
    material = _material(owner)
    common = (comparisons.receipts.c.tenant_id == current['tenant_id'],
        comparisons.receipts.c.root_generation == current['generation'],
        comparisons.receipts.c.source_version == current['version'],
        comparisons.receipts.c.scope_type == owner['scope_type'],
        comparisons.receipts.c.scope_id == owner['scope_id'],
        comparisons.receipts.c.scope_generation == owner['generation'],
        comparisons.receipts.c.lane_generation == material)
    mismatch = connection.execute(select(comparisons.receipts)
        .where(*common, comparisons.receipts.c.state == 'MISMATCH')
        .limit(1)).mappings().first()
    if mismatch is not None:
        comparisons._validate(mismatch)
        raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_MISMATCH')
    matches = [comparisons._validate(row) for row in connection.execute(select(
        comparisons.receipts).where(
            *common, comparisons.receipts.c.state == 'MATCH').order_by(
                comparisons.receipts.c.compared_at.desc(),
                comparisons.receipts.c.receipt_id.desc()).limit(
                    MIN_MATCHES)).mappings()]
    if (len(matches) < MIN_MATCHES
            or len({row['private_sha256'] for row in matches}) < MIN_MATCHES):
        raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_MATCHES_REQUIRED')
    first = timestamp(matches[-1]['compared_at'])
    last = timestamp(matches[0]['compared_at'])
    if (first is None or last is None
            or (last - first).total_seconds() < MIN_MATCH_SPAN_SECONDS):
        raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_MATCH_SPAN_REQUIRED')
    values = dict(tenant_id=current['tenant_id'],
        scope_type=owner['scope_type'], scope_id=owner['scope_id'],
        protocol=PROTOCOL, root_generation=current['generation'],
        source_version=current['version'], scope_generation=owner['generation'],
        material_generation=material, match_count=len(matches),
        first_matched_at=first, last_matched_at=last,
        published_at=func.now())
    from app import console_read_models as rm
    rm._upsert(connection, pointers, values,
        ('tenant_id', 'scope_type', 'scope_id'),
        tuple(name for name in values if name not in (
            'tenant_id', 'scope_type', 'scope_id')))
    saved = connection.execute(select(pointers).where(
        pointers.c.tenant_id == current['tenant_id'],
        pointers.c.scope_type == owner['scope_type'],
        pointers.c.scope_id == owner['scope_id'])).mappings().one()
    current_owner = _owner(connection, current, arguments)
    if (current_owner['generation'] != owner['generation']
            or _material(current_owner) != material):
        raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_OWNER_CHANGED')
    _require_fresh(connection, current, current_owner)
    result = _validate(saved, current)
    from app import console_flight_private_reader as reader
    reader.notify_publication(connection, current, owner['scope_type'], owner['scope_id'])
    return result


def _proven_pointer(current, scope_type, scope_id):
    # A later comparison can disprove an already published generation.
    # Probe the indexed generation/state prefix in the same SQL snapshot.
    receipts = comparisons.receipts
    disputed = select(1).where(
        receipts.c.tenant_id == pointers.c.tenant_id,
        receipts.c.scope_generation == pointers.c.scope_generation,
        receipts.c.state == 'MISMATCH').exists()
    return select(pointers).where(
        pointers.c.tenant_id == current['tenant_id'],
        pointers.c.scope_type == scope_type,
        pointers.c.scope_id == scope_id, ~disputed)


def authorized(connection, current, *, source_id=None, run_id=None,
               project_id=None, _reading=False):
    """Return one fresh protected pointer/owner without loading its DTO."""
    preflight(connection, mandatory=True)
    scope_type, scope_id, arguments = _arguments(source_id=source_id,
        run_id=run_id, project_id=project_id)
    row = connection.execute(_proven_pointer(current, scope_type, scope_id)).mappings().first()
    if row is None:
        raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_UNAVAILABLE')
    pointer = _validate(row, current)
    owner = _owner(connection, current, arguments)
    _require_fresh(connection, current, owner, reading=_reading)
    if (owner['generation'] != pointer['scope_generation']
            or _material(owner) != pointer['material_generation']):
        raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_STALE')
    return pointer, owner


def load(connection, current, *, now, source_id=None, run_id=None,
         project_id=None, observation=None):
    """Load the protected pointer without changing the rollout policy."""
    scope_type, scope_id, arguments = _arguments(source_id=source_id,
        run_id=run_id, project_id=project_id)
    pointer, owner = authorized(connection, current, _reading=True, **arguments)
    result = private_public._load_owner(connection, current, owner, now=now)
    after = connection.execute(_proven_pointer(current, scope_type, scope_id)).mappings().first()
    final_owner = _owner(connection, current, arguments)
    if (after is None or dict(after) != pointer
            or final_owner != owner):
        raise raw.Unavailable('FLIGHT_PRIVATE_PUBLICATION_CHANGED')
    _require_fresh(connection, current, final_owner, reading=True)
    if observation is not None:
        observation.update(version=pointer['source_version'],
                           computed_at=pointer['published_at'], availability='AVAILABLE')
    return result
