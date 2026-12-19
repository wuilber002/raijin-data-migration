"""Inactive exact-equivalence receipts for private flight-board candidates.

The protected caller supplies the legacy envelope and the exact clock used to
compose it.  This module independently reloads the verified private candidate,
compares every public field and persists bounded evidence.  It has no route,
scheduler, publication pointer or reader approval.
"""
import hashlib
import json
import re

from fastapi.encoders import jsonable_encoder
from sqlalchemy import (BigInteger, Column, DateTime, Index, Integer, MetaData,
                        String, Table, func, inspect, select)

from app import console_flight_private_public as private_public
from app import console_flight_scope_builds as scopes
from app import console_source_raw_epochs as raw
from app.console_read_facts import timestamp


PROTOCOL = 1
MAX_ENVELOPE = 8 * 1024 * 1024
MAX_DIFFERENCE_PATH = 512
STATES = frozenset(('MATCH', 'MISMATCH'))
metadata = MetaData()
receipts = Table('console_flight_private_comparisons', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('receipt_id', String(64), primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('root_generation', String(32), nullable=False),
    Column('source_version', BigInteger, nullable=False),
    Column('scope_type', String(16), nullable=False),
    Column('scope_id', BigInteger, nullable=False),
    Column('scope_generation', String(32), nullable=False),
    Column('lane_generation', String(32), nullable=False),
    Column('state', String(16), nullable=False),
    Column('private_sha256', String(64), nullable=False),
    Column('legacy_sha256', String(64), nullable=False),
    Column('private_bytes', BigInteger, nullable=False),
    Column('legacy_bytes', BigInteger, nullable=False),
    Column('difference_path', String(MAX_DIFFERENCE_PATH)),
    Column('compared_at', DateTime(timezone=True), nullable=False),
    Index('ix_flight_private_comparison_scope', 'tenant_id', 'scope_type',
          'scope_id', 'source_version', 'compared_at'),
    Index('ix_flight_private_comparison_generation', 'tenant_id',
          'scope_generation', 'state'))


def _shape(connection):
    catalog = inspect(connection)
    if not catalog.has_table(receipts.name):
        raise raw.Unavailable('FLIGHT_PRIVATE_COMPARISON_STORAGE_UNAVAILABLE')
    actual = {column['name']: column
              for column in catalog.get_columns(receipts.name)}
    if (set(actual) != set(receipts.c.keys())
            or catalog.get_pk_constraint(receipts.name).get(
                'constrained_columns')
            != [column.name for column in receipts.primary_key]):
        raise raw.Unavailable(
            'FLIGHT_PRIVATE_COMPARISON_STORAGE_INCOMPATIBLE')
    for column in receipts.c:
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
                'FLIGHT_PRIVATE_COMPARISON_STORAGE_INCOMPATIBLE')
    indices = {item['name']: item['column_names']
               for item in catalog.get_indexes(receipts.name)}
    if any(indices.get(index.name) != [column.name
            for column in index.columns] for index in receipts.indexes):
        raise raw.Unavailable(
            'FLIGHT_PRIVATE_COMPARISON_STORAGE_INCOMPATIBLE')


def preflight(connection, *, mandatory=False):
    if not inspect(connection).has_table(receipts.name):
        if mandatory:
            raise raw.Unavailable(
                'FLIGHT_PRIVATE_COMPARISON_STORAGE_UNAVAILABLE')
        return False
    _shape(connection)
    return True


def install(connection):
    """Explicit private installation; it admits no comparison work."""
    if not preflight(connection):
        metadata.create_all(connection)
    preflight(connection, mandatory=True)


def empty(connection):
    preflight(connection, mandatory=True)
    return connection.execute(select(receipts).limit(1)).first() is None


def _canonical(value, code):
    if type(value) is not dict:
        raise raw.Unavailable(code)
    try:
        encoded = json.dumps(jsonable_encoder(value), sort_keys=True,
            separators=(',', ':'), ensure_ascii=True, allow_nan=False)
    except (ValueError, TypeError, OverflowError, RecursionError) as error:
        raise raw.Unavailable(code) from error
    if len(encoded.encode('ascii')) > MAX_ENVELOPE:
        raise raw.Unavailable(code + '_EXCEEDS_BUDGET')
    return encoded


def _escape(value):
    return str(value).replace('~', '~0').replace('/', '~1')


def _difference(left, right, path='', depth=0):
    """Return one bounded JSON pointer; hashes remain the complete evidence."""
    if depth > 64:
        return path or '/'
    if type(left) is not type(right):
        return path or '/'
    if isinstance(left, dict):
        if set(left) != set(right):
            name = min(set(left) ^ set(right), key=str)
            return (path + '/' + _escape(name))[:MAX_DIFFERENCE_PATH]
        for name in sorted(left, key=str):
            found = _difference(left[name], right[name],
                path + '/' + _escape(name), depth + 1)
            if found is not None:
                return found[:MAX_DIFFERENCE_PATH]
        return None
    if isinstance(left, list):
        if len(left) != len(right):
            return (path + '/length')[:MAX_DIFFERENCE_PATH]
        for position, (one, two) in enumerate(zip(left, right)):
            found = _difference(one, two, path + '/' + str(position),
                                depth + 1)
            if found is not None:
                return found[:MAX_DIFFERENCE_PATH]
        return None
    return None if left == right else (path or '/')[:MAX_DIFFERENCE_PATH]


def _validate(row):
    try:
        value = dict(row)
        invalid = (value['protocol'] != PROTOCOL
            or type(value['receipt_id']) is not str
            or re.fullmatch(r'[a-f0-9]{64}', value['receipt_id']) is None
            or type(value['root_generation']) is not str
            or re.fullmatch(r'[a-f0-9]{32}', value['root_generation']) is None
            or type(value['scope_generation']) is not str
            or re.fullmatch(r'[a-f0-9]{32}', value['scope_generation']) is None
            or type(value['lane_generation']) is not str
            or re.fullmatch(r'[a-f0-9]{32}', value['lane_generation']) is None
            or value['scope_type'] not in scopes.SCOPE_TYPES
            or type(value['scope_id']) is not int
            or (value['scope_type'] == 'GLOBAL') != (value['scope_id'] == 0)
            or value['scope_type'] != 'GLOBAL' and value['scope_id'] <= 0
            or type(value['source_version']) is not int
            or not 0 <= value['source_version'] < 2**63
            or value['state'] not in STATES
            or any(re.fullmatch(r'[a-f0-9]{64}', value[name]) is None
                   for name in ('private_sha256', 'legacy_sha256'))
            or any(type(value[name]) is not int
                   or not 0 <= value[name] <= MAX_ENVELOPE
                   for name in ('private_bytes', 'legacy_bytes'))
            or (value['state'] == 'MATCH') != (
                value['private_sha256'] == value['legacy_sha256'])
            or (value['state'] == 'MATCH') != (
                value['difference_path'] is None)
            or value['difference_path'] is not None and (
                type(value['difference_path']) is not str
                or not 1 <= len(value['difference_path'])
                <= MAX_DIFFERENCE_PATH)
            or timestamp(value['compared_at']) is None)
    except (KeyError, TypeError, ValueError, OverflowError):
        invalid = True
    if invalid:
        raise raw.Unavailable('FLIGHT_PRIVATE_COMPARISON_INCOMPATIBLE')
    return value


def _scope_arguments(owner):
    return ({'source_id': owner['scope_id']}
            if owner['scope_type'] == 'SOURCE' else
            {'run_id': owner['scope_id']}
            if owner['scope_type'] == 'RUN' else
            {'project_id': owner['scope_id']}
            if owner['scope_type'] == 'PROJECT' else {})


def compare(connection, current, *, legacy, now, source_id=None, run_id=None,
            project_id=None):
    """Persist one exact comparison; never changes a publication decision."""
    if connection.get_transaction() is None:
        raise RuntimeError('Private comparison requires a transaction')
    preflight(connection, mandatory=True)
    owner = scopes.current(connection, current, source_id=source_id,
                           run_id=run_id, project_id=project_id)
    if (owner['state'] != 'DONE' or owner['phase'] != 'DONE'
            or owner['lane_state'] not in ('DONE', 'EMPTY')
            or (owner['lane_state'] == 'DONE')
            != (owner['lane_generation'] is not None)):
        raise raw.Unavailable('FLIGHT_PRIVATE_COMPARISON_NOT_READY')
    locked = scopes._get(connection, current, owner['generation'], lock=True)
    if (locked['generation'] != owner['generation']
            or locked['lane_generation'] != owner['lane_generation']
            or locked['lane_state'] != owner['lane_state']
            or locked['source_version'] != owner['source_version']):
        raise raw.Unavailable('FLIGHT_PRIVATE_COMPARISON_OWNER_CHANGED')
    arguments = _scope_arguments(owner)
    private = private_public.load(connection, current, now=now,
        expected_generation=owner['generation'], **arguments)
    final = scopes.current(connection, current, **arguments)
    if (final['generation'] != owner['generation']
            or final['lane_generation'] != owner['lane_generation']
            or final['lane_state'] != owner['lane_state']
            or final['source_version'] != owner['source_version']):
        raise raw.Unavailable('FLIGHT_PRIVATE_COMPARISON_OWNER_CHANGED')

    private_json = _canonical(private,
                              'FLIGHT_PRIVATE_CANDIDATE_INCOMPATIBLE')
    legacy_json = _canonical(legacy,
                             'FLIGHT_LEGACY_CANDIDATE_INCOMPATIBLE')
    private_hash = hashlib.sha256(private_json.encode('ascii')).hexdigest()
    legacy_hash = hashlib.sha256(legacy_json.encode('ascii')).hexdigest()
    private_value, legacy_value = json.loads(private_json), json.loads(legacy_json)
    difference = _difference(private_value, legacy_value)
    state = 'MATCH' if private_hash == legacy_hash else 'MISMATCH'
    if (state == 'MATCH') != (difference is None):
        raise raw.Unavailable('FLIGHT_PRIVATE_COMPARISON_HASH_CONFLICT')
    material_generation = owner['lane_generation'] or owner['generation']
    identity_packet = json.dumps([PROTOCOL, current['tenant_id'],
        owner['generation'], material_generation, private_hash,
        legacy_hash], separators=(',', ':'), ensure_ascii=True)
    receipt_id = hashlib.sha256(identity_packet.encode('ascii')).hexdigest()
    values = dict(tenant_id=current['tenant_id'], receipt_id=receipt_id,
        protocol=PROTOCOL, root_generation=owner['root_generation'],
        source_version=owner['source_version'],
        scope_type=owner['scope_type'], scope_id=owner['scope_id'],
        scope_generation=owner['generation'],
        lane_generation=material_generation, state=state,
        private_sha256=private_hash, legacy_sha256=legacy_hash,
        private_bytes=len(private_json.encode('ascii')),
        legacy_bytes=len(legacy_json.encode('ascii')),
        difference_path=difference, compared_at=func.now())
    existing = connection.execute(select(receipts).where(
        receipts.c.tenant_id == current['tenant_id'],
        receipts.c.receipt_id == receipt_id)).mappings().first()
    if existing is None:
        connection.execute(receipts.insert().values(**values))
    else:
        saved = _validate(existing)
        expected = {name: value for name, value in values.items()
                    if name != 'compared_at'}
        if any(saved[name] != value for name, value in expected.items()):
            raise raw.Unavailable('FLIGHT_PRIVATE_COMPARISON_CONFLICT')
    return _validate(connection.execute(select(receipts).where(
        receipts.c.tenant_id == current['tenant_id'],
        receipts.c.receipt_id == receipt_id)).mappings().one())


def recent(connection, current, *, source_id=None, run_id=None,
           project_id=None, limit=32):
    """Return bounded evidence only; this function grants no approval."""
    preflight(connection, mandatory=True)
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError('Invalid private comparison limit')
    scope_type, scope_id = scopes._scope(source_id=source_id, run_id=run_id,
                                         project_id=project_id)
    rows = connection.execute(select(receipts).where(
        receipts.c.tenant_id == current['tenant_id'],
        receipts.c.scope_type == scope_type,
        receipts.c.scope_id == scope_id).order_by(
            receipts.c.source_version.desc(),
            receipts.c.compared_at.desc(),
            receipts.c.receipt_id).limit(limit)).mappings()
    return [_validate(row) for row in rows]
