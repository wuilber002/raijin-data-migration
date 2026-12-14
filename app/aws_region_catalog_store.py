"""Atomic, bounded catalog snapshot; transaction boundaries belong to caller."""
import json
from datetime import datetime, timezone

from sqlalchemy import BigInteger, Column, DateTime, Integer, MetaData, String, Table, Text, inspect, select

from app.aws_region_catalog import MAX_REGIONS, REGION_CODE

metadata = MetaData()
catalog = Table('aws_region_catalog', metadata,
    Column('id', Integer, primary_key=True),
    Column('revision', BigInteger, nullable=False),
    Column('regions_json', Text, nullable=False),
    Column('last_success_at', DateTime(timezone=True)),
    Column('last_attempt_at', DateTime(timezone=True)),
    Column('last_error_code', String(64)),
    Column('source', String(64)))


def register_tables(target):
    catalog.to_metadata(target)


def preflight(connection, *, mandatory=False):
    inspector = inspect(connection)
    if not inspector.has_table(catalog.name):
        if mandatory: raise ValueError('Catálogo AWS ausente')
        return False
    actual = {column['name']: column for column in inspector.get_columns(catalog.name)}
    if set(actual) != set(catalog.c.keys()): raise ValueError('Estrutura do catálogo AWS incompatível')
    for expected in catalog.c:
        column = actual[expected.name]
        type_matches = isinstance(column['type'], type(expected.type))
        # SQLite test adapters may compile BIGINT as INTEGER for generated IDs.
        if connection.dialect.name == 'sqlite' and isinstance(expected.type, BigInteger):
            type_matches = isinstance(column['type'], Integer)
        if not type_matches or column['nullable'] != expected.nullable:
            raise ValueError('Tipo ou nulidade do catálogo AWS incompatível')
        if isinstance(expected.type, DateTime) and connection.dialect.name == 'postgresql' and not column['type'].timezone:
            raise ValueError('Data do catálogo AWS sem fuso')
    if inspector.get_pk_constraint(catalog.name)['constrained_columns'] != ['id']:
        raise ValueError('Chave do catálogo AWS incompatível')
    return True


def install(connection):
    if not preflight(connection): metadata.create_all(connection)
    preflight(connection, mandatory=True)
    if connection.execute(select(catalog.c.id).where(catalog.c.id == 1)).first() is None:
        connection.execute(catalog.insert().values(id=1, revision=0, regions_json='[]'))


def get(connection):
    row = connection.execute(select(catalog).where(catalog.c.id == 1)).mappings().one()
    data = dict(row)
    data['regions'] = json.loads(data.pop('regions_json'))
    return data


def _validated(regions):
    if not isinstance(regions, list) or not 1 <= len(regions) <= MAX_REGIONS:
        raise ValueError('Catálogo vazio ou fora do limite')
    seen = set()
    normalized = []
    for item in regions:
        if not isinstance(item, dict): raise ValueError('Região inválida')
        code, name = item.get('code'), item.get('name')
        if not isinstance(code, str) or len(code) > 64 or not REGION_CODE.fullmatch(code) or code in seen:
            raise ValueError('Código de região inválido ou duplicado')
        if not isinstance(name, str) or not name.strip() or len(name) > 200:
            raise ValueError('Nome de região inválido')
        seen.add(code)
        normalized.append({'code': code, 'name': name.strip()})
    return sorted(normalized, key=lambda item: item['code'])


def publish(connection, *, revision, regions, source, at=None):
    normalized = _validated(regions)
    if source not in {'AWS_PUBLIC_REFERENCE'}: raise ValueError('Fonte inválida')
    current = get(connection)
    if current['revision'] != revision:
        return False
    previous = current['regions']
    if previous:
        existing_codes = {item['code'] for item in _validated(previous)}
        new_codes = {item['code'] for item in normalized}
        if not existing_codes.issubset(new_codes):
            raise ValueError('Catálogo recebido omite regiões da última consulta válida')
    now = at or datetime.now(timezone.utc)
    result = connection.execute(catalog.update().where(catalog.c.id == 1, catalog.c.revision == revision).values(
        revision=revision + 1, regions_json=json.dumps(normalized, ensure_ascii=False, separators=(',', ':')),
        last_attempt_at=now, last_success_at=now, last_error_code=None, source=source))
    return result.rowcount == 1


def record_failure(connection, *, revision, error_code, at=None):
    # Store only a preclassified code, never an exception, URL or credential.
    if error_code not in {'TIMEOUT', 'NETWORK', 'ACCESS_DENIED', 'INVALID_RESPONSE', 'UNAVAILABLE'}:
        raise ValueError('Código de falha inválido')
    result = connection.execute(catalog.update().where(catalog.c.id == 1, catalog.c.revision == revision).values(
        revision=revision + 1, last_attempt_at=at or datetime.now(timezone.utc), last_error_code=error_code))
    return result.rowcount == 1
