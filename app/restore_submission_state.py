"""Small durable restore preparation receipts; no inventory copy or runtime DDL."""
from sqlalchemy import BigInteger, Column, DateTime, Integer, MetaData, Table, Text, inspect

VERSION = 1
MAX_JSON = 32768
metadata = MetaData()
preparations = Table('restore_submission_preparations', metadata,
    Column('task_id', BigInteger, primary_key=True),
    Column('wave_id', BigInteger, nullable=False),
    Column('protocol', Integer, nullable=False),
    Column('context_json', Text, nullable=False),
    Column('progress_json', Text, nullable=False),
    Column('updated_at', DateTime(timezone=True), nullable=False))


def install(connection):
    metadata.create_all(connection)


def register_tables(target):
    """Keep fresh development/test baselines consistent with explicit upgrades."""
    if preparations.name not in target.tables:
        preparations.to_metadata(target)


def preflight(connection, *, mandatory=False):
    schema = inspect(connection)
    if not schema.has_table(preparations.name):
        if mandatory:
            raise ValueError('Restore preparation receipts are absent')
        return
    actual = {c['name']: c for c in schema.get_columns(preparations.name)}
    if (set(actual) != set(preparations.c.keys())
            or schema.get_pk_constraint(preparations.name)['constrained_columns'] != ['task_id']
            or any(not (isinstance(actual[c.name]['type'], type(c.type)) or
                        connection.dialect.name == 'sqlite' and isinstance(c.type, BigInteger)
                        and isinstance(actual[c.name]['type'], Integer)) for c in preparations.c)
            or any(actual[c.name]['nullable'] != c.nullable for c in preparations.c if not c.primary_key)):
        raise ValueError('Restore preparation receipt schema is incompatible')
