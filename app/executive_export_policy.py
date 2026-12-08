"""Persisted executive CSV policy; migrations never backfill inventory."""
from datetime import datetime, timezone
import re

from sqlalchemy import Boolean, CheckConstraint, Column, DateTime, Integer, MetaData, Table, inspect, select

metadata = MetaData()
DEFAULT_MINIMUM_AGE_MINUTES = 10
settings = Table('executive_export_settings', metadata,
    Column('id', Integer, primary_key=True),
    Column('minimum_age_minutes', Integer, nullable=False, server_default='10'),
    Column('automatic_summaries', Boolean, nullable=False, server_default='true'),
    Column('updated_at', DateTime(timezone=True), nullable=False),
    Column('updated_by', Integer, nullable=False),
    CheckConstraint('minimum_age_minutes>=1 AND minimum_age_minutes<=43200', name='ck_executive_csv_age'))


def register_tables(target):
    settings.to_metadata(target)


def preflight(connection, *, mandatory=False):
    catalog = inspect(connection)
    if not catalog.has_table(settings.name):
        if mandatory:
            raise ValueError('Executive policy is absent')
        return False
    columns = {c['name']: c for c in catalog.get_columns(settings.name)}
    if set(columns) != set(settings.c.keys()):
        raise ValueError('Executive policy fields are incompatible')
    for expected in settings.c:
        actual = columns[expected.name]
        if (not isinstance(actual['type'], type(expected.type)) or actual['nullable'] != expected.nullable
                or isinstance(expected.type, DateTime) and connection.dialect.name == 'postgresql' and not actual['type'].timezone):
            raise ValueError('Executive policy types are incompatible')
    if catalog.get_pk_constraint(settings.name)['constrained_columns'] != ['id']:
        raise ValueError('Executive policy identity is incompatible')
    checks = catalog.get_check_constraints(settings.name)
    normalize = lambda value: re.sub(r'[\s()]', '', value.lower())
    if len(checks) != 1 or normalize(checks[0]['sqltext']) != 'minimum_age_minutes>=1andminimum_age_minutes<=43200':
        raise ValueError('Executive policy limits are incompatible')
    return True


def install(connection):
    if not preflight(connection):
        metadata.create_all(connection)
    preflight(connection, mandatory=True)
    if connection.execute(select(settings.c.id).where(settings.c.id == 1)).first() is None:
        connection.execute(settings.insert().values(id=1, minimum_age_minutes=DEFAULT_MINIMUM_AGE_MINUTES,
            automatic_summaries=True, updated_at=datetime.now(timezone.utc), updated_by=0))


def adopt_original_default(connection):
    """Revision122 only: migrate the untouched system policy, never every boot.

    Zero is the seed/system actor. An identified admin save, any different age
    or explicitly paused preparation preserves the entire configured policy.
    """
    get(connection)  # Missing singleton is an error, not permission to reseed.
    result = connection.execute(settings.update().where(settings.c.id == 1,
        settings.c.minimum_age_minutes == 120, settings.c.updated_by == 0,
        settings.c.automatic_summaries.is_(True)).values(
            minimum_age_minutes=DEFAULT_MINIMUM_AGE_MINUTES, updated_at=datetime.now(timezone.utc)))
    return result.rowcount == 1


def get(connection):
    row = connection.execute(select(settings).where(settings.c.id == 1)).mappings().first()
    if row is None:
        raise ValueError('Executive policy is not initialized')
    return dict(row)


def configure(connection, *, minimum_age_minutes, automatic_summaries, actor):
    if type(minimum_age_minutes) is not int or not 1 <= minimum_age_minutes <= 43200 or type(automatic_summaries) is not bool:
        raise ValueError('Invalid executive CSV policy')
    connection.execute(select(settings.c.id).where(settings.c.id == 1).with_for_update()).one()
    connection.execute(settings.update().where(settings.c.id == 1).values(
        minimum_age_minutes=minimum_age_minutes, automatic_summaries=automatic_summaries,
        updated_at=datetime.now(timezone.utc), updated_by=actor))
    return get(connection)
