"""Persisted, disabled-by-default policy for private timeline preparation.

The policy is intentionally separate from application settings and public
readers.  ACTIVE may admit and advance work; DRAINING may only advance work
that already exists; DISABLED does neither.  Status reads only the bounded,
indexed private request journal and never scans operational tables.
"""
from collections import Counter
from datetime import datetime, timezone
import re

from sqlalchemy import (BigInteger, Column, DateTime, Integer, MetaData,
                        String, Table, func, inspect, select)

from app import console_flight_board_requests as requests
from app import console_source_raw_epochs as raw
from app.console_read_facts import timestamp


PROTOCOL = 1
MODES = ('DISABLED', 'ACTIVE', 'DRAINING')
DEFAULT_INTERVAL_SECONDS = 30
DEFAULT_WORK_BUDGET = 40
DEFAULT_BUDGET_MILLISECONDS = 2000
MAX_STATUS_ROWS = 100
metadata = MetaData()
settings = Table('console_board_private_settings', metadata,
    Column('id', Integer, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('mode', String(16), nullable=False),
    Column('interval_seconds', Integer, nullable=False),
    Column('work_budget', Integer, nullable=False),
    Column('budget_milliseconds', Integer, nullable=False),
    Column('updated_at', DateTime(timezone=True), nullable=False),
    Column('updated_by', BigInteger, nullable=False))


def _now():
    return datetime.now(timezone.utc)


def preflight(connection, *, mandatory=False):
    catalog = inspect(connection)
    if not catalog.has_table(settings.name):
        if mandatory:
            raise raw.Unavailable('BOARD_PRIVATE_CONTROL_UNAVAILABLE')
        return False
    actual = {column['name']: column
              for column in catalog.get_columns(settings.name)}
    if (set(actual) != set(settings.c.keys())
            or catalog.get_pk_constraint(settings.name).get(
                'constrained_columns') != ['id']):
        raise raw.Unavailable('BOARD_PRIVATE_CONTROL_INCOMPATIBLE')
    for column in settings.c:
        field = actual[column.name]
        compatible = isinstance(field['type'], type(column.type))
        if (connection.dialect.name == 'sqlite'
                and isinstance(column.type, BigInteger)):
            compatible = isinstance(field['type'], Integer)
        if isinstance(column.type, String):
            compatible = compatible and field['type'].length == column.type.length
        if (not compatible or field['nullable'] != column.nullable
                or isinstance(column.type, DateTime)
                and connection.dialect.name == 'postgresql'
                and not field['type'].timezone):
            raise raw.Unavailable('BOARD_PRIVATE_CONTROL_INCOMPATIBLE')
    return True


def install_inactive(connection):
    if not preflight(connection):
        metadata.create_all(connection)
    preflight(connection, mandatory=True)
    if connection.execute(select(settings.c.id).where(
            settings.c.id == 1)).first() is None:
        connection.execute(settings.insert().values(id=1, protocol=PROTOCOL,
            mode='DISABLED', interval_seconds=DEFAULT_INTERVAL_SECONDS,
            work_budget=DEFAULT_WORK_BUDGET,
            budget_milliseconds=DEFAULT_BUDGET_MILLISECONDS,
            updated_at=_now(), updated_by=0))


def _decode(row):
    if (row is None or row['id'] != 1 or row['protocol'] != PROTOCOL
            or row['mode'] not in MODES
            or type(row['interval_seconds']) is not int
            or not 1 <= row['interval_seconds'] <= 3600
            or type(row['work_budget']) is not int
            or not 1 <= row['work_budget'] <= 1000
            or type(row['budget_milliseconds']) is not int
            or not 10 <= row['budget_milliseconds'] <= 30000
            or timestamp(row['updated_at']) is None
            or type(row['updated_by']) is not int
            or row['updated_by'] < 0):
        raise raw.Unavailable('BOARD_PRIVATE_CONTROL_INCOMPATIBLE')
    return dict(row)


def get(connection, *, lock=False):
    preflight(connection, mandatory=True)
    query = select(settings).where(settings.c.id == 1)
    if lock:
        query = query.with_for_update()
    return _decode(connection.execute(query).mappings().first())


def _working_exists(connection):
    requests.preflight(connection, mandatory=True)
    return connection.execute(select(requests.requests.c.source_id).where(
        requests.requests.c.protocol == requests.PROTOCOL,
        requests.requests.c.state == 'WORKING').limit(1)).first() is not None


def configure(connection, *, enabled, interval_seconds, work_budget,
              budget_milliseconds, actor):
    if (type(enabled) is not bool or type(interval_seconds) is not int
            or not 1 <= interval_seconds <= 3600
            or type(work_budget) is not int or not 1 <= work_budget <= 1000
            or type(budget_milliseconds) is not int
            or not 10 <= budget_milliseconds <= 30000
            or type(actor) is not int or actor < 0):
        raise ValueError('Invalid private board policy')
    current = get(connection, lock=True)
    mode = 'ACTIVE' if enabled else (
        'DRAINING' if _working_exists(connection) else 'DISABLED')
    changed = connection.execute(settings.update().where(
        settings.c.id == 1, settings.c.protocol == current['protocol'])
        .values(mode=mode, interval_seconds=interval_seconds,
                work_budget=work_budget,
                budget_milliseconds=budget_milliseconds,
                updated_at=_now(), updated_by=actor)).rowcount
    if changed != 1:
        raise raw.Unavailable('BOARD_PRIVATE_CONTROL_CONFLICT')
    return get(connection)


def reconcile_drain(connection):
    current = get(connection, lock=True)
    if current['mode'] != 'DRAINING' or _working_exists(connection):
        return current
    changed = connection.execute(settings.update().where(
        settings.c.id == 1, settings.c.protocol == PROTOCOL,
        settings.c.mode == 'DRAINING').values(
            mode='DISABLED', updated_at=_now())).rowcount
    if changed != 1:
        raise raw.Unavailable('BOARD_PRIVATE_CONTROL_CONFLICT')
    return get(connection)


def permits_admission(connection):
    return get(connection)['mode'] == 'ACTIVE'


def permits_work(connection):
    return get(connection)['mode'] in ('ACTIVE', 'DRAINING')


def admit(connection, current, source, wave):
    """Managed admission: disabling wins before a new request is persisted."""
    if get(connection, lock=True)['mode'] != 'ACTIVE':
        raise raw.Unavailable('BOARD_PRIVATE_ADMISSION_DISABLED')
    return requests.request(connection, current, source, wave)


def advance(connection, current, *, stable_root=True, dedicated=True):
    """Advance at most the configured budget; draining never admits work."""
    policy = get(connection, lock=True)
    if policy['mode'] == 'DISABLED':
        return dict(phase='DISABLED', used=0, coverage_verified=False,
                    reader_approved=False)
    return requests.advance(connection, current, policy['work_budget'],
                            stable_root=stable_root, dedicated=dedicated)


def _seconds(later, earlier):
    return max(0., (timestamp(later) - timestamp(earlier)).total_seconds())


def status(connection, tenant, generation, *, observed_at=None):
    """Return bounded scheduling metrics from the private journal only."""
    current = get(connection)
    if (type(tenant) is not str or not 1 <= len(tenant) <= 64
            or type(generation) is not str
            or re.fullmatch(r'[a-f0-9]{32}', generation) is None):
        raise ValueError('Invalid private board status scope')
    observed = timestamp(observed_at) if observed_at is not None else _now()
    if observed is None:
        raise ValueError('Invalid private board observation time')
    base = (requests.requests.c.tenant_id == tenant,
            requests.requests.c.generation == generation,
            requests.requests.c.protocol == requests.PROTOCOL)
    pending = list(connection.execute(select(
        requests.requests.c.phase, requests.requests.c.created_at,
        requests.requests.c.updated_at).where(*base,
            requests.requests.c.state == 'WORKING').order_by(
                requests.requests.c.updated_at,
                requests.requests.c.source_id,
                requests.requests.c.wave_id).limit(MAX_STATUS_ROWS + 1)))
    sampled = pending[:MAX_STATUS_ROWS]
    oldest = connection.execute(select(
        requests.requests.c.created_at).where(*base,
            requests.requests.c.state == 'WORKING').order_by(
                requests.requests.c.created_at,
                requests.requests.c.source_id,
                requests.requests.c.wave_id).limit(1)).first()
    completed = connection.execute(select(
        requests.requests.c.created_at,
        requests.requests.c.updated_at).where(*base,
            requests.requests.c.state == 'DONE').order_by(
                requests.requests.c.updated_at.desc(),
                requests.requests.c.source_id,
                requests.requests.c.wave_id).limit(1)).first()
    return dict(mode=current['mode'], interval_seconds=current['interval_seconds'],
        work_budget=current['work_budget'],
        budget_milliseconds=current['budget_milliseconds'],
        queue_depth=min(len(pending), MAX_STATUS_ROWS),
        queue_depth_at_least=len(pending) > MAX_STATUS_ROWS,
        phase_counts=dict(sorted(Counter(row.phase for row in sampled).items())),
        longest_wait_seconds=max((_seconds(observed, row.updated_at)
                                  for row in sampled), default=0.),
        oldest_duration_seconds=(
            _seconds(observed, oldest.created_at) if oldest else 0.),
        last_completed_duration_seconds=(
            _seconds(completed.updated_at, completed.created_at)
            if completed else None), observed_at=observed)
