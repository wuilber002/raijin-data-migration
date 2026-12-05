"""Paid retirement of superseded source points, never operational-domain GC.

Intent is committed with the driver's pointer change. Each Root unit rechecks
the pointers and capture heads, deletes one typed PK page, and commits that
page with its cursor. Canonical texts have a separate lifetime and are absent.
"""

import hashlib
import json
import time
from datetime import timedelta

from sqlalchemy import (BigInteger, CheckConstraint, Column, DateTime, Index,
    Integer, MetaData, String, Table, Text, bindparam, delete, func, select,
    tuple_, update)
from sqlalchemy.exc import OperationalError

from app import console_source_completion_builds as builds

VERSION = 1
GRACE_SECONDS = 3600
MAX_CURSOR = 2048


class ReplayInputHeld(ValueError):
    """A temporary durable pin, not corrupt metadata or an operator fault."""

# Static order is a persisted protocol. Keep identity headers until children
# are gone. LIVE reverse links, singleton heads and canonical text are excluded.
TABLE_NAMES_V1 = (
    'console_source_completion_documents',
    'console_source_completion_curve_points', 'console_source_completion_curve_jobs',
    'console_source_series_events', 'console_source_series_bins',
    'console_source_series_intervals', 'console_source_series_measurements',
    'console_source_series_jobs', 'console_source_completion_queues',
    'console_source_completion_ranges', 'console_source_completion_waves',
    'console_completion_context_rows', 'console_completion_frame_rows',
    'console_completion_queue_links', 'console_source_completion_builds',
    'console_completion_context_jobs', 'console_completion_frames',
)
V1_TABLE_CONTRACT = hashlib.sha256(json.dumps(
    dict(version=VERSION, tables=TABLE_NAMES_V1), sort_keys=True).encode()).hexdigest()
# Append so every existing per-table cursor keeps its exact meaning.
TABLE_NAMES_V2 = TABLE_NAMES_V1+('console_source_completion_dependencies',)
V2_TABLE_CONTRACT = hashlib.sha256(json.dumps(
    dict(version=2, tables=TABLE_NAMES_V2), sort_keys=True).encode()).hexdigest()
TABLE_NAMES = TABLE_NAMES_V2+('console_completion_link_manifests',)
TABLE_CONTRACT = hashlib.sha256(json.dumps(
    dict(version=3, tables=TABLE_NAMES), sort_keys=True).encode()).hexdigest()
metadata = MetaData()
retired = Table('console_source_completion_retired', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('generation', String(32), primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('root_generation', String(32), nullable=False),
    Column('source_id', BigInteger, nullable=False),
    Column('table_contract', String(64), nullable=False),
    Column('state', String(16), nullable=False),
    Column('table_index', Integer, nullable=False),
    Column('cursor_json', Text, nullable=False),
    Column('not_before', DateTime(timezone=True), nullable=False),
    Column('last_served', BigInteger, nullable=False),
    Column('failures', Integer, nullable=False),
    Column('error_code', String(80)),
    CheckConstraint(f'length(cursor_json)<={MAX_CURSOR}', name='ck_source_retirement_cursor'),
    Index('ix_source_retirement_due', 'tenant_id', 'root_generation', 'protocol',
        'table_contract', 'state', 'not_before', 'generation'))


def _key(current, generation):
    return retired.c.tenant_id == current['tenant_id'], retired.c.generation == generation


def _table(index):
    from app import console_source_completion_document as document
    from app import console_source_completion_watch as watch
    from app import console_completion_link_snapshots as snapshots
    owners = (document.metadata, builds.curve.metadata, builds.series.metadata,
        builds.metadata, builds.contexts.metadata, builds.frames.metadata,
        builds.queue_links.metadata,watch.metadata,snapshots.metadata)
    name = TABLE_NAMES[index]
    table = next(owner.tables[name] for owner in owners if name in owner.tables)
    if [column.name for column in table.primary_key][:2] != ['tenant_id', 'generation']:
        raise RuntimeError('Retirement requires a tenant/generation PK prefix')
    return table


def migrate_v1_checkpoints(connection):
    """Append dependency GC only for known active cursors; never future data."""
    connection.execute(update(retired).where(retired.c.protocol == VERSION,
        retired.c.table_contract == V1_TABLE_CONTRACT,retired.c.state.in_(('WORKING','BLOCKED')),
        retired.c.table_index >= 0,retired.c.table_index < len(TABLE_NAMES_V1))
        .values(table_contract=TABLE_CONTRACT))


def migrate_v2_checkpoints(connection):
    """Only append a new metadata table; existing typed cursors do not move."""
    connection.execute(update(retired).where(retired.c.protocol == VERSION,
        retired.c.table_contract == V2_TABLE_CONTRACT,retired.c.state.in_(('WORKING','BLOCKED')),
        retired.c.table_index >= 0,retired.c.table_index < len(TABLE_NAMES_V2))
        .values(table_contract=TABLE_CONTRACT))


def _identity(connection, current, generation, source, *, deleting_index=None):
    """Fixed metadata only. No parsing an old/faulted summary or raw bodies."""
    from app import console_read_models as rm
    if (not rm.completion_texts._hex(generation) or generation == builds.queue_links.LIVE
            or type(source) is not int or not 0 < source < 2**63):
        raise ValueError('Invalid retired source point')
    for table, protocols, states in (
            (builds.jobs, {1, 2, 3, 4, builds.JOB_VERSION}, {'DONE', 'ABORTED'}),
            (builds.contexts.jobs, {builds.contexts.VERSION}, {'SEALED', 'ABORTED'}),
            (builds.frames.frames, {builds.frames.VERSION}, {'SEALED', 'ABORTED'})):
        row = connection.execute(select(table.c.protocol, table.c.root_generation,
            table.c.source_id, table.c.state).where(table.c.tenant_id == current['tenant_id'],
                table.c.generation == generation)).mappings().first()
        if row is None and deleting_index is not None and deleting_index >= TABLE_NAMES.index(table.name):
            continue  # This header's own page may already have committed.
        if (not row or row['protocol'] not in protocols or row['root_generation'] != current['generation']
                or row['source_id'] != source or row['state'] not in states):
            raise rm.ProjectionUnavailable('Identidade do ponto aposentado incompatível; preservada.')


def retire(connection, current, generation, source):
    """Record only; caller must clear/replace its active pointer in this TX."""
    from app import console_read_models as rm
    builds.frames._check(connection, current)
    _identity(connection, current, generation, source)
    previous = connection.execute(select(retired.c.protocol, retired.c.root_generation,
        retired.c.source_id, retired.c.table_contract).where(*_key(current, generation))).mappings().first()
    expected = dict(protocol=VERSION, root_generation=current['generation'],
        source_id=source, table_contract=TABLE_CONTRACT)
    if previous:
        if dict(previous) != expected:
            raise rm.ProjectionUnavailable('Retenção futura/incompatível preservada.')
        return  # Repeated intent does not reset progress or shorten the grace.
    connection.execute(retired.insert().values(tenant_id=current['tenant_id'],
        generation=generation, **expected, state='WORKING', table_index=0,
        cursor_json='[]', not_before=rm.now()+timedelta(seconds=GRACE_SECONDS), last_served=0, failures=0))


def next_due(connection, current):
    if current['state'] != 'SHADOW' or not current['capture_enabled'] or not current['baseline_complete']:
        return None
    return connection.execute(_next_query(current)).mappings().first()


def _next_query(current):
    from app import console_read_models as rm
    return (select(*(func.substr(column, 1, MAX_CURSOR+1).label(column.name)
        if column.name == 'cursor_json' else column for column in retired.c)).where(
            retired.c.tenant_id == current['tenant_id'], retired.c.root_generation == current['generation'],
            retired.c.protocol == VERSION, retired.c.table_contract == TABLE_CONTRACT,
            retired.c.state == 'WORKING', retired.c.not_before <= rm.now())
        .order_by(retired.c.not_before, retired.c.generation).limit(1))


def _protected(connection, current, row):
    from app import console_read_models as rm
    from app import console_source_completion_driver as driver
    generation = row['generation']
    from app import console_source_completion_replay as replay
    if replay.protects(connection,current,generation):
        raise ReplayInputHeld('Replay histórico ainda protege os insumos originais.')
    for table, protocol in ((builds.frames.heads, builds.frames.VERSION),
            (builds.contexts.heads, builds.contexts.VERSION)):
        head = connection.execute(select(table).where(table.c.tenant_id == current['tenant_id'])).mappings().first()
        if head and (head['protocol'] != protocol or head['capturing_generation'] == generation):
            raise rm.ProjectionUnavailable('Captura ativa/futura protege o ponto.')
    # Generation ownership was checked when admitted; use the exact source PK,
    # never enumerate a growing job catalog or current inventory each page.
    owner = connection.execute(select(driver.jobs.c.protocol, driver.jobs.c.root_generation,
        driver.jobs.c.generation, driver.jobs.c.last_generation).where(
            *driver._key(current, row['source_id']))).mappings().first()
    if owner and (owner['protocol'] != driver.VERSION or owner['root_generation'] != current['generation']
            or generation in (owner['generation'], owner['last_generation'])):
        raise rm.ProjectionUnavailable('Trabalho ativo/último resultado protege o ponto.')
    subscription=driver.watch._policy(connection,current,row['source_id'])
    if subscription and (subscription['protocol'] != driver.watch.VERSION
            or subscription['root_generation'] != current['generation'] or subscription['last_generation']==generation):
        raise rm.ProjectionUnavailable('Último resultado completo inscrito/futuro protege o ponto.')


def _cursor(raw, table):
    from app.console_read_facts import timestamp
    if not isinstance(raw, str) or len(raw) > MAX_CURSOR:
        raise ValueError('Oversized retirement cursor')
    cursor = json.loads(raw)
    keys = list(table.primary_key)[2:]
    if not isinstance(cursor, list) or cursor and len(cursor) != len(keys):
        raise ValueError('Invalid retirement cursor shape')
    typed = []
    for column, value in zip(keys, cursor):
        if isinstance(column.type, DateTime):
            if not isinstance(value, str): raise ValueError('Invalid retirement timestamp')
            value = timestamp(value)
            if value is None: raise ValueError('Missing retirement timestamp')
        elif isinstance(column.type, Integer):
            if type(value) is not int or not -(2**63) <= value < 2**63:
                raise ValueError('Invalid retirement integer')
        elif isinstance(column.type, String):
            if not isinstance(value, str) or len(value) > column.type.length:
                raise ValueError('Invalid retirement text key')
        else: raise RuntimeError('Unsupported retirement key type')
        typed.append(bindparam(None, value, type_=column.type))
    return keys, typed


def _page(connection, current, row, table, limit):
    from app import console_read_models as rm
    from app import console_completion_link_snapshots as snapshots
    keys, cursor = _cursor(row['cursor_json'], table)
    scope = (table.c.tenant_id == current['tenant_id']) & (table.c.generation == row['generation'])
    proof=[table.c.protocol]
    if 'root_generation' in table.c: proof.append(table.c.root_generation)
    if table.name=='console_source_completion_dependencies': proof.append(table.c.source_id)
    if table is builds.queue_links.rows:
        proof += [table.c.present,table.c.valid,table.c.queue_id,table.c.started_at,table.c.ceiling_id]
    if table is snapshots.manifests:
        # Only fixed-size metadata here, never report/context Text payloads.
        proof = [func.substr(column,1,column.type.length+1).label(column.name)
            if isinstance(column.type,String) else column for column in table.c if column not in keys]
    query = select(*keys, *proof).where(scope)
    if cursor: query = query.where(tuple_(*keys) > tuple_(*cursor))
    page = list(connection.execute(query.order_by(*keys).limit(limit)))
    protocols = {1, 2, 3, 4, builds.JOB_VERSION} if table is builds.jobs else (
        {builds.VERSION} if table in (builds.queues, builds.ranges, builds.wave_folds) else {1})
    if table is builds.queue_links.rows:
        for value in page:
            item=dict(value._mapping)
            if item['segment_id']==0:
                if (type(item['protocol']) is not int
                        or item['protocol'] not in {builds.queue_links.VERSION,builds.queue_links.MATERIALIZED_MARKER}
                        or item['present'] is not False or item['valid'] is not True
                        or item['queue_id'] is not None or item['started_at'] is not None
                        or item['root_generation']!=current['generation']
                        or type(item['ceiling_id']) is not int or not 0<=item['ceiling_id']<=builds.windows.MAX_COUNT):
                    raise rm.ProjectionUnavailable('Marcador reverso incompatível; preservado.')
            elif item['segment_id']>0:
                try: builds.queue_links._decode(item)
                except (ValueError,TypeError,KeyError) as error:
                    raise rm.ProjectionUnavailable('Insumo reverso incompatível; preservado.') from error
            else: raise rm.ProjectionUnavailable('Identidade reversa incompatível; preservada.')
    elif table is not snapshots.manifests and any(value[len(keys)] not in protocols for value in page):
        raise rm.ProjectionUnavailable('Página de retenção usa protocolo futuro; preservada.')
    if table is snapshots.manifests:
        for value in page:
            snapshots.validate(value._mapping,current,row['generation'],row['source_id'])
    elif ('root_generation' in table.c and table is not builds.queue_links.rows
            and any(value[len(keys)+1]!=current['generation'] for value in page)
            or table.name=='console_source_completion_dependencies' and any(value[-1]!=row['source_id'] for value in page)):
        raise rm.ProjectionUnavailable('Página de retenção usa outro namespace/owner; preservada.')
    if page:
        condition = scope
        if keys: condition &= tuple_(*keys).in_([tuple(value[:len(keys)]) for value in page])
        connection.execute(delete(table).where(condition))
    return len(page), list(page[-1][:len(keys)]) if page and keys else []


def advance(connection, current, *, limit=100):
    """One paid page, including EOF; failed known controls quarantine, no spin."""
    from app import console_read_models as rm
    builds.frames._check(connection, current, limit)
    row = next_due(connection, current)
    if row is None: return 0
    try:
        with connection.begin_nested():
            if (row['table_contract'] != TABLE_CONTRACT or type(row['table_index']) is not int
                    or not 0 <= row['table_index'] < len(TABLE_NAMES)
                    or type(row['source_id']) is not int or not 0 < row['source_id'] < 2**63
                    or any(type(row[name]) is not int or not 0 <= row[name] < 2**63 for name in ('last_served','failures'))
                    or not rm.completion_texts._hex(row['generation']) or row['generation'] == builds.queue_links.LIVE):
                raise ValueError('Unknown retired point contract')
            _protected(connection, current, row)
            # Headers remain until all children are gone; after their own paid
            # deletion the admitted intent plus rechecked pointers owns cleanup.
            _identity(connection, current, row['generation'], row['source_id'], deleting_index=row['table_index'])
            count, cursor = _page(connection, current, row, _table(row['table_index']), limit)
            builds.frames._check(connection, current, limit)
            index = row['table_index']+(not count)
            if index == len(TABLE_NAMES):
                connection.execute(delete(retired).where(*_key(current, row['generation'])))
            else:
                connection.execute(update(retired).where(*_key(current, row['generation'])).values(
                    table_index=index, cursor_json=rm.dumps(cursor), last_served=current['version']+1,
                    failures=0, error_code=None))
            return max(1, count)
    except ReplayInputHeld:
        connection.execute(update(retired).where(*_key(current,row['generation'])).values(
            state='WORKING',not_before=rm.now()+timedelta(seconds=30),last_served=current['version']+1,
            error_code='REPLAY_INPUT_PINNED'))
        return 1
    except (rm.ProjectionUnavailable, ValueError, KeyError, TypeError, OverflowError, RecursionError, OperationalError) as error:
        if isinstance(error, OperationalError) and error.connection_invalidated: raise
        budget = connection.info.get('console_projection_budget')
        transient = isinstance(error, OperationalError) or budget and time.monotonic() >= budget[1]
        failures = row['failures']+1 if type(row['failures']) is int and 0 <= row['failures'] < 2**63-1 else 3
        connection.execute(update(retired).where(*_key(current, row['generation'])).values(
            state='WORKING' if transient and failures < 3 else 'BLOCKED', failures=failures,
            not_before=rm.now()+timedelta(seconds=30) if transient else row['not_before'],
            last_served=current['version']+1,
            error_code='RETENTION_BUDGET_OR_DATABASE' if transient else 'RETENTION_INCOMPATIBLE_OR_PROTECTED'))
        return 1


def diagnostics(connection, current):
    page = list(connection.execute(select(retired.c.generation, retired.c.source_id,
        retired.c.state, retired.c.not_before, retired.c.table_index, retired.c.failures, retired.c.error_code).where(
            retired.c.tenant_id == current['tenant_id']).order_by(retired.c.generation).limit(11)).mappings())
    return dict(points=[dict(row) for row in page[:10]], more=len(page)>10)


def retry(engine, source, generation):
    """Explicit metadata-only retry after correction; never reset a cursor."""
    from app import console_read_models as rm, console_generation_admin as admin
    rm.generation_context.require_active()
    if type(source) is not int or not 0 < source < 2**63 or not rm.completion_texts._hex(generation):
        raise ValueError('An exact source and point generation are required')
    with admin.admitted(engine), rm.projection_transaction(engine) as connection:
        if not rm._lock(connection): raise rm.ProjectionUnavailable('Aguarde o checkpoint Root.')
        rm.generation_rebuild.require_idle(connection)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
        current=rm.state(connection)
        builds.frames._check(connection,current)
        row=connection.execute(select(*(func.substr(column,1,MAX_CURSOR+1).label(column.name)
            if column.name=='cursor_json' else column for column in retired.c)).where(
                *_key(current,generation)).with_for_update()).mappings().first()
        if (not row or row['protocol']!=VERSION or row['table_contract']!=TABLE_CONTRACT
                or row['root_generation']!=current['generation'] or row['source_id']!=source
                or row['state']!='BLOCKED' or type(row['table_index']) is not int
                or any(type(row[name]) is not int or not 0 <= row[name] < 2**63 for name in ('last_served','failures'))
                or not 0 <= row['table_index'] < len(TABLE_NAMES)):
            raise rm.ProjectionUnavailable('Retenção ausente/futura ou estado alterado; checkpoint preservado.')
        _cursor(row['cursor_json'],_table(row['table_index']))
        _protected(connection,current,row)
        _identity(connection,current,generation,source,deleting_index=row['table_index'])
        builds.frames._check(connection,current)
        connection.execute(update(retired).where(*_key(current,generation)).values(
            state='WORKING',failures=0,error_code=None,
            not_before=max(rm.facts.timestamp(row['not_before']),rm.now())))
        return dict(source_id=source,generation=generation,state='WORKING',
            table_index=row['table_index'],cursor_preserved=True)
