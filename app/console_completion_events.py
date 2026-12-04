"""Direct-owner lifetime lease-recovery counts at the applied Root point.

The sparse index never inherits ownership from a wave. Existing namespaces
need an explicit finite, receipted ledger replay. Root updates index/counters
atomically; no reader/startup computes history or starts preparation.
"""
import json

from sqlalchemy import (BigInteger, Boolean, CheckConstraint, Column, Index, Integer,
    MetaData, String, Table, Text, delete, func, literal_column, select, update)

from app import console_completion_windows as windows

VERSION = 1
KIND = 'events'
RECOVERY = 'CONTINUOUS_TRANSFER_LEASES_RECOVERED'
MAX_RECEIPTS = 21001
FAULTS = {'COUNTER_INCOMPATIBLE', 'INDEX_INCOMPATIBLE'}
metadata = MetaData()
rows = Table('console_completion_event_index', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('event_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False), Column('valid', Boolean, nullable=False), Column('source_id', BigInteger))
Index('ix_completion_event_direct_source',rows.c.tenant_id,rows.c.source_id,rows.c.event_id)
BAD = (rows.c.protocol != literal_column(str(VERSION))) | rows.c.valid.is_(False) | (rows.c.source_id <= literal_column('0'))
Index('ix_completion_event_incompatible', rows.c.tenant_id, rows.c.event_id,
    postgresql_where=BAD, sqlite_where=BAD)
counts = Table('console_completion_event_counts', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('source_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False), Column('recoveries', BigInteger, nullable=False))
replays = Table('console_completion_event_replays', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('protocol', Integer, nullable=False),
    Column('root_generation', String(32), nullable=False), Column('requested', Boolean, nullable=False),
    Column('cursor_id', BigInteger, nullable=False), Column('ceiling_id', BigInteger, nullable=False),
    Column('enumerated', Boolean, nullable=False), Column('done', Boolean, nullable=False),
    Column('waiting_json', Text, nullable=False), Column('error_code', String(80)),
    CheckConstraint(f'length(waiting_json)<={MAX_RECEIPTS}', name='ck_completion_event_receipts'))


def encode(kind, row):
    if kind != KIND: return {}
    valid = (isinstance(row.get('kind'), str) and 0 < len(row['kind']) <= 64 and 'source_id' in row
        and (row['source_id'] is None or type(row['source_id']) is int and 0 < row['source_id'] < 2**63))
    return dict(completion_event_version=VERSION,
        completion_event_input=dict(kind=row['kind'], source_id=row['source_id']) if valid else None)


def _item(packet):
    if not isinstance(packet, dict) or type(packet.get('completion_event_version')) is not int or packet['completion_event_version'] != VERSION:
        raise ValueError('Missing/future direct event input')
    value = packet.get('completion_event_input')
    if (not isinstance(value, dict) or set(value) != {'kind','source_id'}
            or not isinstance(value['kind'], str) or not 0 < len(value['kind']) <= 64
            or value['kind'] != packet.get('kind') or value['source_id'] is not None and (
                type(value['source_id']) is not int or not 0 < value['source_id'] < 2**63)):
        raise ValueError('Invalid direct event input')
    return dict(value)


def _key(table, current):
    return table.c.tenant_id == current['tenant_id']


def _control(connection, current):
    return connection.execute(select(*(func.substr(column, 1, MAX_RECEIPTS+1).label(column.name)
        if column.name == 'waiting_json' else column for column in replays.c)).where(_key(replays,current))).mappings().first()


def _waiting(row):
    raw = row['waiting_json']
    if not isinstance(raw, str) or len(raw) > MAX_RECEIPTS: raise ValueError('Oversized event receipts')
    ids = json.loads(raw)
    if (not isinstance(ids,list) or len(ids) > windows.MAX_PAGE or any(type(identity) is not int
            or not 0 < identity <= row['cursor_id'] for identity in ids)
            or ids != sorted(set(ids))): raise ValueError('Invalid event receipt IDs')
    return ids


def _known(row, current):
    try:
        if (row is None or row['protocol'] != VERSION or row['root_generation'] != current['generation']
                or any(type(row[field]) is not bool for field in ('requested','enumerated','done'))
                or any(type(row[field]) is not int or not 0 <= row[field] < 2**63 for field in ('cursor_id','ceiling_id'))
                or row['cursor_id'] > row['ceiling_id'] or row['error_code'] is not None and row['error_code'] not in FAULTS):
            return False
        waiting = _waiting(row)
        return not (row['done'] and (not row['requested'] or not row['enumerated'] or waiting)
            or not row['requested'] and (row['error_code'] is None or row['cursor_id'] or row['ceiling_id'] or waiting))
    except (ValueError, KeyError, TypeError, RecursionError): return False


def prepare_empty(connection, current):
    """Cold activation only, never certify an existing namespace as empty."""
    from app import console_read_models as rm
    rm.generation_context.require_active()
    if connection.scalar(select(rm.control.c.generation).where(rm.control.c.tenant_id == current['tenant_id'])) != current['generation']:
        raise ValueError('Event coverage belongs to another generation')
    if any(connection.execute(select(table.c.tenant_id).where(_key(table,current)).limit(1)).first()
            for table in (rm.ledger,rows,counts,replays)): return False
    connection.execute(replays.insert().values(tenant_id=current['tenant_id'], protocol=VERSION, root_generation=current['generation'],
        requested=True, cursor_id=0, ceiling_id=0, enumerated=True, done=True, waiting_json='[]'))
    return True


class _Fault(ValueError):
    pass


def _quarantine(connection, current, code):
    from app import console_read_models as rm
    control = _control(connection,current)
    if control is None:
        connection.execute(replays.insert().values(tenant_id=current['tenant_id'], protocol=VERSION,
            root_generation=current['generation'], requested=False, cursor_id=0, ceiling_id=0,
            enumerated=False, done=False, waiting_json='[]', error_code=code))
    elif _known(control,current):
        connection.execute(update(replays).where(_key(replays,current)).values(error_code=code))


def sync(connection, current, changes):
    """Mandatory bounded Root flush; unrelated families survive auxiliary faults."""
    from app import console_read_models as rm
    selected = {identity:packet for (kind,identity),packet in changes.items() if kind == KIND}
    if not selected: return
    rm.failure_groups._owned(connection,current)
    control = _control(connection,current)
    if control and (not _known(control,current) or control['error_code']): return
    try:
        with connection.begin_nested():
            old = {row['event_id']:row for row in connection.execute(select(rows).where(
                _key(rows,current), rows.c.event_id.in_(selected))).mappings()}
            if any(row['protocol'] != VERSION or type(row['valid']) is not bool or row['source_id'] is not None
                    and (type(row['source_id']) is not int or not 0 < row['source_id'] < 2**63) for row in old.values()):
                raise _Fault('INDEX_INCOMPATIBLE')
            delta, output, removed = {}, [], []
            for identity,packet in selected.items():
                previous = old.get(identity)
                if previous and previous['valid'] and previous['source_id'] is not None:
                    source = previous['source_id']; delta[source] = delta.get(source,0)-1
                target = None
                if packet is not None:
                    try:
                        value = _item(packet)
                        if value['kind'] == RECOVERY: target = dict(valid=True, source_id=value['source_id'])
                    except (ValueError,KeyError,TypeError): target = dict(valid=False,source_id=None)
                if target:
                    output.append(dict(tenant_id=current['tenant_id'], event_id=identity, protocol=VERSION, **target))
                    if target['valid'] and target['source_id'] is not None:
                        source = target['source_id']; delta[source] = delta.get(source,0)+1
                else: removed.append(identity)
            delta = {source:change for source,change in delta.items() if change}
            cells = {row['source_id']:row for row in connection.execute(select(counts).where(
                _key(counts,current), counts.c.source_id.in_(delta))).mappings()} if delta else {}
            changed, empty = [], []
            for source,change in delta.items():
                cell = cells.get(source)
                if cell and (cell['protocol'] != VERSION or type(cell['recoveries']) is not int or not 0 < cell['recoveries'] < 2**63):
                    raise _Fault('COUNTER_INCOMPATIBLE')
                value = (cell['recoveries'] if cell else 0)+change
                if not 0 <= value < 2**63: raise _Fault('COUNTER_INCOMPATIBLE')
                if value: changed.append(dict(tenant_id=current['tenant_id'], source_id=source, protocol=VERSION, recoveries=value))
                else: empty.append(source)
            if changed: rm._upsert(connection,counts,changed,('tenant_id','source_id'),('protocol','recoveries'),bulk_parameters=True)
            if empty: connection.execute(delete(counts).where(_key(counts,current), counts.c.source_id.in_(empty)))
            if output: rm._upsert(connection,rows,output,('tenant_id','event_id'),('protocol','valid','source_id'),bulk_parameters=True)
            if removed: connection.execute(delete(rows).where(_key(rows,current), rows.c.event_id.in_(removed)))
            if control and control['requested'] and not control['done']:
                waiting = _waiting(control); remaining = [identity for identity in waiting if identity not in selected]
                if remaining != waiting:
                    connection.execute(update(replays).where(_key(replays,current)).values(waiting_json=rm.dumps(remaining)))
    except _Fault as error:
        _quarantine(connection,current,str(error))  # Not repair/replay intent; the other Root families still apply.


def _bad_query(current):
    # Ordered sparse seek avoids LIMIT 1 favoring a full scan when another
    # namespace has many quarantined rows. Literals also support generic plans.
    return select(rows.c.event_id).where(_key(rows,current),BAD).order_by(rows.c.event_id).limit(1)


def ready(connection, current):
    from app import console_read_models as rm
    actual = rm.state(connection)
    if (actual['tenant_id'],actual['generation']) != (current['tenant_id'],current['generation']): return False
    control = _control(connection,current)
    return bool(_known(control,current) and control['requested'] and control['done'] and not control['error_code']
        and current['baseline_complete'] and current['state'] == 'SHADOW' and current['capture_enabled']
        and connection.execute(_bad_query(current)).first() is None)


def total(connection, current, source_id):
    """One compact derived counter after fixed-size coverage checks; no history."""
    from app import console_read_models as rm
    if type(source_id) is not int or not 0 < source_id < 2**63: raise ValueError('Invalid recovery source')
    if not rm.scopes.source_allowed(connection,source_id) or not ready(connection,current):
        raise rm.ProjectionUnavailable('Recuperação de leases aguarda cobertura direta e íntegra dos eventos.')
    row = connection.execute(select(counts.c.protocol,counts.c.recoveries).where(_key(counts,current),counts.c.source_id == source_id)).first()
    if row and (row.protocol != VERSION or type(row.recoveries) is not int or not 0 < row.recoveries < 2**63):
        raise rm.ProjectionUnavailable('Contador direto de recuperação incompatível; valor não será inventado.')
    if row is None and connection.execute(select(rows.c.event_id).where(_key(rows,current),
            rows.c.source_id == source_id).limit(1)).first() is not None:
        raise rm.ProjectionUnavailable('Resumo de recuperação ausente para eventos indexados; zero não será inventado.')
    return row.recoveries if row else 0


def work_pending(connection,current):
    row = _control(connection,current)
    return bool(_known(row,current) and row['requested'] and not row['done'] and not row['error_code']
        and not _waiting(row) and current['capture_enabled'] and current['baseline_complete'] and current['state'] == 'SHADOW')


def request(connection,current,*,limit=100):
    from app import console_read_models as rm, console_completion_frames as frames
    frames._check(connection,current,limit)
    if not current['capture_enabled'] or not current['baseline_complete'] or current['state'] != 'SHADOW':
        raise rm.ProjectionUnavailable('Replay direto de eventos aguarda baseline/captura consolidados.')
    row = _control(connection,current)
    if row and (not _known(row,current) or row['error_code']):
        raise rm.ProjectionUnavailable('Replay direto incompatível; necessária revisão/reconstrução explícita.')
    if row and (row['done'] or _waiting(row)): return 0
    if row is None:
        ceiling = connection.scalar(select(rm.ledger.c.entity_id).where(_key(rm.ledger,current),
            rm.ledger.c.entity_type == KIND).order_by(rm.ledger.c.entity_id.desc()).limit(1)) or 0
        connection.execute(replays.insert().values(tenant_id=current['tenant_id'], protocol=VERSION,
            root_generation=current['generation'],requested=True,cursor_id=0,ceiling_id=ceiling,
            enumerated=False,done=False,waiting_json='[]'))
        row = _control(connection,current)
    identities = []
    if not row['enumerated']:
        identities = list(connection.scalars(select(rm.ledger.c.entity_id).where(_key(rm.ledger,current),
            rm.ledger.c.entity_type == KIND, rm.ledger.c.entity_id > row['cursor_id'],
            rm.ledger.c.entity_id <= row['ceiling_id']).order_by(rm.ledger.c.entity_id).limit(limit)))
        if identities:
            at = rm.now()
            rm._upsert(connection,rm.changes,[dict(tenant_id=current['tenant_id'],entity_type=KIND,entity_id=identity,
                bootstrap=False,queued_at=at,changed_at=at) for identity in identities],
                ('tenant_id','entity_type','entity_id'),('changed_at',),bulk_parameters=True)
        connection.execute(update(replays).where(_key(replays,current)).values(
            cursor_id=identities[-1] if identities else row['cursor_id'],enumerated=len(identities)<limit,
            waiting_json=rm.dumps(identities)))
    updated = _control(connection,current)
    connection.execute(update(replays).where(_key(replays,current)).values(done=updated['enumerated'] and not _waiting(updated)))
    frames._check(connection,current,limit)
    return len(identities)


def guarded_advance(connection,current,limit):
    from app import console_read_models as rm
    if type(limit) is not int or not 1 <= limit <= windows.MAX_PAGE: raise ValueError('Invalid event replay budget')
    try:
        with connection.begin_nested():
            if not work_pending(connection,current): return 0
            return max(1,request(connection,current,limit=limit))
    except rm.ProjectionUnavailable: return 0


def diagnostics(connection,current):
    row = _control(connection,current)
    if row is None: return dict(protocol=VERSION,state='NOT_PREPARED',readers_enabled=False)
    if not _known(row,current): return dict(protocol=row['protocol'],state='INCOMPATIBLE',readers_enabled=False)
    waiting = _waiting(row)
    if row['error_code']: state='QUARANTINED'
    elif row['done']:
        state=('APPLIED' if ready(connection,current) else 'INCOMPATIBLE_INDEX') if (
            current['baseline_complete'] and current['capture_enabled'] and current['state'] == 'SHADOW') else 'WAITING_BASELINE'
    else: state='WAITING_RECEIPTS' if waiting else 'PENDING'
    return dict(protocol=VERSION,state=state,checkpoint={key:value for key,value in row.items() if key != 'waiting_json'},
        waiting_receipts=len(waiting),receipt_sample=waiting[:20],receipts_more=len(waiting)>20,readers_enabled=False)


def prepare(engine):
    import time
    from app import console_read_models as rm, console_generation_admin as admin
    rm.generation_context.require_active()
    with admin.admitted(engine),rm.projection_transaction(engine) as connection:
        if not rm._lock(connection): raise rm.ProjectionUnavailable('Aguarde o checkpoint atual do Root.')
        rm.generation_rebuild.require_idle(connection)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
        request(connection,rm.state(connection),limit=1)
        return diagnostics(connection,rm.state(connection))
