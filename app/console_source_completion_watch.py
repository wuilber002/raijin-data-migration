"""Explicit source subscriptions and bounded, applied-input invalidation.

Only Root advances a subscription. Active inventories wait for the exact
completion predicate instead of replaying their full history every heartbeat.
Foreign fixed-PK dependencies are registered when actually consumed, including
tombstones; their first-image/current comparison closes late-registration races.
No HTTP, migration or startup enrolls sources or produces completion reports.
"""
import json
import time
from datetime import timedelta

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, Integer,
    MetaData, String, Table, func, select, tuple_, update)
from sqlalchemy.exc import OperationalError

from app import console_completion_inputs as inputs, console_completion_events as events

VERSION = 1
MAX_FANOUT = 1000
MARKER = '__coverage__'
metadata = MetaData()
policies = Table('console_source_completion_watches', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('source_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False), Column('root_generation', String(32), nullable=False),
    Column('enabled', Boolean, nullable=False), Column('state', String(16), nullable=False),
    Column('desired_revision', BigInteger, nullable=False), Column('captured_revision', BigInteger),
    Column('request_version', BigInteger), Column('last_generation', String(32)),
    Column('last_revision', BigInteger), Column('max_text_bytes', BigInteger, nullable=False),
    Column('last_served', BigInteger, nullable=False), Column('retry_at', DateTime(timezone=True)),
    Column('failures', Integer, nullable=False), Column('error_code', String(80)),
    Index('ix_source_completion_watch_due', 'tenant_id', 'root_generation', 'protocol', 'enabled',
        'state', 'last_served', 'source_id'))
dependencies = Table('console_source_completion_dependencies', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('entity_type', String(64), primary_key=True), Column('entity_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False), Column('root_generation', String(32), nullable=False),
    Column('source_id', BigInteger, nullable=False), Column('input_revision', BigInteger, nullable=False),
    Index('ix_source_completion_dependency_reverse', 'tenant_id', 'root_generation',
        'entity_type', 'entity_id', 'protocol', 'source_id', 'generation'))
broadcasts = Table('console_source_completion_broadcasts', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('protocol', Integer, nullable=False),
    Column('root_generation', String(32), nullable=False), Column('state', String(16), nullable=False),
    Column('target_revision', BigInteger, nullable=False), Column('pending_revision', BigInteger, nullable=False),
    Column('cursor_id', BigInteger, nullable=False), Column('ceiling_id', BigInteger, nullable=False),
    Column('last_served', BigInteger, nullable=False), Column('retry_at', DateTime(timezone=True)),
    Column('failures', Integer, nullable=False), Column('error_code', String(80)))


def _key(table, current):
    return table.c.tenant_id == current['tenant_id'], table.c.protocol == VERSION, table.c.root_generation == current['generation']


def _policy(connection, current, source):
    return connection.execute(select(policies).where(policies.c.tenant_id == current['tenant_id'],
        policies.c.source_id == source)).mappings().first()


def _valid(row, current):
    from app import console_completion_texts as texts
    return bool(row and row['protocol'] == VERSION and row['root_generation'] == current['generation']
        and type(row['source_id']) is int and 0 < row['source_id'] < 2**63
        and type(row['enabled']) is bool and row['state'] in {'DIRTY','WAITING','BUILDING','CURRENT','DISABLED','BLOCKED'}
        and all(type(row[name]) is int and 0 <= row[name] < 2**63 for name in ('desired_revision','last_served','failures'))
        and all(row[name] is None or type(row[name]) is int and 0 <= row[name] <= row['desired_revision']
            for name in ('captured_revision','last_revision'))
        and (row['request_version'] is None or type(row['request_version']) is int and 0 < row['request_version'] < 2**63)
        and (row['last_generation'] is None or texts._hex(row['last_generation']))
        and type(row['max_text_bytes']) is int and 1 <= row['max_text_bytes'] <= texts.MAX_BYTES)


def _save(connection, current, source, **values):
    connection.execute(update(policies).where(*_key(policies,current), policies.c.source_id == source).values(**values))


def _signature(kind, packet):
    if packet is None: return None
    if kind == events.KIND:
        value = events._item(packet)
        return value if value['kind'] == events.RECOVERY else None
    value = inputs.packet(kind,packet)
    if kind == 'transfer_lane_measurements' and value['aggregate_mbps'] <= 0: return None
    if kind == 'transfer_dispatch_batches':
        # Texts are immutable references, not previews or arbitrary provider text.
        return value, packet.get('completion_text_version'), packet.get('completion_text_ref')
    return value


def _dirty(connection, current, sources, revision):
    if not sources: return
    connection.execute(update(policies).where(*_key(policies,current), policies.c.source_id.in_(sources),
        policies.c.enabled.is_(True), policies.c.desired_revision < revision).values(desired_revision=revision))
    # In-flight jobs finish their frozen point, then re-evaluate the coalesced
    # revision. A faulty job requires explicit administration, not auto-resume.
    connection.execute(update(policies).where(*_key(policies,current), policies.c.source_id.in_(sources),
        policies.c.enabled.is_(True), policies.c.state.in_(('WAITING','CURRENT')))
        .values(state='DIRTY',retry_at=None))


def _broadcast(connection, current, revision):
    row = connection.execute(select(broadcasts).where(broadcasts.c.tenant_id == current['tenant_id'])).mappings().first()
    ceiling = lambda: connection.scalar(select(policies.c.source_id).where(*_key(policies,current),
        policies.c.enabled.is_(True)).order_by(policies.c.source_id.desc()).limit(1)) or 0
    if row is None:
        connection.execute(broadcasts.insert().values(tenant_id=current['tenant_id'],protocol=VERSION,
            root_generation=current['generation'],state='WORKING',target_revision=revision,pending_revision=revision,
            cursor_id=0,ceiling_id=ceiling(),last_served=0,failures=0))
    elif _valid_broadcast(row,current):
        values = dict(pending_revision=revision)
        if row['state'] == 'IDLE':
            values.update(state='WORKING',target_revision=revision,cursor_id=0,ceiling_id=ceiling(),retry_at=None)
        connection.execute(update(broadcasts).where(*_key(broadcasts,current)).values(**values))
    # Future metadata is preserved. status() reports it as incompatible, never
    # as fresh proof. No unbounded UPDATE of all subscriptions inside a delta.


def notify(connection, current, changes, previous):
    """One applied Root page, bounded direct owners + reverse-dependency fanout."""
    from app import console_completion_contexts as contexts
    if connection.execute(select(policies.c.source_id).where(*_key(policies,current),
            policies.c.enabled.is_(True)).limit(1)).first() is None: return
    changed, sources, wave_ids, queue_ids = [], set(), set(), set()
    broad = False
    for (kind,identity), packet in changes.items():
        if kind not in inputs.KINDS and kind != events.KIND: continue
        raw = previous.get((kind,identity))
        try:
            if raw is not None and (not isinstance(raw,str) or len(raw) > contexts._ledger_bound(kind)):
                raise ValueError('Previous completion input too large')
            old = json.loads(raw) if raw is not None else None
            if _signature(kind,old) == _signature(kind,packet): continue
        except (ValueError,KeyError,TypeError,OverflowError,RecursionError):
            old = None
            broad = True  # Unknown before-owner: finite paged invalidation, not a false fresh point.
        changed.append((kind,identity))
        if kind == 'runtime_settings': broad=True
        for value in (old,packet):
            if not isinstance(value,dict): continue
            if kind == 'sources': sources.add(identity)
            elif kind == events.KIND:
                try:
                    event = events._item(value)
                    if event['kind'] == events.RECOVERY and event['source_id']: sources.add(event['source_id'])
                except ValueError: broad=True
            else:
                owner=value.get('completion_input')
                if isinstance(owner,dict):
                    if type(owner.get('source_id')) is int and 0 < owner['source_id'] < 2**63: sources.add(owner['source_id'])
                    if kind == 'objects' and type(owner.get('wave_id')) is int: wave_ids.add(owner['wave_id'])
                    if kind == 'transfer_lane_segments' and type(owner.get('queue_item_id')) is int: queue_ids.add(owner['queue_item_id'])
    if not changed: return
    # New foreign members must invalidate their wave/queue owner even when no
    # previous point could yet have registered the new entity's exact ID.
    for kind,ids in (('waves',wave_ids),('transfer_queue_items',queue_ids)):
        for packet in contexts._read_live(connection,current,kind,list(ids)).values():
            try: sources.add(inputs.packet(kind,packet)['source_id'])
            except ValueError: broad=True
    reverse = list(connection.execute(_reverse_query(current,changed)).mappings())
    if (len(reverse) > MAX_FANOUT or len(sources) > MAX_FANOUT or any(row['protocol'] != VERSION
            or type(row['source_id']) is not int or not 0<row['source_id']<2**63 for row in reverse)): broad=True
    else: sources.update(row['source_id'] for row in reverse)
    if len(sources)>MAX_FANOUT: broad=True  # One shared bound for direct + reverse owners.
    revision=current['version']+1
    if broad: _broadcast(connection,current,revision)
    else: _dirty(connection,current,sources,revision)


def _reverse_query(current,changed):
    # Inspect unknown dependency envelopes conservatively too; silently
    # excluding them could leave an old point falsely certified as current.
    return select(dependencies.c.source_id,dependencies.c.protocol).where(
        dependencies.c.tenant_id==current['tenant_id'],dependencies.c.root_generation==current['generation'],
        tuple_(dependencies.c.entity_type,dependencies.c.entity_id).in_(changed)).limit(MAX_FANOUT+1)


def complete(connection, current, source):
    """Exact legacy completion gate from bounded applied scalar cells only."""
    from app import console_completion_contexts as contexts, console_read_models as rm
    source_packet=contexts._read_live(connection,current,'sources',[source]).get(source)
    if source_packet is None or inputs.packet('sources',source_packet)['status'] != 'DISCOVERED': return False
    rows=list(connection.execute(select(func.substr(rm.cells.c.metrics_json,1,8193)).where(rm.cells.c.tenant_id == current['tenant_id'],
        rm.cells.c.scope_type == 'source',rm.cells.c.scope_id == source,
        rm.cells.c.dimension.like('current:%')).limit(513)).scalars())
    if len(rows)>512: raise ValueError('Source completion dimensions exceed their bound')
    totals=dict(objects=0,verified_objects=0,transferred_objects=0,delivery_accepted_objects=0)
    for raw in rows:
        if not isinstance(raw,str) or len(raw)>8192: raise ValueError('Invalid completion counter')
        values=json.loads(raw)
        for key in totals:
            value=values.get(key,0)
            if type(value) is not int or not 0<=value<2**63: raise ValueError('Invalid completion count')
            totals[key]+=value
    total=totals['objects']
    if total>=2**63 or any(value>total for value in totals.values()): raise ValueError('Inconsistent completion counts')
    return bool(total and (totals['verified_objects']==total or
        totals['transferred_objects']==total and totals['delivery_accepted_objects']==total))


def configure(engine, source, *, enable, max_text_bytes=None):
    from app import console_read_models as rm, console_generation_admin as admin
    from app import console_source_completion_driver as driver, console_completion_texts as texts
    rm.generation_context.require_active()
    if type(source) is not int or not 0<source<2**63 or type(enable) is not bool: raise ValueError('Invalid subscription')
    admission=texts.DEFAULT_MAX_BYTES if max_text_bytes is None else max_text_bytes
    if type(admission) is not int or not 1<=admission<=texts.MAX_BYTES: raise ValueError('Invalid text admission')
    with admin.admitted(engine),rm.projection_transaction(engine) as connection:
        if not rm._lock(connection): raise rm.ProjectionUnavailable('Aguarde o checkpoint Root.')
        rm.generation_rebuild.require_idle(connection)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
        current=rm.state(connection)
        row=_policy(connection,current,source)
        if row and not _valid(row,current): raise rm.ProjectionUnavailable('Inscrição incompatível; preservada.')
        if enable: driver._admit(connection,current,source)
        values=dict(enabled=enable,state='DIRTY' if enable else 'DISABLED',retry_at=None,failures=0,error_code=None)
        if enable: values.update(max_text_bytes=admission,desired_revision=current['version']+1)
        if row: _save(connection,current,source,**values)
        elif enable:
            connection.execute(policies.insert().values(tenant_id=current['tenant_id'],source_id=source,protocol=VERSION,
                root_generation=current['generation'],last_served=0,**values))
        return status(connection,current,source)


def status(connection,current,source):
    row=_policy(connection,current,source)
    broadcast=connection.execute(select(broadcasts)
        .where(broadcasts.c.tenant_id == current['tenant_id'])).mappings().first()
    if row is None: return dict(enabled=False,state='NOT_ENROLLED')
    if not _valid(row,current): return dict(enabled=False,state='INCOMPATIBLE')
    return dict(row,global_invalidation_pending=bool(broadcast and (
        not _valid_broadcast(broadcast,current) or broadcast['state'] != 'IDLE')))


def diagnostics(connection,current):
    page=list(connection.execute(select(policies.c.source_id,policies.c.protocol,policies.c.enabled,
        policies.c.state,policies.c.desired_revision,policies.c.last_revision,policies.c.error_code)
        .where(policies.c.tenant_id==current['tenant_id']).order_by(policies.c.source_id).limit(11)).mappings())
    broadcast=connection.execute(select(broadcasts.c.protocol,broadcasts.c.state,broadcasts.c.cursor_id,
        broadcasts.c.ceiling_id,broadcasts.c.error_code).where(broadcasts.c.tenant_id==current['tenant_id'])).mappings().first()
    return dict(explicit_enrollment=True,readers_enabled=False,sources=[dict(row) for row in page[:10]],
        more=len(page)>10,broadcast=dict(broadcast) if broadcast else None)


def bind(connection,current,source,generation):
    row=_policy(connection,current,source)
    if not row or not row['enabled']: return
    if not _valid(row,current): raise ValueError('Invalid source subscription')
    connection.execute(dependencies.insert().values(tenant_id=current['tenant_id'],generation=generation,
        entity_type=MARKER,entity_id=0,protocol=VERSION,root_generation=current['generation'],source_id=source,
        input_revision=row['desired_revision']))
    _save(connection,current,source,captured_revision=row['desired_revision'])


def before_begin(connection,current,job):
    """Recheck queued automatic work; an explicit newer one-shot may override."""
    from app import console_source_completion_driver as driver
    row=_policy(connection,current,job['source_id'])
    if (not row or not row['enabled'] or row['state'] != 'BUILDING'
            or row['request_version'] != job['request_version']): return True
    if not _valid(row,current): raise ValueError('Invalid source subscription')
    if complete(connection,current,job['source_id']): return True
    _save(connection,current,job['source_id'],state='WAITING')
    driver._save(connection,current,job,state='CANCELLED',phase='CANCELLED',generation=None,retry_at=None,**driver._empty())
    return False


def held(connection,current,source,reason):
    # Do not auto-resume an explicitly cancelled or failed build on the next
    # heartbeat. Re-enrollment or a manual request is an operator decision.
    row=_policy(connection,current,source)
    if _valid(row,current) and row['enabled']:
        _save(connection,current,source,state='BLOCKED',retry_at=None,error_code=reason)


def protects_last(connection,current,source,generation):
    row=_policy(connection,current,source)
    return bool(row and (not _valid(row,current) or row['last_generation']==generation))


def _valid_marker(marker,current,generation,source):
    return bool(marker and marker['protocol'] == VERSION and marker['root_generation'] == current['generation']
        and marker['generation'] == generation and marker['source_id'] == source
        and type(source) is int and 0<source<2**63
        and type(marker['input_revision']) is int and 0<=marker['input_revision']<=current['version']+1)


def observe_lookup(connection,current,generation,kind,packets,*,source):
    from app import console_completion_contexts as contexts
    if (kind not in inputs.KINDS or not isinstance(packets,dict) or len(packets)>1000
            or any(type(identity) is not int or not 0<identity<2**63 for identity in packets)):
        raise ValueError('Invalid dependency page')
    marker=connection.execute(select(dependencies).where(dependencies.c.tenant_id == current['tenant_id'],
        dependencies.c.generation == generation,dependencies.c.entity_type == MARKER,dependencies.c.entity_id == 0)).mappings().first()
    if marker is None: return  # Explicit one-shot jobs have no automatic subscription.
    if not _valid_marker(marker,current,generation,source):
        raise ValueError('Unknown source dependency coverage')
    saved={row['entity_id']:row for row in connection.execute(select(dependencies).where(
        dependencies.c.tenant_id == current['tenant_id'],dependencies.c.generation == generation,
        dependencies.c.entity_type == kind,dependencies.c.entity_id.in_(packets))).mappings()}
    for row in saved.values():
        if any(row[name] != marker[name] for name in ('protocol','root_generation','source_id','input_revision')):
            raise ValueError('Unknown source dependency')
    missing=[dict(tenant_id=current['tenant_id'],generation=generation,entity_type=kind,entity_id=identity,
        protocol=VERSION,root_generation=current['generation'],source_id=marker['source_id'],
        input_revision=marker['input_revision']) for identity in packets if identity not in saved]
    if missing: connection.execute(dependencies.insert(),missing)
    live=contexts._read_live(connection,current,kind,list(packets))
    if any(_signature(kind,packet) != _signature(kind,live.get(identity)) for identity,packet in packets.items()):
        _dirty(connection,current,{marker['source_id']},current['version']+1)


def finished(connection,current,source,generation,*,available):
    row=_policy(connection,current,source)
    if not row or not row['enabled']: return
    if not _valid(row,current): raise ValueError('Invalid source subscription')
    marker=connection.execute(select(dependencies).where(dependencies.c.tenant_id == current['tenant_id'],
        dependencies.c.generation == generation,dependencies.c.entity_type == MARKER,dependencies.c.entity_id == 0)).mappings().first()
    if not _valid_marker(marker,current,generation,source):
        # A one-shot point already in flight when enrollment happened is not
        # falsely certified: the next paid watch turn captures its own point.
        _save(connection,current,source,state='DIRTY');return
    revision=marker['input_revision']
    if available is not True:
        # Preserve the last complete point. A stable unavailable result (e.g.
        # verified source with NO WAVES) must await a relevant change, not
        # rebuild the same entire history forever. Later changes still win.
        _save(connection,current,source,state='WAITING' if revision==row['desired_revision'] else 'DIRTY',retry_at=None)
        return
    if row['last_generation'] and row['last_generation']!=generation:
        from app import console_source_completion_retention as retention
        retention.retire(connection,current,row['last_generation'],source)
    _save(connection,current,source,last_generation=generation,last_revision=revision,
        state='CURRENT' if revision == row['desired_revision'] else 'DIRTY',retry_at=None,failures=0,error_code=None)


def _next_query(current):
    from app import console_read_models as rm
    return select(policies).where(*_key(policies,current),policies.c.enabled.is_(True),policies.c.state == 'DIRTY',
        policies.c.retry_at.is_(None) | (policies.c.retry_at <= rm.now()))


def next_due(connection,current):
    from app import console_read_models as rm
    if current['state'] != 'SHADOW' or not current['capture_enabled'] or not current['baseline_complete']: return None
    row=connection.execute(_next_query(current).order_by(policies.c.last_served,policies.c.source_id).limit(1)).mappings().first()
    broadcast=connection.execute(select(broadcasts).where(*_key(broadcasts,current),broadcasts.c.state == 'WORKING',
        broadcasts.c.retry_at.is_(None) | (broadcasts.c.retry_at <= rm.now()))).mappings().first()
    if broadcast and (row is None or type(broadcast['last_served']) is not int or type(row['last_served']) is int
            and broadcast['last_served'] <= row['last_served']): return 'broadcast',broadcast
    return ('source',row) if row else None


def advance(connection,current,*,limit=100):
    from app import console_source_completion_driver as driver,console_read_models as rm
    driver.builds.frames._check(connection,current,limit)
    pending=next_due(connection,current)
    if not pending: return 0
    kind,row=pending
    table=broadcasts if kind == 'broadcast' else policies
    predicate=(*_key(table,current),) if kind == 'broadcast' else (*_key(table,current),table.c.source_id == row['source_id'])
    try:
        with connection.begin_nested():
            if kind == 'broadcast': used=_advance_broadcast(connection,current,row,limit)
            else:
                if not _valid(row,current): raise ValueError('Invalid subscription')
                old=driver._row(connection,current,row['source_id'])
                job=driver._decode(old,current) if old else None
                if job and job['state'] in {'BLOCKED','RELEASING'}:
                    _save(connection,current,row['source_id'],state='BLOCKED',error_code='DRIVER_REQUIRES_ACTION')
                elif job and job['state'] == 'WORKING':
                    _save(connection,current,row['source_id'],state='BUILDING',request_version=job['request_version'])
                elif not complete(connection,current,row['source_id']):
                    _save(connection,current,row['source_id'],state='WAITING')
                else:
                    driver._request(connection,current,row['source_id'],row['max_text_bytes'])
                    job=driver._row(connection,current,row['source_id'])
                    _save(connection,current,row['source_id'],state='BUILDING',request_version=job['request_version'])
                used=1
            driver.builds.frames._check(connection,current,limit)
            connection.execute(update(table).where(*predicate).values(last_served=current['version']+1,failures=0))
            return used
    except (rm.ProjectionUnavailable,ValueError,KeyError,TypeError,OverflowError,RecursionError,OperationalError) as error:
        if isinstance(error,OperationalError) and error.connection_invalidated: raise
        failures=min(3,row['failures']+1) if type(row['failures']) is int and row['failures']>=0 else 3
        connection.execute(update(table).where(*predicate).values(failures=failures,
            state='BLOCKED' if failures>=3 else ('WORKING' if kind == 'broadcast' else 'DIRTY'),
            retry_at=None if failures>=3 else rm.now()+timedelta(seconds=30),error_code='INPUT_OR_CONTROL_UNAVAILABLE',
            last_served=current['version']+1))
        return 1


def _valid_broadcast(row,current):
    return bool(row and row['protocol']==VERSION and row['root_generation']==current['generation']
        and row['state'] in {'WORKING','IDLE','BLOCKED'}
        and all(type(row[name]) is int and 0<=row[name]<2**63
            for name in ('target_revision','pending_revision','cursor_id','ceiling_id','last_served','failures'))
        and row['cursor_id']<=row['ceiling_id'] and row['target_revision']<=row['pending_revision']<=current['version']+1)


def _advance_broadcast(connection,current,row,limit):
    if not _valid_broadcast(row,current): raise ValueError('Invalid invalidation cursor')
    ids=list(connection.scalars(select(policies.c.source_id).where(*_key(policies,current),policies.c.enabled.is_(True),
        policies.c.source_id>row['cursor_id'],policies.c.source_id<=row['ceiling_id'])
        .order_by(policies.c.source_id).limit(limit)))
    _dirty(connection,current,ids,row['target_revision'])
    values=dict(cursor_id=ids[-1] if ids else row['cursor_id'])
    if len(ids)<limit:
        if row['pending_revision']>row['target_revision']:
            ceiling=connection.scalar(select(policies.c.source_id).where(*_key(policies,current),policies.c.enabled.is_(True))
                .order_by(policies.c.source_id.desc()).limit(1)) or 0
            values.update(cursor_id=0,ceiling_id=ceiling,target_revision=row['pending_revision'])
        else: values.update(state='IDLE')
    connection.execute(update(broadcasts).where(*_key(broadcasts,current)).values(**values))
    return max(1,len(ids))
