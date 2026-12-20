"""Optional raw wakeups share Root's existing apply/flush transaction.

No automatic hook installation, new worker, route flag or certification lives here.
Root may advance an explicitly registered preparation before raw replay.
Without that request/contract, PostgreSQL performs only small catalog probes.
Scoped pilots and replacement contexts never drain
canonical raw signals as if they had applied complete cross-source inputs.
Physical cost acceptance and generation/reader rollout gates still precede
production activation; empty installed tables are not a request.
"""
from collections import defaultdict
from sqlalchemy import inspect, select, tuple_, update
from sqlalchemy.exc import DBAPIError

from app import console_generation_context as context
from app import console_source_raw_epochs as raw
from app import console_source_raw_preparation as preparation
from app import console_source_raw_closure as closure


def one_entity_turn(connection,current):
    """Share odd financial reservations, not an extra input/time allowance.

    The other modulo-8 financial turn stays reserved. Without this split a
    continuously dirty financial lane consumes every modulo-4 raw turn. Only
    explicit raw metadata can opt into the split; cold/SQLite/candidate paths
    do not lose any previously available financial reservation.
    """
    if int(current['version'])%8!=7 or context.slot()!=1 or connection.dialect.name!='postgresql':return False
    if not raw.requested(connection):return False
    if preparation.pending(connection,current):return True
    from app import console_read_models as rm
    return rm.scopes.configuration(connection)['source_ids'] is None


def _page(connection,current,limit,*,flight_handoff=False):
    if not limit or context.slot()!=1 or connection.dialect.name!='postgresql':return [],'OFF',0
    if not inspect(connection).has_table(raw.control.name):return [],'NOT_INSTALLED',0
    from app import console_read_models as rm
    if rm.scopes.configuration(connection)['source_ids'] is not None:return [],'GLOBAL_COVERAGE_REQUIRED',0
    try:
        with connection.begin_nested():
            raw._admitted(connection)
            if not raw.requested(connection):return [],'NOT_REQUESTED',0
            if not raw.ready(connection):return [],'INCOMPATIBLE',0
            control=raw._read_control(connection)
            rows=[];spent=0;visited=set()
            while spent<limit:
                raw._admitted(connection)
                due=select(raw.directories).where(raw.directories.c.protocol==raw.VERSION,
                    raw.directories.c.tracking==control['tracking'],raw.directories.c.state=='ACTIVE')
                if visited:due=due.where(raw.directories.c.source_id.not_in(visited))
                directory=connection.execute(due.order_by(raw.directories.c.last_served,raw.directories.c.source_id).limit(1)).mappings().first()
                if directory is None:break
                visited.add(directory['source_id'])
                if control['serve_tick']>=2**63-1:raise raw.Unavailable('RAW_EPOCH_SERVICE_CLOCK_EXHAUSTED')
                if not raw._known_directory(directory,control):
                    values=dict(state='BLOCKED',error_code='DIRECTORY_INCOMPATIBLE');spent+=1
                else:
                    selected,scan,cost=_source_page(connection,control,directory,limit-spent)
                    rows.extend(selected);spent+=cost
                    values=dict(last_served=control['serve_tick']+1,scan_json=raw._json(scan))
                changed=connection.execute(update(raw.directories).where(
                    raw.directories.c.source_id==directory['source_id'],raw.directories.c.tracking==control['tracking'],
                    raw.directories.c.protocol==raw.VERSION,raw.directories.c.state=='ACTIVE',
                    raw.directories.c.last_served==directory['last_served']).values(**values))
                clock=connection.execute(update(raw.control).where(raw.control.c.id==1,raw.control.c.protocol==raw.VERSION,
                    raw.control.c.tracking==control['tracking'],raw.control.c.serve_tick==control['serve_tick'])
                    .values(serve_tick=control['serve_tick']+1))
                if changed.rowcount!=1 or clock.rowcount!=1:raise raw.Unavailable('RAW_EPOCH_DIRECTORY_CHANGED')
                control['serve_tick']+=1
            return rows,'ACTIVE',spent-len(rows)
    except raw.Unavailable as error:
        # A spent deadline is not a schema mismatch. Roll back this Root
        # unit rather than consuming the generic inbox without its raw page.
        if flight_handoff and error.args == ('RAW_EPOCH_TIME_BUDGET',):
            raise
        return [],'INCOMPATIBLE',0
    except (ValueError,KeyError,TypeError):return [],'INCOMPATIBLE',0
    except DBAPIError as error:
        if error.connection_invalidated:raise
        return [],'UNAVAILABLE',0


def _source_page(connection,control,directory,limit):
    """Bound candidate work BEFORE SKIP LOCKED, with a finite rotating cycle.

    LIMIT ... FOR UPDATE SKIP LOCKED alone can walk an unbounded locked prefix.
    Here at most limit candidate envelopes cross the driver, and each lock is
    a PK lookup. Late lower sequences are revisited after the finite ceiling,
    even under continuous new arrivals. No frontier certifies input coverage.
    """
    table=raw.changes
    base=select(table).where(table.c.source_id==directory['source_id'],table.c.protocol==raw.VERSION,
        table.c.tracking==control['tracking'],table.c.schedule_state=='READY')
    order=(table.c.queue_seq,table.c.kind,table.c.identity_id)
    scan=raw.scan_state(directory['scan_json'])
    def key(row):return [row['queue_seq'],row['kind'],row['identity_id']]
    if not scan:
        head=connection.execute(base.order_by(*(column.desc() for column in order)).limit(1)).mappings().first()
        if head is None:return [],{},1
        scan=dict(after=None,ceiling=key(head))
    query=base.where(tuple_(*order)<=tuple(scan['ceiling']))
    if scan['after'] is not None:query=query.where(tuple_(*order)>tuple(scan['after']))
    candidates=[dict(row) for row in connection.execute(query.order_by(*order).limit(limit)).mappings()]
    selected=[]
    for candidate in candidates:
        raw._admitted(connection)
        # Raw item locks precede canonical inbox locks. Skip only this exact
        # bounded candidate, not an arbitrarily large metadata history.
        row=connection.execute(select(table).where(*[table.c[name]==value for name,value in candidate.items()])
            .limit(1).with_for_update(skip_locked=True)).mappings().first()
        if row is not None:selected.append(dict(row))
    after=key(candidates[-1]) if candidates else scan['after']
    next_scan={} if len(candidates)<limit or after==scan['ceiling'] else dict(after=after,ceiling=scan['ceiling'])
    return selected,next_scan,max(1,len(candidates))


def fetch(connection,current,limit,*,flight_handoff=False):
    """At most limit input rows, including duplicate/fanout receipt overhead."""
    from app import console_read_models as rm
    if type(limit) is not int or not 0<=limit<=1000:raise ValueError('Invalid Root input limit')
    if not limit:return dict(selected=[],receipts=[],work=[],overhead=0,held=0,state='RESERVED')
    prefer_raw=int(current['version'])%4==3
    quota=min(raw.MAX_PAGE,max(1,limit//4)) if limit>1 or prefer_raw else 0
    closure_turn=int(current['version'])%2==1 if limit>1 else int(current['version'])%16==15
    def page_with_preparation(size):
        if size and context.slot()==1 and connection.dialect.name=='postgresql' and not raw.requested(connection):
            return [],'NOT_REQUESTED',0
        if size and preparation.pending(connection,current):
            used=preparation.advance(connection,current,limit=min(size,raw.MAX_PAGE))
            return [],'PREPARING',used
        # A private recovery normally leaves every even revision to replay.
        # Donate only an empty turn: both inboxes must be empty before any
        # capture lock. Keep the same quota and the ordinary fetch below.
        donate = (flight_handoff and not closure_turn and size and limit > 1
                  and context.slot() == 1 and connection.dialect.name == 'postgresql'
                  and not rm.capture_namespace.pending(connection, current['tenant_id'])
                  and connection.execute(select(raw.changes.c.source_id).limit(1)).first() is None)
        if size and (closure_turn or donate) and closure.pending(connection,current):
            result=closure.advance(connection,current,limit=min(size,raw.MAX_PAGE))
            return [],'CLOSING' if result['active'] else 'CLOSURE_WAIT',result['used']
        return _page(connection,current,size,flight_handoff=flight_handoff)
    page,state,scan_cost=page_with_preparation(quota)
    available=limit-len(page)-scan_cost
    selected=rm.capture_namespace.fetch(connection,current,available) if available else []
    if not page and not selected and not quota:
        page,state,scan_cost=page_with_preparation(1)
    receipts,bad=[],[]
    if page:
        control=raw._read_control(connection)
        experimental_ready=raw._experimental_receipts_ready(connection,page)
        for row in page:
            try:receipts.append(raw._receipt(row,control,experimental_ready=experimental_ready))
            except (raw.Unavailable,ValueError,KeyError,TypeError):bad.append(row)
    held=0
    if bad:
        groups=defaultdict(list)
        for row in bad:groups[row['source_id']].append(row)
        for source,rows in groups.items():
            try:held+=raw.hold(connection,rows,reason='RECEIPT_INCOMPATIBLE')
            except (raw.Unavailable,ValueError,KeyError,TypeError):
                # A structurally unknown body (e.g. an unknown hold reason)
                # is not ours to rewrite. Preserve the entire receipt and
                # isolate this owned scheduling directory instead. It must
                # not roll back unrelated sources selected in this unit.
                connection.execute(update(raw.directories).where(raw.directories.c.source_id==source,
                    raw.directories.c.tracking==control['tracking'],raw.directories.c.protocol==raw.VERSION,
                    raw.directories.c.state=='ACTIVE').values(state='BLOCKED',error_code='RECEIPT_INCOMPATIBLE'))
    stamp=rm.now()
    work=[dict(entity_type=row['kind'],entity_id=row['identity_id'],bootstrap=False,
        tenant_id=current.get('capture_tenant_id') or current['tenant_id'],queued_at=stamp,changed_at=stamp,
        source_id=None,previous_source_id=None) for row in receipts]
    raw_identities={(row['entity_type'],row['entity_id']) for row in work}
    combined=work+selected if prefer_raw else selected+work
    return dict(selected=selected,receipts=receipts,work=rm.capture_namespace.compact(combined),
        overhead=scan_cost+len(bad)+len(receipts)-len(raw_identities),held=held,state=state)


def acknowledge(connection,current,inputs,consumed):
    """After *all* ordinary Root apply/syncs, never inferred from inbox empty."""
    applied=set(consumed)
    receipts=[row for row in inputs['receipts'] if (row['kind'],row['identity_id']) in applied]
    if not receipts:return 0
    from app import console_read_models as rm
    stamp=rm.now()
    work=[dict(entity_type=row['kind'],entity_id=row['identity_id'],queued_at=stamp,changed_at=stamp,
        source_id=None,previous_source_id=None) for row in receipts]
    # Already-applied native inputs must also wake a candidate when one
    # subscriber's epoch is incompatible. Mirror is independent of that
    # subscriber's ACK, but still rolls back with the enclosing Root unit.
    rm.generation_rebuild.mirror(connection,current,work,consumed)
    scopes=defaultdict(list)
    for row in receipts:scopes[row['source_id']].append(row)
    acknowledged=0
    for scope in sorted(scopes):
        page=scopes[scope];reason='ACK_UNAVAILABLE'
        try:
            with connection.begin_nested():
                count=raw.acknowledge(connection,page)['acknowledged']
                if count!=len(page):raise raw.Unavailable('RAW_EPOCH_ACK_CHANGED')
            acknowledged+=count
            continue
        except raw.Unavailable as error:
            if str(error)=='RAW_EPOCH_SOURCE_INCOMPATIBLE':reason='SOURCE_EPOCH_UNAVAILABLE'
        except (ValueError,KeyError,TypeError):pass
        except DBAPIError as error:
            if error.connection_invalidated:raise
        inputs['held']+=raw.hold(connection,page,reason=reason)
    return acknowledged
