"""Private second pass over attempt originals; never a coverage certificate.

No migration or public reader calls this module. Raw epochs and the
experimental hook are not commit-time fences and do not prove enrollment.
"""
import hashlib
import json
import math
import time

from sqlalchemy import BigInteger,Column,Integer,MetaData,String,Table,Text,event,func,select,text,update
from sqlalchemy.exc import DBAPIError

from app import console_flight_board_attempt_jobs as jobs,console_flight_board_attempt_reference as reference
from app import console_flight_board_reference_jobs as board_jobs,console_source_raw_epochs as raw

PROTOCOL=1
MAX_STAMP=512
metadata=MetaData()
verifications=Table('console_board_attempt_verifications',metadata,
    Column('source_id',BigInteger,primary_key=True),Column('wave_id',BigInteger,primary_key=True),
    Column('protocol',Integer,nullable=False),Column('tenant_id',String(64),nullable=False),
    Column('generation',String(32),nullable=False),Column('execution_id',String(32),nullable=False),
    Column('first_digest',String(64),nullable=False),Column('stamp_json',String(MAX_STAMP),nullable=False),
    Column('checkpoint_json',Text,nullable=False))


def _first(connection,current,source,wave,execution):
    row=jobs._read(connection,source,wave)
    if row is None or type(row['enroll_attempts']) is not bool:
        raise raw.Unavailable('BOARD_ATTEMPT_REFERENCE_NOT_FOUND')
    state=jobs._decode(row,current,source,wave,execution,row['enroll_attempts'])
    if not state['done']:raise raw.Unavailable('BOARD_ATTEMPT_REFERENCE_INCOMPLETE')
    digest=hashlib.sha256(row['checkpoint_json'].encode('utf-8')).hexdigest()
    return state,digest


def _row(connection,source,wave):
    return connection.execute(select(verifications.c.protocol,verifications.c.tenant_id,verifications.c.generation,
        verifications.c.execution_id,verifications.c.first_digest,verifications.c.stamp_json,
        func.substr(verifications.c.checkpoint_json,1,reference.MAX_CHECKPOINT+1).label('checkpoint_json'))
        .where(verifications.c.source_id==source,verifications.c.wave_id==wave).with_for_update()).mappings().first()


def _decode(row,current,source,wave,execution,digest):
    if row is None:raise raw.Unavailable('BOARD_ATTEMPT_VERIFY_NOT_FOUND')
    if (type(row['protocol']) is not int or row['protocol']!=PROTOCOL or row['tenant_id']!=current['tenant_id']
            or row['generation']!=current['generation'] or row['execution_id']!=execution or row['first_digest']!=digest):
        raise raw.Unavailable('BOARD_ATTEMPT_VERIFY_CONFLICT_PRESERVED')
    try:
        if type(row['stamp_json']) is not str or len(row['stamp_json'])>MAX_STAMP:raise ValueError('Invalid stamp')
        stamp=json.loads(row['stamp_json'],object_pairs_hook=reference._pairs)
        if type(stamp) is not dict or stamp.get('source_id')!=source or type(stamp.get('source_id')) is not int:
            raise ValueError('Invalid stamp scope')
        state=reference.decode_checkpoint(row['checkpoint_json'],generation=current['generation'],execution_id=execution,wave_id=wave)
        return stamp,state
    except (ValueError,TypeError,KeyError,RecursionError) as error:
        raise raw.Unavailable('BOARD_ATTEMPT_VERIFY_INCOMPATIBLE') from error


def _live(connection,stamp):
    if connection.scalar(text("SELECT current_setting('transaction_isolation')"))!='read committed':
        raise raw.Unavailable('BOARD_ATTEMPT_VERIFY_ISOLATION_UNSUPPORTED')
    jobs._require_hook(connection,True)
    if not raw.unchanged(connection,stamp):raise raw.Unavailable('BOARD_ATTEMPT_VERIFY_CHANGED')


def start(connection,current,source,wave,execution,*,work_budget,budget_seconds=2.,max_bytes=None):
    if type(work_budget) is not int or not 2<=work_budget<=1000:raise ValueError('Invalid verification start budget')
    board_jobs._check(connection,current)
    first,digest=_first(connection,current,source,wave,execution)
    row=_row(connection,source,wave)
    if row is not None:
        stamp,state=_decode(row,current,source,wave,execution,digest)
        _live(connection,stamp)
        return dict(state=state,used=1)
    options={'budget_seconds':budget_seconds}
    if max_bytes is not None:options['max_bytes']=max_bytes
    with connection.begin_nested():
        jobs._require_hook(connection,True)
        stamp=raw.snapshot(connection,source)
        state=reference.admitted_start(connection,source,wave,**options)
        _live(connection,stamp)
        encoded=reference.encode_checkpoint(state,generation=current['generation'],execution_id=execution)
        verifications_row=dict(source_id=source,wave_id=wave,protocol=PROTOCOL,tenant_id=current['tenant_id'],
            generation=current['generation'],execution_id=execution,first_digest=digest,
            stamp_json=json.dumps(stamp,sort_keys=True,separators=(',',':')),checkpoint_json=encoded)
        board_jobs._check(connection,current)
        connection.execute(verifications.insert().values(**verifications_row))
    return dict(state=state,used=2)


def restart_changed(connection,current,source,wave,execution,*,work_budget,budget_seconds=2.,max_bytes=None):
    """Privately restart an invalidated second pass; never promote a reader.

    The first pass and execution identity remain untouched. Pending receipts,
    incompatible metadata and a still-current marker are not overwritten.
    """
    if type(work_budget) is not int or not 2<=work_budget<=1000:
        raise ValueError('Invalid verification restart budget')
    board_jobs._check(connection,current)
    _first_state,digest=_first(connection,current,source,wave,execution)
    old_stamp,_state=_decode(_row(connection,source,wave),current,source,wave,execution,digest)
    options={'budget_seconds':budget_seconds}
    if max_bytes is not None:options['max_bytes']=max_bytes
    with connection.begin_nested():
        jobs._require_hook(connection,True)
        stamp=raw.snapshot(connection,source)
        if stamp==old_stamp:raise raw.Unavailable('BOARD_ATTEMPT_VERIFY_NOT_CHANGED')
        state=reference.admitted_start(connection,source,wave,**options)
        _live(connection,stamp)
        encoded=reference.encode_checkpoint(state,generation=current['generation'],execution_id=execution)
        board_jobs._check(connection,current)
        changed=connection.execute(update(verifications).where(verifications.c.source_id==source,
            verifications.c.wave_id==wave,verifications.c.protocol==PROTOCOL,verifications.c.tenant_id==current['tenant_id'],
            verifications.c.generation==current['generation'],verifications.c.execution_id==execution,
            verifications.c.first_digest==digest).values(stamp_json=json.dumps(stamp,sort_keys=True,separators=(',',':')),
                checkpoint_json=encoded)).rowcount
        if changed!=1:raise raw.Unavailable('BOARD_ATTEMPT_VERIFY_CONFLICT_PRESERVED')
    return dict(state=state,used=2,coverage_verified=False,reader_approved=False)


def advance(connection,current,source,wave,execution,*,work_budget,limit=100,budget_seconds=2.,max_bytes=None):
    if type(work_budget) is not int or not 2<=work_budget<=1000 or type(limit) is not int or not 1<=limit<=100:
        raise ValueError('Invalid verification page budget')
    board_jobs._check(connection,current)
    _first_state,digest=_first(connection,current,source,wave,execution)
    stamp,state=_decode(_row(connection,source,wave),current,source,wave,execution,digest)
    _live(connection,stamp)
    if state['done']:return dict(state=state,used=1)
    page_limit=min(limit,work_budget-1)
    options={'budget_seconds':budget_seconds}
    if max_bytes is not None:options['max_bytes']=max_bytes
    with connection.begin_nested():
        rows=reference.admitted_page(connection,source,wave,state['cursor'],ceiling=state['ceiling'],limit=page_limit,**options)
        state=reference.advance(state,rows,page_limit)
        _live(connection,stamp)
        encoded=reference.encode_checkpoint(state,generation=current['generation'],execution_id=execution)
        board_jobs._check(connection,current)
        changed=connection.execute(update(verifications).where(verifications.c.source_id==source,
            verifications.c.wave_id==wave,verifications.c.protocol==PROTOCOL,verifications.c.tenant_id==current['tenant_id'],
            verifications.c.generation==current['generation'],verifications.c.execution_id==execution,
            verifications.c.first_digest==digest).values(checkpoint_json=encoded)).rowcount
        if changed!=1:raise raw.Unavailable('BOARD_ATTEMPT_VERIFY_CONFLICT_PRESERVED')
    return dict(state=state,used=1+len(rows))


def compare(connection,current,source,wave,execution):
    board_jobs._check(connection,current)
    first,digest=_first(connection,current,source,wave,execution)
    stamp,second=_decode(_row(connection,source,wave),current,source,wave,execution,digest)
    if not second['done']:raise raw.Unavailable('BOARD_ATTEMPT_VERIFY_INCOMPLETE')
    _live(connection,stamp)
    return dict(agreement=reference.result(first)==reference.result(second),coverage_verified=False,reader_approved=False,
                scope='ATTEMPTS_TWO_PASS_UNFENCED')


def prepare_unit(connection, current, source, wave, execution, *, work_budget,
                 budget_seconds=2., enroll_attempts=True):
    """One private pass step. Only Root may drain the resulting replay debt."""
    if (type(work_budget) is not int or not 2 <= work_budget <= 1000
            or type(enroll_attempts) is not bool):
        raise ValueError('Invalid attempt preparation budget')
    board_jobs._require_storage(connection, include_object=False, include_attempts=True)
    board_jobs._check(connection, current)
    board_jobs._identity(source, wave, current['generation'], execution)
    args = connection, current, source, wave, execution
    options = dict(work_budget=work_budget-1, budget_seconds=budget_seconds)

    def outcome(phase, used=1, **extra):
        return dict(phase=phase, used=used, coverage_verified=False, reader_approved=False, **extra)

    if raw.pending(connection, source):
        return outcome('REPLAY_PENDING')
    first = jobs._read(connection, source, wave)
    second = _row(connection, source, wave)
    if first is None:
        if second is not None:
            raise raw.Unavailable('BOARD_ATTEMPT_VERIFY_CONFLICT_PRESERVED')
        required=5 if enroll_attempts else 3
        if work_budget < required:
            return outcome('DEFERRED')
        if enroll_attempts:
            step=jobs.start_enrolled(*args, **options)
            return outcome('ATTEMPTS_STARTED',1+step['used'],state=step['state'])
        state=jobs.start(*args,budget_seconds=budget_seconds)
        return outcome('ATTEMPTS_STARTED',3,state=state)
    mode=first['enroll_attempts']
    state = jobs._decode(first, current, source, wave, execution, mode)
    if not state['done']:
        if second is not None:
            raise raw.Unavailable('BOARD_ATTEMPT_VERIFY_CONFLICT_PRESERVED')
        required=4 if mode else 3
        if work_budget < required:
            return outcome('DEFERRED')
        if mode:
            step=jobs.advance_enrolled(*args,**options)
            state,used=step['state'],1+step['used']
        else:
            limit=min(raw.originals.MAX_PAGE,work_budget-1)
            state=jobs.advance(*args,limit=limit,budget_seconds=budget_seconds)
            used=1+limit
        return outcome('ATTEMPTS_DRAIN' if state['done'] else 'ATTEMPTS',used,state=state)
    if work_budget < 3:
        return outcome('DEFERRED')
    if second is None:
        return outcome('VERIFY_STARTED', 1 + start(*args, **options)['used'])
    digest = hashlib.sha256(first['checkpoint_json'].encode('utf-8')).hexdigest()
    stamp, check = _decode(second, current, source, wave, execution, digest)
    _live(connection, stamp)
    if not check['done']:
        return outcome('VERIFY_PAGE', 1 + advance(*args, **options)['used'])
    comparison = compare(*args)
    projection = jobs.compare(*args, enroll_attempts=mode)
    _live(connection, stamp)
    return outcome('ATTEMPTS_COMPARED', 3, comparison=comparison, projection=projection)


def compare_with_experimental_wave_lock(connection,current,source,wave,execution,*,compare_projection=False,fence_wave_objects=False):
    """Private attempt-only experiment; successful lock lasts until outer commit.

    New writers can wait on this lock. It does not fence other dependencies,
    DDL or privileged writes and must never be used to approve a reader.
    """
    if type(compare_projection) is not bool or type(fence_wave_objects) is not bool:
        raise ValueError('Invalid comparison mode')
    board_jobs._check(connection,current)
    jobs._require_hook(connection,True)
    metadata=raw._read_control(connection)
    try:
        with connection.begin_nested():
            if fence_wave_objects:
                group=connection.execute(select(raw.keys).where(raw.keys.c.kind=='wave-objects',raw.keys.c.identity_id==wave)
                    .with_for_update(nowait=True)).mappings().first()
                if (not group or group['protocol']!=raw.VERSION or group['tracking']!=metadata['tracking']
                        or source not in raw._subscribers(group['subscribers_json'],metadata['fanout_limit'])):
                    raise raw.Unavailable('BOARD_ATTEMPT_VERIFY_SUBSCRIPTION_UNAVAILABLE')
            row=connection.execute(select(raw.keys).where(raw.keys.c.kind=='waves',raw.keys.c.identity_id==wave)
                .with_for_update(nowait=True)).mappings().first()
            if (not row or row['protocol']!=raw.VERSION or row['tracking']!=metadata['tracking']
                    or source not in raw._subscribers(row['subscribers_json'],metadata['fanout_limit'])):
                raise raw.Unavailable('BOARD_ATTEMPT_VERIFY_SUBSCRIPTION_UNAVAILABLE')
            result=compare(connection,current,source,wave,execution)
            if compare_projection:
                result['projection_agreement']=None
                result['projection_different_fields']=[]
                if result['agreement']:
                    point=jobs.compare(connection,current,source,wave,execution,enroll_attempts=True)
                    # Other tracked changes can occur while the point is read.
                    # Recheck the stamp under the same attempt subscription lock.
                    compare(connection,current,source,wave,execution)
                    result['projection_agreement']=point['agreement']
                    result['projection_different_fields']=point['different_fields']
            result['scope']=('ATTEMPTS_AND_WAVE_OBJECTS_LOCKED_INCOMPLETE' if fence_wave_objects
                             else 'ATTEMPTS_WAVE_LOCKED_INCOMPLETE')
            return result
    except DBAPIError as error:
        if getattr(error.orig,'sqlstate',None)=='55P03':
            raise raw.Unavailable('BOARD_ATTEMPT_VERIFY_WAVE_BUSY') from error
        raise


def compare_attempt_in_own_transaction(engine,source,wave,execution,*,budget_seconds=2.,compare_projection=False,fence_wave_objects=False):
    """Experimental transaction owner; result is returned only after commit.

    SQL/idle timeouts reduce, but cannot guarantee, total lock duration. This
    optionally fences wave objects too; it is not scheduled and cannot approve
    a public reader.
    """
    if type(budget_seconds) not in (int,float) or not math.isfinite(budget_seconds) or not 0<budget_seconds<=2:
        raise ValueError('Invalid attempt comparison budget')
    if type(compare_projection) is not bool or type(fence_wave_objects) is not bool:
        raise ValueError('Invalid comparison mode')
    from app import console_read_models as rm
    with rm.projection_transaction(engine) as connection:
        if connection.dialect.name!='postgresql':raise raw.Unavailable('RAW_EPOCH_ENGINE_UNSUPPORTED')
        deadline=time.monotonic()+budget_seconds
        connection.info['console_projection_budget']=(connection.get_transaction(),deadline)
        def guard(_connection,cursor,statement,*_args):
            # PostgreSQL rejects SET while a savepoint is failed. Always let
            # rollback reach the server so that NOWAIT/timeout errors can be
            # unwound and their original cause remains observable.
            if statement.lstrip().upper().startswith('ROLLBACK TO SAVEPOINT '):return
            remaining=deadline-time.monotonic()
            if remaining<=0:raise raw.Unavailable('BOARD_ATTEMPT_VERIFY_TIME_BUDGET')
            # Apply the remaining unit budget to every statement, including
            # the point reader after acquisition of the experimental lock.
            cursor.execute("SET LOCAL statement_timeout='%dms'" % max(1,int(remaining*1000)))
        event.listen(connection,'before_cursor_execute',guard)
        try:
            connection.exec_driver_sql("SET LOCAL idle_in_transaction_session_timeout='%dms'" % max(1,int(budget_seconds*1000)))
            current=rm.state(connection)
            options={}
            if compare_projection:options['compare_projection']=True
            if fence_wave_objects:options['fence_wave_objects']=True
            result=compare_with_experimental_wave_lock(connection,current,source,wave,execution,**options)
            raw._admitted(connection)  # Refuse an already-exhausted budget before commit.
        finally:
            event.remove(connection,'before_cursor_execute',guard)
    return result
