"""Private checkpoint for an independently folded attempt reference.

No scheduler, route or reader is installed here. Versioned source closure v2
can supply the external freshness fence; standalone/enrolled checkpoints still
remain experimental and are never by themselves grounds to promote a reader.
"""
from datetime import datetime

from sqlalchemy import BigInteger, Boolean, Column, Integer, MetaData, String, Table, Text, func, select, update

from app import console_flight_board_attempt_reference as reference
from app import console_flight_board_reference_jobs as board_jobs
from app import console_source_raw_epochs as raw

PROTOCOL = 2
metadata = MetaData()
jobs = Table('console_board_attempt_reference_jobs', metadata,
    Column('source_id', BigInteger, primary_key=True),
    Column('wave_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('tenant_id', String(64), nullable=False),
    Column('generation', String(32), nullable=False),
    Column('execution_id', String(32), nullable=False),
    Column('enroll_attempts', Boolean, nullable=False),
    Column('checkpoint_json', Text, nullable=False))


def _read(connection, source, wave, *, lock=True):
    query = (select(jobs.c.protocol, jobs.c.tenant_id, jobs.c.generation,
        jobs.c.execution_id, jobs.c.enroll_attempts,
        func.substr(jobs.c.checkpoint_json, 1,
                    reference.MAX_CHECKPOINT+1).label('checkpoint_json'))
        .where(jobs.c.source_id==source,jobs.c.wave_id==wave))
    if lock:
        query = query.with_for_update()
    return connection.execute(query).mappings().first()


def _decode(row, current, source, wave, execution, enroll_attempts=False):
    board_jobs._identity(source,wave,current['generation'],execution)
    if row is None: raise raw.Unavailable('BOARD_ATTEMPT_REFERENCE_NOT_FOUND')
    if (type(row['protocol']) is not int or row['protocol']!=PROTOCOL or row['tenant_id']!=current['tenant_id']
            or row['generation']!=current['generation'] or row['execution_id']!=execution
            or type(enroll_attempts) is not bool or type(row['enroll_attempts']) is not bool
            or row['enroll_attempts'] is not enroll_attempts):
        raise raw.Unavailable('BOARD_ATTEMPT_REFERENCE_CONFLICT_PRESERVED')
    try:
        return reference.decode_checkpoint(row['checkpoint_json'],generation=current['generation'],
                                           execution_id=execution,wave_id=wave)
    except (ValueError,TypeError) as error:
        raise raw.Unavailable('BOARD_ATTEMPT_REFERENCE_CHECKPOINT_INCOMPATIBLE') from error


def _require_hook(connection,enroll_attempts):
    if enroll_attempts:
        from app import console_flight_board_attempt_epoch as attempt
        if not attempt.ready(connection):raise raw.Unavailable('BOARD_ATTEMPT_HOOK_NOT_READY')


def _start(connection,current,source,wave,execution,*,budget_seconds,max_bytes,enroll_attempts,max_work=None):
    board_jobs._check(connection,current)
    board_jobs._identity(source,wave,current['generation'],execution)
    if type(enroll_attempts) is not bool:raise ValueError('Invalid attempt enrollment mode')
    row=_read(connection,source,wave)
    if row is not None:
        state=_decode(row,current,source,wave,execution,enroll_attempts)
        _require_hook(connection,enroll_attempts)
        return state,1
    if enroll_attempts and max_work is not None and max_work<4:
        raise ValueError('Insufficient enrolled attempt start budget')
    _require_hook(connection,enroll_attempts)
    options={'budget_seconds':budget_seconds}
    if max_bytes is not None: options['max_bytes']=max_bytes
    with connection.begin_nested():
        state=reference.admitted_start(connection,source,wave,**options)
        if enroll_attempts:
            raw.enroll(connection,source,[('waves',wave),('wave-objects',wave)])
        encoded=reference.encode_checkpoint(state,generation=current['generation'],execution_id=execution)
        board_jobs._check(connection,current)
        connection.execute(jobs.insert().values(source_id=source,wave_id=wave,protocol=PROTOCOL,
            tenant_id=current['tenant_id'],generation=current['generation'],execution_id=execution,
            enroll_attempts=enroll_attempts,checkpoint_json=encoded))
    # One control unit, one original frontier and two wave dependencies.
    return state,4 if enroll_attempts else 2


def start(connection,current,source,wave,execution,*,budget_seconds=2.,max_bytes=None,enroll_attempts=False):
    if enroll_attempts is not False:
        raise ValueError('Use the explicitly budgeted enrolled start')
    state,_used=_start(connection,current,source,wave,execution,budget_seconds=budget_seconds,
                       max_bytes=max_bytes,enroll_attempts=False)
    return state


def start_enrolled(connection,current,source,wave,execution,*,work_budget,budget_seconds=2.,max_bytes=None):
    """Pay for a bounded setup or resume; no scheduler or coverage is implied."""
    if type(work_budget) is not int or not 1<=work_budget<=1000:
        raise ValueError('Invalid enrolled attempt start budget')
    state,used=_start(connection,current,source,wave,execution,budget_seconds=budget_seconds,
                      max_bytes=max_bytes,enroll_attempts=True,max_work=work_budget)
    return dict(state=state,used=used)


def _advance(connection,current,source,wave,execution,*,limit,budget_seconds,max_bytes,enroll_attempts,max_work=None):
    board_jobs._check(connection,current)
    state=_decode(_read(connection,source,wave),current,source,wave,execution,enroll_attempts)
    _require_hook(connection,enroll_attempts)
    if state['done']: return state,1
    options={'budget_seconds':budget_seconds}
    if max_bytes is not None: options['max_bytes']=max_bytes
    with connection.begin_nested():
        rows=reference.admitted_page(connection,source,wave,state['cursor'],ceiling=state['ceiling'],limit=limit,**options)
        state=reference.advance(state,rows,limit)
        identities=[('restore_attempts',row['id']) for row in rows if row['wave_id']==wave]
        if max_work is not None and 1+len(rows)+len(identities)>max_work:
            raise RuntimeError('Attempt work budget exceeded')
        if enroll_attempts and identities:
            raw.enroll_and_replay(connection,source,[],identities,experimental_attempts=True)
        encoded=reference.encode_checkpoint(state,generation=current['generation'],execution_id=execution)
        board_jobs._check(connection,current)
        changed=connection.execute(update(jobs).where(jobs.c.source_id==source,jobs.c.wave_id==wave,
            jobs.c.protocol==PROTOCOL,jobs.c.tenant_id==current['tenant_id'],jobs.c.generation==current['generation'],
            jobs.c.execution_id==execution,jobs.c.enroll_attempts.is_(enroll_attempts)).values(checkpoint_json=encoded)).rowcount
        if changed!=1: raise raw.Unavailable('BOARD_ATTEMPT_REFERENCE_CONFLICT_PRESERVED')
    # A paid page charges its fixed unit, scanned rows and native replay IDs.
    # This is entity accounting, not a bound on SQL cost or a scheduler grant.
    return state,1+len(rows)+len(identities)


def advance(connection,current,source,wave,execution,*,limit=100,budget_seconds=2.,max_bytes=None,enroll_attempts=False):
    if enroll_attempts is not False:
        raise ValueError('Use the explicitly budgeted enrolled advance')
    state,_used=_advance(connection,current,source,wave,execution,limit=limit,budget_seconds=budget_seconds,
                         max_bytes=max_bytes,enroll_attempts=False)
    return state


def advance_enrolled(connection,current,source,wave,execution,*,work_budget,limit=100,budget_seconds=2.,max_bytes=None):
    """Return actual logical work for a bounded page; does not schedule it."""
    if type(work_budget) is not int or not 3<=work_budget<=1000 or type(limit) is not int or not 1<=limit<=100:
        raise ValueError('Invalid enrolled attempt work budget')
    page_limit=min(limit,(work_budget-1)//2)
    state,used=_advance(connection,current,source,wave,execution,limit=page_limit,budget_seconds=budget_seconds,
                        max_bytes=max_bytes,enroll_attempts=True,max_work=work_budget)
    if used>work_budget:raise RuntimeError('Attempt work budget exceeded')
    return dict(state=state,used=used)


def compare(connection,current,source,wave,execution,*,enroll_attempts=False):
    """Compare attempt count/head only, without granting reader approval."""
    from app import console_flight_board_inputs as inputs, console_read_facts as facts, console_read_panels as panels
    board_jobs._check(connection,current)
    state=_decode(_read(connection,source,wave),current,source,wave,execution,enroll_attempts)
    _require_hook(connection,enroll_attempts)
    if not state['done']: raise raw.Unavailable('BOARD_ATTEMPT_REFERENCE_INCOMPLETE')
    with panels.building(connection,current['tenant_id']) as view:
        point=inputs.build(view,wave)
    if (type(point) is not dict or type(point.get('protocol')) is not int or point['protocol']!=inputs.VERSION
            or type(point.get('source_id')) is not int or point['source_id']!=source
            or type(point.get('wave_id')) is not int or point['wave_id']!=wave):
        raise raw.Unavailable('BOARD_ATTEMPT_POINT_UNAVAILABLE')
    try:
        count=point['restore_attempt_count'];latest=point['latest_restore_attempt']
        if type(count) is not int or not 0<=count<2**63:
            raise ValueError('Invalid count')
        if count==0:
            if latest is not None: raise ValueError('Unexpected latest attempt')
        else:
            if (type(latest) is not dict or set(latest)!={'id','created_at'}
                    or type(latest['id']) is not int or not 0<latest['id']<2**63
                    or not isinstance(latest['created_at'],(str,datetime))
                    or isinstance(latest['created_at'],str) and not 1<=len(latest['created_at'])<=64):
                raise ValueError('Invalid latest attempt')
            stamp=facts.timestamp(latest['created_at'])
            if stamp is None: raise ValueError('Invalid latest timestamp')
            latest=dict(id=latest['id'],created_at=stamp)
    except (ValueError,TypeError,KeyError,OverflowError) as error:
        raise raw.Unavailable('BOARD_ATTEMPT_POINT_INCOMPATIBLE') from error
    expected=reference.result(state)
    values=dict(restore_attempt_count=count,latest_restore_attempt=latest)
    differences=[key for key in values if values[key]!=expected[key]]
    board_jobs._check(connection,current)
    return dict(scope='ATTEMPTS_UNFENCED',agreement=not differences,different_fields=differences,
        coverage_verified=False,reader_approved=False,not_compared=['objects','tasks','lane','forecast'])
