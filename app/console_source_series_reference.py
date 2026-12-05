"""Paid comparison of every throughput resolution against the ORIGINAL journal.

The captured native journal is borrowed, never populated from producer inputs.
An exact native request, its operational closure and a CURRENT signed matrix
must stay unchanged throughout the work. This module does not promote readers.
"""
import hashlib
import json
import time
import uuid
from datetime import timedelta

from sqlalchemy import BigInteger,Column,DateTime,Index,Integer,MetaData,String,Table,Text,func,select,text,update
from sqlalchemy.exc import DBAPIError

from app import console_source_completion_reference as native
from app import console_source_reference_series as kernel
from app import console_source_series_driver as driver,console_source_series_publication as publication

VERSION=1
MAX_CONTROL=4096
INITIAL=hashlib.sha256(b'raijin.original-source-series-matrix.v1').hexdigest()
PHASES=('INIT',*kernel.PHASES,'COMPARE','DONE')
STATES={'WORKING','MATCH','MISMATCH','STALE','CANCELLED','BLOCKED'}
metadata=MetaData()
jobs=Table('console_source_series_references',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('source_id',BigInteger,primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('execution_id',String(32),nullable=False),Column('request_id',String(32),nullable=False),
    Column('binding_json',Text,nullable=False),Column('state',String(16),nullable=False),
    Column('phase',String(32),nullable=False),Column('resolution',Integer,nullable=False),
    Column('after',Integer,nullable=False),Column('point_index',Integer,nullable=False),
    Column('compared',Integer,nullable=False),Column('digest',String(64),nullable=False),
    Column('last_served',BigInteger,nullable=False),Column('failures',Integer,nullable=False),
    Column('retry_at',DateTime(timezone=True)),Column('error_code',String(64)),
    Index('ix_source_series_reference_due','tenant_id','root_generation','protocol','state','retry_at','last_served','source_id'))


class Changed(ValueError):pass


def _key(current,source):return jobs.c.tenant_id==current['tenant_id'],jobs.c.source_id==source


def _row(connection,current,source):
    return connection.execute(select(*(func.substr(column,1,MAX_CONTROL+1).label(column.name)
        if column.name=='binding_json' else column for column in jobs.c)).where(*_key(current,source))).mappings().first()


def _decode(row,current):
    from app import console_read_models as rm
    integer=publication._integer
    if (not row or row['protocol']!=VERSION or row['root_generation']!=current['generation']
            or not integer(row['source_id'],1) or any(not publication.common.signing._hex(row[name]) for name in ('execution_id','request_id'))
            or row['state'] not in STATES or row['phase'] not in PHASES
            or type(row['resolution']) is not int or not 24<=row['resolution']<=360
            or type(row['after']) is not int or not -1<=row['after']<row['resolution']
            or not integer(row['point_index']) or row['point_index']>row['resolution']
            or not integer(row['compared']) or row['compared']>337
            or row['resolution']!=min(360,24+row['compared'])
            or not integer(row['last_served']) or not integer(row['failures']) or row['failures']>3
            or not publication.common.signing._hex(row['digest'],64)
            or not isinstance(row['binding_json'],str) or len(row['binding_json'])>MAX_CONTROL):
        raise ValueError('Unknown original throughput comparison')
    binding=json.loads(row['binding_json'],object_pairs_hook=publication.common.signing._pairs,
        parse_float=rm._finite_json_float,parse_constant=rm._reject_json_constant)
    if (not isinstance(binding,dict) or set(binding)!={'generation','input_revision','native_hash','signing_generation','tracking'}
            or not integer(binding['input_revision'])
            or any(not publication.common.signing._hex(binding[name]) for name in ('generation','signing_generation','tracking'))
            or not publication.common.signing._hex(binding['native_hash'],64)
            or row['state']=='MATCH' and (row['phase']!='DONE' or row['compared']!=337)
            or row['state']=='WORKING' and row['phase']=='DONE'):
        raise ValueError('Unknown original throughput binding')
    return dict(row,binding=binding)


def _save(connection,current,job,**values):
    result=connection.execute(update(jobs).where(*_key(current,job['source_id']),jobs.c.protocol==VERSION,
        jobs.c.root_generation==current['generation'],jobs.c.execution_id==job['execution_id']).values(**values))
    if result.rowcount!=1:raise Changed('SOURCE_SERIES_REFERENCE_CHANGED')


def _states(connection):
    for family,table in (('policy',driver.jobs),('parents',driver.parents)):
        name='console_series_original_'+family+'_v1'
        if connection.dialect.name=='postgresql':
            state=connection.scalar(text('SELECT tgenabled FROM pg_trigger WHERE tgrelid=to_regclass(:table) '
                'AND tgname=:name AND NOT tgisinternal'),dict(table=table.name,name=name))
            yield family,table,name,None,state
        else:
            for operation in ('insert','update','delete'):
                found=connection.scalar(text("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' AND "
                    'tbl_name=:table AND name=:name)'),dict(table=table.name,name=name+'_'+operation))
                yield family,table,name,operation,'O' if found else None


def _tracking(connection):
    from app import console_source_series_validation as validation
    row=connection.execute(select(validation.tracking).where(validation.tracking.c.id==1)).mappings().first()
    if not row or row['protocol']!=validation.VERSION or not publication.common.signing._hex(row['generation']):
        raise Changed('SOURCE_SERIES_REFERENCE_TRACKING_REQUIRED')
    return row['generation']


def _guards(connection):
    token=_tracking(connection)
    if not all(state=='O' for *_,state in _states(connection)):raise Changed('SOURCE_SERIES_REFERENCE_GUARDS_REQUIRED')
    return token


def install(connection):
    """Only derived hooks and empty metadata; no native capture or enrollment."""
    from app import console_source_series_validation as validation
    metadata.create_all(connection)
    try:_tracking(connection)
    except Changed:return False
    states=list(_states(connection))
    if any(state!='O' for *_,state in states):
        connection.execute(update(validation.tracking).where(validation.tracking.c.id==1).values(generation=uuid.uuid4().hex))
    for family,table,name,operation,state in states:
        if state=='O':continue
        if state is not None:
            connection.execute(text(f'ALTER TABLE {table.name} ENABLE TRIGGER {name}'));continue
        fields=(('tenant_id','source_id','protocol','root_generation','enabled','state','generation','last_generation',
            'resolution','captured_revision','failures','error_code','retry_at') if family=='policy' else tuple(column.name for column in table.c))
        same=' AND '.join('OLD.'+field+(' IS NOT DISTINCT FROM ' if operation is None else ' IS ')+'NEW.'+field for field in fields)
        if family=='policy':
            equal=' IS NOT DISTINCT FROM ' if operation is None else ' IS '
            same+=f' AND ((OLD.desired_revision{equal}OLD.captured_revision){equal}(NEW.desired_revision{equal}NEW.captured_revision))'
        def dirty(alias):
            return f"UPDATE {jobs.name} SET state='STALE',error_code='SOURCE_SERIES_POINT_CHANGED' WHERE protocol=1 " \
                f"AND tenant_id={alias}.tenant_id AND root_generation={alias}.root_generation " \
                f"AND source_id={alias}.source_id AND state IN ('WORKING','MATCH');"
        if operation is None:
            connection.execute(text(f'''CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn$
              BEGIN IF TG_OP='UPDATE' AND {same} THEN RETURN NULL; END IF;
              IF TG_OP<>'INSERT' THEN {dirty('OLD')} END IF;
              IF TG_OP<>'DELETE' THEN {dirty('NEW')} END IF; RETURN NULL; END $fn$'''))
            connection.execute(text(f'CREATE TRIGGER {name} AFTER INSERT OR UPDATE OR DELETE ON {table.name} FOR EACH ROW EXECUTE FUNCTION {name}()'))
        else:
            aliases=('OLD','NEW') if operation=='update' else ('OLD',) if operation=='delete' else ('NEW',)
            condition='NOT ('+same+')' if operation=='update' else '1=1'
            connection.execute(text(f'CREATE TRIGGER {name}_{operation} AFTER {operation} ON {table.name} WHEN {condition} '
                'BEGIN '+''.join(dirty(alias) for alias in aliases)+' END'))
    return True


def _native(connection,current,job):
    value=native._decode(native._row(connection,current,job['source_id']),current)
    if (value['state']!='INPUTS_CAPTURED' or value['phase']!='DONE' or value['request_id']!=job['request_id']
            or 'raw_fence' not in value['reference']
            or hashlib.sha256(native._json(value['reference']).encode('ascii')).hexdigest()!=job['binding']['native_hash']):
        raise Changed('SOURCE_SERIES_NATIVE_REFERENCE_REQUIRED')
    native._point(connection,current,value,admitted=False)
    return value


def _binding(connection,current,source,native_hash):
    from app import console_read_models as rm
    if (current['state']!='SHADOW' or not current['baseline_complete'] or not current['capture_enabled']
            or not rm.scopes.source_allowed(connection,source)):raise Changed('SOURCE_SERIES_COHORT_CHANGED')
    row=driver._row(connection,current,source)
    broad=connection.execute(select(driver.broadcasts).where(driver.broadcasts.c.tenant_id==current['tenant_id'])).mappings().first()
    if (not row or not driver._valid(row,current) or not row['enabled'] or row['state']!='CURRENT'
            or row['captured_revision']!=row['desired_revision']
            or not publication.common.signing._hex(row['last_generation'])
            or broad and (broad['protocol']!=driver.VERSION or broad['root_generation']!=current['generation'] or broad['state']!='IDLE')):
        raise Changed('SOURCE_SERIES_CURRENT_MATRIX_REQUIRED')
    return dict(generation=row['last_generation'],input_revision=row['captured_revision'],native_hash=native_hash,
        signing_generation=publication.common._key(connection)['generation'],tracking=_guards(connection))


def _point(connection,current,job):
    if _binding(connection,current,job['source_id'],job['binding']['native_hash'])!=job['binding']:
        raise Changed('SOURCE_SERIES_POINT_CHANGED')
    return _native(connection,current,job)


def configure(engine,source,*,cancel=False):
    from app import console_read_models as rm,console_wave_report_gate as admission
    if not publication._integer(source,1) or type(cancel) is not bool:raise ValueError('Exact source and comparison action required')
    with admission._writer(engine) as connection:
        current=rm.state(connection);old=_row(connection,current,source)
        if old:
            old=_decode(old,current)
            if cancel:_save(connection,current,old,state='CANCELLED',retry_at=None);return status(connection,current,source)
            if old['state']=='WORKING':return status(connection,current,source)
        elif cancel:return dict(source_id=source,state='NOT_REQUESTED',matches=False,promoted=False)
        value=native._decode(native._row(connection,current,source),current)
        binding=_binding(connection,current,source,hashlib.sha256(native._json(value['reference']).encode('ascii')).hexdigest())
        values=dict(tenant_id=current['tenant_id'],source_id=source,protocol=VERSION,root_generation=current['generation'],
            execution_id=uuid.uuid4().hex,request_id=value['request_id'],binding_json=rm.dumps(binding),state='WORKING',
            phase='INIT',resolution=24,after=-1,point_index=0,compared=0,digest=INITIAL,last_served=0,failures=0,retry_at=None,error_code=None)
        job=_decode(values,current);_point(connection,current,job)
        rm._upsert(connection,jobs,values,('tenant_id','source_id'),tuple(name for name in values if name not in ('tenant_id','source_id')))
        return status(connection,current,source)


def status(connection,current,source):
    from app import console_read_models as rm
    row=_row(connection,current,source)
    if row is None:return dict(source_id=source,state='NOT_REQUESTED',matches=False,promoted=False)
    try:
        row=_decode(row,current)
        result={name:row[name] for name in ('source_id','execution_id','request_id','state','phase','resolution','compared','failures','error_code')}
        if row['state'] in {'WORKING','MATCH'}:
            try:_point(connection,current,row)
            except (Changed,native.Changed):result.update(state='STALE',error_code='SOURCE_SERIES_POINT_CHANGED')
        return dict(result,matches=result['state']=='MATCH',promoted=False,readers_enabled=False)
    except (ValueError,KeyError,TypeError,OverflowError,RecursionError,rm.ProjectionUnavailable):
        return dict(source_id=source,state='INCOMPATIBLE',matches=False,promoted=False)


def next_due(connection,current):
    from app import console_read_models as rm,console_generation_context as context
    if context.slot()!=1 or current['state']!='SHADOW' or not current['capture_enabled'] or not current['baseline_complete']:return None
    candidates=[]
    for retry in (False,True):
        row=connection.execute(select(jobs.c.source_id,jobs.c.last_served).where(jobs.c.tenant_id==current['tenant_id'],
            jobs.c.root_generation==current['generation'],jobs.c.protocol==VERSION,jobs.c.state=='WORKING',
            jobs.c.retry_at<=rm.now() if retry else jobs.c.retry_at.is_(None))
            .order_by(jobs.c.retry_at,jobs.c.last_served,jobs.c.source_id).limit(1)).mappings().first()
        if row:candidates.append(row)
    return min(candidates,key=lambda row:(row['last_served'],row['source_id'])) if candidates else None


def require(connection,current,source):
    """Read-only admission: a stored MATCH alone is never a live receipt."""
    from app import console_read_models as rm
    if not publication._integer(source,1):raise ValueError('Exact source required')
    try:
        row=_decode(_row(connection,current,source),current)
        if row['state']!='MATCH':raise Changed('SOURCE_SERIES_NATIVE_COMPARISON_REQUIRED')
        _point(connection,current,row)
        return row
    except (ValueError,KeyError,TypeError,OverflowError,RecursionError) as error:
        raise rm.ProjectionUnavailable('Comparação nativa integral de throughput não está corrente; nenhum leitor promovido.') from error


class Journal:
    """Reuses only original-journal I/O; redirects continuation to this job."""
    VERSION=native.VERSION
    rows=native.rows
    _stored=staticmethod(native._stored)
    _store=staticmethod(native._store)
    _page_stored=staticmethod(native._page_stored)
    _request_key=staticmethod(native._request_key)
    _checksum=staticmethod(native._checksum)
    _indexes=staticmethod(native._indexes)
    _json=staticmethod(native._json)
    captured_metadata=staticmethod(native.captured_metadata)

    @staticmethod
    def _save(connection,current,job,**values):
        if 'cursor_id' in values:values['resolution']=values.pop('cursor_id')
        _save(connection,current,job,**values)

    class reference_idle:
        @staticmethod
        def start(connection,current,job):_save(connection,current,job,phase='COMPARE')


def _compare(connection,current,job,limit):
    from app import console_read_models as rm
    body,row=publication.read_parent(connection,current,job['source_id'],job['resolution'])
    if (row['generation']!=job['binding']['generation'] or row['input_revision']!=job['binding']['input_revision']
            or row['signing_generation']!=job['binding']['signing_generation']):raise Changed('SOURCE_SERIES_POINT_CHANGED')
    resolution=_original_resolution(connection,current,job)
    page=kernel.page(connection,current,job,resolution=resolution,after=job['after'],limit=limit,reference=Journal)
    position=job['point_index'];points=page['points']
    equal=(rm.dumps(page['metadata'])==rm.dumps({name:value for name,value in body.items() if name!='points'})
        and rm.dumps(points)==rm.dumps(body['points'][position:position+len(points)]))
    position+=len(points)
    if page['next_after'] is None:equal=equal and position==len(body['points'])
    control=kernel._get(Journal,connection,current,job,resolution,'control',job['source_id'])
    used=max(1,(control['bin_count']-1 if page['next_after'] is None else page['next_after'])-job['after'])
    if not equal:_save(connection,current,job,state='MISMATCH',phase='DONE',error_code='SOURCE_SERIES_NATIVE_MISMATCH');return used
    if page['next_after'] is not None:
        _save(connection,current,job,after=page['next_after'],point_index=position);return used
    digest=hashlib.sha256(rm.dumps(dict(previous=job['digest'],resolution=job['resolution'],signature=row['signature'])).encode('ascii')).hexdigest()
    complete=job['resolution']==360
    _save(connection,current,job,compared=job['compared']+1,digest=digest,after=-1,point_index=0,
        resolution=job['resolution'] if complete else job['resolution']+1,phase='DONE' if complete else 'INIT',state='MATCH' if complete else 'WORKING')
    return used


def _original_resolution(connection,current,job):
    # The original endpoint uses min(resolution, max(samples,measurements)).
    # Reuse its already sealed 180-bin reference only when its true input
    # cardinality fits BOTH resolutions; never relabel a truncated partition.
    body=Journal._stored(connection,current,job,kernel.kind(180,'control'),[job['source_id']]).get(job['source_id'])
    if body is not None:
        body=kernel.validate_artifact(kernel.kind(180,'control'),body,identity=job['source_id'],source=job['source_id'])
        if body['sealed'] and max(body['samples'],body['measurement_samples'])<=min(180,job['resolution']):return 180
    return job['resolution']


def _advance_one(connection,current,*,limit=100):
    """One paid atomic page; all arithmetic uses the native journal, not bins."""
    from app import console_read_models as rm
    driver.capture.frames._check(connection,current,limit)
    selected=next_due(connection,current)
    if selected is None:return 0
    job=_row(connection,current,selected['source_id'])
    try:
        job=_decode(job,current)
        with connection.begin_nested():
            _point(connection,current,job);limit=min(100,limit)
            if job['phase']=='INIT':
                resolution=_original_resolution(connection,current,job)
                value=Journal._stored(connection,current,job,kernel.kind(resolution,'control'),[job['source_id']]).get(job['source_id'])
                if value is None:kernel.start(connection,current,job,resolution=resolution,reference=Journal)
                else:
                    value=kernel.validate_artifact(kernel.kind(resolution,'control'),value,identity=job['source_id'],source=job['source_id'])
                    _save(connection,current,job,phase='COMPARE' if value['sealed'] else value['phase'])
                used=1
            elif job['phase']=='COMPARE':used=_compare(connection,current,job,limit)
            else:used=kernel.advance(connection,current,dict(job,cursor_id=job['resolution']),limit,reference=Journal)
            _point(connection,current,job);driver.capture.frames._check(connection,current,limit)
            _save(connection,current,job,last_served=current['version']+1,failures=0,retry_at=None)
            return used
    except (Changed,native.Changed,ValueError,KeyError,TypeError,OverflowError,RecursionError,DBAPIError,rm.ProjectionUnavailable) as error:
        if isinstance(error,DBAPIError) and error.connection_invalidated:raise
        budget=connection.info.get('console_projection_budget')
        if budget and budget[0] is connection.get_transaction() and time.monotonic()>=budget[1]:return 0
        failures=min(3,job['failures']+1) if publication._integer(job['failures']) else 3
        state='STALE' if isinstance(error,(Changed,native.Changed)) else 'BLOCKED' if failures==3 else 'WORKING'
        _save(connection,current,job,state=state,failures=failures,last_served=current['version']+1,
            retry_at=rm.now()+timedelta(seconds=30) if state=='WORKING' else None,error_code='SOURCE_SERIES_POINT_CHANGED' if state=='STALE' else 'SOURCE_SERIES_REFERENCE_UNAVAILABLE')
        return 1


def advance(connection,current,*,limit=100):
    """Spend only the assigned Root quota, retaining prior committed pages."""
    from app import console_read_models as rm
    driver.capture.frames._check(connection,current,limit)
    used=0
    while used<limit:
        budget=connection.info.get('console_projection_budget')
        if budget and budget[0] is connection.get_transaction() and time.monotonic()>=budget[1]:break
        try:count=_advance_one(connection,current,limit=limit-used)
        except rm.ProjectionUnavailable:
            if budget and budget[0] is connection.get_transaction() and time.monotonic()>=budget[1]:break
            raise
        if not count:break
        used+=count
    return used
