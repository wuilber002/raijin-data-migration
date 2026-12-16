"""Bounded original wave pages for a future resumable project summary.

This module does not publish a panel or promote a route. The caller must
persist the returned cursor and counters atomically and fence concurrent
changes before any result can be presented as a consistent snapshot. The
row limit does not bound PostgreSQL work without a verified (source_id,id)
access path; production use also needs an index/plan and load acceptance gate.
"""
import json
import hashlib
import math
import os
import time
from contextlib import contextmanager
from types import SimpleNamespace

from sqlalchemy import delete, func, select, text
from sqlalchemy.exc import DBAPIError, SQLAlchemyError

MAX_PAGE = 256
MAX_STATES = 64
MAX_CHECKPOINT = 8192
MAX_INLINE_SOURCES = 32
SOURCE_SCAN_FAMILY = 'project-source-private'
SOURCE_SCAN_PAGE = 32
MAX_PROJECT_COMPARISON_BYTES = 1024 * 1024


def private_source_scan_enabled():
    """Development-only opt-in until coverage and load gates are proven."""
    return os.getenv('RAIJIN_EXPERIMENTAL_PROJECT_SOURCE_SCAN') == '1'


class CheckpointChanged(ValueError):
    """The caller must restart, not reuse an incompatible input checkpoint."""


class AccessPathUnavailable(ValueError):
    """The scoped cursor has no verified complete supporting index."""


class FenceUnavailable(ValueError):
    """Original-change tracking cannot certify the wave input contract."""


def wave_fence(connection, current, source_id):
    """Return a covered source receipt only when every wave input is tracked.

    The receipt is a prerequisite, not a project snapshot certificate: project
    membership and source/project fields need independent fences as well.
    Never install hooks, request coverage, or change a route from this check.
    """
    from app import console_source_raw_epochs as raw, console_source_raw_closure as closure
    from app import console_project_wave_status_epoch as status_epoch
    if type(source_id) is not int or not 0 < source_id < 2**63:
        raise ValueError('Invalid source identity')
    if connection is None or 'source_id' not in raw.TRACKED.get('waves',()):
        raise FenceUnavailable('Project wave membership tracking is unavailable')
    try:
        receipt=closure.receipt(connection,current,source_id)
        receipt=closure.validate_receipt(receipt,current,source_id)
        status=status_epoch.stamp(connection,source_id)
        return {'protocol':1,'source_id':source_id,'membership':receipt,'status':status}
    except (ValueError,KeyError,TypeError,RecursionError,OverflowError) as error:
        raise FenceUnavailable('Project wave coverage is unavailable') from error


def wave_fence_unchanged(connection,current,receipt):
    """Compare a previously accepted receipt; never accept a weaker tracker."""
    from app import console_source_raw_epochs as raw, console_source_raw_closure as closure
    from app import console_project_wave_status_epoch as status_epoch
    if connection is None or 'source_id' not in raw.TRACKED.get('waves',()):
        raise FenceUnavailable('Project wave membership tracking is unavailable')
    try:
        if (type(receipt) is not dict or set(receipt)!={'protocol','source_id','membership','status'}
                or type(receipt['protocol']) is not int or receipt['protocol']!=1
                or type(receipt['source_id']) is not int or not 0<receipt['source_id']<2**63):
            raise ValueError('Invalid project wave fence')
        closure.validate_receipt(receipt['membership'],current,receipt['source_id'])
        return (closure.unchanged(connection,current,receipt['membership'])
            and status_epoch.stamp(connection,receipt['source_id'])==receipt['status'])
    except (ValueError,KeyError,TypeError,RecursionError,OverflowError) as error:
        raise FenceUnavailable('Project wave coverage is unavailable') from error


def wave_fences_unchanged(connection,current,receipts):
    """Validate bounded closure receipts and read status epochs as a batch."""
    from app import console_source_raw_epochs as raw, console_source_raw_closure as closure
    from app import console_project_wave_status_epoch as status_epoch
    if connection is None or 'source_id' not in raw.TRACKED.get('waves',()):
        raise FenceUnavailable('Project wave membership tracking is unavailable')
    try:
        identities=[]
        for receipt in receipts:
            if (type(receipt) is not dict or set(receipt)!={'protocol','source_id','membership','status'}
                    or type(receipt['protocol']) is not int or receipt['protocol']!=1
                    or type(receipt['source_id']) is not int or not 0<receipt['source_id']<2**63):
                raise ValueError('Invalid project wave fence')
            source_id=receipt['source_id'];identities.append(source_id)
            closure.validate_receipt(receipt['membership'],current,source_id)
            if not closure.unchanged(connection,current,receipt['membership']):return False
        if not identities:return True
        statuses=status_epoch.stamps(connection,identities)
        return all(statuses[receipt['source_id']]==receipt['status'] for receipt in receipts)
    except (ValueError,KeyError,TypeError,RecursionError,OverflowError) as error:
        raise FenceUnavailable('Project wave coverage is unavailable') from error


def wave_index_ready(connection):
    """Inspect only; never create or repair an index on operational tables."""
    from app import console_batch_indexes
    if connection.dialect.name not in {'postgresql','sqlite'}:
        return False
    return bool(console_batch_indexes.matching(connection,'waves',('source_id','id')))


def _scope(project_id):
    if type(project_id) is not int or not 0 < project_id < 2**63:
        raise ValueError('Invalid project identity')
    return f'build/pwc/{project_id}'


def _key(table, current, project_id, source_id):
    return (table.c.tenant_id==current['tenant_id'],table.c.scope_type==_scope(project_id),
            table.c.scope_id==source_id)


def _decode_wave_checkpoint(payload, fence_sha256):
    """Validate a captured page without advancing it or changing state."""
    try:
        def unique(items):
            value={}
            for name,item in items:
                if name in value:raise ValueError('Duplicate checkpoint field')
                value[name]=item
            return value
        state=json.loads(payload,object_pairs_hook=unique)
        if (type(state) is not dict or set(state)!={'after_id','counts','done','fence_sha256'}
                or state['fence_sha256']!=fence_sha256
                or type(state['after_id']) is not int or not 0<=state['after_id']<2**63
                or type(state['done']) is not bool or type(state['counts']) is not dict
                or len(state['counts'])>MAX_STATES or any(
                    not isinstance(name,str) or not name or len(name)>80 or
                    type(value) is not int or not 0<value<2**63 for name,value in state['counts'].items())
                or sum(state['counts'].values())>state['after_id']
                or (state['after_id']==0 and (state['counts'] or not state['done']))
                or (state['after_id']>0 and not state['counts'])):
            raise ValueError()
        return state
    except (ValueError,TypeError,RecursionError):
        raise CheckpointChanged('Project summary checkpoint invalid') from None


def advance_checkpoint(connection, current, project_id, source_id, *, requested_version, limit=MAX_PAGE, fence_receipt=None):
    """Commit one input page with its cursor, in the caller's transaction.

    This is not a freshness certificate: the caller must hold the Root lock,
    schedule the work, and fence both original writes and pending capture
    before using the counters. It never commits, publishes, or changes routes.
    A changed request/generation is refused; an owner must explicitly discard
    the checkpoint before starting a new capture.
    """
    from app import console_read_models as rm
    if (type(source_id) is not int or not 0 < source_id < 2**63 or
            type(requested_version) is not int or not 0 <= requested_version < 2**63 or
            type(limit) is not int or not 1 <= limit <= MAX_PAGE):
        raise ValueError('Invalid project summary capture')
    if not wave_index_ready(connection):
        raise AccessPathUnavailable('Project summary wave index unavailable')
    if fence_receipt is not None:
        raw=json.dumps(fence_receipt,sort_keys=True,separators=(',',':'),allow_nan=False)
        if len(raw)>4096:raise ValueError('Project wave fence too large')
        fence_sha256=hashlib.sha256(raw.encode('utf-8')).hexdigest()
    else:fence_sha256=None
    table=rm.snapshots; key=_key(table,current,project_id,source_id)
    row=connection.execute(select(table.c.generation,table.c.contract_version,table.c.version,
        func.substr(table.c.payload_json,1,MAX_CHECKPOINT+1).label('payload_json')).where(*key)).first()
    state={'after_id':0,'counts':{},'done':False,'fence_sha256':fence_sha256}
    if row is not None:
        if (row.generation!=current['generation'] or row.contract_version!=rm.CONTRACT_VERSION
                or row.version!=requested_version or not isinstance(row.payload_json,str)
                or len(row.payload_json)>MAX_CHECKPOINT):
            raise CheckpointChanged('Project summary checkpoint changed')
        state=_decode_wave_checkpoint(row.payload_json,fence_sha256)
    if state['done']:return state
    page=wave_page(connection,source_id,after_id=state['after_id'],limit=limit)
    counts=dict(state['counts'])
    for name,value in page['counts'].items():
        counts[name]=counts.get(name,0)+value
        if counts[name]>=2**63:raise CheckpointChanged('Project summary counter overflow')
    if len(counts)>MAX_STATES:raise CheckpointChanged('Too many project wave states')
    state={'after_id':page['after_id'],'counts':counts,'done':not page['has_more'],'fence_sha256':fence_sha256}
    payload=json.dumps(state,sort_keys=True,separators=(',',':'),allow_nan=False)
    if len(payload)>MAX_CHECKPOINT:raise CheckpointChanged('Project summary checkpoint too large')
    rm._upsert(connection,table,dict(tenant_id=current['tenant_id'],scope_type=_scope(project_id),scope_id=source_id,
        contract_version=rm.CONTRACT_VERSION,generation=current['generation'],version=requested_version,
        payload_json=payload,computed_at=rm.now()),('tenant_id','scope_type','scope_id'),
        ('contract_version','generation','version','payload_json','computed_at'))
    return state


def advance_fenced_checkpoint(connection,current,project_id,source_id,*,requested_version,receipt,limit=MAX_PAGE):
    """Advance only while the same covered wave receipt stays current.

    The savepoint ensures a failed post-read fence cannot be accidentally
    committed by a caller that catches the exception. This alone does not
    validate project membership or certify a publishable summary.
    """
    if not isinstance(receipt,dict) or receipt.get('source_id')!=source_id:
        raise FenceUnavailable('Project wave fence scope mismatch')
    with connection.begin_nested():
        if not wave_fence_unchanged(connection,current,receipt):
            raise CheckpointChanged('Project wave fence changed')
        result=advance_checkpoint(connection,current,project_id,source_id,requested_version=requested_version,
            limit=limit,fence_receipt=receipt)
        if not wave_fence_unchanged(connection,current,receipt):
            raise CheckpointChanged('Project wave fence changed')
        return result


def advance_project_fenced_checkpoint(connection, current, project_id, source_id, *, requested_version,
                                      wave_receipt, project_receipt, limit=MAX_PAGE):
    """Advance a private page only while both wave and project membership hold.

    This protects the source/project association, not all inputs to a project
    summary. A caller must still recheck all receipts on publication and read;
    this function neither schedules work nor enables a route.
    """
    from app import main, console_project_source_membership_epoch as membership
    if (type(project_id) is not int or not 0 < project_id < 2**63
            or type(source_id) is not int or not 0 < source_id < 2**63
            or type(wave_receipt) is not dict or wave_receipt.get('source_id') != source_id
            or type(project_receipt) is not dict or project_receipt.get('project_id') != project_id):
        raise FenceUnavailable('Project summary fence scope mismatch')
    combined = {'wave': wave_receipt, 'project_membership': project_receipt}

    def unchanged():
        return (membership.stamp(connection, project_id) == project_receipt
            and wave_fence_unchanged(connection, current, wave_receipt)
            and connection.scalar(select(main.Source.migration_project_id).where(main.Source.id == source_id)) == project_id)

    with connection.begin_nested():
        if not unchanged():
            raise CheckpointChanged('Project summary fence changed')
        result = advance_checkpoint(connection, current, project_id, source_id,
            requested_version=requested_version, limit=limit, fence_receipt=combined)
        if not unchanged():
            raise CheckpointChanged('Project summary fence changed')
        return result


def read_private_wave_checkpoints(connection, current, project_id, *, requested_version,
                                  project_receipt, wave_receipts):
    """Read a small set of completed original-wave captures, never certify a project.

    The caller owns the Root transaction and its admission. Membership and
    every source's wave receipt are checked again after aggregation. This is
    a private comparison input only: a later write can still race publication,
    and other project fields have not been covered.
    """
    from sqlalchemy.orm import Session
    from app import console_project_source_membership_epoch as membership, console_read_models as rm
    from app import console_source_raw_epochs as raw
    if (type(project_id) is not int or not 0 < project_id < 2**63
            or type(requested_version) is not int or not 0 <= requested_version < 2**63
            or type(project_receipt) is not dict or project_receipt.get('project_id') != project_id
            or type(wave_receipts) is not list or len(wave_receipts)>MAX_INLINE_SOURCES):
        raise ValueError('Invalid private wave capture scope')
    identities=[]
    for receipt in wave_receipts:
        if (type(receipt) is not dict or type(receipt.get('source_id')) is not int
                or not 0 < receipt['source_id'] < 2**63):
            raise FenceUnavailable('Project wave fence scope mismatch')
        identities.append(receipt['source_id'])
    if len(set(identities))!=len(identities):raise ValueError('Duplicate private wave source')
    raw._admitted(connection)
    if not rm._lock(connection):raise CheckpointChanged('Consolidator busy')
    actual=rm.state(connection)
    if (actual['tenant_id']!=current['tenant_id'] or actual['generation']!=current['generation']
            or not actual['capture_enabled'] or actual['state']!='SHADOW'
            or type(actual.get('version')) is not int or requested_version>actual['version']):
        raise CheckpointChanged('Project wave generation changed')
    with connection.begin_nested():
        if membership.stamp(connection,project_id)!=project_receipt:
            raise CheckpointChanged('Project membership changed')
        with Session(bind=connection,join_transaction_mode='rollback_only') as session:
            page=project_source_page(session,project_id,limit=MAX_INLINE_SOURCES)
        if page['has_more'] or {item['id'] for item in page['sources']}!=set(identities):
            raise FenceUnavailable('Project wave source scope incomplete')
        if not wave_fences_unchanged(connection,current,wave_receipts):
            raise CheckpointChanged('Project wave fence changed')
        counts={};table=rm.snapshots
        # Lock the bounded checkpoint set in a deterministic order. This
        # avoids one database round trip per source without weakening NOWAIT
        # or accepting an incomplete set of checkpoints.
        try:
            rows=connection.execute(select(table.c.scope_id,table.c.generation,table.c.contract_version,table.c.version,
                func.substr(table.c.payload_json,1,MAX_CHECKPOINT+1).label('payload_json'))
                .where(table.c.tenant_id==current['tenant_id'],table.c.scope_type==_scope(project_id),
                       table.c.scope_id.in_(identities)).order_by(table.c.scope_id).with_for_update(nowait=True)).all() if identities else []
        except DBAPIError as error:
            if getattr(error.orig,'sqlstate',None)=='55P03':raise CheckpointChanged('Project wave checkpoint busy') from error
            raise
        checkpoints={row.scope_id:row for row in rows}
        if len(checkpoints)!=len(identities):
            raise CheckpointChanged('Project wave checkpoint incomplete')
        for receipt in wave_receipts:
            raw._admitted(connection)
            source_id=receipt['source_id']
            row=checkpoints[source_id]
            if (row.generation!=current['generation'] or row.contract_version!=rm.CONTRACT_VERSION
                    or row.version!=requested_version or not isinstance(row.payload_json,str)
                    or len(row.payload_json)>MAX_CHECKPOINT):
                raise CheckpointChanged('Project summary checkpoint changed')
            encoded=json.dumps({'wave':receipt,'project_membership':project_receipt},
                sort_keys=True,separators=(',',':'),allow_nan=False)
            if len(encoded)>4096:raise ValueError('Project wave fence too large')
            state=_decode_wave_checkpoint(row.payload_json,hashlib.sha256(encoded.encode('utf-8')).hexdigest())
            if not state['done']:raise CheckpointChanged('Project wave checkpoint incomplete')
            for name,number in state['counts'].items():
                counts[name]=counts.get(name,0)+number
                if counts[name]>=2**63:raise CheckpointChanged('Project wave counter overflow')
            if len(counts)>MAX_STATES:raise CheckpointChanged('Too many project wave states')
        raw._admitted(connection)
        if membership.stamp(connection,project_id)!=project_receipt or not wave_fences_unchanged(connection,current,wave_receipts):
            raise CheckpointChanged('Project wave fence changed')
        total=sum(counts.values())
        if total>=2**63:raise CheckpointChanged('Project wave counter overflow')
        return {'total':total,'by_status':dict(sorted(counts.items())),'complete':False}


def compare_private_project_waves(connection, current, project_id, *, requested_version,
                                  project_receipt, wave_receipts):
    """Compare captured original waves to one candidate; never certify a route.

    The capture is bounded and fenced, but publication-time and read-time
    consistency and the project's other fields are not covered here.
    """
    from app import console_read_models as rm, console_source_raw_epochs as raw
    from app import console_project_source_membership_epoch as membership
    reference=read_private_wave_checkpoints(connection,current,project_id,requested_version=requested_version,
        project_receipt=project_receipt,wave_receipts=wave_receipts)
    raw._admitted(connection)
    candidate=rm.published_payload(connection,'ui/project-summary',project_id,max_bytes=MAX_PROJECT_COMPARISON_BYTES)
    if type(candidate) is not dict:raise FenceUnavailable('Project wave candidate unavailable')
    info=candidate.get('read_model',{})
    actual=rm.state(connection)
    if (type(info) is not dict or info.get('generation')!=current['generation']
            or info.get('availability')!='AVAILABLE' or type(info.get('version')) is not int
            or not 0<=info['version']<=actual['version']):
        raise CheckpointChanged('Project summary not current')
    waves=candidate.get('waves')
    if (type(waves) is not dict or type(waves.get('total')) is not int or not 0<=waves['total']<2**63
            or type(waves.get('by_status')) is not dict or len(waves['by_status'])>MAX_STATES
            or any(type(name) is not str or not name or len(name)>80 or type(value) is not int
                or not 0<value<2**63 for name,value in waves['by_status'].items())
            or sum(waves['by_status'].values())!=waves['total']):
        raise FenceUnavailable('Project wave candidate unavailable')
    raw._admitted(connection)
    if membership.stamp(connection,project_id)!=project_receipt or not wave_fences_unchanged(connection,current,wave_receipts):
        raise CheckpointChanged('Project wave fence changed')
    return {'matches':waves['total']==reference['total'] and waves['by_status']==reference['by_status'],
            'fields':['waves.total','waves.by_status'],'complete':False,
            'candidate_version':info['version'],'candidate_predates_capture':info['version']<requested_version}


def discard_checkpoint(connection,current,project_id,source_id):
    """Explicitly abandon one capture; never delete a published summary."""
    from app import console_read_models as rm
    if type(source_id) is not int or not 0 < source_id < 2**63:raise ValueError('Invalid source identity')
    connection.execute(delete(rm.snapshots).where(*_key(rm.snapshots,current,project_id,source_id),
        rm.snapshots.c.generation==current['generation']))


def discard_source_checkpoint(connection, current, project_id, *, requested_version, expected_payload_sha256):
    """Abandon exactly one previously observed private source checkpoint.

    Intended for an admitted single writer after it detects changed inputs.
    A generation/version/payload mismatch never removes a replacement. This
    primitive does not schedule, publish, promote, or change operational data.
    """
    from app import console_read_models as rm
    if (type(project_id) is not int or not 0 < project_id < 2**63
            or type(requested_version) is not int or not 0 <= requested_version < 2**63
            or type(expected_payload_sha256) is not str or len(expected_payload_sha256) != 64
            or any(char not in '0123456789abcdef' for char in expected_payload_sha256)):
        raise ValueError('Invalid project source checkpoint identity')
    table=rm.snapshots
    key=(table.c.tenant_id==current['tenant_id'],table.c.scope_type==f'build/psc/{project_id}',
         table.c.scope_id==0,table.c.generation==current['generation'],
         table.c.contract_version==rm.CONTRACT_VERSION,table.c.version==requested_version)
    payload=connection.scalar(select(func.substr(table.c.payload_json,1,MAX_CHECKPOINT+1)).where(*key))
    if not isinstance(payload,str) or len(payload)>MAX_CHECKPOINT:
        return False
    if hashlib.sha256(payload.encode('utf-8')).hexdigest()!=expected_payload_sha256:
        return False
    deleted=connection.execute(delete(table).where(*key,table.c.payload_json==payload))
    return deleted.rowcount==1


def enqueue_private_source_scan(connection,current,project_id,*,requested_version):
    """Explicitly queue private bounded work; never called by an HTTP read.

    Existing failed jobs keep their backoff. The job is not evidence of
    coverage and this function never installs trackers or enables a route.
    """
    from app import console_project_source_membership_epoch as membership, console_project_source_fields_epoch as fields
    from app import console_source_raw_epochs as raw, console_read_models as rm, console_read_facts as facts
    if not private_source_scan_enabled():raise FenceUnavailable('Private project source scan disabled')
    raw._admitted(connection)
    if (type(project_id) is not int or not 0<project_id<2**63
            or type(requested_version) is not int or not 0<=requested_version<2**63):
        raise ValueError('Invalid project source scan')
    actual=rm.state(connection)
    if (actual['tenant_id']!=current['tenant_id'] or actual['generation']!=current['generation']
            or not actual['capture_enabled'] or actual['state'] not in {'BUILDING','SHADOW'}):
        raise CheckpointChanged('Project source generation changed')
    membership.stamp(connection,project_id);fields.stamp(connection,project_id)
    stamp=rm.now()
    if connection.dialect.name=='postgresql':
        from sqlalchemy.dialects.postgresql import insert
    elif connection.dialect.name=='sqlite':
        from sqlalchemy.dialects.sqlite import insert
    else:raise ValueError('Unsupported project source scan database')
    table=facts.panel_jobs
    statement=insert(table).values(tenant_id=current['tenant_id'],family=SOURCE_SCAN_FAMILY,
        scope_id=project_id,queued_at=stamp,due_at=stamp,attempts=0,error_code=None,requested_version=requested_version)
    connection.execute(statement.on_conflict_do_update(
        index_elements=[table.c.tenant_id,table.c.family,table.c.scope_id],
        set_={'requested_version':statement.excluded.requested_version},
        where=table.c.requested_version<statement.excluded.requested_version))


def advance_private_source_scan(connection,current,project_id,*,requested_version,max_units):
    """Use one Root turn for private source metadata; never publish a panel."""
    from sqlalchemy.orm import Session
    from app import console_project_source_membership_epoch as membership, console_project_source_fields_epoch as fields
    from app import console_source_raw_epochs as raw, console_read_models as rm, console_read_facts as facts
    if type(max_units) is not int or max_units<1:raise ValueError('Invalid source scan budget')
    raw._admitted(connection)
    receipt=membership.stamp(connection,project_id);raw._admitted(connection)
    field_receipt=fields.stamp(connection,project_id);raw._admitted(connection)
    combined={'membership':receipt,'fields':field_receipt}
    encoded=json.dumps(combined,sort_keys=True,separators=(',',':'),allow_nan=False)
    if len(encoded)>4096:raise FenceUnavailable('Project source fence too large')
    fence=hashlib.sha256(encoded.encode('utf-8')).hexdigest()
    table=rm.snapshots
    previous=connection.execute(select(table.c.generation,table.c.contract_version,table.c.version,
        func.substr(table.c.payload_json,1,MAX_CHECKPOINT+1).label('payload_json')).where(
            table.c.tenant_id==current['tenant_id'],table.c.scope_type==f'build/psc/{project_id}',table.c.scope_id==0)).first()
    if previous is not None:
        if (previous.generation!=current['generation'] or previous.contract_version!=rm.CONTRACT_VERSION
                or type(previous.version) is not int or not 0<=previous.version<=requested_version):
            raise CheckpointChanged('Project source checkpoint changed')
        saved=_decode_source_checkpoint(previous.payload_json)
        if saved['fence_sha256'] is None:
            raise CheckpointChanged('Project source checkpoint lacks fence')
        if previous.version!=requested_version or saved['fence_sha256']!=fence:
            raw._admitted(connection)
            fingerprint=hashlib.sha256(previous.payload_json.encode('utf-8')).hexdigest()
            if not discard_source_checkpoint(connection,current,project_id,requested_version=previous.version,
                    expected_payload_sha256=fingerprint):
                raise CheckpointChanged('Project source restart checkpoint changed')
    limit=min(max_units,SOURCE_SCAN_PAGE)
    with Session(bind=connection,join_transaction_mode='rollback_only') as session:
        result=advance_source_fields_fenced_checkpoint(session,current,project_id,requested_version=requested_version,
            membership_receipt=receipt,fields_receipt=field_receipt,limit=limit)
    raw._admitted(connection)
    # Charge the upper bound even on a short final page.
    return limit,result['done']


@contextmanager
def _bounded_planner(executor):
    bind=executor.get_bind() if hasattr(executor,'get_bind') else executor
    if bind.dialect.name!='postgresql':
        yield
        return
    old=executor.execute(text("SELECT current_setting('enable_seqscan'), current_setting('enable_bitmapscan')")).one()
    executor.execute(text("SELECT set_config('enable_seqscan','off',true), set_config('enable_bitmapscan','off',true)"))
    failed=False
    try:
        yield
    except BaseException:
        failed=True
        raise
    finally:
        try:
            executor.execute(text("SELECT set_config('enable_seqscan',:seq,true), set_config('enable_bitmapscan',:bitmap,true)"),
                {'seq':old[0],'bitmap':old[1]})
        except SQLAlchemyError:
            if not failed:raise


@contextmanager
def _bounded_source_planner(executor):
    """Avoid a project-only scan plus incremental sort for source pages."""
    bind=executor.get_bind() if hasattr(executor,'get_bind') else executor
    with _bounded_planner(executor):
        if bind.dialect.name!='postgresql':
            yield
            return
        old=executor.execute(text("SELECT current_setting('enable_incremental_sort'),current_setting('enable_sort')")).one()
        executor.execute(text("SELECT set_config('enable_incremental_sort','off',true),set_config('enable_sort','off',true)"))
        failed=False
        try:
            yield
        except BaseException:
            failed=True
            raise
        finally:
            try:executor.execute(text("SELECT set_config('enable_incremental_sort',:incremental,true),set_config('enable_sort',:sort,true)"),{'incremental':old[0],'sort':old[1]})
            except SQLAlchemyError:
                if not failed:raise


def wave_page(session, source_id, *, after_id=0, limit=MAX_PAGE):
    """Read one PK-ordered page without materializing ORM wave objects."""
    from app import main
    if (type(source_id) is not int or not 0 < source_id < 2**63 or type(after_id) is not int or not 0 <= after_id < 2**63
            or type(limit) is not int or not 1 <= limit <= MAX_PAGE):
        raise ValueError('Invalid project summary page')
    # Equality can make PostgreSQL discard the leading pathkey and choose the
    # global PK, filtering arbitrarily many waves from other sources. The two
    # inclusive bounds still select exactly one source while retaining the
    # composite ordering needed by the verified (source_id, id) index.
    with _bounded_planner(session):
        keys=list(session.scalars(select(main.Wave.id).where(
            main.Wave.source_id>=source_id,main.Wave.source_id<=source_id,main.Wave.id>after_id)
            .order_by(main.Wave.source_id,main.Wave.id).limit(limit+1)))
        has_more=len(keys)>limit
        keys=keys[:limit]
        rows=list(session.execute(select(main.Wave.id,main.Wave.status).where(
            main.Wave.id.in_(keys),main.Wave.source_id==source_id))) if keys else []
    if len(rows)!=len(keys) or {row.id for row in rows}!=set(keys):
        raise CheckpointChanged('Project wave page changed during read')
    rows.sort(key=lambda row:row.id)
    counts={}
    for identity,status in rows:
        if (type(identity) is not int or identity<=after_id or not isinstance(status,str)
                or not status or len(status)>80):
            raise ValueError('Invalid project wave metadata')
        counts[status]=counts.get(status,0)+1
        if len(counts)>MAX_STATES:raise ValueError('Too many project wave states')
    return {'after_id':rows[-1].id if rows else after_id,'has_more':has_more,'counts':counts,'rows':len(rows)}


def project_source_page(session, project_id, *, after_id=0, limit=MAX_PAGE):
    """Read a small original source page; it is not a consistency certificate.

    No hooks or indexes are installed. The caller must fence source fields and
    membership and checkpoint the page before using it for any publication.
    """
    from app import main, console_batch_indexes
    if (type(project_id) is not int or not 0 < project_id < 2**63
            or type(after_id) is not int or not 0 <= after_id < 2**63
            or type(limit) is not int or not 1 <= limit <= MAX_PAGE):
        raise ValueError('Invalid project source page')
    if not console_batch_indexes.matching(session.connection(),'sources',('migration_project_id','id')):
        raise AccessPathUnavailable('Project source page index unavailable')
    source=main.Source
    with _bounded_source_planner(session):
        keys=list(session.scalars(select(source.id).where(
            source.migration_project_id>=project_id,source.migration_project_id<=project_id,source.id>after_id)
            .order_by(source.migration_project_id,source.id).limit(limit+1)))
        has_more=len(keys)>limit;keys=keys[:limit]
        rows=list(session.execute(select(source.id,source.status,source.discovery_inventory_objects,
            source.discovery_size_bytes,source.discovery_generation,source.discovery_completed_at,
            source.discovery_objects_inserted,source.discovery_elapsed_seconds).where(
                source.id.in_(keys),source.migration_project_id==project_id))) if keys else []
    if len(rows)!=len(keys) or {row.id for row in rows}!=set(keys):
        raise CheckpointChanged('Project source page changed during read')
    rows.sort(key=lambda row:row.id)
    return {'after_id':rows[-1].id if rows else after_id,'has_more':has_more,
            'sources':[dict(row._mapping) for row in rows]}


def _decode_source_checkpoint(payload):
    def unique(items):
        result={}
        for name,value in items:
            if name in result:raise ValueError('Duplicate field')
            result[name]=value
        return result
    def valid_int(value):return type(value) is int and 0<=value<2**63
    try:
        if not isinstance(payload,str) or len(payload)>MAX_CHECKPOINT:raise ValueError('Invalid payload')
        state=json.loads(payload,object_pairs_hook=unique)
        if (type(state) is not dict or set(state)!={'after_id','done','source_count','statuses','objects','bytes','elapsed','fence_sha256'}
                or state['fence_sha256'] is not None and (type(state['fence_sha256']) is not str
                    or len(state['fence_sha256'])!=64 or any(c not in '0123456789abcdef' for c in state['fence_sha256']))
                or not valid_int(state['after_id']) or type(state['done']) is not bool
                or not valid_int(state['source_count']) or type(state['statuses']) is not dict
                or len(state['statuses'])>MAX_STATES or any(not isinstance(name,str) or not name or len(name)>80
                    or not valid_int(value) or value==0 for name,value in state['statuses'].items())
                or sum(state['statuses'].values())!=state['source_count']
                or state['source_count']>state['after_id']
                or (state['after_id']==0 and (state['source_count']!=0 or not state['done']))
                or (state['after_id']>0 and state['source_count']==0)
                or any(value is not None and not valid_int(value) for value in (state['objects'],state['bytes']))
                or type(state['elapsed']) not in (int,float) or not math.isfinite(state['elapsed']) or state['elapsed']<0
                or (state['source_count']==0 and (state['objects']!=0 or state['bytes']!=0 or state['elapsed']!=0))):
            raise ValueError('Invalid state')
        return state
    except (ValueError,TypeError,RecursionError,OverflowError):
        raise CheckpointChanged('Project source checkpoint invalid') from None


def _reference_inventory_count(item):
    """Derive a source checkpoint independently of the summary renderer.

    This is a private comparison input, not evidence about actual object facts.
    The saved count is authoritative only when it exists; old first-discovery
    checkpoints can provide a count under the legacy completion conditions.
    """
    count=item['discovery_inventory_objects']
    if count is not None:
        if type(count) is not int or count<0:raise CheckpointChanged('Invalid source inventory')
        return count
    generation=item['discovery_generation'] or 0
    inserted=item['discovery_objects_inserted'] or 0
    if type(generation) is not int or generation<0 or type(inserted) is not int or inserted<0:
        raise CheckpointChanged('Invalid source inventory checkpoint')
    if generation<=1 and (item['discovery_completed_at'] is not None or item['status']=='DISCOVERED'):
        if inserted>0:return inserted
        if item['discovery_completed_at'] is not None and item['discovery_size_bytes']==0:return 0
    return None


def advance_source_checkpoint(session,current,project_id,*,requested_version,limit=MAX_PAGE,membership_receipt=None):
    """Persist one private source page; never certify or publish a summary.

    The caller owns transaction and worker admission. Source and project
    changes must be fenced independently before these counters are usable.
    """
    from app import console_read_models as rm
    if (type(project_id) is not int or not 0<project_id<2**63
            or type(requested_version) is not int or not 0<=requested_version<2**63
            or type(limit) is not int or not 1<=limit<=MAX_PAGE):
        raise ValueError('Invalid project source checkpoint')
    if membership_receipt is None:fence_sha256=None
    else:
        encoded=json.dumps(membership_receipt,sort_keys=True,separators=(',',':'),allow_nan=False)
        if len(encoded)>4096:raise ValueError('Project membership receipt too large')
        fence_sha256=hashlib.sha256(encoded.encode('utf-8')).hexdigest()
    table=rm.snapshots;scope=f'build/psc/{project_id}'
    key=(table.c.tenant_id==current['tenant_id'],table.c.scope_type==scope,table.c.scope_id==0)
    row=session.execute(select(table.c.generation,table.c.contract_version,table.c.version,
        func.substr(table.c.payload_json,1,MAX_CHECKPOINT+1).label('payload_json')).where(*key)).first()
    state={'after_id':0,'done':False,'source_count':0,'statuses':{},'objects':0,'bytes':0,'elapsed':0.0,'fence_sha256':fence_sha256}
    if row is not None:
        if (row.generation!=current['generation'] or row.contract_version!=rm.CONTRACT_VERSION
                or row.version!=requested_version or not isinstance(row.payload_json,str)
                or len(row.payload_json)>MAX_CHECKPOINT):
            raise CheckpointChanged('Project source checkpoint changed')
        state=_decode_source_checkpoint(row.payload_json)
        if state['fence_sha256']!=fence_sha256:
            raise CheckpointChanged('Project source checkpoint fence changed')
    if state['done']:return state
    page=project_source_page(session,project_id,after_id=state['after_id'],limit=limit)
    statuses=dict(state['statuses']);objects=state['objects'];size=state['bytes'];elapsed=state['elapsed']
    for item in page['sources']:
        status=item['status']
        if not isinstance(status,str) or not status or len(status)>80:raise CheckpointChanged('Invalid source status')
        statuses[status]=statuses.get(status,0)+1
        count=_reference_inventory_count(item)
        value=item['discovery_size_bytes']
        if any(v is not None and (type(v) is not int or v<0) for v in (count,value)):
            raise CheckpointChanged('Invalid source inventory')
        objects=objects+count if objects is not None and count is not None else None
        size=size+value if size is not None and value is not None else None
        duration=item['discovery_elapsed_seconds'] or 0
        if type(duration) not in (int,float) or not math.isfinite(duration) or duration<0:
            raise CheckpointChanged('Invalid source duration')
        elapsed+=duration
    count=state['source_count']+len(page['sources'])
    if (len(statuses)>MAX_STATES or count>=2**63 or any(v is not None and v>=2**63 for v in (objects,size))
            or not math.isfinite(elapsed)):
        raise CheckpointChanged('Project source counter overflow')
    state={'after_id':page['after_id'],'done':not page['has_more'],'source_count':count,
           'statuses':statuses,'objects':objects,'bytes':size,'elapsed':elapsed,'fence_sha256':fence_sha256}
    payload=json.dumps(state,sort_keys=True,separators=(',',':'),allow_nan=False)
    if len(payload)>MAX_CHECKPOINT:raise CheckpointChanged('Project source checkpoint too large')
    rm._upsert(session.connection(),table,dict(tenant_id=current['tenant_id'],scope_type=scope,scope_id=0,
        contract_version=rm.CONTRACT_VERSION,generation=current['generation'],version=requested_version,
        payload_json=payload,computed_at=rm.now()),('tenant_id','scope_type','scope_id'),
        ('contract_version','generation','version','payload_json','computed_at'))
    return state


def advance_membership_fenced_source_checkpoint(session,current,project_id,*,requested_version,receipt,limit=MAX_PAGE):
    """Fence project membership around one page; source fields remain unfenced."""
    from app import console_project_source_membership_epoch as membership
    if type(receipt) is not dict or receipt.get('project_id')!=project_id:
        raise FenceUnavailable('Project membership fence scope mismatch')
    with session.begin_nested():
        try:
            if membership.stamp(session.connection(),project_id)!=receipt:
                raise CheckpointChanged('Project membership changed')
            result=advance_source_checkpoint(session,current,project_id,requested_version=requested_version,
                limit=limit,membership_receipt=receipt)
            if membership.stamp(session.connection(),project_id)!=receipt:
                raise CheckpointChanged('Project membership changed')
        except CheckpointChanged:
            raise
        except (ValueError,KeyError,TypeError,RecursionError,OverflowError) as error:
            raise FenceUnavailable('Project membership coverage unavailable') from error
        return result


def advance_source_fields_fenced_checkpoint(session,current,project_id,*,requested_version,
                                            membership_receipt,fields_receipt,limit=MAX_PAGE):
    """Fence membership and selected source fields, not the full project."""
    from app import console_project_source_membership_epoch as membership, console_project_source_fields_epoch as fields
    from app import console_source_raw_epochs as raw
    if any(type(receipt) is not dict or receipt.get('project_id')!=project_id
           for receipt in (membership_receipt,fields_receipt)):
        raise FenceUnavailable('Project source fence scope mismatch')
    def budget():
        connection=session.connection()
        entry=connection.info.get('console_projection_budget')
        if isinstance(entry,tuple) and len(entry)==2 and entry[0] is connection.get_transaction():
            try:raw._admitted(connection)
            except raw.Unavailable as error:
                if str(error)=='RAW_EPOCH_TIME_BUDGET':
                    raise CheckpointChanged('Project source page budget exhausted') from error
                raise
    def unchanged():
        budget()
        if membership.stamp(session.connection(),project_id)!=membership_receipt:return False
        budget()
        if fields.stamp(session.connection(),project_id)!=fields_receipt:return False
        budget()
        return True
    with session.begin_nested():
        try:
            if not unchanged():raise CheckpointChanged('Project source fence changed')
            budget()
            result=advance_source_checkpoint(session,current,project_id,requested_version=requested_version,
                limit=limit,membership_receipt={'membership':membership_receipt,'fields':fields_receipt})
            budget()
            # Keep a committed writer from crossing the final check and this
            # transaction's commit. NOWAIT avoids waiting on an active writer
            # (and avoids deadlocks with the triggers' lock ordering).
            if session.get_bind().dialect.name=='postgresql':
                try:
                    session.execute(select(membership.epochs.c.project_id).where(
                        membership.epochs.c.project_id==project_id).with_for_update(read=True,nowait=True)).all()
                    budget()
                    session.execute(select(fields.epochs.c.stripe).where(fields.epochs.c.project_id==project_id)
                        .order_by(fields.epochs.c.stripe).with_for_update(read=True,nowait=True)).all()
                    budget()
                except DBAPIError as error:
                    if getattr(error.orig,'sqlstate',None)=='55P03':
                        raise CheckpointChanged('Project source fence busy') from error
                    raise
            if not unchanged():raise CheckpointChanged('Project source fence changed')
        except CheckpointChanged:
            raise
        except (ValueError,KeyError,TypeError,RecursionError,OverflowError) as error:
            raise FenceUnavailable('Project source coverage unavailable') from error
        return result


def lock_operational_project_metadata(session,project_id):
    """Read current operational project fields under a non-waiting row lock.

    The lock lasts until the caller's transaction ends. This is a publication
    primitive, not a certificate for source, wave or completion inputs, and
    callers must keep the final transaction short and revalidate those inputs.
    """
    from app import main
    if type(project_id) is not int or not 0<project_id<2**63:
        raise ValueError('Invalid project identity')
    if session.get_bind().dialect.name!='postgresql':
        raise FenceUnavailable('Project metadata row lock requires PostgreSQL')
    with session.begin_nested():
        try:
            project=main.MigrationProject
            row=session.execute(select(project.id,project.name,project.status,project.archived_at,project.selection_policy,
                project.created_at,project.updated_at)
                .where(project.id==project_id).with_for_update(read=True,nowait=True)).first()
        except DBAPIError as error:
            if getattr(error.orig,'sqlstate',None)=='55P03':
                raise CheckpointChanged('Project metadata busy') from error
            raise
        if row is None:raise FenceUnavailable('Project metadata unavailable')
        if (type(row.id) is not int or row.id!=project_id or not isinstance(row.name,str)
                or not row.name or len(row.name)>128 or not isinstance(row.status,str)
                or not row.status or len(row.status)>32 or not isinstance(row.selection_policy,str)
                or not row.selection_policy or len(row.selection_policy)>32):
            raise FenceUnavailable('Project metadata invalid')
        return dict(row._mapping)


def candidate_archive_timestamp(candidate):
    """Require explicit archive evidence and normalize its UTC representation."""
    from app import console_read_facts as facts
    archived=candidate.get('archived_at')
    if 'archived_at' not in candidate or archived is not None and not isinstance(archived,str):
        raise FenceUnavailable('Project archive timestamp unavailable')
    try:
        return facts.timestamp(archived)
    except (ValueError,TypeError,OverflowError):
        raise FenceUnavailable('Project archive timestamp invalid') from None


def candidate_project_timestamp(candidate, field):
    """Require an explicit, parseable creation/update time in the candidate."""
    from app import console_read_facts as facts
    value=candidate.get(field)
    if not isinstance(value,str) or not value:
        raise FenceUnavailable('Project timestamp unavailable')
    try:
        return facts.timestamp(value)
    except (ValueError,TypeError,OverflowError):
        raise FenceUnavailable('Project timestamp invalid') from None


def compare_private_source_metadata(connection,current,project_id,*,requested_version):
    """Compare project identity and two source-derived fields, not a project.

    Inventory counts in the public model describe object facts, not the
    discovery checkpoints accumulated here, and are deliberately excluded.
    The Root lock and NOWAIT marker locks last until the caller commits.
    """
    from app import console_project_source_membership_epoch as membership, console_project_source_fields_epoch as fields
    from app import console_source_raw_epochs as raw, console_read_models as rm, console_read_facts as facts
    from sqlalchemy.orm import Session
    if (type(project_id) is not int or not 0<project_id<2**63
            or type(requested_version) is not int or not 0<=requested_version<2**63):
        raise ValueError('Invalid project source comparison')
    raw._admitted(connection)
    if not rm._lock(connection):raise CheckpointChanged('Consolidator busy')
    actual=rm.state(connection)
    if (actual['tenant_id']!=current['tenant_id'] or actual['generation']!=current['generation']
            or not actual['capture_enabled'] or actual['state']!='SHADOW'
            or type(actual.get('version')) is not int or requested_version>actual['version']):
        raise CheckpointChanged('Project source generation changed')
    with connection.begin_nested():
        with Session(bind=connection,join_transaction_mode='rollback_only') as session:
            project=lock_operational_project_metadata(session,project_id)
        raw._admitted(connection)
        receipt=membership.stamp(connection,project_id);raw._admitted(connection)
        field_receipt=fields.stamp(connection,project_id);raw._admitted(connection)
        try:
            connection.execute(select(membership.epochs.c.project_id).where(
                membership.epochs.c.project_id==project_id).with_for_update(read=True,nowait=True)).all()
            raw._admitted(connection)
            connection.execute(select(fields.epochs.c.stripe).where(fields.epochs.c.project_id==project_id)
                .order_by(fields.epochs.c.stripe).with_for_update(read=True,nowait=True)).all()
        except DBAPIError as error:
            if getattr(error.orig,'sqlstate',None)=='55P03':raise CheckpointChanged('Project source fence busy') from error
            raise
        raw._admitted(connection)
        if membership.stamp(connection,project_id)!=receipt or fields.stamp(connection,project_id)!=field_receipt:
            raise CheckpointChanged('Project source fence changed')
        combined=json.dumps({'membership':receipt,'fields':field_receipt},sort_keys=True,separators=(',',':'),allow_nan=False)
        table=rm.snapshots
        row=connection.execute(select(table.c.generation,table.c.contract_version,table.c.version,
            func.substr(table.c.payload_json,1,MAX_CHECKPOINT+1)).where(table.c.tenant_id==current['tenant_id'],
                table.c.scope_type==f'build/psc/{project_id}',table.c.scope_id==0)).first()
        if (not row or row.generation!=current['generation'] or row.contract_version!=rm.CONTRACT_VERSION
                or row.version!=requested_version):raise CheckpointChanged('Project source checkpoint changed')
        checkpoint=_decode_source_checkpoint(row[3])
        if not checkpoint['done'] or checkpoint['fence_sha256']!=hashlib.sha256(combined.encode()).hexdigest():
            raise CheckpointChanged('Project source checkpoint not current')
        raw._admitted(connection)
        candidate=rm.published_payload(connection,'ui/project-summary',project_id,max_bytes=MAX_PROJECT_COMPARISON_BYTES)
        if type(candidate) is not dict:raise FenceUnavailable('Project source candidate unavailable')
        info=candidate.get('read_model',{})
        if (type(info) is not dict or info.get('generation')!=current['generation'] or info.get('availability')!='AVAILABLE'
                or type(info.get('version')) is not int or not 0<=info['version']<=actual['version']):
            raise CheckpointChanged('Project summary not current')
        count=candidate.get('source_count');elapsed=candidate.get('discovery_elapsed_seconds')
        name=candidate.get('name');identity=candidate.get('id')
        policy=candidate.get('selection_policy')
        if (type(count) is not int or count<0 or type(elapsed) is not int or elapsed<0
                or type(identity) is not int or not 0<identity<2**63 or not isinstance(name,str) or not name
                or not isinstance(policy,str) or not policy):
            raise FenceUnavailable('Project source comparison fields unavailable')
        archived=candidate_archive_timestamp(candidate)
        created=candidate_project_timestamp(candidate,'created_at')
        updated=candidate_project_timestamp(candidate,'updated_at')
        raw._admitted(connection)
        return {'matches':identity==project['id'] and name==project['name']
                    and policy==project['selection_policy'] and archived==facts.timestamp(project['archived_at'])
                    and created==facts.timestamp(project['created_at']) and updated==facts.timestamp(project['updated_at'])
                    and count==checkpoint['source_count'] and elapsed==int(checkpoint['elapsed']),
                'fields':['id','name','selection_policy','archived_at','created_at','updated_at','source_count','discovery_elapsed_seconds'], 'complete':False,
                'candidate_version':info['version'], 'candidate_predates_capture':info['version']<requested_version}


def run_source_fields_checkpoint_page(engine,expected,project_id,*,requested_version,
                                      membership_receipt,fields_receipt,limit=MAX_PAGE,
                                      restart_payload_sha256=None):
    """Experimental one-page owner; it commits or rolls back before returning.

    Not registered with a scheduler and not authority to publish. The worker
    still needs complete dependency fences and a durable scheduling contract.
    """
    from sqlalchemy.orm import Session
    from app import console_generation_admin, console_generation_context, console_read_models as rm
    from app import console_source_raw_epochs as raw
    if engine.dialect.name!='postgresql':raise ValueError('Project source page requires PostgreSQL')
    if type(expected) is not dict or set(expected)!={'tenant_id','generation'}:
        raise ValueError('Invalid project source generation')
    console_generation_context.require_active()
    with console_generation_admin.admitted(engine):
        with engine.begin() as connection:
            if not rm._lock(connection):return {'state':'BUSY'}
            deadline=time.monotonic()+2.0
            connection.info['console_projection_budget']=(connection.get_transaction(),deadline)
            try:
                raw._admitted(connection)
                current=rm.state(connection)
                if (current['tenant_id']!=expected['tenant_id'] or current['generation']!=expected['generation']
                        or not current['capture_enabled'] or current['state'] not in {'BUILDING','SHADOW'}):
                    raise CheckpointChanged('Project source generation changed')
                with Session(bind=connection,join_transaction_mode='rollback_only') as session:
                    if restart_payload_sha256 is not None:
                        if not discard_source_checkpoint(connection,current,project_id,
                                requested_version=requested_version,expected_payload_sha256=restart_payload_sha256):
                            raise CheckpointChanged('Project source restart checkpoint changed')
                    result=advance_source_fields_fenced_checkpoint(session,current,project_id,
                        requested_version=requested_version,membership_receipt=membership_receipt,
                        fields_receipt=fields_receipt,limit=limit)
                    if time.monotonic()>=deadline:raise CheckpointChanged('Project source page budget exhausted')
                return {'state':'DONE' if result['done'] else 'MORE','checkpoint':result}
            finally:
                connection.info.pop('console_projection_budget',None)


def inline_wave_counts(session, source_ids):
    """Return exact small counts or None; never expose a partial count as total.

    Unlike resumable pages this single read per source does not require an id
    ordering, so the normal source_id index is sufficient. This is a
    navigation fallback, not a snapshot or a build.
    """
    from app import main, console_batch_indexes
    if len(source_ids) > MAX_INLINE_SOURCES:
        return None
    if not source_ids:
        return {}
    if not console_batch_indexes.matching(session.connection(), 'waves', ('source_id',)):
        return None
    counts, remaining = {}, MAX_PAGE
    with _bounded_planner(session):
        for source_id in source_ids:
            if type(source_id) is not int or not 0 < source_id < 2**63:
                raise ValueError('Invalid project source identity')
            states = list(session.scalars(select(main.Wave.status).where(
                main.Wave.source_id == source_id).limit(remaining + 1)))
            if len(states) > remaining:
                return None
            remaining -= len(states)
            for state in states:
                if not isinstance(state, str) or not state or len(state) > 80:
                    raise ValueError('Invalid project wave metadata')
                counts[state] = counts.get(state, 0) + 1
                if len(counts) > MAX_STATES:
                    raise ValueError('Too many project wave states')
    return counts
