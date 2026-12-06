"""Private source-inventory CSV adapter from fully retained frozen inputs.

Keeps the legacy column order/values/quoting/LF. The durable spool joins many
Root units before creating a filesystem part. This does not enroll a route,
Root runtime kind, migration, cloud operation or large-cell input provider.
"""
import csv
import hashlib
import io

from sqlalchemy import func,select

from app import console_export_inventory_snapshot as frozen,console_export_spool as spool
from app import console_export_jobs as jobs,console_export_original_versions as admitted
from app import console_export_object_inputs as retained

VERSION=1
NAME='source-inventory.csv.v1'
ROW_BYTES=256*1024
ROW_WORK=1024*1024
KEYS={'v','h','r','n','chain'}
HEADER=('object_key','destination_object_key','version_id','size_bytes','etag','storage_class',
    'archive_status','last_modified','state','delivery_evidence','delivery_evidence_at','wave_id','metadata_json','tags_json')


def _csv(values):
    output=io.StringIO(newline='');csv.writer(output,lineterminator='\n').writerow(values)
    body=output.getvalue().encode('utf-8')
    if not 1<=len(body)<=ROW_BYTES:raise jobs.Unavailable('EXPORT_INVENTORY_CSV_ROW_ADMISSION')
    return body


HEADER_BODY=_csv(HEADER)


def _state(value,frame):
    if value=={}:return dict(v=VERSION,h=0,r=0,n=0,chain=frame['initial_chain'])
    if (type(value) is not dict or set(value)!=KEYS or type(value['v']) is not int or value['v']!=VERSION
            or not jobs._int(value['h'],0,len(HEADER_BODY)) or not jobs._int(value['r'],0,frame['live_count'])
            or not jobs._int(value['n'],0,ROW_BYTES-1) or not jobs._hex(value['chain'],64)
            or value['h']!=len(HEADER_BODY) and (value['r'] or value['n'])
            or value['r']==frame['live_count'] and value['n']
            or value['r']==0 and value['chain']!=frame['initial_chain']):
        raise jobs.Unavailable('EXPORT_INVENTORY_CSV_CHECKPOINT')
    return dict(value)


def _boundary(connection,identity,row):
    chain=connection.scalar(select(func.substr(frozen.members.c.chain,1,65)).where(
        frozen.members.c.job_id==identity,frozen.members.c.ordinal==row-1))
    if not jobs._hex(chain,64):raise jobs.Unavailable('EXPORT_INVENTORY_CSV_INPUT_BOUNDARY')
    return chain


def input_proof(connection,identity,candidate,checkpoint,*,complete):
    if candidate!=frozen.point(connection,identity):return False
    frame=frozen._frame(connection,identity);state=_state(checkpoint,frame)
    if state['r'] and state['chain']!=_boundary(connection,identity,state['r']):return False
    if not complete:return True
    if state['h']!=len(HEADER_BODY) or state['r']!=frame['live_count'] or state['n']:return False
    digest=hashlib.sha256(bytes.fromhex(state['chain'])+b'EOF'+str(state['r']).encode()).hexdigest()
    extra=connection.execute(select(frozen.members.c.object_id).where(frozen.members.c.job_id==identity,
        frozen.members.c.ordinal>=state['r']).order_by(frozen.members.c.ordinal).limit(1)).first()
    return digest==frame['final_sha256'] and extra is None


def _row(record):
    value=record['header']['values'];texts=record['texts']
    return _csv((value['object_key'],value['destination_object_key'] or value['object_key'],value['version_id'] or '',
        value['size_bytes'],value['etag'] or '',value['storage_class'] or '',value['archive_status'] or '',
        value['last_modified'] or '',value['state'],value['delivery_integrity_status'] or '',
        value['delivery_integrity_verified_at'] or '',value['wave_id'] or '',texts['metadata_json'],texts['tags_json']))


class Producer:
    name=NAME

    def __init__(self,lease):self.lease=lease

    def verify(self,connection,point,checkpoint,*,complete):
        return input_proof(connection,self.lease.job_id,point,checkpoint,complete=complete)

    def step(self,connection,point,checkpoint,budget,*,max_bytes):
        if not self.verify(connection,point,checkpoint,complete=False):
            raise jobs.Unavailable('EXPORT_INVENTORY_CSV_INPUT_BOUNDARY')
        frame=frozen._frame(connection,self.lease.job_id);state=_state(checkpoint,frame)
        budget.pay(size=ROW_WORK)
        if state['h']<len(HEADER_BODY):
            budget.pay(1);body=HEADER_BODY[state['h']:state['h']+max_bytes];state['h']+=len(body)
        else:
            page=frozen.read_rows(connection,self.lease,budget,after=state['r'],
                limit=min(frozen.PAGE,max(1,budget.entities-budget.used_entities)))
            if not page['records']:raise jobs.Unavailable('EXPORT_INVENTORY_CSV_ROW_MISSING')
            output=bytearray()
            for record in page['records']:
                row=_row(record)
                if state['n']>=len(row):raise jobs.Unavailable('EXPORT_INVENTORY_CSV_BYTE_BOUNDARY')
                fragment=row[state['n']:state['n']+max_bytes-len(output)];output.extend(fragment);state['n']+=len(fragment)
                if state['n']==len(row):
                    state['r']+=1;state['n']=0;state['chain']=_boundary(connection,self.lease.job_id,state['r'])
                if len(output)==max_bytes:break
            body=bytes(output)
        return dict(body=body,checkpoint=_state(state,frame))


def verifier(identity):
    def verify(connection,candidate,checkpoint,*,complete):
        if not input_proof(connection,identity,candidate,checkpoint,complete=complete):return False
        if not complete:return True
        row=jobs._get(connection,identity)
        return bool(row and row['point']==candidate and row['checkpoint']==checkpoint and spool.complete(connection,row,producer=NAME))
    return verify


@jobs._atomic
def bind(connection,lease,budget,*,_part_bytes=spool.PART_BYTES):
    with admitted.admitted_unit(connection,budget,0,extra_bytes=spool.GUARD_BYTES):
        from app import console_read_models as rm
        if not rm._lock(connection):raise jobs.Unavailable('EXPORT_SPOOL_ROOT_BUSY')
        row=jobs._held(connection,lease)
        if row['state']!='PREPARING' or row['kind']!='source-inventory':raise jobs.Unavailable('EXPORT_INVENTORY_CSV_JOB')
        point=frozen.point(connection,lease.job_id)
        frame=frozen._frame(connection,lease.job_id);owner=retained._owner(connection,lease.job_id)
        # Frozen inputs cannot grow again. Reserve the whole bounded staging
        # capacity up front, rather than letting output copies escape the
        # already-held aggregate input allowance. A too-small quota is an
        # explicit admission failure, never a truncated/partial artifact.
        used=frame['meta_bytes']+(owner['used_bytes'] if owner else 0)
        if used+spool.staging_bytes(_part_bytes)>frame['input_limit']:
            raise jobs.Unavailable('EXPORT_INVENTORY_CSV_SPOOL_ADMISSION')
        lease=jobs.bind_point(connection,lease,point,verifier=verifier(lease.job_id))
        spool.begin(connection,lease,Producer(lease),budget,part_bytes=_part_bytes)
        return lease


def advance(connection,lease,budget):return spool.advance(connection,lease,Producer(lease),budget)
def plan(connection,lease,budget):return spool.plan(connection,lease,Producer(lease),budget)
def commit(connection,lease,store,budget):
    return spool.publish(connection,lease,Producer(lease),store,budget,verifier=verifier(lease.job_id))


@jobs._atomic
def finish(connection,lease,budget,*,signing_key,signing_generation):
    with admitted.admitted_unit(connection,budget,1,extra_bytes=spool.GUARD_BYTES):
        spool._held(connection,lease,Producer(lease))
        return jobs.finish(connection,lease,verifier=verifier(lease.job_id),signing_key=signing_key,signing_generation=signing_generation)
