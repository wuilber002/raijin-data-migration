"""Bounded signed throughput parents; not an independent native approval.

Signatures bind the existing body and all source/resolution/point metadata.
No HTTP family or rollout is registered here. Reader promotion additionally
requires the separately captured original comparison and freshness contract.
"""
import hashlib
import hmac
import json
import math

from sqlalchemy import func,select

from app import console_source_completion_publication as common
from app import console_source_series_driver as driver

VERSION=1
PURPOSE='raijin.source-throughput-parent-v1:'
FIELDS=('signature_protocol','signing_generation','published_version','signature')
POINT_FIELDS={'at','minimum_mbps','average_mbps','maximum_mbps','average_active_raijus',
    'minimum_active_raijus','maximum_active_raijus','provenance','samples'}


def _integer(value,minimum=0):return type(value) is int and minimum<=value<2**63


def _number(value):return type(value) in (int,float) and math.isfinite(value) and value>=0


def _decode(raw,source,resolution):
    from app import console_read_models as rm
    if not isinstance(raw,str) or len(raw)>driver.MAX_BODY:raise ValueError('Throughput parent byte admission')
    value=json.loads(raw,object_pairs_hook=common.signing._pairs,parse_float=rm._finite_json_float,parse_constant=rm._reject_json_constant)
    empty={'source_id','limit_mbps','samples','measurement_samples','points'}
    full=empty|{'started_at','completed_at','basis','coverage'}
    if (not isinstance(value,dict) or set(value) not in (empty,full) or type(value['source_id']) is not int
            or value['source_id']!=source or not _number(value['limit_mbps'])
            or not _integer(value['samples']) or not _integer(value['measurement_samples'])
            or not isinstance(value['points'],list) or len(value['points'])>resolution):
        raise ValueError('Invalid throughput parent shape')
    if set(value)==empty:
        if value['samples'] or value['measurement_samples'] or value['points']:raise ValueError('Invalid empty throughput parent')
        return value
    start,end=(driver.series.windows._time(value[name]) for name in ('started_at','completed_at'))
    if (start is None or end is None or end<start or not (value['samples'] or value['measurement_samples'])
            or value['basis']!='MEASURED_WITH_RECONSTRUCTED_HISTORY'
            or not isinstance(value['coverage'],dict) or set(value['coverage'])!={'measured_points','reconstructed_points'}
            or not all(_integer(item) for item in value['coverage'].values())):raise ValueError('Invalid throughput bounds')
    measured=0;previous=None
    for point in value['points']:
        if (not isinstance(point,dict) or set(point)!=POINT_FIELDS or driver.series.windows._time(point['at']) is None
                or point['provenance'] not in {'MEASURED','RECONSTRUCTED'} or not _integer(point['samples'],1)
                or not all(_number(point[name]) for name in ('minimum_mbps','average_mbps','maximum_mbps','average_active_raijus'))
                or not all(_integer(point[name]) for name in ('minimum_active_raijus','maximum_active_raijus'))
                or point['minimum_active_raijus']>point['maximum_active_raijus']
                or not point['minimum_mbps']==point['average_mbps']==point['maximum_mbps']):raise ValueError('Invalid throughput point')
        at=driver.series.windows._time(point['at'])
        if previous is not None and at<=previous:raise ValueError('Unordered throughput points')
        previous=at;measured+=int(point['provenance']=='MEASURED')
    if value['coverage']!=dict(measured_points=measured,reconstructed_points=len(value['points'])-measured):
        raise ValueError('Invalid throughput coverage')
    return value


def _stamp(current,row,version,key):
    if (type(row['protocol']) is not int or row['protocol']!=driver.VERSION
            or row['tenant_id']!=current['tenant_id'] or row['root_generation']!=current['generation']
            or not _integer(row['source_id'],1) or type(row['resolution']) is not int
            or not driver.MIN_RESOLUTION<=row['resolution']<=driver.MAX_RESOLUTION
            or not common.signing._hex(row['generation']) or not common.signing._hex(row['checksum'],64)
            or not _integer(row['input_revision']) or not _integer(version,1) or row['input_revision']>version
            or any(driver.series.windows._time(row[name]) is None for name in ('sampled_at','computed_at'))):
        raise ValueError('Invalid throughput publication identity')
    return dict(protocol=VERSION,tenant=row['tenant_id'],root_generation=row['root_generation'],source_id=row['source_id'],
        resolution=row['resolution'],generation=row['generation'],input_revision=row['input_revision'],
        sampled_at=driver.series.windows._time(row['sampled_at']).isoformat(),
        computed_at=driver.series.windows._time(row['computed_at']).isoformat(),checksum=row['checksum'],
        published_version=version,signing_generation=key['generation'])


def bind(connection,current,row):
    """Paid writer only: no table write, input scan or implicit key repair."""
    from app import console_read_models as rm
    driver.capture.frames._check(connection,current)
    with connection.begin_nested():
        _decode(row['payload_json'],row['source_id'],row['resolution'])
        if hashlib.sha256(row['payload_json'].encode('ascii')).hexdigest()!=row['checksum']:raise ValueError('Throughput body checksum changed')
        key=common._key(connection);version=current['version']+1
        stamp=_stamp(current,row,version,key)
        result=dict(row,signature_protocol=VERSION,signing_generation=key['generation'],published_version=version,
            signature=common.signing._sign(PURPOSE+rm.dumps(stamp),key['signing_key']))
        driver.capture.frames._check(connection,current)
        return result


def signed(row):
    return any(row[name] is not None for name in FIELDS)


def verify(connection,current,row):
    """Pure bounded verification. Never sign, repair, build or trust checksum alone."""
    from app import console_read_models as rm
    try:
        key=common._key(connection)
        if (type(row['signature_protocol']) is not int or row['signature_protocol']!=VERSION
                or row['signing_generation']!=key['generation'] or not _integer(row['published_version'],1)
                or row['published_version']>current['version'] or not common.signing._hex(row['signature'],64)):
            raise ValueError('Unknown throughput signature')
        stamp=_stamp(current,row,row['published_version'],key)
        if not hmac.compare_digest(row['signature'],common.signing._sign(PURPOSE+rm.dumps(stamp),key['signing_key'])):
            raise ValueError('Invalid throughput MAC')
        if not isinstance(row['payload_json'],str) or len(row['payload_json'])>driver.MAX_BODY:
            raise ValueError('Throughput body byte admission')
        if hashlib.sha256(row['payload_json'].encode('ascii')).hexdigest()!=row['checksum']:raise ValueError('Invalid throughput checksum')
        return _decode(row['payload_json'],row['source_id'],row['resolution'])
    except (ValueError,KeyError,TypeError,OverflowError,RecursionError,UnicodeError) as error:
        raise rm.ProjectionUnavailable('Publicação de throughput incompatível; nenhum recálculo iniciado.') from error


def read_parent(connection,current,source,resolution):
    """Internal bounded reader; a verified signature is not reader-rollout approval."""
    from app import console_read_models as rm
    if not _integer(source,1) or type(resolution) is not int or not 24<=resolution<=360:raise ValueError('Exact source and resolution required')
    row=connection.execute(select(*(func.substr(column,1,driver.MAX_BODY+1).label(column.name)
        if column.name=='payload_json' else column for column in driver.parents.c)).where(
            driver.parents.c.tenant_id==current['tenant_id'],driver.parents.c.source_id==source,
            driver.parents.c.resolution==resolution)).mappings().first()
    if row is None:raise rm.ProjectionUnavailable('Throughput persistido ainda não publicado; nenhum cálculo iniciado.')
    return verify(connection,current,row),row
