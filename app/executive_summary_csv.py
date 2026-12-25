"""One deterministic CSV renderer over an already published executive point.

No database, SDK, filesystem, clock, scheduler or implicit preparation. Manual
and future scheduled jobs persist/use these SAME bytes. The manual consumer
persists the complete artifact before exposing an authenticated download.
"""
import csv
from dataclasses import dataclass
from datetime import datetime,timezone
from decimal import Context,Decimal,localcontext,ROUND_HALF_UP
import hashlib
import io
import re

from app.console_read_contracts import CONTRACT_VERSION


CSV_VERSION=3
V2_HEADERS=('OCI_CONFIRMED_SIZE_PERCENT','AWS_ACCOUNT_ID','AWS_REGION','AWS_BUCKET_NAME','AWS_TIER_LIST',
    'AWS_BUCKET_TOTAL_FILES','AWS_BUCKET_TOTAL_SIZE_GB','AWS_BUCKET_TOTAL_SIZE_DISPLAY',
    'OCI_BUCKET_TOTAL_FILES','OCI_BUCKET_TOTAL_SIZE_GB','OCI_BUCKET_TOTAL_SIZE_DISPLAY',
    'SOURCE_LAST_TRANSFER_UNIX_TIMESTAMP','SOURCE_STATUS','SOURCE_STATUS_REASON')
HEADERS=(*V2_HEADERS,'ESTIMATED_REMAINING_SECONDS','ESTIMATED_TOTAL_COPY_SECONDS')
V2_HEADER_BYTES=('\ufeff'+','.join(V2_HEADERS)+'\n').encode('utf-8')
HEADER_BYTES=('\ufeff'+','.join(HEADERS)+'\n').encode('utf-8')
UNITS=('B','KB','MB','GB','TB','PB','EB','ZB','YB')


class Unavailable(ValueError):
    """Sanitized availability/contract codes, never raw source contents."""


@dataclass(frozen=True)
class Format:
    # R01 approved on 2026-12-07, explicit/versioned and independent of locale.
    percent_places:int=6
    display_places:int=2

    def __post_init__(self):
        if any(type(n) is not int or not 0<=n<=9 for n in (self.percent_places,self.display_places)):
            raise ValueError('EXECUTIVE_CSV_FORMAT_INVALID')


@dataclass(frozen=True)
class Artifact:
    body:bytes
    sha256:str
    project_id:int
    project_name:str
    rows:int
    csv_version:int
    contract_version:int
    generation:str
    version:int
    computed_at:str
    inventory_generations:tuple
    format_policy:tuple


def _integer(value,*,positive=False):
    if type(value) is not int or value<(1 if positive else 0):raise ValueError('Invalid exact integer')
    return value


def _text(value,*,empty=False):
    if not isinstance(value,str) or not empty and not value:raise ValueError('Invalid text')
    return value


def _hex(value):
    if not isinstance(value,str) or re.fullmatch('[0-9a-f]{32}',value) is None:raise ValueError('Invalid generation')
    return value


def _timestamp(value):
    if isinstance(value,str):value=datetime.fromisoformat(value.replace('Z','+00:00'))
    if not isinstance(value,datetime):raise ValueError('Invalid point timestamp')
    return value.replace(tzinfo=value.tzinfo or timezone.utc).astimezone(timezone.utc).isoformat().replace('+00:00','Z')


def _decimal(value,places):
    rounded=value.quantize(Decimal(1).scaleb(-places),rounding=ROUND_HALF_UP)
    result=format(rounded,'f')
    return result.rstrip('0').rstrip('.') if '.' in result else result


def _display(size,places):
    value=Decimal(size);unit=0
    while value>=1000 and unit<len(UNITS)-1:value/=1000;unit+=1
    rounded=value.quantize(Decimal(1).scaleb(-places),rounding=ROUND_HALF_UP)
    if rounded>=1000 and unit<len(UNITS)-1:value/=1000;unit+=1
    return _decimal(value,places)+' '+UNITS[unit]


def _safe(value):
    # Quoting alone does not stop spreadsheet formulas; preserve the original
    # string and prefix it, including formulas hidden after whitespace/BOM.
    after=0
    while after<len(value) and (value[after].isspace() or value[after]=='\ufeff'):after+=1
    return "'"+value if value[after:].startswith(('=','+','-','@')) else value


def _row(row,policy):
    aws,oci=row['aws'],row['oci']
    if row['inventory_status']!='COMPLETE' or not row['inventory_completed_at']:
        raise Unavailable('EXECUTIVE_INVENTORY_NOT_COMPLETE')
    _hex(row['inventory_generation']);_timestamp(row['inventory_completed_at'])
    partial=row['partial_inventory']
    if type(partial) is not dict or type(partial['is_rediscovery']) is not bool or type(partial['awaiting_publication']) is not bool:
        raise ValueError('Invalid partial state')
    if partial['is_rediscovery'] or partial['awaiting_publication']:
        raise Unavailable('EXECUTIVE_INVENTORY_NOT_CURRENT')
    count,size=_integer(aws['bucket_files']),_integer(aws['bucket_size_bytes'])
    confirmed,confirmed_size=_integer(oci['bucket_files']),_integer(oci['bucket_size_bytes'])
    if confirmed>count or confirmed_size>size or count==0 and size or confirmed==0 and confirmed_size:
        raise ValueError('Coverage exceeds inventory')
    account=aws['account_id']
    if account is not None and (type(account) is not str or re.fullmatch('[0-9]{12}',account) is None):
        raise ValueError('Invalid account identifier')
    tiers=_text(aws['bucket_tier'])
    if tiers!='—':
        names=[t.strip() for t in tiers.split(' / ')]
        if not all(names):raise ValueError('Invalid tiers')
        tiers='|'.join(sorted(set(names)))
    else:tiers=''
    copied=row['source_last_transfer_unix_timestamp']
    if copied is not None:
        if type(copied) is not int:raise ValueError('Invalid last-copy timestamp')
        datetime.fromtimestamp(copied,timezone.utc)  # Refuse milliseconds/out-of-range epochs.
    with localcontext(Context(prec=max(len(str(size)),len(str(confirmed_size)),28)+32,rounding=ROUND_HALF_UP)):
        percent=Decimal(confirmed_size)*100/size if size else Decimal(0)
        values=(_decimal(percent,policy.percent_places),account or '',_text(aws['region']),_text(aws['bucket_name']),tiers,
            str(count),_decimal(Decimal(size)/10**9,9),_display(size,policy.display_places),str(confirmed),
            _decimal(Decimal(confirmed_size)/10**9,9),_display(confirmed_size,policy.display_places),str(copied) if copied is not None else '')
    return tuple(_safe(value) if index in (1,2,3,4) else value for index,value in enumerate(values)),(count,size,confirmed,confirmed_size)


def _status(row):
    value=row.get('summary',dict(state='AVAILABLE',reason_code=None,message=None))
    state=value['state']
    if state=='AVAILABLE':
        if value.get('reason_code') or value.get('message'):raise ValueError('Contradictory source state')
        return state,''
    codes={'BLOCKED':{'DISCOVERY_FAILED','CONSOLIDATION_PAUSED','SUMMARY_INVALID'},
        'PREPARING':{'DISCOVERY_NOT_COMPLETE','SUMMARY_PREPARING'}}
    if state not in codes or value['reason_code'] not in codes[state]:raise ValueError('Invalid source state')
    message=_text(value['message'])
    if len(message)>512:raise ValueError('Invalid source reason')
    return state,value['reason_code']+': '+message


def _unavailable_row(row):
    # An explicit failure is a row, not omission and not a fictitious zero.
    if (row['inventory_status']!='UNKNOWN' or row['inventory_generation'] is not None
            or row['inventory_completed_at'] is not None):
        raise ValueError('Unknown row carries inventory')
    if any(row[cloud][field] is not None for cloud in ('aws','oci')
            for field in ('bucket_files','bucket_size_bytes')):
        raise ValueError('Blocked row carries current totals')
    if row.get('source_last_transfer_unix_timestamp') is not None:raise ValueError('Unknown copy time')
    account=row['aws']['account_id']
    if account is not None and (not isinstance(account,str) or re.fullmatch('[0-9]{12}',account) is None):
        raise ValueError('Invalid account')
    return ('',_safe(account or ''),_safe(_text(row['aws']['region'] or '',empty=True)),
        _safe(_text(row['aws']['bucket_name'] or '',empty=True)),'','','','','','','','')


def render(snapshot,*,policy=None,copy_points=None,legacy=False):
    """Render a CURRENT point with explicit per-source coverage.

Old artifacts remain a separate download concern; this function never labels
a stale/in-progress point as a newly generated current report.
"""
    if policy is None:policy=Format()
    if type(policy) is not Format:raise ValueError('EXECUTIVE_CSV_FORMAT_INVALID')
    try:
        point=snapshot['read_model']
        if point['availability']!='AVAILABLE':raise Unavailable('EXECUTIVE_SNAPSHOT_NOT_CURRENT')
        if point['reason_codes']!=[]:raise ValueError('Point availability disagrees')
        coverage=snapshot.get('coverage')
        if snapshot['inventory_available'] is not True and not coverage:
            raise Unavailable('EXECUTIVE_INVENTORY_NOT_COMPLETE')
        if type(point['contract_version']) is not int or point['contract_version']!=CONTRACT_VERSION:
            raise ValueError('Unsupported producer contract')
        generation=_hex(point['generation']);version=_integer(point['version']);computed=_timestamp(point['computed_at'])
        project_id=_integer(snapshot['project_id'],positive=True);project_name=_text(snapshot['project_name'])
        rows=snapshot['sources']
        if type(rows) is not list or _integer(snapshot['source_count'])!=len(rows):raise ValueError('Source coverage incomplete')
        ids=[_integer(row['source_id'],positive=True) for row in rows]
        if len(set(ids))!=len(ids):raise ValueError('Duplicate source')
        ordered=sorted(rows,key=lambda row:(_text(row['source_name'],empty=True),row['source_id']))
        output=io.StringIO(newline='');writer=csv.writer(output,lineterminator='\n');writer.writerow(V2_HEADERS if legacy else HEADERS)
        totals=[0,0,0,0];generations=[];states=[]
        for row in ordered:
            state,reason=_status(row);states.append(state)
            if state=='AVAILABLE':
                values,numbers=_row(row,policy)
                totals=[left+right for left,right in zip(totals,numbers)]
                generations.append((row['source_id'],row['inventory_generation']))
            else:
                if not coverage:raise ValueError('Missing explicit partial coverage')
                values=_unavailable_row(row)
                generations.append((row['source_id'],None))
            durations=()
            if not legacy:
                copy_point=(copy_points or {}).get(str(row['source_id']),{}) if state=='AVAILABLE' else {}
                durations=tuple('' if (value:=copy_point.get(field)) is None else str(_integer(value))
                                for field in ('remaining_seconds','total_seconds'))
            writer.writerow((*values,state,_safe(reason),*durations))
        complete=all(state=='AVAILABLE' for state in states)
        if coverage:
            expected=dict(state='COMPLETE' if complete else 'PARTIAL',available_sources=states.count('AVAILABLE'),
                blocked_sources=states.count('BLOCKED'),preparing_sources=states.count('PREPARING'),total_sources=len(rows))
            if (coverage!=expected or snapshot['inventory_available'] is not complete
                    or any(type(coverage[key]) is not int for key in expected if key!='state')):
                raise ValueError('Coverage disagrees')
        for field,total in zip(('total_files','total_size_bytes','total_oci_files','total_oci_size_bytes'),totals):
            if complete:
                if _integer(snapshot[field])!=total:raise ValueError('Project totals disagree')
            else:
                if snapshot[field] is not None:raise ValueError('Partial total labeled complete')
                expected=total if 'AVAILABLE' in states else None
                actual=snapshot['available_totals'][field]
                if (expected is None and actual is not None
                        or expected is not None and _integer(actual)!=expected):
                    raise ValueError('Partial totals disagree')
        body=output.getvalue().encode('utf-8-sig')
        return Artifact(body,hashlib.sha256(body).hexdigest(),project_id,project_name,len(rows),2 if legacy else CSV_VERSION,
            CONTRACT_VERSION,generation,version,computed,tuple(generations),(policy.percent_places,policy.display_places))
    except Unavailable:raise
    except (ValueError,TypeError,KeyError,AttributeError,OverflowError,OSError):
        raise Unavailable('EXECUTIVE_SNAPSHOT_INVALID') from None
