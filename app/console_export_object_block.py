"""Compact lossless immutable *row inputs*, not a whole-inventory snapshot.

Packing many records per bounded block avoids a file/DB Text-fragment family
per tiny metadata field. Root membership/COW, job admission and physical
retirement belong to the coordinator; this codec cannot certify those gates.
"""
import hashlib
import json

from app import console_export_inventory_values as values,console_export_jobs as jobs

VERSION=1
BLOCK_BYTES=1024**2
WORK_BYTES=3*BLOCK_BYTES
FIELDS=('id','source_id','wave_id','is_current_revision','size_bytes',*values.STRINGS,*values.DATES)


def _row(record):
    if (type(record) is not dict or set(record)!={'header','texts','large_fields'}
            or record['large_fields']!=[] or type(record['texts']) is not dict or set(record['texts'])!=set(values.TEXTS)):
        raise jobs.Unavailable('EXPORT_OBJECT_BLOCK_ROW_INCOMPATIBLE')
    header=values.validate(record['header'])
    for field in values.TEXTS:
        body=record['texts'][field]
        try:
            if type(body) is not str or len(body.encode('utf-8'))!=header['text_bytes'][field]\
                    or header['text_bytes'][field]>values.INLINE_TEXT_BYTES:raise ValueError()
        except (ValueError,UnicodeError):raise jobs.Unavailable('EXPORT_OBJECT_BLOCK_ROW_INCOMPATIBLE') from None
    return [header['stamp']['revision'],*(header['values'][field] for field in FIELDS),
        *(record['texts'][field] for field in values.TEXTS)]


def pack(records,budget,*,maximum=BLOCK_BYTES):
    """Pack a prefix and return the exact accepted IDs; never certify EOF.

    Refusing a suffix because of the part budget does not consume it. Even
    escape-heavy cells remain bounded before a whole-page JSON is allocated.
    """
    if (type(records) is not list or not 1<=len(records)<=values.MAX_OBJECT_PAGE
            or not jobs._int(maximum,1,BLOCK_BYTES)):
        raise ValueError('Bounded object input block required')
    budget.pay(size=WORK_BYTES)
    _row(records[0])
    tracking=values.validate(records[0]['header'])['stamp']['tracking']
    prefix=json.dumps(dict(protocol=VERSION,tracking=tracking),separators=(',',':'))[:-1].encode()+b',"rows":['
    body=bytearray(prefix);accepted=[]
    for record in records:
        budget.pay()
        row=_row(record)
        if record['header']['stamp']['tracking']!=tracking:
            raise jobs.Unavailable('EXPORT_OBJECT_BLOCK_TRACKING_CHANGED')
        try:encoded=json.dumps(row,ensure_ascii=False,allow_nan=False,separators=(',',':')).encode('utf-8')
        except (ValueError,UnicodeError,TypeError):raise jobs.Unavailable('EXPORT_OBJECT_BLOCK_ROW_INCOMPATIBLE') from None
        if len(body)+int(bool(accepted))+len(encoded)+2>maximum:
            if not accepted:raise jobs.Unavailable('EXPORT_OBJECT_BLOCK_BYTE_ADMISSION')
            break
        identity=record['header']['values']['id']
        if accepted and identity<=accepted[-1]:raise jobs.Unavailable('EXPORT_OBJECT_BLOCK_ROW_ORDER')
        if accepted:body.extend(b',')
        body.extend(encoded);accepted.append(identity)
    body.extend(b']}')
    raw=bytes(body)
    return dict(body=raw,sha256=hashlib.sha256(raw).hexdigest(),object_ids=accepted,remaining=len(records)-len(accepted))


def unpack(body,checksum,budget):
    if type(body) is not bytes or not 1<=len(body)<=BLOCK_BYTES or not jobs._hex(checksum,64):
        raise jobs.Unavailable('EXPORT_OBJECT_BLOCK_INCOMPATIBLE')
    budget.pay(size=WORK_BYTES)
    if hashlib.sha256(body).hexdigest()!=checksum:raise jobs.Unavailable('EXPORT_OBJECT_BLOCK_CHECKSUM')
    try:
        def unique(pairs):
            result={}
            for key,value in pairs:
                if key in result:raise ValueError()
                result[key]=value
            return result
        def invalid(_value):raise ValueError()
        def integer(value):
            if len(value)>20:raise ValueError()
            return int(value)
        packet=json.loads(body,object_pairs_hook=unique,parse_constant=invalid,parse_int=integer,parse_float=invalid)
        if (type(packet) is not dict or set(packet)!={'protocol','tracking','rows'}
                or type(packet['protocol']) is not int or packet['protocol']!=VERSION
                or not jobs._hex(packet['tracking']) or type(packet['rows']) is not list
                or not 1<=len(packet['rows'])<=values.MAX_OBJECT_PAGE):raise ValueError()
        result=[];last=0
        for row in packet['rows']:
            if type(row) is not list or len(row)!=1+len(FIELDS)+len(values.TEXTS):raise ValueError()
            revision=row[0];data=dict(zip(FIELDS,row[1:1+len(FIELDS)]))
            texts=dict(zip(values.TEXTS,row[1+len(FIELDS):]))
            header=dict(protocol=1,stamp=dict(protocol=1,kind='objects',identity_id=data['id'],
                tracking=packet['tracking'],revision=revision),values=data,
                text_bytes={field:len(value.encode('utf-8')) for field,value in texts.items()})
            record=dict(header=header,texts=texts,large_fields=[])
            _row(record)
            if not jobs._int(data['id'],last+1):raise ValueError()
            result.append(record);last=data['id']
    except (ValueError,TypeError,UnicodeError,RecursionError,AttributeError,KeyError):
        raise jobs.Unavailable('EXPORT_OBJECT_BLOCK_INCOMPATIBLE') from None
    budget.pay()
    return result
