"""Paid PK inputs for the future lossless inventory export coordinator.

Only bounded scalar fields and the byte sizes of metadata/tags cross the
driver. The original revision and values are read in one SQL snapshot. This
does NOT retain those Texts, freeze a source/project or certify membership;
do not bind an export point until that separate capture protocol is complete.
No route, job, Root hook, migration, capture enrollment or cloud operation.
"""
from datetime import datetime
import json

from sqlalchemy import LargeBinary,case,func,select

from app import console_export_jobs as jobs,console_export_original_versions as originals
from app import console_export_inputs as inputs

HEADER_BYTES=65536
STRINGS=dict(object_key=2048,destination_object_key=2048,version_id=1024,etag=128,
    storage_class=64,archive_status=32,state=32,delivery_integrity_status=32)
NULLABLE=frozenset({'version_id','etag','storage_class','archive_status','delivery_integrity_status'})
DATES=('last_modified','delivery_integrity_verified_at')
TEXTS=('metadata_json','tags_json')
FRAGMENT_CHARS=8192
INLINE_TEXT_BYTES=32768
MAX_OBJECT_PAGE=64


class OriginalChanged(jobs.Unavailable):
    pass


def validate(packet):
    """Validate a retained header, not a source/EOF certificate."""
    if (type(packet) is not dict or set(packet)!={'protocol','stamp','values','text_bytes'}
            or type(packet['protocol']) is not int or packet['protocol']!=1
            or type(packet['values']) is not dict or set(packet['values'])!={
                'id','source_id','wave_id','is_current_revision','size_bytes',*STRINGS,*DATES}
            or type(packet['text_bytes']) is not dict or set(packet['text_bytes'])!=set(TEXTS)):
        raise jobs.Unavailable('EXPORT_INVENTORY_HEADER_INCOMPATIBLE')
    stamp=originals.validate(packet['stamp']);value=packet['values']
    if (stamp['kind']!='objects' or not jobs._int(value['id'],1) or value['id']!=stamp['identity_id']
            or not jobs._int(value['source_id'],1) or value['wave_id'] is not None and not jobs._int(value['wave_id'],1)
            or type(value['is_current_revision']) is not bool or not jobs._int(value['size_bytes'])
            or any(not jobs._int(size,0,2**30-1) for size in packet['text_bytes'].values())):
        raise jobs.Unavailable('EXPORT_INVENTORY_HEADER_INCOMPATIBLE')
    for field,maximum in STRINGS.items():
        item=value[field]
        if item is None and field in NULLABLE:continue
        if type(item) is not str or len(item)>maximum:raise jobs.Unavailable('EXPORT_INVENTORY_HEADER_INCOMPATIBLE')
    for field in DATES:
        item=value[field]
        try:
            if item is not None and (type(item) is not str or len(item)>64 or datetime.fromisoformat(item) is None):
                raise ValueError()
        except (ValueError,TypeError):raise jobs.Unavailable('EXPORT_INVENTORY_HEADER_INCOMPATIBLE') from None
    return packet


def _encoding(connection):
    if connection.dialect.name=='postgresql' and connection.scalar(select(func.current_setting('server_encoding')))!='UTF8':
        raise jobs.Unavailable('EXPORT_INVENTORY_ENCODING_UNSUPPORTED')


def object_header(connection,identity,budget):
    """One original PK. Incomplete/changed/corrupt data never becomes a zero.

    Select IDs using a separately admitted, indexed membership cursor. Calling
    this repeatedly with arbitrary IDs is not a complete-source enumeration.
    The caller must keep both stamp and values when checking later fragments.
    """
    if not jobs._int(identity,1):raise ValueError('Exact positive object identity required')
    with originals.admitted_unit(connection,budget,1,extra_bytes=HEADER_BYTES):
        return _object_header(connection,identity,budget)


def _columns(connection):
    from app import main
    table=main.ObjectRecord.__table__
    size=lambda column:func.octet_length(column) if connection.dialect.name=='postgresql' else func.length(column.cast(LargeBinary))
    return [table.c.id,table.c.source_id,table.c.wave_id,table.c.is_current_revision,table.c.size_bytes,
        *(func.substr(table.c[field],1,maximum+1).label(field) for field,maximum in STRINGS.items()),
        *(table.c[field] for field in DATES),
        *(size(table.c[field]).label(field+'_bytes') for field in TEXTS),*originals.columns('objects',table)]


def _statement(connection,identity):
    from app import main
    return select(*_columns(connection)).where(main.ObjectRecord.id==identity)


def _object_header(connection,identity,budget):
    if not originals.ready(connection,kinds=('objects',)):
        raise jobs.Unavailable('EXPORT_ORIGINAL_GUARD_UNAVAILABLE')
    _encoding(connection)
    row=connection.execute(_statement(connection,identity)).mappings().first()
    if row is None:return None
    return _decode_header(row)


def _decode_header(row):
    identity=row['id']
    stamp=originals.packet('objects',identity,row)
    if (not jobs._int(row['source_id'],1) or row['wave_id'] is not None and not jobs._int(row['wave_id'],1)
            or type(row['is_current_revision']) is not bool or not jobs._int(row['size_bytes'])):
        raise jobs.Unavailable('EXPORT_INVENTORY_SCALARS_INCOMPATIBLE')
    value={key:row[key] for key in ('id','source_id','wave_id','is_current_revision','size_bytes')}
    for field,maximum in STRINGS.items():
        item=row[field]
        if item is None and field in NULLABLE:pass
        elif type(item) is not str or len(item)>maximum:
            raise jobs.Unavailable('EXPORT_INVENTORY_SCALARS_INCOMPATIBLE')
        value[field]=item
    for field in DATES:
        item=row[field]
        if item is not None and not isinstance(item,datetime):raise jobs.Unavailable('EXPORT_INVENTORY_SCALARS_INCOMPATIBLE')
        # Preserve the native legacy CSV isoformat, including its SQL backend's
        # UTC representation; this is not a timestamp-derived new CSV layout.
        value[field]=item.isoformat() if item is not None else None
    sizes={field:row[field+'_bytes'] for field in TEXTS}
    if any(not jobs._int(size,0,2**30-1) for size in sizes.values()):
        raise jobs.Unavailable('EXPORT_INVENTORY_TEXT_SIZE_INCOMPATIBLE')
    packet=dict(protocol=1,stamp=stamp,values=value,text_bytes=sizes)
    try:
        raw=json.dumps(packet,ensure_ascii=False,allow_nan=False,separators=(',',':'))
        if len(raw)>HEADER_BYTES or len(raw.encode('utf-8'))>HEADER_BYTES:
            raise ValueError()
    except (TypeError,ValueError,UnicodeError):
        raise jobs.Unavailable('EXPORT_INVENTORY_HEADER_ADMISSION') from None
    return validate(packet)


def object_records(connection,identities,budget):
    """One bounded PK batch. Large Texts are explicit, never truncated.

    No source filter/implicit inventory scan or completeness claim. A caller
    must account for missing/large rows before advancing its membership cursor.
    CASE gates original Texts before they can cross the database driver.
    """
    if (type(identities) not in (tuple,list) or not 1<=len(identities)<=MAX_OBJECT_PAGE
            or any(not jobs._int(identity,1) for identity in identities) or len(set(identities))!=len(identities)):
        raise ValueError('Bounded distinct positive object identities required')
    identities=sorted(identities)
    with originals.admitted_unit(connection,budget,1,
            extra_bytes=len(identities)*(HEADER_BYTES+2*INLINE_TEXT_BYTES)):
        budget.pay(len(identities)-1)
        if not originals.ready(connection,kinds=('objects',)):
            raise jobs.Unavailable('EXPORT_ORIGINAL_GUARD_UNAVAILABLE')
        _encoding(connection)
        from app import main
        table=main.ObjectRecord.__table__
        size=lambda column:func.octet_length(column) if connection.dialect.name=='postgresql' else func.length(column.cast(LargeBinary))
        selected=[*_columns(connection),*(case((size(table.c[field])<=INLINE_TEXT_BYTES,table.c[field]),
            else_=None).label('inline_'+field) for field in TEXTS)]
        rows=connection.execute(select(*selected).where(table.c.id.in_(identities)).order_by(table.c.id)).mappings()
        result=[]
        for row in rows:
            header=_decode_header(row);texts={};large=[]
            for field in TEXTS:
                body=row['inline_'+field]
                if header['text_bytes'][field]>INLINE_TEXT_BYTES:
                    if body is not None:raise jobs.Unavailable('EXPORT_INVENTORY_INLINE_ADMISSION')
                    large.append(field);texts[field]=None
                else:
                    if type(body) is not str:raise jobs.Unavailable('EXPORT_INVENTORY_INLINE_INCOMPATIBLE')
                    try:actual=len(body.encode('utf-8'))
                    except UnicodeError:raise jobs.Unavailable('EXPORT_INVENTORY_INLINE_INCOMPATIBLE') from None
                    if actual!=header['text_bytes'][field]:raise OriginalChanged('EXPORT_INVENTORY_ORIGINAL_CHANGED')
                    texts[field]=body
            result.append(dict(header=header,texts=texts,large_fields=large))
        returned={item['header']['values']['id'] for item in result}
        return dict(records=result,missing_ids=[identity for identity in identities if identity not in returned])


def text_fragment(connection,header,field,offset,budget):
    """One fenced native fragment, never a retained field or EOF certificate.

    PostgreSQL UTF-8 substring can detoast a growing prefix. Reserve a
    conservative TWO whole-field byte allowances plus output before SQL;
    do not pretend that LIMIT/substr bounds the server's work to one fragment.
    Larger-than-unit fields need a separately admitted source provider, not
    truncation, a silently raised Root limit or an incomplete CSV. No such
    automatic large-cell provider is enrolled by this private primitive.
    """
    validate(header)
    if field not in TEXTS or not jobs._int(offset,0,header['text_bytes'][field]):
        raise ValueError('Exact inventory text field and character offset required')
    maximum=header['text_bytes'][field]
    charge=2*maximum+8*(FRAGMENT_CHARS+1)
    # A different native provider/admission is required, not an endless retry
    # with a fresh ordinary Root budget that can never fit this field.
    if charge+originals.VERIFY_BYTES>inputs.MAX_UNIT_BYTES:
        raise jobs.Unavailable('EXPORT_INVENTORY_LARGE_CELL_ADMISSION_REQUIRED')
    with originals.admitted_unit(connection,budget,1,extra_bytes=charge):
        if not originals.ready(connection,kinds=('objects',)):
            raise jobs.Unavailable('EXPORT_ORIGINAL_GUARD_UNAVAILABLE')
        _encoding(connection)
        from app import main
        table=main.ObjectRecord.__table__
        size=func.octet_length(table.c[field]) if connection.dialect.name=='postgresql' else func.length(table.c[field].cast(LargeBinary))
        row=connection.execute(select(table.c.id,table.c.source_id,table.c.wave_id,table.c.is_current_revision,
            func.substr(table.c[field],offset+1,FRAGMENT_CHARS).label('body'),size.label('bytes'),
            *originals.columns('objects',table)).where(table.c.id==header['values']['id'])).mappings().first()
        if (not row or originals.packet('objects',header['values']['id'],row)!=header['stamp']
                or any(row[key]!=header['values'][key] for key in ('source_id','wave_id','is_current_revision'))
                or row['bytes']!=maximum):
            raise OriginalChanged('EXPORT_INVENTORY_ORIGINAL_CHANGED')
        body=row['body']
        try:
            if type(body) is not str or len(body)>FRAGMENT_CHARS or '\x00' in body:raise ValueError()
            size=len(body.encode('utf-8'))
        except (TypeError,ValueError,UnicodeError):
            raise jobs.Unavailable('EXPORT_INVENTORY_TEXT_INCOMPATIBLE') from None
        return dict(body=body,chars=len(body),bytes=size,after=offset+len(body),eof_candidate=len(body)<FRAGMENT_CHARS)
