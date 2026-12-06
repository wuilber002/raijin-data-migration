"""Paid PK inputs for the future lossless inventory export coordinator.

Only bounded scalar fields and the byte sizes of metadata/tags cross the
driver. The original revision and values are read in one SQL snapshot. This
does NOT retain those Texts, freeze a source/project or certify membership;
do not bind an export point until that separate capture protocol is complete.
No route, job, Root hook, migration, capture enrollment or cloud operation.
"""
from datetime import datetime
import json

from sqlalchemy import LargeBinary,func,select

from app import console_export_jobs as jobs,console_export_original_versions as originals

HEADER_BYTES=65536
STRINGS=dict(object_key=2048,destination_object_key=2048,version_id=1024,etag=128,
    storage_class=64,archive_status=32,state=32,delivery_integrity_status=32)
NULLABLE=frozenset({'version_id','etag','storage_class','archive_status','delivery_integrity_status'})
DATES=('last_modified','delivery_integrity_verified_at')
TEXTS=('metadata_json','tags_json')


def object_header(connection,identity,budget):
    """One original PK. Incomplete/changed/corrupt data never becomes a zero.

    Select IDs using a separately admitted, indexed membership cursor. Calling
    this repeatedly with arbitrary IDs is not a complete-source enumeration.
    The caller must keep both stamp and values when checking later fragments.
    """
    if not jobs._int(identity,1):raise ValueError('Exact positive object identity required')
    with originals.admitted_unit(connection,budget,1,extra_bytes=HEADER_BYTES):
        return _object_header(connection,identity,budget)


def _statement(connection,identity):
    from app import main
    table=main.ObjectRecord.__table__
    size=lambda column:func.octet_length(column) if connection.dialect.name=='postgresql' else func.length(column.cast(LargeBinary))
    columns=[table.c.id,table.c.source_id,table.c.wave_id,table.c.is_current_revision,table.c.size_bytes,
        *(func.substr(table.c[field],1,maximum+1).label(field) for field,maximum in STRINGS.items()),
        *(table.c[field] for field in DATES),
        *(size(table.c[field]).label(field+'_bytes') for field in TEXTS),*originals.columns('objects',table)]
    return select(*columns).where(table.c.id==identity)


def _object_header(connection,identity,budget):
    if not originals.ready(connection,kinds=('objects',)):
        raise jobs.Unavailable('EXPORT_ORIGINAL_GUARD_UNAVAILABLE')
    row=connection.execute(_statement(connection,identity)).mappings().first()
    if row is None:return None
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
    budget.pay()  # Also enforce the enclosing deadline after native SQL.
    return packet
