"""Compact bounded row blocks, no whole-source completeness claim."""
import copy
import hashlib
import json
import time

import pytest

from app import console_export_object_block as codec,console_export_inventory_values as values
from app import console_export_inputs as inputs,console_export_jobs as jobs


def record(identity=1,body='ação😀,"quoted"\n'):
    data={field:None if field in values.NULLABLE or field in values.DATES else '' for field in values.STRINGS|dict.fromkeys(values.DATES)}
    data.update(id=identity,source_id=11,wave_id=None,is_current_revision=True,size_bytes=5*1024**4)
    return dict(header=dict(protocol=1,stamp=dict(protocol=1,kind='objects',identity_id=identity,tracking='a'*32,revision='b'*32),
        values=data,text_bytes=dict(metadata_json=len(body.encode('utf-8')),tags_json=2)),
        texts=dict(metadata_json=body,tags_json='{}'),large_fields=[])


def budget():return inputs.Budget(1000,inputs.MAX_UNIT_BYTES,time.monotonic()+10)


def test_lossless_compact_roundtrip_preserves_all_columns_and_large_integers():
    records=[record(identity) for identity in range(1,65)]
    packed=codec.pack(records,budget())
    assert packed['object_ids']==list(range(1,65)) and packed['remaining']==0 and len(packed['body'])<=codec.BLOCK_BYTES
    assert codec.unpack(packed['body'],packed['sha256'],budget())==records
    assert b'object_key' not in packed['body']  # Schema keys aren't copied millions of times.


def test_block_prefix_limit_never_consumes_or_loses_a_suffix():
    records=[record(identity,'x'*1000) for identity in range(1,10)]
    first=codec.pack([records[0]],budget())
    packed=codec.pack(records,budget(),maximum=len(first['body']))
    assert packed['object_ids']==[1] and packed['remaining']==8
    assert codec.unpack(packed['body'],packed['sha256'],budget())==records[:1]
    with pytest.raises(jobs.Unavailable,match='BYTE_ADMISSION'):codec.pack(records,budget(),maximum=1)


def test_incompatible_or_unhandled_records_never_become_empty_cells():
    for invalid in ({},dict(record(),large_fields=['tags_json']),dict(record(),texts=dict(metadata_json=None,tags_json='{}'))):
        with pytest.raises(jobs.Unavailable):codec.pack([invalid],budget())
    other=record(2);other['header']['stamp']['tracking']='c'*32
    with pytest.raises(jobs.Unavailable,match='TRACKING_CHANGED'):codec.pack([record(),other],budget())
    with pytest.raises(jobs.Unavailable,match='ROW_ORDER'):codec.pack([record(),record()],budget())


def test_corrupt_checksum_unknown_protocol_duplicate_keys_and_malformed_rows_are_rejected():
    packed=codec.pack([record()],budget())
    with pytest.raises(jobs.Unavailable,match='CHECKSUM'):codec.unpack(packed['body'], '0'*64,budget())
    document=json.loads(packed['body']);document['protocol']=True
    for bad in (json.dumps(document).encode(),b'{"protocol":1,"protocol":1,"tracking":"'+b'a'*32+b'","rows":[]}'):
        with pytest.raises(jobs.Unavailable):codec.unpack(bad,hashlib.sha256(bad).hexdigest(),budget())


def test_escape_heavy_rows_pack_incrementally_under_one_mebibyte():
    records=[record(identity,'\x01'*values.INLINE_TEXT_BYTES) for identity in range(1,65)]
    packed=codec.pack(records,budget())
    assert 0<len(packed['object_ids'])<64 and len(packed['body'])<=codec.BLOCK_BYTES
    assert codec.unpack(packed['body'],packed['sha256'],budget())==records[:len(packed['object_ids'])]
