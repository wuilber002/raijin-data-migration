"""Fenced row reads, not complete-source/export proofs."""
import copy

import pytest
from sqlalchemy import event,select,update,delete

from app import console_export_inventory_values as values,console_export_original_versions as original_versions
from app import console_export_inputs as inputs,console_export_jobs as jobs
from test_console_export_original_versions import original,pricing_postgres,unit,prepare


def header(engine):
    with unit(engine) as (connection,budget):return values.object_header(connection,1,budget)


def fragment(engine,packet,field,offset=0,**options):
    with unit(engine,**options) as (connection,budget):return values.text_fragment(connection,packet,field,offset,budget)


def test_fragments_preserve_complete_unicode_quotes_newlines_and_offsets(original):
    engine,tables=original;prepare(engine,('objects',))
    body=('ação😀,"quoted"\r\n漢字'*1200)
    with engine.begin() as connection:connection.execute(update(tables['objects']).values(metadata_json=body))
    packet=header(engine);offset=0;parts=[];size=0
    while True:
        part=fragment(engine,packet,'metadata_json',offset)
        assert part['chars']<=values.FRAGMENT_CHARS and part['after']==offset+part['chars']
        parts.append(part['body']);size+=part['bytes'];offset=part['after']
        if part['eof_candidate']:break
    assert ''.join(parts)==body and size==packet['text_bytes']['metadata_json']==len(body.encode('utf-8'))


def test_same_byte_length_change_reparent_delete_and_reinsert_never_mix_revisions(original):
    engine,tables=original;prepare(engine,('objects',));packet=header(engine)
    assert fragment(engine,packet,'metadata_json')['body']=='initial'
    with engine.begin() as connection:connection.execute(update(tables['objects']).values(metadata_json='updated'))
    with pytest.raises(values.OriginalChanged):fragment(engine,packet,'metadata_json')
    packet=header(engine)
    with engine.begin() as connection:connection.execute(update(tables['objects']).values(source_id=12))
    with pytest.raises(values.OriginalChanged):fragment(engine,packet,'tags_json')
    packet=header(engine)
    with engine.begin() as connection:connection.execute(delete(tables['objects']))
    with pytest.raises(values.OriginalChanged):fragment(engine,packet,'tags_json')
    with engine.begin() as connection:connection.execute(tables['objects'].insert().values(id=1,source_id=12))
    with pytest.raises(values.OriginalChanged):fragment(engine,packet,'tags_json')


def test_large_field_native_cost_is_admitted_before_any_original_query(original):
    engine,_tables=original;prepare(engine,('objects',));packet=header(engine)
    large=copy.deepcopy(packet);large['text_bytes']['metadata_json']=inputs.MAX_UNIT_BYTES
    statements=[]
    def observe(_c,_cur,sql,*_a):statements.append(sql.lower())
    event.listen(engine,'before_cursor_execute',observe)
    try:
        with pytest.raises(jobs.Unavailable,match='LARGE_CELL_ADMISSION_REQUIRED'):fragment(engine,large,'metadata_json')
        with pytest.raises(inputs.Deferred):fragment(engine,packet,'metadata_json',bytes=original_versions.VERIFY_BYTES)
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert not any('from objects' in sql for sql in statements)


def test_empty_and_exact_boundary_do_not_invent_data_or_skip_final_fence(original):
    engine,tables=original;prepare(engine,('objects',))
    with engine.begin() as connection:connection.execute(update(tables['objects']).values(tags_json='',metadata_json='a'*values.FRAGMENT_CHARS))
    packet=header(engine)
    assert fragment(engine,packet,'tags_json')==dict(body='',chars=0,bytes=0,after=0,eof_candidate=True)
    assert not fragment(engine,packet,'metadata_json')['eof_candidate']
    assert fragment(engine,packet,'metadata_json',values.FRAGMENT_CHARS)['eof_candidate']


def test_pk_batch_has_full_small_texts_and_explicit_missing_and_large_fields(original):
    engine,tables=original;prepare(engine,('objects',))
    with unit(engine) as (connection,budget):
        page=values.object_records(connection,[99,1],budget)
        assert page['missing_ids']==[99] and page['records'][0]['texts']==dict(metadata_json='initial',tags_json='initial')
    with engine.begin() as connection:connection.execute(update(tables['objects']).values(tags_json='z'*(values.INLINE_TEXT_BYTES+1)))
    with unit(engine) as (connection,budget):
        row=values.object_records(connection,[1],budget)['records'][0]
        assert row['texts']['metadata_json']=='initial' and row['texts']['tags_json'] is None
        assert row['large_fields']==['tags_json'] and row['header']['text_bytes']['tags_json']==values.INLINE_TEXT_BYTES+1


def test_batch_sixty_four_fits_existing_root_byte_budget_and_never_scans_inventory(original):
    engine,tables=original;prepare(engine,('objects',));table=tables['objects']
    with engine.begin() as connection:
        first=dict(connection.execute(select(table).where(table.c.id==1)).mappings().one())
        connection.execute(table.insert(),[dict(first,id=identity) for identity in range(2,65)])
    statements=[]
    def observe(_c,_cur,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        with unit(engine) as (connection,budget):
            page=values.object_records(connection,list(range(1,65)),budget)
            assert len(page['records'])==64 and budget.used_entities==64 and budget.used_bytes<=inputs.MAX_UNIT_BYTES
    finally:event.remove(engine,'before_cursor_execute',observe)
    native=[sql for sql in statements if 'from objects ' in sql]
    assert len(native)==1 and 'objects.id in (' in native[0]
    assert not any(word in native[0] for word in ('count(','sum(','offset '))
