"""Whole saved evidence comparison, independent of the production parser/fold."""

import json
import hashlib
import time

import pytest
from sqlalchemy import delete,event,select,text,update

from app import main,console_read_models as rm,console_read_panels as panels
from app import console_archive_reference as reference,console_archive_reads as reads,console_archive_index as index
from app import console_archive_report as report,console_recovery_fragments as source
from app import console_archive_pages as pages
from app import console_archive_normalize as admission,maintenance
from uuid import uuid4
from test_console_archive_index import captured,indexed,finish,session
from test_console_archive_report import compose
from test_console_batch_driver import isolated_database_advisory_key


@pytest.fixture(autouse=True)
def archive_admission_lock(monkeypatch):monkeypatch.setattr(admission,'LOCK_ID',uuid4().int%2**63)


def compare(value,candidate=None,*,originals=None):
    candidate=compose(value)if candidate is None else candidate
    with value.engine.begin()as connection:
        return reference.compare(reads.View(connection,rm.state(connection),1),originals or value.bodies,
            candidate,deadline=time.monotonic()+30)


def test_original_files_whole_tree_preview_and_signed_controls_match_without_reusing_the_producer(indexed,monkeypatch):
    candidate=compose(indexed)
    monkeypatch.setattr(report,'compose',lambda *_a,**_k:pytest.fail('Comparison reused the producer'))
    original_read,original_value=pages.continuation,report.Preview.value
    active=[False]
    def actual_page(*args,**options):
        active[0]=True
        try:return original_read(*args,**options)
        finally:active[0]=False
    def only_real_page(preview,*args,**options):
        assert active[0],'Comparison reused the preview fold as its expected value'
        return original_value(preview,*args,**options)
    monkeypatch.setattr(pages,'continuation',actual_page)
    monkeypatch.setattr(report.Preview,'value',only_real_page)
    result=compare(indexed,candidate)
    assert result['matches']and result['checked_nodes']>70 and result['checked_pages']>0 and not result['reason_codes']
    assert 'wave-report' in panels.READERS and 'wave-report' not in panels.FAMILIES


def test_full_tails_beyond_every_preview_are_compared_and_missing_index_node_cannot_pass(indexed):
    body=json.loads(indexed.bodies['report_json'])
    body['tasks']=[dict(id=n,error='saved-'+str(n))for n in range(1,28)]
    body['tasks'][-1]['details']=[dict(value=n,error='tail text 😀\\"'*300)for n in range(13)]
    objects=json.loads(indexed.bodies['objects_json'])
    objects.extend(dict(objects[0],id=n,key='tail-'+str(n))for n in range(13,29))
    body['objects']=len(objects);body['bytes']=sum(item['size_bytes']for item in objects)
    bodies=dict(indexed.bodies,report_json=json.dumps(body,ensure_ascii=False),objects_json=json.dumps(objects,ensure_ascii=False))
    with indexed.engine.begin()as connection:
        connection.execute(update(main.WaveRecoverySnapshot).values(**bodies));source.record(connection,1,bodies,rm.now())
    indexed.bodies=bodies;finish(indexed);candidate=compose(indexed)
    assert compare(indexed,candidate)['matches']
    with indexed.engine.begin()as connection:
        current=rm.state(connection)
        # Delete the final object leaf, not a visible first-page record.
        artifact=source.bundle(connection,1)['fields']['objects_json']['artifact_id']
        last=connection.scalar(select(index.nodes.c.node_id).where(index.nodes.c.tenant_id==current['tenant_id'],
            index.nodes.c.artifact_id==artifact).order_by(index.nodes.c.node_id.desc()).limit(1))
        connection.execute(delete(index.nodes).where(index.nodes.c.tenant_id==current['tenant_id'],
            index.nodes.c.artifact_id==artifact,index.nodes.c.node_id==last))
    result=compare(indexed,candidate)
    assert not result['matches']and result['reason_codes']==['ARCHIVE_TREE_MISMATCH']


@pytest.mark.parametrize('mutation',['counter','lost-field','text','object','old-live-history','cursor','missing-file','file-name','marker'])
def test_wrong_candidate_never_matches_and_diagnostics_never_leak_values_or_tokens(indexed,mutation):
    body=compose(indexed)
    if mutation=='counter':body['objects']+=1
    elif mutation=='lost-field':body.pop('summary')
    elif mutation=='text':body['tasks'][0]['error']='secret-value-should-not-leak'
    elif mutation=='object':body['object_sample']['items'][0]['key']='secret-value-should-not-leak'
    elif mutation=='old-live-history':body['history_pages']={}
    elif mutation=='cursor':body['archive_pages']['texts'][0]['cursor']='secret-value-should-not-leak'
    elif mutation=='missing-file':body['archive_pages']['files'].pop()
    elif mutation=='file-name':body['archive_pages']['files'][0]['filename']='secret-value-should-not-leak'
    else:body['archive_pages']['texts'][0]['returned_chars']-=1
    result=compare(indexed,body)
    assert not result['matches']and result['reason_codes']
    assert 'secret-value'not in json.dumps(result)and 'cursor'not in result


def test_semantically_identical_but_byte_different_mirror_is_not_the_original_file(indexed):
    changed=dict(indexed.bodies,objects_json=json.dumps(json.loads(indexed.bodies['objects_json']),separators=(',',':')))
    assert changed['objects_json']!=indexed.bodies['objects_json']
    result=compare(indexed,originals=changed)
    assert not result['matches']and result['reason_codes']==['ARCHIVE_FILE_MISMATCH']


def test_reference_is_readonly_and_uses_no_original_table_or_inventory_when_given_admitted_inputs(indexed):
    candidate=compose(indexed);statements=[]
    with indexed.engine.begin()as connection:
        if connection.dialect.name=='postgresql':connection.execute(text('SET TRANSACTION READ ONLY'))
        def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',record)
        try:
            result=reference.compare(reads.View(connection,rm.state(connection),1),indexed.bodies,candidate,
                deadline=time.monotonic()+30)
        finally:event.remove(connection,'before_cursor_execute',record)
    assert result['matches']and all(sql.startswith(('select ','pragma main.table_info(','pragma temp.table_info('))for sql in statements)
    assert not any(' from '+name+' 'in sql or ' join '+name+' 'in sql for sql in statements
        for name in('objects','transfer_queue_items','tasks','restore_attempts'))
    original=[sql for sql in statements if ' from wave_recovery_snapshots 'in sql]
    assert original and not any(name in sql for sql in original for name in source.FIELDS)


def test_invalid_and_expired_reference_budget_touches_no_database(indexed):
    candidate=compose(indexed)
    with indexed.engine.begin()as connection:
        view=reads.View(connection,rm.state(connection),1);statements=[]
        def record(_c,_cu,sql,*_):statements.append(sql)
        event.listen(connection,'before_cursor_execute',record)
        try:
            for invalid in(True,float('nan'),float('inf'),10**1000):
                with pytest.raises(ValueError):reference.compare(view,indexed.bodies,candidate,deadline=invalid)
            with pytest.raises(rm.ProjectionUnavailable):reference.compare(view,indexed.bodies,candidate,deadline=time.monotonic()-1)
            assert not statements
        finally:event.remove(connection,'before_cursor_execute',record)


@pytest.mark.parametrize('mutation',['text','next-cursor','publication','early-eof'])
def test_actual_continuation_corruption_is_detected_not_just_initial_preview(indexed,monkeypatch,mutation):
    candidate=compose(indexed);original=pages.continuation
    def corrupted(*args,**options):
        body=original(*args,**options)
        if mutation=='text':body['text']='secret-tail-value'
        elif mutation=='next-cursor':body['next']='secret-tail-token'
        elif mutation=='publication':body['publication']['source_version']+=1
        else:body['next']=None
        return body
    monkeypatch.setattr(pages,'continuation',corrupted)
    result=compare(indexed,candidate)
    assert not result['matches']and 'secret-tail'not in json.dumps(result)


def test_admitted_admin_compares_private_serializer_but_never_claims_or_promotes_a_publication(indexed):
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(indexed.engine,'before_cursor_execute',record)
    try:result=reference.compare_saved(indexed.engine,1,budget_seconds=30)
    finally:event.remove(indexed.engine,'before_cursor_execute',record)
    assert result['state']=='MATCH'and result['matches']and result['mode']=='PRIVATE_SERIALIZER'
    assert result['promoted']is False and len(result['candidate_sha256'])==64
    assert result['reference']['wave']==1 and result['reference']['owner']==1
    with indexed.engine.connect()as connection:
        assert not connection.execute(select(rm.routes)).first()
        assert not connection.execute(select(maintenance.operations)).first()
    assert 'signing_key'not in json.dumps(result)and 'large 😀'not in json.dumps(result)
    assert len([sql for sql in statements if sql.startswith('select wave_recovery_snapshots.report_json,')])==1
    assert not any(' from '+name+' 'in sql or ' join '+name+' 'in sql for sql in statements
        for name in('objects','transfer_queue_items','tasks','restore_attempts'))
    assert 'wave-report' in panels.READERS and 'wave-report' not in panels.FAMILIES


def test_admin_size_rejection_reads_no_original_and_never_composes_a_missing_reference(indexed,monkeypatch):
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    monkeypatch.setattr(report,'compose',lambda *_a,**_k:pytest.fail('Denied original was used to compose'))
    event.listen(indexed.engine,'before_cursor_execute',record)
    try:result=reference.compare_saved(indexed.engine,1,max_bytes=1,budget_seconds=30)
    finally:event.remove(indexed.engine,'before_cursor_execute',record)
    assert result['state']=='ADMISSION_REQUIRED'and result['promoted']is False
    assert not any(sql.startswith('select wave_recovery_snapshots.report_json,')for sql in statements)


def test_provided_candidate_is_compared_without_rebuilding_it_or_changing_business_state(indexed,monkeypatch):
    candidate=compose(indexed);candidate['objects']+=1
    monkeypatch.setattr(report,'compose',lambda *_a,**_k:pytest.fail('Provided candidate was replaced'))
    result=reference.compare_saved(indexed.engine,1,candidate=candidate,budget_seconds=30)
    assert result['state']=='MISMATCH'and result['mode']=='PROVIDED_CANDIDATE'and result['promoted']is False


def test_reference_hash_binds_the_detached_compared_candidate_not_later_caller_mutation(indexed,monkeypatch):
    candidate=compose(indexed)
    expected=hashlib.sha256(json.dumps(candidate,sort_keys=True,ensure_ascii=False,allow_nan=False,
        separators=(',',':')).encode('utf-8')).hexdigest()
    original=reference.compare
    def change_caller(*args,**options):
        result=original(*args,**options)
        candidate['objects']+=1
        return result
    monkeypatch.setattr(reference,'compare',change_caller)
    result=reference.compare_saved(indexed.engine,1,candidate=candidate,budget_seconds=30)
    assert result['matches']and result['candidate_sha256']==expected


def test_change_after_repeatable_read_proof_invalidates_admin_result(indexed,monkeypatch):
    if indexed.engine.dialect.name!='postgresql':pytest.skip('PostgreSQL separate repeatable-read/fresh transactions')
    original=reference.compare
    def concurrent(*args,**options):
        result=original(*args,**options)
        with indexed.engine.begin()as connection:
            connection.execute(update(index.heads).values(source_version=index.heads.c.source_version+1))
            connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=rm.control.c.version+1))
        return result
    monkeypatch.setattr(reference,'compare',concurrent)
    with pytest.raises(pages.PageChanged):reference.compare_saved(indexed.engine,1,budget_seconds=30)


def test_reference_admin_obeys_maintenance_and_does_not_bypass_converter_serialization(indexed):
    if indexed.engine.dialect.name=='postgresql':
        with indexed.engine.begin()as connection:
            connection.execute(text('SELECT pg_advisory_xact_lock(:key)'),dict(key=admission.LOCK_ID))
            assert reference.compare_saved(indexed.engine,1,budget_seconds=30)['state']=='BUSY'
    maintenance.enter(indexed.engine,actor='fixture',reason='block reference')
    with pytest.raises(rm.ProjectionUnavailable):reference.compare_saved(indexed.engine,1,budget_seconds=30)


def test_escaped_surrogate_pairs_match_at_both_preview_and_continuation_boundaries(indexed):
    body=json.loads(indexed.bodies['report_json'])
    body['tasks'][0]['error']='a'*250+'😀'+'b'*8174+'😀'+'last'*125
    bodies=dict(indexed.bodies,report_json=json.dumps(body,ensure_ascii=True))
    with indexed.engine.begin()as connection:
        connection.execute(update(main.WaveRecoverySnapshot).values(**bodies));source.record(connection,1,bodies,rm.now())
    indexed.bodies=bodies;finish(indexed);candidate=compose(indexed)
    assert candidate['tasks'][0]['error']=='a'*250
    result=compare(indexed,candidate)
    assert result['matches']and result['checked_pages']==2


def test_duplicate_members_keep_last_value_and_discard_only_obsolete_preview_controls(indexed):
    body=json.loads(indexed.bodies['report_json'])
    older=[dict(id=n,error='obsolete text '*100)for n in range(25)]
    newer=[dict(id=99,error='surviving value')]
    raw=json.dumps({key:value for key,value in body.items()if key!='tasks'})[:-1]
    raw+=',"tasks":'+json.dumps(older)+',"tasks":'+json.dumps(newer)+'}'
    bodies=dict(indexed.bodies,report_json=raw)
    with indexed.engine.begin()as connection:
        connection.execute(update(main.WaveRecoverySnapshot).values(**bodies));source.record(connection,1,bodies,rm.now())
    indexed.bodies=bodies;finish(indexed);candidate=compose(indexed)
    assert candidate['tasks']==newer
    assert not candidate['archive_pages']['collections']and not candidate['archive_pages']['texts']
    assert compare(indexed,candidate)['matches']
