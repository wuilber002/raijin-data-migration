"""Bounded last-result evidence is not a credential cache or a probe trigger."""
from uuid import uuid4

import pytest
from sqlalchemy import create_engine,event,select,text
from sqlalchemy.exc import SQLAlchemyError

from app import console_validation_evidence as evidence
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture(params=['sqlite','postgresql'])
def evidence_db(request):
    engine=(create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite'
        else request.getfixturevalue('pricing_postgres'))
    with engine.begin() as c:evidence.install(c)
    yield engine
    engine.dispose()


def point(value=True):
    return dict(ready=value,checks=[dict(name='safe',status='OK',detail='validated')])


def test_last_result_reads_are_local_readonly_bounded_and_never_current(evidence_db):
    request=uuid4().hex
    with evidence_db.begin() as c:
        assert evidence.claim(c,'readiness',7,request,99)
        evidence.complete(c,'readiness',7,request,99,point())
    statements=[]
    def guard(_c,_cursor,sql,*_args):
        normalized=' '.join(sql.lower().split());statements.append(normalized)
        assert normalized.startswith(('select ','set transaction read only','set local '))
        assert not any('from '+name in normalized for name in ('objects','sources','tasks','events'))
    event.listen(evidence_db,'before_cursor_execute',guard)
    try:
        with evidence.transaction(evidence_db,readonly=True) as c:
            result=evidence.read(c,'readiness',7)
            missing=evidence.read(c,'readiness',8)
    finally:event.remove(evidence_db,'before_cursor_execute',guard)
    assert result['ready'] and not result['evidence']['current_validation']
    assert result['evidence']['origin']=='PERSISTED_LAST_PROBE'
    assert result['evidence']['checked_at']
    assert result['evidence']['checked_at'].utcoffset().total_seconds()==0
    assert not missing['ready'] and missing['evidence']['state']=='NOT_COLLECTED'
    assert missing['evidence']['checked_at'] is None and missing['checks']==[]
    assert sum('from console_validation_results' in s for s in statements)==2
    assert all('substr(' in s for s in statements if 'from console_validation_results' in s)


def test_repeated_intent_never_restarts_unknown_running_or_completed_probe(evidence_db):
    request=uuid4().hex
    with evidence_db.begin() as c:
        assert evidence.claim(c,'oci-iam',0,request,1)
        assert not evidence.claim(c,'oci-iam',0,request,1)
        evidence.complete(c,'oci-iam',0,request,1,point())
        assert not evidence.claim(c,'oci-iam',0,request,1)
        before=evidence.read(c,'oci-iam',0)
        evidence.fail(c,'oci-iam',0,request,1,'VALIDATION_PROBE_FAILED')
        with pytest.raises(evidence.Unavailable,match='FENCE_CHANGED'):
            evidence.complete(c,'oci-iam',0,request,1,point(False))
        assert evidence.read(c,'oci-iam',0)==before
        assert evidence.claim(c,'oci-iam',0,uuid4().hex,1)
        interrupted=evidence.read(c,'oci-iam',0)
        assert interrupted['ready'] and interrupted['evidence']['state']=='RUNNING'
        assert interrupted['evidence']['checked_at']==before['evidence']['checked_at']


def test_failed_attempt_preserves_previous_body_and_sanitizes_error(evidence_db):
    with evidence_db.begin() as c:
        first=uuid4().hex
        evidence.claim(c,'readiness',7,first,1)
        evidence.complete(c,'readiness',7,first,1,point())
        second=uuid4().hex
        evidence.claim(c,'readiness',7,second,2)
        evidence.fail(c,'readiness',7,second,2,'RAW SECRET https://private/token')
        row=evidence.read(c,'readiness',7)
        assert row['ready'] and row['evidence']['state']=='FAILED'
        assert row['evidence']['error_code']=='VALIDATION_PROBE_FAILED'
        assert 'SECRET' not in str(row)


def test_replacement_fences_old_results_and_counter_does_not_grow_history(evidence_db):
    with evidence_db.begin() as c:
        first,second=uuid4().hex,uuid4().hex
        evidence.claim(c,'readiness',7,first,1)
        evidence.complete(c,'readiness',7,first,1,point())
        evidence.claim(c,'readiness',7,second,2)
        with pytest.raises(evidence.Unavailable,match='FENCE_CHANGED'):
            evidence.complete(c,'readiness',7,first,1,point(False))
        evidence.complete(c,'readiness',7,second,2,point(False))
        counter=c.execute(select(evidence.control)).mappings().one()
        row=c.execute(select(evidence.results)).mappings().one()
        assert counter['records']==1 and counter['total_bytes']==row['size_bytes']
        assert row['size_bytes']==len(row['body'].encode())


def test_rollback_preserves_original_body_and_quota(evidence_db):
    with pytest.raises(RuntimeError),evidence_db.begin() as c:
        request=uuid4().hex
        evidence.claim(c,'readiness',7,request,1)
        evidence.complete(c,'readiness',7,request,1,point())
        raise RuntimeError('transaction failed')
    with evidence_db.connect() as c:
        assert c.execute(select(evidence.results)).first() is None
        assert c.execute(select(evidence.control.c.records,evidence.control.c.total_bytes)).one()==(0,0)


def test_scope_catalog_and_body_limits_are_explicit_without_silent_truncation(evidence_db):
    with evidence_db.begin() as c:
        with pytest.raises(evidence.Unavailable,match='SCOPE_INVALID'):evidence.key('oci-iam',7)
        request=uuid4().hex
        evidence.claim(c,'readiness',7,request,1)
        with pytest.raises(evidence.Unavailable,match='TOO_LARGE'):
            evidence.complete(c,'readiness',7,request,1,dict(point(),note='á'*evidence.MAX_BODY))
        with pytest.raises(evidence.Unavailable,match='EVIDENCE_INVALID'):
            evidence.complete(c,'readiness',7,request,1,dict(ready='yes',checks=[]))
        c.execute(evidence.control.update().values(records=evidence.MAX_RECORDS))
        with pytest.raises(evidence.Unavailable,match='CATALOG_FULL'):
            evidence.claim(c,'readiness',8,uuid4().hex,1)


def test_corruption_is_not_repaired_by_read(evidence_db):
    with evidence_db.begin() as c:
        request=uuid4().hex
        evidence.claim(c,'readiness',7,request,1)
        evidence.complete(c,'readiness',7,request,1,point())
        c.execute(evidence.results.update().values(body='{}'))
    with evidence_db.connect() as c,pytest.raises(evidence.Unavailable,match='EVIDENCE_INVALID'):
        evidence.read(c,'readiness',7)


def test_one_explicit_probe_slot_and_no_replay_when_occupied(evidence_db):
    with evidence.probe_lock(evidence_db) as first:
        assert first and first()
        with evidence.probe_lock(evidence_db) as second:
            assert second is None
    with evidence.probe_lock(evidence_db) as again:
        assert again and again()


def test_partial_schema_is_refused_without_implicit_repair(evidence_db):
    with evidence_db.begin() as c:evidence.results.drop(c)
    with evidence_db.begin() as c,pytest.raises(ValueError,match='partial'):
        evidence.install(c)


@pytest.mark.parametrize('evidence_db',['postgresql'],indirect=True)
def test_lost_postgres_probe_backend_is_fenced_and_cleanup_does_not_mask_failure(evidence_db):
    # Terminate ONLY this isolated fixture's own held advisory-lock backend.
    with evidence.probe_lock(evidence_db) as owner:
        assert owner and owner()
        with evidence_db.connect().execution_options(isolation_level='AUTOCOMMIT') as observer:
            pid=observer.scalar(text("SELECT pid FROM pg_locks WHERE locktype='advisory' "
                "AND classid=0 AND objid=:key AND objsubid=1 AND granted"),dict(key=evidence.LOCK_ID))
            assert pid and pid!=observer.scalar(text('SELECT pg_backend_pid()'))
            assert observer.scalar(text('SELECT pg_terminate_backend(:pid)'),dict(pid=pid))
        with pytest.raises(SQLAlchemyError):owner()
    with evidence.probe_lock(evidence_db) as recovered:
        assert recovered and recovered()


@pytest.mark.parametrize('evidence_db',['postgresql'],indirect=True)
def test_postgres_last_result_lookup_seeks_its_pk_without_scanning_other_projects(evidence_db):
    import json
    body=json.dumps(point(),sort_keys=True,separators=(',',':'))
    with evidence_db.begin() as c:
        c.execute(text("INSERT INTO console_validation_results "
            "(kind,scope_id,request_key,actor_id,state,attempted_at,checked_at,body,size_bytes) "
            "SELECT 'readiness',id,:request,1,'COMPLETED',now(),now(),:body,:size "
            "FROM generate_series(1,5000) id"),dict(request=uuid4().hex,body=body,size=len(body.encode())))
        c.execute(text('ANALYZE console_validation_results'))
        plan=c.scalar(text("EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) SELECT substr(body,1,131073) "
            "FROM console_validation_results WHERE kind='readiness' AND scope_id=4999"))
        nodes=[]
        def walk(node):
            nodes.append(node)
            for child in node.get('Plans',[]):walk(child)
        walk(plan[0]['Plan'])
        assert any(n['Node Type']=='Index Scan' and n.get('Index Name')=='console_validation_results_pkey' for n in nodes)
        assert not any(n['Node Type'] in ('Seq Scan','Sort') for n in nodes)
        assert all(n.get('Rows Removed by Filter',0)==0 for n in nodes)
