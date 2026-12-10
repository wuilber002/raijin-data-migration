"""Private initial copies advance under traffic; activation still waits."""
import json
import pytest
from sqlalchemy import select,delete,update,text
from app import main,console_read_models as rm,console_inventory_generations as inv
from app import console_executive_readiness as ready,console_read_worker as worker
from test_executive_publication_budget import model,prepare_full
from test_executive_round_robin import rotation_db
from test_cost_pricing_reads_postgres import pricing_postgres
from test_executive_preparation_quantum import quantum_db
from test_executive_summary_view import summary_service
from test_maintenance_http import http_runtime


def queued(c,current):
    c.execute(rm.changes.insert().values(tenant_id=current['tenant_id'],entity_type='objects',entity_id=1000,
        source_id=1,queued_at=rm.now(),changed_at=rm.now(),bootstrap=False))


def test_private_copy_survives_continuous_capture_and_differentials_on_both_sides(model):
    db,current=model
    with db.begin() as c:
        queued(c,current)
        first=inv.advance(c,current['tenant_id'],30,source_id=1,covered_bootstrap=True)
        assert first['copied_objects']==30
        gen=c.scalar(select(inv.heads.c.building_generation).where(inv.heads.c.source_id==1))
        assert gen and not inv.published(c,current['tenant_id'],1)['inventory_complete']
    # Use the same differential writer as Root, including removal and a new
    # identity behind the already copied cursor. Re-copy must compensate.
    with db.begin() as c:
        inv.sync_objects(c,current['tenant_id'],{
            1000:dict(s=1,b=20,k='STANDARD',t='READY',i='changed',c=True),
            1001:None,
            1090:dict(s=1,b=30,k='STANDARD',t='TRANSFERRED',i='ahead',c=True),
            500:dict(s=1,b=7,k='STANDARD',t='TRANSFERRED',i='behind',c=True)})
    for _ in range(8):
        with db.begin() as c:
            result=inv.advance(c,current['tenant_id'],30,source_id=1,covered_bootstrap=True)
            head=c.execute(select(inv.heads).where(inv.heads.c.source_id==1)).mappings().one()
            assert head['building_generation']==gen and head['active_generation'] is None
            if result.get('publication_wait')=='CAPTURE_PENDING':
                assert result['processed']==0 and result['copied_objects']==0
                break
    else:pytest.fail('Private copy did not reach the capture fence')
    with db.begin() as c:
        c.execute(delete(rm.changes))
        inv.advance(c,current['tenant_id'],30,source_id=1,covered_bootstrap=True)
        point=inv.published(c,current['tenant_id'],1)
        live={r.object_id:json.loads(r.payload_json) for r in c.execute(select(inv.live).where(inv.live.c.source_id==1))}
        frozen={r.object_id:json.loads(r.payload_json) for r in c.execute(select(inv.members).where(inv.members.c.generation==gen))}
        assert frozen==live
        assert point['inventory_generation']==gen and point['inventory_complete']
        assert point['totals']==dict(objects=len(live),bytes=sum(x['b'] for x in live.values()),
            confirmed_objects=sum(x['t'] in inv.CONFIRMED for x in live.values()),
            confirmed_bytes=sum(x['b'] for x in live.values() if x['t'] in inv.CONFIRMED))


def test_unknown_coverage_and_nonexecutive_pending_still_block(model,monkeypatch):
    db,current=model
    with db.begin() as c:
        queued(c,current)
        monkeypatch.setattr(inv,'_pending',lambda *_a:True)
        assert inv.advance(c,current['tenant_id'],30,source_id=1)['processed']==0
        c.execute(update(ready.scopes.cursors).where(ready.scopes.cursors.c.owner_id==1).values(done=False))
        assert inv.advance(c,current['tenant_id'],30,source_id=1,covered_bootstrap=True)['processed']==0
        assert c.scalar(select(inv.heads.c.building_generation).where(inv.heads.c.source_id==1)) is None


def test_rollback_of_private_copy_keeps_original_cursor_and_members(model):
    db,current=model
    with db.begin() as c:queued(c,current)
    with pytest.raises(RuntimeError),db.begin() as c:
        assert inv.advance(c,current['tenant_id'],30,source_id=1,covered_bootstrap=True)['copied_objects']==30
        raise RuntimeError('test rollback')
    with db.connect() as c:
        assert c.scalar(select(inv.heads.c.building_generation).where(inv.heads.c.source_id==1)) is None
        assert not list(c.execute(select(inv.members)))


def test_private_replacement_preserves_last_active_pointer_until_capture_drains(model):
    db,current=model
    with db.begin() as c:
        inv.advance(c,current['tenant_id'],200,source_id=1,covered_bootstrap=True)
        previous=inv.published(c,current['tenant_id'],1)
        c.execute(update(inv.heads).where(inv.heads.c.source_id==1).values(rebuild_requested=True))
        queued(c,current)
    with db.begin() as c:
        assert inv.advance(c,current['tenant_id'],200,source_id=1,covered_bootstrap=True)['copied_objects']==100
        head=c.execute(select(inv.heads).where(inv.heads.c.source_id==1)).mappings().one()
        assert head['active_generation']==previous['inventory_generation']
        replacement=head['building_generation']
        assert replacement and replacement!=head['active_generation']
        assert inv.published(c,current['tenant_id'],1)==dict(previous,rebuilding=True)
        # Moving an object out of this source compensates both private copies.
        inv.sync_objects(c,current['tenant_id'],{1000:dict(s=2,b=10,k='STANDARD',t='READY',i='moved',c=True)})
        c.execute(delete(rm.changes))
        inv.advance(c,current['tenant_id'],200,source_id=1,covered_bootstrap=True)
        published=inv.published(c,current['tenant_id'],1)
        assert published['inventory_generation']==replacement
        assert published['totals']['objects']==99


def test_new_discovery_invalidates_private_generation_without_publishing_it(model):
    db,current=model
    with db.begin() as c:
        queued(c,current)
        inv.advance(c,current['tenant_id'],30,source_id=1,covered_bootstrap=True)
        generation=c.scalar(select(inv.heads.c.building_generation).where(inv.heads.c.source_id==1))
        c.execute(text("UPDATE sources SET discovery_generation=2,status='DISCOVERING' WHERE id=1"))
    with db.begin() as c:
        inv.advance(c,current['tenant_id'],30,source_id=1,covered_bootstrap=True)
        assert c.scalar(select(inv.generations.c.state).where(inv.generations.c.generation==generation))=='RETIRED'
        head=c.execute(select(inv.heads).where(inv.heads.c.source_id==1)).mappings().one()
        assert head['active_generation'] is None and head['building_generation'] is None
        assert not inv.published(c,current['tenant_id'],1)['inventory_complete']


@pytest.mark.parametrize('rotation_db',['postgresql'],indirect=True)
def test_committed_capture_arriving_during_final_copy_fences_activation(model,monkeypatch):
    db,current=model;original=inv._copy_page_postgres;injected=[]
    def copy(*args,**kwargs):
        result=original(*args,**kwargs)
        if not injected:
            with db.begin() as writer:queued(writer,current)
            injected.append(True)
        return result
    monkeypatch.setattr(inv,'_copy_page_postgres',copy)
    with db.begin() as c:
        result=inv.advance(c,current['tenant_id'],200,source_id=1,covered_bootstrap=True)
        assert result['copied_objects']==100 and injected
        head=c.execute(select(inv.heads).where(inv.heads.c.source_id==1)).mappings().one()
        assert head['building_generation'] and head['active_generation'] is None
    with db.begin() as c:
        result=inv.advance(c,current['tenant_id'],200,source_id=1,covered_bootstrap=True)
        assert result['publication_wait']=='CAPTURE_PENDING' and result['processed']==0


def test_real_root_reports_copies_on_shared_and_source_input_turns(quantum_db,monkeypatch):
    db,_=quantum_db;prepare_full(db,monkeypatch)
    original=ready.advance_inventory;observed=[]
    def tracked(*args,**kwargs):
        result=original(*args,**kwargs);observed.append(result);return result
    monkeypatch.setattr(ready,'advance_inventory',tracked)
    for phase in (2,1):
        observed.clear();monkeypatch.setattr(ready,'preparation_turn',lambda *_a:phase)
        result=rm.consume(db,batch_size=20,budget_seconds=10)
        assert result['preparation_lane'] in ('SHARED','SOURCE_INPUT')
        assert result['publication_metrics_scope']=='ALL_EXECUTIVE_PATHS_V1'
        assert result['publication_copied_objects']==sum(r.get('copied_objects',0) for r in observed)
        assert result['publication_pages']==sum(r['processed']>0 for r in observed)
        assert result['publication_copied_objects']>0


def test_real_capture_apply_and_publication_keep_one_generation_and_exact_totals(quantum_db,monkeypatch):
    db,_=quantum_db;prepare_full(db,monkeypatch)
    with main.SessionLocal.begin() as s:
        s.get(main.ObjectRecord,1).size_bytes=20
        s.get(main.ObjectRecord,1).state='TRANSFERRED'
        s.delete(s.get(main.ObjectRecord,2))
        s.get(main.ObjectRecord,3).source_id=17
        s.add(main.ObjectRecord(id=200001,source_id=1,object_key='late-test-only',size_bytes=7,
            storage_class='STANDARD',state='TRANSFERRED'))
    with db.connect() as c:
        current=rm.state(c)
        assert ready.pending(c,current,1)
    result=rm.consume(db,batch_size=100,budget_seconds=10)
    assert result['preparation_lane']=='PUBLICATION' and result['publication_copied_objects']>0
    with db.connect() as c:
        head=c.execute(select(inv.heads).where(inv.heads.c.source_id==1)).mappings().one()
        generation=head['building_generation']
        assert generation and head['active_generation'] is None
    # Real triggers, payload/ledger, receipts and differential writer reconcile
    # the captured changes. No direct inbox deletion or mocked sync here.
    monkeypatch.setattr(ready,'preparation_turn',lambda *_a:1)
    for _ in range(20):
        rm.consume(db,batch_size=100,budget_seconds=10)
        with db.connect() as c:
            if not any(ready.pending(c,rm.state(c),i) for i in (1,17)):break
    else:pytest.fail('Real captured changes were not reconciled')
    monkeypatch.setattr(ready,'preparation_turn',lambda *_a:0)
    for _ in range(30):
        rm.consume(db,batch_size=100,budget_seconds=10)
        with db.connect() as c:
            published=inv.published(c,current['tenant_id'],1)
            if published['inventory_complete']:break
    else:pytest.fail('The existing private generation never published')
    assert published['inventory_generation']==generation
    assert published['totals']==dict(objects=999,bytes=9997,confirmed_objects=2,confirmed_bytes=27)
    with db.connect() as c:
        independent=c.execute(select(main.func.count(main.ObjectRecord.id),main.func.sum(main.ObjectRecord.size_bytes))
            .where(main.ObjectRecord.source_id==1)).one()
        assert tuple(independent)==(999,9997)


def test_log_window_distinguishes_legacy_and_unified_scope(capsys):
    telemetry=worker.Telemetry('producer')
    telemetry.record(dict(preparation_lane='PUBLICATION',publication_copied_objects=10,publication_pages=1),.1)
    telemetry.record(dict(preparation_lane='SHARED',publication_metrics_scope='ALL_EXECUTIVE_PATHS_V1',
        publication_copied_objects=20,publication_pages=1),.1)
    telemetry.emit(force=True)
    payload=json.loads(capsys.readouterr().out.split('telemetry: ')[1])
    assert payload['publication_metrics_scope']=='MIXED'
    assert payload['counters']['publication_copied_objects']==30 and not telemetry.publication_scopes
