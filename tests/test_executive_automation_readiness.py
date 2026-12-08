"""Scheduled publication consumes the SAME real per-project Root and CSV."""
from uuid import uuid4

from sqlalchemy import select

from app import console_read_models as producer, executive_exports as exports
from app import executive_summary_automation as preparation, executive_automation as automation
from app import executive_automation_store as store
from test_executive_project_readiness import mixed, run_until_ready
from test_executive_summary_view import summary_service
from test_cost_pricing_reads_postgres import pricing_postgres
from test_maintenance_http import http_runtime
from test_executive_automation import attach, item, due, Remote, CIPHER


def test_real_small_project_can_publish_while_global_bootstrap_builds(mixed,monkeypatch):
    engine,client=mixed
    monkeypatch.setattr(automation,'UPLOAD_LOCK',uuid4().int % (2**63))
    with engine.begin() as c:store.install(c)
    assert preparation.prepare(engine)
    point,_=run_until_ready(engine,client)
    assert point['total_files']==2
    with engine.connect() as c:assert not producer.state(c)['baseline_complete']
    attach(engine)
    with exports.transaction(engine) as c:
        store.queue_project(c,7,'Automatic executive view')
    assert automation.advance(engine)
    assert item(engine)['export_job_id']
    assert exports.advance(engine)
    due(engine);assert automation.advance(engine)
    assert item(engine)['state']=='PENDING'
    remote=Remote()
    assert automation.publish(engine,request=remote,cipher=CIPHER)
    assert item(engine)['state']=='SUCCEEDED'
    with engine.connect() as c:
        assert not producer.state(c)['baseline_complete']
        assert c.execute(select(producer.routes)).first() is None
    # The ordinary owner-bound manual receipt reuses identical persisted bytes.
    job=client.post('/api/migration-projects/7/executive-exports',json={'request_key':uuid4().hex}).json()
    assert job['state']=='READY'
    download=client.get(job['download_url'])
    assert download.status_code==200
    assert download.content==next(iter(remote.objects.values()))['body']
    assert len(download.content.splitlines())==2
