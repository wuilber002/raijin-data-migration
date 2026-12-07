"""Exact-key inventory additions use the existing Root, never a second builder."""
import json
from uuid import uuid4

import pytest
from sqlalchemy import select

from app import main as m,console_read_models as rm,import_discovery as discovery
from test_console_read_models import settle
from test_import_discovery import setup,session,payload,run


@pytest.mark.parametrize('cancel',[False,True])
def test_exact_key_additions_are_captured_and_kept_separate_from_last_complete_inventory(setup,cancel):
    current,source,original,calls,_=setup
    project=m.MigrationProject(name='Targeted discovery Root integration')
    current.add(project);current.flush()
    source.migration_project_id=project.id;source.status='DISCOVERED'
    current.commit()
    engine=current.get_bind()
    with engine.begin() as connection:rm.install(connection)
    rm.start_bootstrap(engine)
    settle(engine)
    with engine.connect() as connection:
        before=rm.published_payload(connection,'executive',project.id)
        tenant=rm.state(connection)['tenant_id']
    assert before['total_files']==1 and before['total_size_bytes']==100
    generation=before['sources'][0]['inventory_generation']
    discovery_generation=source.discovery_generation
    completed_at=discovery.stamp(source.discovery_completed_at)
    source.status='RESTORING';current.commit()
    identity=str(uuid4())
    discovery.start(current,source.id,payload('allowed/new-a','allowed/new-b'),7,identity)
    assert run(current,source,identity).state=='SUCCEEDED'
    assert len(calls)==2
    with engine.connect() as connection:
        pending=list(connection.execute(select(rm.changes.c.entity_id).where(
            rm.changes.c.tenant_id==tenant,rm.changes.c.entity_type=='objects')).scalars())
    new_ids=list(current.scalars(select(m.ObjectRecord.id).where(m.ObjectRecord.id!=original.id)))
    assert set(pending)==set(new_ids) and len(new_ids)==2
    if cancel:discovery.cancel(current,source.id,identity,7)
    settle(engine)
    with engine.connect() as connection:
        after=rm.published_payload(connection,'executive',project.id)
        from app import console_inventory_generations as inventory
        live=[json.loads(raw) for raw in connection.execute(select(inventory.live.c.payload_json)
            .where(inventory.live.c.tenant_id==tenant,inventory.live.c.source_id==source.id)).scalars()]
        assert connection.execute(select(rm.changes.c.entity_id).where(
            rm.changes.c.tenant_id==tenant,rm.changes.c.entity_type=='objects')).first() is None
        assert connection.execute(select(rm.routes)).first() is None
    # Targeted HeadObject is NOT a new complete bucket discovery. Preserve
    # R01's frozen denominator; the separate live inventory includes additions.
    assert after['total_files']==before['total_files']
    assert after['total_size_bytes']==before['total_size_bytes']
    assert after['sources'][0]['inventory_generation']==generation
    assert after['sources'][0]['partial_inventory']['totals']['objects']==3
    assert after['sources'][0]['partial_inventory']['totals']['bytes']==1544
    assert len(live)==3 and sum(row['b'] for row in live)==1544
    assert source.discovery_generation==discovery_generation
    assert discovery.stamp(source.discovery_completed_at)==completed_at
    assert current.scalar(select(m.Wave.id).limit(1)) is None
    assert current.scalar(select(m.Task.id).limit(1)) is None
    assert discovery.describe(current,source.id,identity,7)['state']==('CANCELLED' if cancel else 'COMPLETED')
    # Cancelling abandons only the draft/holds, not metadata or its capture.
    held=list(current.scalars(select(discovery.holds.c.object_id)))
    assert set(held)==(set() if cancel else set(new_ids))
