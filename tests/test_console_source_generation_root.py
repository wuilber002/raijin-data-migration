"""Real Root replacement carries the last completed source parent across cutover."""
from datetime import timedelta

import pytest
from sqlalchemy import select,update
from sqlalchemy.orm import Session

from app import main,console_read_models as rm
from app import console_source_completion_watch as watch,console_source_completion_publication as publication
from app import console_source_generation as comparison,console_generation_rebuild as rebuild
from app import console_generation_validation as validation,console_generation_cutover as cutover
from test_console_source_completion_watch_root import (model,report_model,cost_model,pricing_postgres,prepared_geometry,root,until)


def test_root_rebuild_and_cutover_keep_last_complete_parent_while_source_is_rediscovering(model,monkeypatch):
    watch.configure(model,1,enable=True)
    until(model,monkeypatch,lambda row:row['subscription']['state']=='CURRENT')
    with model.connect() as connection:original=comparison._parent(connection,rm.state(connection),1)
    with Session(model) as session:
        session.execute(update(main.Source).where(main.Source.id==1).values(status='DISCOVERING'));session.commit()
    until(model,monkeypatch,lambda row:row['subscription']['state']=='WAITING')
    requested=rebuild.request(model)
    clock=rm.now()
    for tick in range(1000):
        monkeypatch.setattr(rm,'now',lambda tick=tick:clock+timedelta(seconds=tick+1))
        result=rm.consume(model,batch_size=100,budget_seconds=2)
        assert result['processed']+result['inventory_processed']<=100
        with model.connect() as connection:state=dict(rebuild.current(connection))
        if state['state']=='READY':break
        assert state['state']!='FAILED',state
    else:
        with model.connect() as connection:
            checks=list(connection.execute(select(validation.checks)))
        pytest.fail('Root did not validate the source replacement: '+str(checks))
    with model.connect() as connection:
        source=connection.execute(select(validation.checks).where(validation.checks.c.scope_type==comparison.SCOPE,
            validation.checks.c.scope_id==1)).mappings().one()
        assert source['status']=='MATCH',dict(source)
    cutover.promote(model,requested['execution_id'],grace_seconds=60)
    with model.connect() as connection:
        current=rm.state(connection)
        parent=comparison._parent(connection,current,1)
        policy=watch._policy(connection,current,1)
        assert current['tenant_id']==requested['candidate_tenant']
        assert parent['statistics']==original['statistics'] and parent['series']==original['series']
        assert parent[publication.FIELD]['sampled_at']==original[publication.FIELD]['sampled_at']
        assert policy['state']=='WAITING' and policy['desired_revision']!=parent[publication.FIELD]['input_revision']
