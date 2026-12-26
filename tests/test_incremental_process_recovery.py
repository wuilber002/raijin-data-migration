"""Independent Raikō processes against a disposable PostgreSQL schema."""
import os
from multiprocessing import get_context
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

from app import express_priority, incremental_pipeline as pipeline, main, real_worker as worker
from test_incremental_pipeline import inventory, listing, page, scope, session


def _turn(schema, owner, barrier, channel, stage):
    url = make_url(os.environ['RAIJIN_TEST_POSTGRES_URL'])
    assert url.host in ('127.0.0.1', 'localhost') and url.database == 'maintenance_test'
    assert schema.startswith('restore_priority_test_') and schema.replace('_', '').isalnum()
    engine = create_engine(url, connect_args={'options': f'-c search_path={schema}'})
    express_priority.PILOT_ENABLED = True
    from express_test_grant import grant_in_child
    grant_in_child()
    worker.WORKER_ID = owner
    worker.discovery_resource_reason = lambda job: None
    main.release_dynamic_restore_horizon = lambda *_: 0
    with Session(engine) as db:
        def fetch(**request):
            assert not db.in_transaction()
            assert request['Prefix'] == 'approved/'
            if stage == 'first':
                assert 'ContinuationToken' not in request
                return page('approved/a', token='next')
            assert stage == 'resume' and request['ContinuationToken'] == 'next'
            return page('approved/b')

        worker.aws_clients = lambda *_: (SimpleNamespace(list_objects_v2=fetch), None, None)
        db.execute(text('SELECT 1'))
        barrier.wait(timeout=45)
        job = worker.claim_discovery_job(db, 300)
        # Neither process may checkpoint until both have attempted the claim.
        barrier.wait(timeout=45)
        if job is None:
            channel.send(None)
        elif stage == 'stop':
            # Process exits after claiming, before a page can be committed.
            channel.send((owner, job.id, job.state))
        else:
            pipeline.run(db, db.get(main.Source, job.source_id), None, job)
            db.refresh(job)
            assert job.state in ('READY', 'SUCCEEDED'), job.error
            channel.send((owner, job.id, job.state))
    channel.close()
    engine.dispose()


def _race(schema, owners, stage):
    ctx = get_context('spawn')
    barrier = ctx.Barrier(len(owners))
    children = []
    for owner in owners:
        reader, writer = ctx.Pipe(duplex=False)
        child = ctx.Process(target=_turn, args=(schema, owner, barrier, writer, stage))
        child.start()
        writer.close()
        children.append((child, reader))
    results = []
    for child, reader in children:
        child.join(timeout=60)
        assert child.exitcode == 0
        results.append(reader.recv())
        reader.close()
        child.close()
    winner, = [result for result in results if result is not None]
    return winner


def test_discovery_race_and_owner_restart(listing):
    db, source, submit, step = listing
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('Requires independent PostgreSQL connections')
    schema = db.scalar(text('SELECT current_schema()'))
    job_id = submit('process-restart')['job_id']
    db.commit()
    owners = ('ko-a', 'ko-b')
    assert _race(schema, owners, 'first')[1:] == (job_id, 'READY')
    assert db.scalar(select(pipeline.batches.c.cursor)) == 'next'
    db.commit()
    owner, identity, state = _race(schema, owners, 'stop')
    assert (identity, state) == (job_id, 'RUNNING')
    assert _race(schema, owners, 'resume') == (owner, job_id, 'READY')
    assert _race(schema, owners, 'reserve')[1:] == (job_id, 'SUCCEEDED')
    db.expire_all()
    job = db.get(main.DiscoveryJob, job_id)
    assert (job.attempts, job.checkpoint_pages_completed, job.checkpoint_objects_observed) == (4, 2, 2)
    assert submit('process-restart') == dict(job_id=job_id, state='ADMITTED')
    assert db.scalar(select(func.count()).select_from(main.DynamicPipelineRun)) == 1
    assert db.scalar(select(func.count()).select_from(main.Wave)) == 1
    assert len(set(db.scalars(select(main.ImportPipelineItem.object_id)))) == 2
    assert db.scalar(select(pipeline.summaries.c.admitted_objects)) == 2
    assert db.scalar(select(pipeline.summaries.c.admitted_bytes)) == 100 * 1024**3
    assert not db.scalar(select(main.RestoreAttempt.id))
