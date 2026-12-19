"""Independent original attempt pages do not certify freshness or coverage."""
from datetime import timedelta

import pytest

from app import console_flight_board_attempt_reference as reference, main
from test_console_flight_board_inputs import seed
from test_console_pipeline_statistics import pipeline_postgres
from test_cost_pricing_reads_postgres import pricing_postgres


def test_attempt_pages_resume_with_tie_break_and_ignore_foreign_wave(pipeline_postgres):
    engine,factory,_project,source=pipeline_postgres
    waves,_objects,at=seed(factory,source)
    with factory.begin() as session:
        attempts=[main.RestoreAttempt(wave_id=waves[0],aws_region='us-east-1',created_at=at),
                  main.RestoreAttempt(wave_id=waves[1],aws_region='us-east-1',created_at=at+timedelta(days=2)),
                  main.RestoreAttempt(wave_id=waves[0],aws_region='us-east-1',created_at=at+timedelta(days=1)),
                  main.RestoreAttempt(wave_id=waves[0],aws_region='us-east-1',created_at=at+timedelta(days=1))]
        session.add_all(attempts);session.flush(); latest=attempts[-1].id
    generation,execution='a'*32,'b'*32
    with engine.begin() as connection:
        state=reference.admitted_start(connection,source,waves[0])
        first=reference.admitted_page(connection,source,waves[0],0,ceiling=state['ceiling'],limit=2)
        state=reference.advance(state,first,2)
        checkpoint=reference.encode_checkpoint(state,generation=generation,execution_id=execution)
    engine.dispose()
    state=reference.decode_checkpoint(checkpoint,generation=generation,execution_id=execution,wave_id=waves[0])
    with pytest.raises(ValueError):
        reference.decode_checkpoint(checkpoint,generation=generation,execution_id='c'*32,wave_id=waves[0])
    with engine.begin() as connection:
        while not state['done']:
            rows=reference.admitted_page(connection,source,waves[0],state['cursor'],ceiling=state['ceiling'],limit=2)
            state=reference.advance(state,rows,2)
    result=reference.result(state)
    assert result['restore_attempt_count']==3
    assert result['latest_restore_attempt']=={'id':latest,'created_at':at+timedelta(days=1)}
    assert not any(key in result for key in ('verified','coverage_verified','reader_approved'))


def test_attempt_checkpoint_rejects_inconsistent_and_duplicate_fields():
    state=reference.initial(1,2)
    with pytest.raises(ValueError):reference.advance(state,[dict(id=1,wave_id=1,created_at=None)])
    with pytest.raises(ValueError):reference.encode_checkpoint({**state,'count':1},generation='a'*32,execution_id='b'*32)
    raw=reference.encode_checkpoint(state,generation='a'*32,execution_id='b'*32)
    with pytest.raises(ValueError):reference.decode_checkpoint(raw.replace('"protocol":1','"protocol":1,"protocol":1'),
        generation='a'*32,execution_id='b'*32,wave_id=1)
