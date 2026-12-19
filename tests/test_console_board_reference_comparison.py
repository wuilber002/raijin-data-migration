"""Private per-wave comparison; equality cannot certify an unfenced scan."""
from datetime import timedelta
from contextlib import nullcontext

import pytest
from sqlalchemy import select

from app import console_flight_board_inputs as inputs
from app import console_flight_board_reference_jobs as jobs
from app import console_read_models as rm
from app import console_read_panels as panels
from app import console_source_raw_epochs as raw
from app import main
from test_console_flight_board_inputs import seed
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models import settle
from test_console_source_raw_preparation import root
from test_cost_pricing_reads_postgres import pricing_postgres


def test_object_comparison_rejects_boolean_source_identity(monkeypatch):
    from app import console_source_report_pages as pages
    monkeypatch.setattr(jobs,'_check',lambda *_:None)
    monkeypatch.setattr(jobs,'_read',lambda *_args,**_kwargs:None)
    monkeypatch.setattr(jobs,'_decode',lambda *_:{'done':True})
    monkeypatch.setattr(panels,'building',lambda *_:nullcontext(object()))
    monkeypatch.setattr(pages,'_totals',lambda *_args,**_kwargs:{})
    monkeypatch.setattr(inputs,'build',lambda *_:dict(protocol=inputs.VERSION,source_id=True,wave_id=11))
    with pytest.raises(raw.Unavailable,match='POINT_UNAVAILABLE'):
        jobs.compare_object_times(object(),{'tenant_id':'t','generation':'a'*32},1,11,'f'*32)


def completed_reference(engine, source, wave, execution):
    with engine.begin() as connection:
        jobs.metadata.create_all(connection)
    with root(engine) as (connection, current):
        jobs.start(connection, current, source, wave, execution)
        with pytest.raises(raw.Unavailable, match='REFERENCE_INCOMPLETE'):
            jobs.compare_object_times(connection, current, source, wave, execution)
    for _ in range(20):
        with root(engine) as (connection, current):
            state = jobs.advance(connection, current, source, wave, execution, limit=2)
        if state['done']: return
    pytest.fail('Reference did not complete')


def test_comparison_detects_published_difference_but_never_certifies(pipeline_postgres):
    engine, factory, _project, source = pipeline_postgres
    waves, objects, at = seed(factory, source)
    settle(engine)
    execution = 'b' * 32
    completed_reference(engine, source, waves[0], execution)
    with root(engine) as (connection, current):
        before_routes = list(connection.execute(select(rm.routes)))
        result = jobs.compare_object_times(connection, current, source, waves[0], execution)
        assert result == {'scope': 'OBJECT_TIMES_UNFENCED', 'agreement': True, 'different_fields': [],
                          'coverage_verified': False, 'reader_approved': False,
                          'not_compared': ['attempts', 'lane', 'forecast']}
        assert list(connection.execute(select(rm.routes))) == before_routes
    # Size is compared against the independent, checkpointed original scan.
    with factory.begin() as session:
        session.get(main.ObjectRecord, objects[0]).size_bytes += 11
    settle(engine)
    with root(engine) as (connection, current):
        difference = jobs.compare_object_times(connection, current, source, waves[0], execution)
        assert difference['different_fields'] == ['total_bytes']
        assert not difference['agreement'] and not difference['reader_approved']
    with factory.begin() as session:
        session.get(main.ObjectRecord, objects[0]).size_bytes -= 11
    settle(engine)
    # A matching old reference and old point say nothing about a newer write.
    with factory.begin() as session:
        session.get(main.ObjectRecord, objects[1]).transferred_at = at + timedelta(days=1)
    with root(engine) as (connection, current):
        assert jobs.compare_object_times(connection, current, source, waves[0], execution)['agreement']
    settle(engine)
    with root(engine) as (connection, current):
        different = jobs.compare_object_times(connection, current, source, waves[0], execution)
        assert not different['agreement'] and 'transferred_objects' in different['different_fields']
        assert not different['coverage_verified'] and not different['reader_approved']


def test_comparison_rejects_wrong_scope_and_malformed_point(pipeline_postgres, monkeypatch):
    engine, factory, _project, source = pipeline_postgres
    waves, _objects, _at = seed(factory, source)
    settle(engine)
    execution = 'c' * 32
    completed_reference(engine, source, waves[0], execution)
    with root(engine) as (connection, current):
        with panels.building(connection, current['tenant_id']) as view:
            real = inputs.build(view, waves[0])
        for replacement, code in (({**real, 'source_id': source + 1}, 'POINT_UNAVAILABLE'),
                                  ({**real, 'object_times': {**real['object_times'], 'total_objects': True}}, 'POINT_INCOMPATIBLE'),
                                  ({**real, 'object_times': {**real['object_times'], 'transfer_started_at': False}}, 'POINT_INCOMPATIBLE')):
            monkeypatch.setattr(inputs, 'build', lambda *_args, value=replacement: value)
            with pytest.raises(raw.Unavailable, match=code):
                jobs.compare_object_times(connection, current, source, waves[0], execution)
