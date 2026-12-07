"""Native sampling ambiguity and candidate tie rules; no production change.

These diagnostics do not approve a tie policy. They demonstrate why changing
the access path alone cannot prove exact capacity equivalence at a tied LIMIT.
"""
import json

import pytest
from sqlalchemy import select

from app import main
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_flight_lane_inputs import AT


@pytest.fixture
def observations(pricing_postgres):
    engine=pricing_postgres
    with engine.begin() as c:
        main.RuntimeLaneMeasurement.__table__.create(c)
        c.execute(main.RuntimeLaneMeasurement.__table__.insert(),[
            dict(id=n,observed_at=AT,aggregate_mbps=float(n),active_workers=0) for n in range(1,362)])
        c.exec_driver_sql('ANALYZE runtime_lane_measurements')
    return engine


def planner(c,indexed):
    c.exec_driver_sql('SET LOCAL enable_seqscan='+('off' if indexed else 'on'))
    c.exec_driver_sql('SET LOCAL enable_indexscan='+('on' if indexed else 'off'))
    c.exec_driver_sql('SET LOCAL enable_indexonlyscan='+('on' if indexed else 'off'))
    c.exec_driver_sql('SET LOCAL enable_bitmapscan=off')


def test_native_capacity_records_tied_boundary_without_assuming_one_implicit_order(observations,record_testsuite_property):
    recorded=[]
    with observations.begin() as c:
        class NativeSession:
            def get(self,model,identity):
                assert model is main.Source
                return None  # Project is irrelevant when runtime has samples.
            def scalars(self,query):
                sql=str(query.compile(dialect=c.dialect,compile_kwargs={'literal_binds':True}))
                assert 'ORDER BY runtime_lane_measurements.observed_at DESC' in sql
                assert 'runtime_lane_measurements.id DESC' not in sql and 'LIMIT 360' in sql
                self.plan=c.exec_driver_sql('EXPLAIN (FORMAT JSON) '+sql).scalar_one()[0]['Plan']
                return c.scalars(query)
        for indexed in (True,False):
            planner(c,indexed);session=NativeSession()
            result=main.hierarchical_lane_capacity_profile(session,1,0)
            assert result['samples']==360 and result['basis']=='RUNTIME_LANE_MEASUREMENTS'
            assert result['scope']=='RUNTIME' and result['effective_mbps']==result['p25_mbps']
            # Native ties are deliberately unspecified, not an invented
            # assertion that every future PostgreSQL plan must differ.
            assert result['p25_mbps'] in (90.,91.)
            recorded.append(dict(indexed=indexed,result=result,plan=session.plan))
    record_testsuite_property('native_capacity_tie_boundary',json.dumps(recorded,sort_keys=True))


@pytest.mark.parametrize('newest_id_first',[True,False])
def test_explicit_candidate_rules_are_stable_but_can_select_different_capacity(observations,newest_id_first,record_testsuite_property):
    query=select(main.RuntimeLaneMeasurement.aggregate_mbps).where(main.RuntimeLaneMeasurement.aggregate_mbps>0).order_by(
        main.RuntimeLaneMeasurement.observed_at.desc(),
        main.RuntimeLaneMeasurement.id.desc() if newest_id_first else main.RuntimeLaneMeasurement.id.asc()).limit(360)
    results=[]
    with observations.begin() as c:
        for indexed in (True,False):
            planner(c,indexed)
            values=list(c.scalars(query))
            assert len(values)==360
            results.append(main.percentile_25(values))
    assert results==([91.,91.] if newest_id_first else [90.,90.])
    record_testsuite_property('candidate_capacity_tie_rule',json.dumps(dict(
        newest_id_first=newest_id_first,p25=results),sort_keys=True))
