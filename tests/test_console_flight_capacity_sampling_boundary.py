"""Approved DESC/ID-DESC policy is stable across the former tied LIMIT boundary."""
from datetime import timedelta
import json
from types import SimpleNamespace

import pytest
from sqlalchemy import select

from app import main
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_flight_lane_inputs import AT
from test_console_flight_capacity_sampling import collect,observation
from app import console_flight_capacity_sampling as sampling


@pytest.fixture
def observations(pricing_postgres):
    engine=pricing_postgres
    with engine.begin() as c:
        main.RuntimeLaneMeasurement.__table__.create(c)
        c.execute(main.RuntimeLaneMeasurement.__table__.insert(),[
            dict(id=n,observed_at=AT,aggregate_mbps=float(n),active_workers=0) for n in range(1,362)]+[
            dict(id=500,observed_at=AT+timedelta(days=1),aggregate_mbps=0.,active_workers=5),
            dict(id=501,observed_at=AT+timedelta(days=1),aggregate_mbps=-50.,active_workers=5)])
        c.exec_driver_sql('ANALYZE runtime_lane_measurements')
    return engine


def planner(c,indexed):
    c.exec_driver_sql('SET LOCAL enable_seqscan='+('off' if indexed else 'on'))
    c.exec_driver_sql('SET LOCAL enable_indexscan='+('on' if indexed else 'off'))
    c.exec_driver_sql('SET LOCAL enable_indexonlyscan='+('on' if indexed else 'off'))
    c.exec_driver_sql('SET LOCAL enable_bitmapscan=off')


def test_native_capacity_uses_approved_descending_id_boundary_in_both_plans(observations,record_testsuite_property):
    recorded=[]
    with observations.begin() as c:
        class NativeSession:
            def get(self,model,identity):
                assert model is main.Source
                return None  # Project is irrelevant when runtime has samples.
            def scalars(self,query):
                sql=str(query.compile(dialect=c.dialect,compile_kwargs={'literal_binds':True}))
                assert 'ORDER BY runtime_lane_measurements.observed_at DESC' in sql
                assert 'runtime_lane_measurements.id DESC' in sql and 'LIMIT 360' in sql
                self.plan=c.exec_driver_sql('EXPLAIN (FORMAT JSON) '+sql).scalar_one()[0]['Plan']
                return c.scalars(query)
        for indexed in (True,False):
            planner(c,indexed);session=NativeSession()
            result=main.hierarchical_lane_capacity_profile(session,1,0)
            assert result['samples']==360 and result['basis']=='RUNTIME_LANE_MEASUREMENTS'
            assert result['scope']=='RUNTIME' and result['effective_mbps']==result['p25_mbps']
            assert result['p25_mbps']==91.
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


def test_date_precedes_id_even_when_older_observation_has_the_largest_id(observations):
    with observations.begin() as c:
        c.execute(main.RuntimeLaneMeasurement.__table__.delete())
        c.execute(main.RuntimeLaneMeasurement.__table__.insert(),[
            dict(id=n,observed_at=AT,aggregate_mbps=float(n),active_workers=0) for n in range(1,361)]+[
            dict(id=1000000,observed_at=AT-timedelta(seconds=1),aggregate_mbps=999999.,active_workers=0)])
        class Session:
            def get(self,*_args):return None
            def scalars(self,query):return c.scalars(query)
        assert main.hierarchical_lane_capacity_profile(Session(),1,0)['p25_mbps']==90.


def test_project_ties_use_global_sample_ids_and_never_include_other_projects(pricing_postgres):
    with pricing_postgres.begin() as c:
        for table in (main.MigrationProject.__table__,main.AwsConnectionRegion.__table__,main.Source.__table__,
                main.RuntimeLaneMeasurement.__table__,main.TransferLaneMeasurement.__table__):table.create(c)
        c.execute(main.MigrationProject.__table__.insert(),[dict(id=7,name='own'),dict(id=8,name='foreign')])
        c.execute(main.Source.__table__.insert(),[dict(id=n,name=str(n),s3_bucket='test',aws_region='us-east-1',
            destination_bucket='test',migration_project_id=7 if n<3 else 8) for n in (1,2,3)])
        c.execute(main.TransferLaneMeasurement.__table__.insert(),[
            dict(id=n,source_id=1 if n%2 else 2,observed_at=AT,aggregate_mbps=float(n)) for n in range(1,362)]+[
            dict(id=10000,source_id=3,observed_at=AT+timedelta(days=1),aggregate_mbps=1e9)])
        class Session:
            def get(self,*_args):return SimpleNamespace(migration_project_id=7)
            def scalars(self,query):return c.scalars(query)
        for indexed in (True,False):
            planner(c,indexed)
            profile=main.hierarchical_lane_capacity_profile(Session(),1,0)
            assert profile==dict(samples=360,p25_mbps=91.,effective_mbps=91.,
                basis='PROJECT_LANE_MEASUREMENTS',scope='PROJECT')
        # Reference data stays in this test transaction. Production still
        # needs the frozen membership/capture owner before using the kernel.
        streams={source:[] for source in (1,2)}
        rows=c.execute(select(main.TransferLaneMeasurement.id,main.TransferLaneMeasurement.source_id,
            main.TransferLaneMeasurement.observed_at,main.TransferLaneMeasurement.aggregate_mbps).join(
                main.Source,main.Source.id==main.TransferLaneMeasurement.source_id).where(
                    main.Source.migration_project_id==7,main.TransferLaneMeasurement.aggregate_mbps>0))
        for identity,source,at,rate in rows:streams[source].append(observation(identity,source,rate,at))
        assert sampling.result(collect(streams,scope='PROJECT'))==profile


def test_private_runtime_selection_matches_native_profile_in_postgres_readonly_snapshot(observations):
    with observations.begin() as c:
        c.exec_driver_sql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        class Session:
            def get(self,*_args):return None
            def scalars(self,query):return c.scalars(query)
        expected=main.hierarchical_lane_capacity_profile(Session(),1,50)
        data=[observation(identity,rate=rate,stamp=at) for identity,at,rate in c.execute(select(
            main.RuntimeLaneMeasurement.id,main.RuntimeLaneMeasurement.observed_at,main.RuntimeLaneMeasurement.aggregate_mbps)
            .where(main.RuntimeLaneMeasurement.aggregate_mbps>0))]
        result=sampling.result(collect({0:data},configured=50,limit=8))
        assert result==expected
