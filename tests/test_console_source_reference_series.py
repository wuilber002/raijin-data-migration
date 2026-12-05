"""Original-only series: compare to the native arithmetic, never the producer."""
from datetime import timedelta
from types import SimpleNamespace
import json

import pytest
from sqlalchemy import delete, event, select, text, update

from app import main, console_read_models as rm
from app import console_source_completion_reference as reference
from app import console_source_reference_series as series
from test_console_source_completion_reference import db, original_db, pricing_postgres, AT, row, tick, finish


def segment(queue=1,start=0,end=10,size=1_000_000,source_id=1):
    return dict(source_id=source_id,wave_id=8,queue_item_id=queue,
        started_at=AT+timedelta(seconds=start) if start is not None else None,
        completed_at=AT+timedelta(seconds=end) if end is not None else None,bytes_transferred=size)


def measure(at=0,rate=10.,workers=1,source_id=1):
    return dict(source_id=source_id,observed_at=AT+timedelta(seconds=at),aggregate_mbps=rate,active_workers=workers)


def seed(engine,tables,segments,measurements,*,frozen=None,limit=0):
    with engine.begin() as connection:
        for label,items in (('transfer_lane_segments',segments),('transfer_lane_measurements',measurements)):
            connection.execute(delete(tables[label]))
            if items: connection.execute(tables[label].insert(),[dict(id=identity,**body) for identity,body in items.items()])
        connection.execute(tables['sources'].update().where(tables['sources'].c.id == 1)
            .values(completion_estimate_json=json.dumps(frozen or {})))
        connection.execute(tables['runtime_settings'].update().where(tables['runtime_settings'].c.id == 1)
            .values(max_throughput_mbps=limit))
    reference.configure(engine,1)


def native(monkeypatch,segments,measurements,*,resolution=180,frozen=None,limit=0):
    # The actual original endpoint executes its own arithmetic on raw tuples.
    monkeypatch.setattr(main,'source_or_404',lambda *_:SimpleNamespace(id=1,completion_estimate_json=json.dumps(frozen or {})))
    monkeypatch.setattr(main,'runtime_settings',lambda *_:SimpleNamespace(max_throughput_mbps=limit))
    class Session:
        info={'console_projection_validation':True}
        def execute(self, query):
            if 'transfer_lane_measurements' in str(query):
                rows=[(identity,body) for identity,body in measurements.items() if body['source_id'] == 1
                    and body['aggregate_mbps'] is not None and body['active_workers'] is not None
                    and body['aggregate_mbps'] > 0 and body['active_workers'] > 0]
                return [(body['observed_at'],body['aggregate_mbps'],body['active_workers'])
                    for _,body in sorted(rows,key=lambda item:(item[1]['observed_at'],item[0]))]
            return sorted([(identity,body['queue_item_id'],body['started_at'],body['completed_at'],body['bytes_transferred'])
                for identity,body in segments.items() if body['source_id'] == 1 and body['started_at'] is not None
                and body['completed_at'] is not None and body['bytes_transferred'] > 0],key=lambda item:(item[2],item[0]))
    return main.source_throughput_samples(1,buckets=resolution,session=Session())


def state(engine,resolution=180):
    with engine.connect() as connection:
        return series._get(reference,connection,rm.state(connection),row(engine),resolution,'control',1)


def captured(engine,resolution=180):
    after,points,metadata=-1,[],None
    with engine.connect() as connection:
        current,job=rm.state(connection),row(engine)
        while True:
            page=reference.captured_series_page(connection,current,job,resolution=resolution,after=after,limit=7)
            if metadata is not None: assert page['metadata'] == metadata
            metadata=page['metadata'];points.extend(page['points']);after=page['next_after']
            if after is None:return dict(metadata,points=points)


def drive(engine,*,limit=5,target='INPUTS_CAPTURED'):
    for _ in range(3000):
        result=tick(engine,limit=limit)
        if result['state'] == target or result['phase'] == target:return result
        if result['state'] != 'WORKING':pytest.fail(str(result))
    pytest.fail('Original source series did not finish')


@pytest.mark.parametrize('resolution',[24,180,360])
def test_latest_closed_positive_before_duration_filter_and_large_bytes_match_native(db,monkeypatch,resolution):
    engine,tables=db
    monkeypatch.setattr(series,'DEFAULT_RESOLUTION',resolution)
    segments={1:segment(1,0,4,2**60+3),2:segment(1,1,3,1234567),3:segment(1,2,None,100),
        4:segment(2,3,5),5:segment(3,5,6),6:segment(4,6,8),7:segment(4,9,8),
        8:segment(5,8,8,99),9:segment(6,8,8.000001,2**60+3),10:segment(7,50,51,0),
        11:segment(8,None,1),12:segment(9,900,901,source_id=2)}
    frozen={'schema':3,'link_mbps':1500}
    seed(engine,tables,segments,{},frozen=frozen,limit=9000)
    assert drive(engine,limit=1)['state'] == 'INPUTS_CAPTURED'
    result=captured(engine,resolution)
    assert result == native(monkeypatch,segments,{},resolution=resolution,frozen=frozen,limit=9000)
    assert result['samples'] == 4
    assert max(point['maximum_mbps'] for point in result['points']) <= 1500
    assert len(reference._json(state(engine,resolution))) < 2048
    if resolution != 180:
        with pytest.raises(ValueError):captured(engine,180)


def test_mixed_measured_authority_empty_bins_and_frozen_uncapped_zero(db,monkeypatch):
    engine,tables=db
    monkeypatch.setattr(series,'DEFAULT_RESOLUTION',24)
    segments={1:segment(1,0,100),2:segment(2,10,15),3:segment(3,15,20)}
    measurements={identity:measure(identity/10,2000.+identity,identity%5+1) for identity in range(1,33)}
    measurements.update({70:measure(9*86400,0.,1),71:measure(10*86400,1.,0),
        72:measure(7*86400,3000.,2),73:measure(11*86400,10.,1,source_id=2)})
    frozen={'link_mbps':0}
    seed(engine,tables,segments,measurements,frozen=frozen,limit=100)
    drive(engine)
    result=captured(engine,24)
    assert result == native(monkeypatch,segments,measurements,resolution=24,frozen=frozen,limit=100)
    assert result['limit_mbps'] == 0 and result['completed_at'] == measurements[72]['observed_at']
    assert result['coverage']['measured_points'] > 0 and result['coverage']['reconstructed_points'] >= 0


@pytest.mark.parametrize('scenario',['empty','reversed','adjacent','measured_only','same_time','sub_micro_bins'])
def test_empty_degenerate_adjacent_and_fractional_edges_are_not_reinterpreted(db,monkeypatch,scenario):
    engine,tables=db
    segments,measurements={},{}
    if scenario == 'reversed':segments={1:segment(1,0,4),2:segment(1,5,4)}
    elif scenario == 'adjacent':segments={1:segment(1,0,1),2:segment(2,1,2)}
    elif scenario == 'measured_only':measurements={1:measure(4,123.,2)}
    elif scenario == 'same_time':measurements={3:measure(1,1e14,2**30+1),2:measure(1,.001,1),1:measure(1,1.,2)}
    elif scenario == 'sub_micro_bins':
        segments={1:segment(1,0,.000001,100),2:segment(2,.000001,.000002,200)}
        measurements={identity:measure(.000001,1.,1) for identity in range(1,31)}
    seed(engine,tables,segments,measurements)
    drive(engine)
    result=captured(engine)
    assert result == native(monkeypatch,segments,measurements)
    if scenario in {'empty','reversed'}:assert result['points'] == [] and 'basis' not in result
    if scenario == 'adjacent':assert max(point['maximum_active_raijus'] for point in result['points']) == 1


@pytest.mark.parametrize('phase',['SERIES_INTERVALS','SERIES_MEASURED','SERIES_EVENTS','SERIES_OUTPUT'])
def test_each_partial_phase_rolls_back_and_resumes_its_cursor_with_children(db,monkeypatch,phase):
    engine,tables=db
    segments={1:segment(1,0,10),2:segment(2,3,8)}
    measurements={1:measure(2,9.,2),2:measure(9,7.,1)}
    seed(engine,tables,segments,measurements)
    drive(engine,target=phase)
    before=state(engine)
    put=series._put
    def fail(*args,**kwargs):
        put(*args,**kwargs)
        if args[5] == 'control':raise ValueError('fault after original series child and control updates')
    with monkeypatch.context() as context:
        context.setattr(series,'_put',fail)
        tick(engine,limit=1)
    assert row(engine)['failures'] == 1 and state(engine) == before
    if engine.dialect.name == 'postgresql':engine.dispose()
    with engine.begin() as connection:connection.execute(update(reference.jobs).values(retry_at=None))
    drive(engine,limit=1)
    assert captured(engine) == native(monkeypatch,segments,measurements)


def test_series_never_reads_live_history_or_calls_producer_or_native(db,monkeypatch):
    from app import console_source_series as producer
    engine,tables=db
    segments={1:segment(10,0,10),2:segment(11,5,12)}
    measurements={1:measure(2,4000.,3)}
    seed(engine,tables,segments,measurements)
    drive(engine,target='SERIES_QUEUES')
    queries=[]
    def record(_c,_cu,sql,*_a):queries.append(' '.join(sql.lower().split()))
    def forbidden(*_a,**_k):pytest.fail('Producer/native used as independent series oracle')
    event.listen(engine,'before_cursor_execute',record)
    try:
        with monkeypatch.context() as context:
            context.setattr(producer,'advance',forbidden);context.setattr(producer,'_point',forbidden)
            context.setattr(main,'source_throughput_samples',forbidden)
            drive(engine,limit=2);result=captured(engine)
    finally:event.remove(engine,'before_cursor_execute',record)
    assert result == native(monkeypatch,segments,measurements)
    assert not any(' from '+label+' ' in sql for sql in queries for label in reference.KINDS)
    assert not any('count(' in sql for sql in queries)


@pytest.mark.parametrize('damage',['missing_control','future_control','lost_end'])
def test_missing_or_future_evidence_is_not_zero_and_cleanup_preserves_future(db,damage):
    engine,tables=db
    seed(engine,tables,{1:segment()}, {})
    drive(engine,target='SERIES_EVENTS')
    job=row(engine)
    with engine.begin() as connection:
        current=rm.state(connection)
        name=series.kind(180,'control')
        if damage == 'missing_control':connection.execute(reference.rows.delete().where(reference.rows.c.entity_type == name))
        elif damage == 'future_control':
            body=state(engine);body['protocol']=2
            connection.execute(reference.rows.update().where(reference.rows.c.entity_type == name).values(
                payload_json=reference._json(body),checksum=reference._checksum(current,job,name,1,-1,body)))
        else:
            name=series.kind(180,'events',0,-1)
            connection.execute(reference.rows.delete().where(reference.rows.c.entity_type == name))
    for _ in range(6):
        if row(engine)['state'] == 'BLOCKED':break
        tick(engine,limit=100)
        with engine.begin() as connection:connection.execute(update(reference.jobs).values(retry_at=None))
    assert row(engine)['state'] == 'BLOCKED'
    with pytest.raises(ValueError):captured(engine)
    if damage == 'future_control':
        reference.configure(engine,1)
        for _ in range(3):
            tick(engine,limit=100)
            with engine.begin() as connection:connection.execute(update(reference.jobs).values(retry_at=None))
        assert row(engine)['state'] == 'BLOCKED'
        with engine.connect() as connection:
            raw=connection.scalar(select(reference.rows.c.payload_json).where(reference.rows.c.request_id == job['request_id'],
                reference.rows.c.entity_type == series.kind(180,'control')))
            assert json.loads(raw)['protocol'] == 2


@pytest.mark.parametrize('name',['original-series/23/control','original-series/361/control','original-series/024/control',
    'original-series/180/unknown','original-series/180/events/360/-1','original-series/180/events/0/0',
    'original-series/180/control/future','original-series/180/events/0/+1','foreign/180/control'])
def test_unknown_series_kinds_are_not_recognized_for_deletion(name):
    assert not series.recognizes(name)


@pytest.mark.parametrize('resolution',[None,True,0,23,361,24.,'180'])
def test_resolution_is_explicit_and_strict(resolution):
    with pytest.raises(ValueError):series.kind(resolution,'control')


@pytest.mark.parametrize('change',[dict(protocol=2),dict(protocol=True),dict(resolution=True),dict(after_id=True),
    dict(active=1,peak=1),dict(phase='future'),dict(bin_count=1),dict(after_at=AT.isoformat()),
    dict(partial_id=1),dict(event_delta=-1),dict(measurement_samples=1),dict(samples=1),dict(extra='future')])
def test_control_rejects_future_or_incoherent_state(change):
    body=dict(protocol=1,resolution=180,phase='SERIES_QUEUES',**dict.fromkeys(series.COUNTS,0),
        after_at=None,start=None,end=None,event_at=None,event_delta=0,limit_mbps=0.,sealed=False)
    body.update(change)
    with pytest.raises(ValueError):series.validate_artifact(series.kind(180,'control'),body)


def test_worker_sum_grows_past_float_integer_precision_without_losing_its_integer():
    count,workers=2**24+1,2**30+1  # Each observation fits the original SQL INTEGER.
    body=dict(protocol=1,resolution=180,bin_id=0,byte_seconds=0.,worker_seconds=0.,rate_sum=10.*count,
        workers_sum=count*workers,measurement_count=count,min_workers=workers,max_workers=workers,
        peak_workers=0,sealed=False,point=None)
    decoded=reference._parse(reference._json(body),reference.originals.ROW_BYTES)
    assert decoded['workers_sum'] > 2**53 and type(decoded['workers_sum']) is int
    assert series.validate_artifact(series.kind(180,'bins'),decoded)['workers_sum'] == count*workers


@pytest.mark.parametrize('label',['queues','intervals','measurements','events','bins'])
def test_artifact_primary_key_must_match_its_body_before_read_write_or_retirement(label):
    base=dict(protocol=1,resolution=180)
    if label in {'queues','intervals'}:
        body=dict(base,segment_id=11,queue_item_id=12,started_at=AT.isoformat(),
            completed_at=(AT+timedelta(seconds=1)).isoformat(),size_bytes=10)
        name=series.kind(180,label)
    elif label == 'measurements':body=dict(base,measurement_id=11,observed_at=AT.isoformat(),mbps=1.,workers=1);name=series.kind(180,label)
    elif label == 'events':body=dict(base,segment_id=11,bin_id=0,observed_at=AT.isoformat(),delta=1);name=series.kind(180,label,0,1)
    else:
        body=dict(base,bin_id=0,byte_seconds=0.,worker_seconds=0.,rate_sum=0.,workers_sum=0,measurement_count=0,
            min_workers=None,max_workers=0,peak_workers=0,sealed=False,point=None)
        name=series.kind(180,label)
    with pytest.raises(ValueError):series.validate_artifact(name,body,identity=99,source=1)


def test_queue_identity_corruption_with_valid_checksum_blocks_the_independent_fold(db):
    engine,tables=db
    seed(engine,tables,{1:segment()}, {})
    drive(engine,target='SERIES_BOUNDS')
    job=row(engine);name=series.kind(180,'queues')
    with engine.begin() as connection:
        current=rm.state(connection)
        body=reference._stored(connection,current,job,name,[1])[1]
        body['queue_item_id']=99
        connection.execute(reference.rows.update().where(reference.rows.c.entity_type == name).values(
            **reference._indexes(body),payload_json=reference._json(body),checksum=reference._checksum(current,job,name,1,-1,body)))
    for _ in range(3):
        tick(engine)
        with engine.begin() as connection:connection.execute(update(reference.jobs).values(retry_at=None))
    assert row(engine)['state'] == 'BLOCKED' and row(engine)['phase'] == 'SERIES_BOUNDS'


def test_future_dynamic_event_protocol_survives_request_retirement(db):
    engine,tables=db
    seed(engine,tables,{1:segment()}, {})
    drive(engine,target='SERIES_EVENTS')
    job=row(engine)
    name=series.kind(180,'events',0,1)
    with engine.begin() as connection:
        current=rm.state(connection)
        body=reference._stored(connection,current,job,name,[1])[1]
        body['protocol']=2
        connection.execute(reference.rows.update().where(reference.rows.c.entity_type == name).values(
            payload_json=reference._json(body),checksum=reference._checksum(current,job,name,1,-1,body)))
    for _ in range(3):
        tick(engine)
        with engine.begin() as connection:connection.execute(update(reference.jobs).values(retry_at=None))
    assert row(engine)['state'] == 'BLOCKED'
    reference.configure(engine,1)
    for _ in range(3):
        tick(engine,limit=100)
        with engine.begin() as connection:connection.execute(update(reference.jobs).values(retry_at=None))
    assert row(engine)['state'] == 'BLOCKED'
    with engine.connect() as connection:
        raw=connection.scalar(select(reference.rows.c.payload_json).where(reference.rows.c.request_id == job['request_id'],
            reference.rows.c.entity_type == name))
        assert json.loads(raw)['protocol'] == 2


@pytest.mark.parametrize('sweep',[False,True])
def test_natural_chronological_and_two_sign_event_queries_are_indexed(db,sweep):
    engine,tables=db
    if engine.dialect.name != 'postgresql':pytest.skip('Natural PostgreSQL EXPLAIN only')
    seed(engine,tables,{1:segment()}, {})
    drive(engine,target='SERIES_EVENTS' if sweep else 'SERIES_INTERVALS')
    job=row(engine)
    with engine.begin() as connection:
        current=rm.state(connection)
        records=[]
        def append(name,identity,body):
            records.append(dict(tenant_id=current['tenant_id'],request_id=job['request_id'],entity_type=name,
                entity_id=identity,part_id=-1,protocol=reference.VERSION,root_generation=current['generation'],source_id=1,
                **reference._indexes(body),payload_json=reference._json(body),
                checksum=reference._checksum(current,job,name,identity,-1,body)))
        for identity in range(1000,21000):
            if sweep:
                for delta,offset in ((1,0.),(-1,.5)):
                    body=dict(protocol=1,resolution=180,segment_id=identity,bin_id=0,
                        observed_at=(AT+timedelta(seconds=identity+offset)).isoformat(),delta=delta)
                    append(series.kind(180,'events',0,delta),identity,body)
            else:
                body=dict(protocol=1,resolution=180,segment_id=identity,queue_item_id=identity,size_bytes=100,
                    started_at=(AT+timedelta(seconds=identity)).isoformat(),
                    completed_at=(AT+timedelta(seconds=identity+1)).isoformat())
                append(series.kind(180,'intervals'),identity,body)
        connection.execute(reference.rows.insert(),records)
        if sweep:
            control=series._get(reference,connection,current,job,180,'control',1)
            control.update(event_at=(AT+timedelta(seconds=5000)).isoformat(),event_delta=1,event_id=5000,active=1,peak=1)
            series._put(reference,connection,current,job,control,'control',1)
        connection.execute(text('ANALYZE '+reference.rows.name))
    queries=[]
    def record(_c,_cu,sql,params,*_a):
        if 'ORDER BY console_source_completion_reference_rows.at' in sql or 'console_source_completion_reference_rows.at IS NULL' in sql:
            queries.append((sql,params))
    event.listen(engine,'before_cursor_execute',record)
    try:tick(engine,limit=1);tick(engine,limit=1)
    finally:event.remove(engine,'before_cursor_execute',record)
    assert row(engine)['failures'] == 0 and len(queries) == (8 if sweep else 4)
    for sql,params in queries:
        with engine.connect() as connection:
            plan=connection.exec_driver_sql('EXPLAIN (ANALYZE,FORMAT JSON) '+sql,params).scalar_one()[0]['Plan']
        nodes=[]
        def walk(node):
            nodes.append(node)
            for child in node.get('Plans',[]):walk(child)
        walk(plan)
        assert plan['Node Type'] == 'Limit' and plan['Actual Rows'] <= 1
        assert any(node.get('Index Name') == 'ix_source_reference_chronological' for node in nodes)
        assert not any(node['Node Type'] in {'Seq Scan','Sort','Aggregate'} for node in nodes)
